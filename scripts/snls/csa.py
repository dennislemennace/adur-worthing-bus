"""A Connection Scan route-finder for Bus Service Watch (engine (b) of the engine trial).

Earliest arrival from a set of starting stops, over one service day's
connections (one bus going from one stop to the next), with short walks
between nearby stops. A scenario removes routes by id; nothing else changes.

Deliberately simple, so the engine trial can time it and check it against r5py:
- walking links are straight-line distance x 1.3 at 4.8 km/h, up to
  MAX_WALK_M, one hop (r5py walks the OpenStreetMap network instead), from
  the start or from a bus, never walk after walk;
- no minimum change time at a stop;
- a call with pickup_type 1 can't be boarded at, and one with drop_off_type
  1 can't be left at, though a passenger already aboard rides through;
- a call with no times (not a timing point) is placed between the timed calls
  either side, in proportion to its place in the sequence;
- frequencies.txt trips run once per headway from start_time to end_time;
- the scan stops HORIZON seconds after the departure, which bounds the work.

Standard library only: the spike measures plain Python first, so the case for
numpy or numba (a dependency decision for the owner) rests on numbers.
"""
from __future__ import annotations

import csv
import io
import math
import zipfile
from array import array
from bisect import bisect_left
from datetime import date

INF = 1 << 30
MAX_WALK_M = 400
WALK_M_PER_S = 4.8 / 3.6
DETOUR = 1.3


def _rows(z, name):
    with z.open(name) as f:
        yield from csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig", newline=""))


def secs(hms: str) -> int:
    h, m, s = hms.strip().split(":")
    return int(h) * 3600 + int(m) * 60 + int(s)


def _secs_or_none(hms) -> int | None:
    return secs(hms) if hms and hms.strip() else None


def _fill_untimed(calls: list) -> list:
    """`calls` [(seq, arr|None, dep|None, stop, pickup, drop_off)] sorted by
    sequence, with untimed calls placed between the timed ones either side in
    proportion to their place. Leading or trailing untimed calls are dropped:
    there is nothing to place them by."""
    timed = [i for i, c in enumerate(calls) if c[1] is not None or c[2] is not None]
    if not timed:
        return []
    out = []
    for i, (q, a, d, st, pu, do) in enumerate(calls):
        a = a if a is not None else d
        d = d if d is not None else a
        if a is None:
            before = max((k for k in timed if k < i), default=None)
            after = min((k for k in timed if k > i), default=None)
            if before is None or after is None:
                continue
            t0 = calls[before][2] if calls[before][2] is not None else calls[before][1]
            t1 = calls[after][1] if calls[after][1] is not None else calls[after][2]
            a = d = round(t0 + (t1 - t0) * (i - before) / (after - before))
        out.append((q, a, d, st, pu, do))
    return out


def active_services(z, day: date) -> set[str]:
    """Services running on `day`: the calendar's weekday flag within its dates,
    then calendar_dates' additions (1) and removals (2)."""
    names = set(z.namelist())
    ymd, weekday = day.strftime("%Y%m%d"), day.strftime("%A").lower()
    on = set()
    if "calendar.txt" in names:
        for r in _rows(z, "calendar.txt"):
            if r["start_date"] <= ymd <= r["end_date"] and r.get(weekday) == "1":
                on.add(r["service_id"])
    if "calendar_dates.txt" in names:
        for r in _rows(z, "calendar_dates.txt"):
            if r["date"] == ymd:
                (on.add if r["exception_type"] == "1" else on.discard)(r["service_id"])
    return on


class Network:
    """One service day's connections, sorted by departure, and the walks."""

    def __init__(self, gtfs_path, day: date, max_walk_m: float = MAX_WALK_M):
        with zipfile.ZipFile(gtfs_path) as z:
            self.stop_ids, coords = [], []
            for r in _rows(z, "stops.txt"):
                try:
                    coords.append((float(r["stop_lat"]), float(r["stop_lon"])))
                except ValueError:
                    continue
                self.stop_ids.append(r["stop_id"])
            self.index = {s: i for i, s in enumerate(self.stop_ids)}
            self.coords = coords
            services = active_services(z, day)
            self.route_ids = sorted({r["route_id"] for r in _rows(z, "routes.txt")})
            route_index = {r: i for i, r in enumerate(self.route_ids)}
            self.route_names = {r["route_id"]: r.get("route_short_name", "") for r in _rows(z, "routes.txt")}
            trips = {}
            for r in _rows(z, "trips.txt"):
                if r["service_id"] in services:
                    trips[r["trip_id"]] = route_index[r["route_id"]]
            calls: dict[str, list] = {t: [] for t in trips}
            for r in _rows(z, "stop_times.txt"):
                c = calls.get(r["trip_id"])
                if c is not None and r["stop_id"] in self.index:
                    c.append((int(r["stop_sequence"]), _secs_or_none(r.get("arrival_time")),
                              _secs_or_none(r.get("departure_time")), self.index[r["stop_id"]],
                              (r.get("pickup_type") or "0").strip() == "1",
                              (r.get("drop_off_type") or "0").strip() == "1"))
            # A frequency-based trip runs once per headway: each run is its own
            # bus, shifted from the template's first departure.
            runs: dict[str, list] = {}
            if "frequencies.txt" in z.namelist():
                for r in _rows(z, "frequencies.txt"):
                    if r["trip_id"] in trips:
                        start, end, step = secs(r["start_time"]), secs(r["end_time"]), int(r["headway_secs"])
                        if step > 0:
                            runs.setdefault(r["trip_id"], []).extend(range(start, end, step))
        instances = []                          # (route, filled calls)
        for t, route_i in trips.items():
            filled = _fill_untimed(sorted(calls[t]))
            if not filled:
                continue
            if t in runs:
                base = filled[0][2]
                for start in runs[t]:
                    shift = start - base
                    instances.append((route_i, [(q, a + shift, d + shift, st, pu, do) for q, a, d, st, pu, do in filled]))
            else:
                instances.append((route_i, filled))
        self.trip_route = array("i", (route_i for route_i, _ in instances))
        conns = []
        for ti, (_r, seq) in enumerate(instances):
            for k, (a, b) in enumerate(zip(seq, seq[1:])):
                # (departure, arrival, trip, place in it, from, to, can board, can alight):
                # equal times keep the order the bus makes its calls in.
                conns.append((a[2], b[1], ti, k, a[3], b[3], not a[4], not b[5]))
        conns.sort()
        self.dep = array("i", (c[0] for c in conns))
        self.arr = array("i", (c[1] for c in conns))
        self.trip = array("i", (c[2] for c in conns))
        self.frm = array("i", (c[4] for c in conns))
        self.to = array("i", (c[5] for c in conns))
        self.board = bytearray(int(c[6]) for c in conns)
        self.alight = bytearray(int(c[7]) for c in conns)
        self.walks = self._walks(max_walk_m)

    def _walks(self, max_m):
        cell = max_m / 111_320
        grid: dict[tuple, list[int]] = {}
        for i, (la, lo) in enumerate(self.coords):
            grid.setdefault((int(la // cell), int(lo // cell)), []).append(i)
        walks = [[] for _ in self.coords]
        for i, (la, lo) in enumerate(self.coords):
            gx, gy = int(la // cell), int(lo // cell)
            k = math.cos(math.radians(la)) * 111_320
            for dx in (-1, 0, 1):
                for dy in (-2, -1, 0, 1, 2):  # a degree of longitude is shorter than a degree of latitude
                    for j in grid.get((gx + dx, gy + dy), ()):
                        if j != i:
                            d = math.hypot((self.coords[j][0] - la) * 111_320, (self.coords[j][1] - lo) * k)
                            if d <= max_m:
                                walks[i].append((j, int(d * DETOUR / WALK_M_PER_S)))
        return walks

    def routes_named(self, short_name: str) -> set[int]:
        return {i for i, r in enumerate(self.route_ids) if self.route_names.get(r) == short_name}

    def earliest_arrival(self, sources: dict[int, int], depart: int, horizon: int = 5400,
                         without: set[int] = frozenset()) -> list[int]:
        """Earliest arrival (seconds after midnight) at every stop, starting
        from `sources` (stop index -> time ready to leave), scanning
        connections that leave between `depart` and `depart + horizon`, with
        the routes in `without` removed."""
        best = [INF] * len(self.stop_ids)
        # Arrivals that may start a walk (the start, or off a bus): a walk
        # never starts from a walk, so a bus later than a walk can still lead
        # on to a stop the walk alone can't.
        rode = [INF] * len(self.stop_ids)
        for s, t in sources.items():
            best[s] = min(best[s], t)
            rode[s] = min(rode[s], t)
            for j, w in self.walks[s]:
                best[j] = min(best[j], t + w)
        boarded = bytearray(len(self.trip_route))
        dep, arr, frm, to, trip, route = self.dep, self.arr, self.frm, self.to, self.trip, self.trip_route
        board, alight = self.board, self.alight
        end = depart + horizon
        i = bisect_left(dep, depart)
        n = len(dep)
        while i < n:
            d = dep[i]
            if d > end:
                break
            # Every connection leaving at this second, scanned again while one
            # of them reaches a stop another leaves from in the same second.
            j = i
            while j < n and dep[j] == d:
                j += 1
            changed = True
            while changed:
                changed = False
                for k in range(i, j):
                    tr = trip[k]
                    if not boarded[tr]:
                        if not board[k] or best[frm[k]] > d or route[tr] in without:
                            continue
                        boarded[tr] = 1
                    if not alight[k]:
                        continue                       # riding through
                    a, t = arr[k], to[k]
                    if a < rode[t]:
                        rode[t] = a
                        if a < best[t]:
                            best[t] = a
                            changed = changed or a == d
                        for w_to, w in self.walks[t]:
                            if a + w < best[w_to]:
                                best[w_to] = a + w
                                changed = changed or a + w == d
            i = j
        return best
