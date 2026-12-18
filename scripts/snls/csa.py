"""A Connection Scan route-finder for Bus Service Watch (engine (b) in docs/snls/SPIKE.md).

Earliest arrival from a set of starting stops, over one service day's
connections (one bus going from one stop to the next), with short walks
between nearby stops. A scenario removes routes by id; nothing else changes.

Deliberately simple, so the engine trial can time it and check it against r5py:
- walking links are straight-line distance x 1.3 at 4.8 km/h, up to
  MAX_WALK_M, one hop (r5py walks the OpenStreetMap network instead);
- no minimum change time at a stop;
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
                    c.append((int(r["stop_sequence"]), secs(r["arrival_time"] or r["departure_time"]),
                              secs(r["departure_time"] or r["arrival_time"]), self.index[r["stop_id"]]))
        trip_names = list(trips)
        self.trip_route = array("i", (trips[t] for t in trip_names))
        conns = []
        for ti, t in enumerate(trip_names):
            seq = sorted(calls[t])
            for a, b in zip(seq, seq[1:]):
                conns.append((a[2], b[1], a[3], b[3], ti))
        conns.sort()
        self.dep = array("i", (c[0] for c in conns))
        self.arr = array("i", (c[1] for c in conns))
        self.frm = array("i", (c[2] for c in conns))
        self.to = array("i", (c[3] for c in conns))
        self.trip = array("i", (c[4] for c in conns))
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
        for s, t in sources.items():
            best[s] = min(best[s], t)
            for j, w in self.walks[s]:
                best[j] = min(best[j], t + w)
        boarded = bytearray(len(self.trip_route))
        dep, arr, frm, to, trip, route = self.dep, self.arr, self.frm, self.to, self.trip, self.trip_route
        end = depart + horizon
        for i in range(bisect_left(dep, depart), len(dep)):
            d = dep[i]
            if d > end:
                break
            tr = trip[i]
            if not boarded[tr]:
                if best[frm[i]] > d or route[tr] in without:
                    continue
                boarded[tr] = 1
            a = arr[i]
            t = to[i]
            if a < best[t]:
                best[t] = a
                for j, w in self.walks[t]:
                    if a + w < best[j]:
                        best[j] = a + w
        return best
