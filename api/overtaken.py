"""A later, faster bus: "This 6 will be overtaken by the 14:20 1X".

25 November 2026 feedback: an express is often quicker than the bus before
it, and a passenger at the stop cannot see that from a list of times. On a
weekday the 1X overtakes 22 of the 57 westbound 6s between Churchill Square
and Portslade station, and the 2 overtakes 15 of the 46 46s between the Old
Steine and the Holmbush Centre.

For one departure, this finds the bus leaving after it, from the same stop
or one within the walk the reader allows, that is still two minutes or more
ahead furthest along the way: the place named is the furthest it reaches
that much sooner. A place is a stop, or another pole of its name within
PLACE_M, because operators sharing a road often use different poles of one
stop (29 November 2026). It is the timetable's answer, said as such: it
changes no bus, so no second fare and no connection to miss, and a late
express can still lose the race.
"""

import math
from datetime import date, datetime, timedelta
from typing import Optional

from api.trip_match import _service_origin

# How long after the slower bus a faster one is still worth waiting for.
WINDOW_SECS = 20 * 60
# Not worth saying for less.
MIN_GAIN_SECS = 2 * 60
# Walking speed for "up to 5 minutes' walk": 80 m a minute, a slow pace.
WALK_M_PER_MIN = 80
# The limits are distances on foot.
WALKS = {"0": 0, "200": 200, "5min": 5 * WALK_M_PER_MIN}
# On foot against as the crow flies: streets add about a third. A common
# planning allowance, not a measured route. The review of 28 November
# 2026: a straight 150 m can be far longer across a railway or a main road.
# The hint says "about", and the reader can always choose "at this stop".
WALK_DETOUR = 1.3
# One place, several poles: stops of one name within this distance, such as
# Churchill Square's stands. 29 November 2026 feedback: the 700 and the 2
# stop at Churchill Square poles 150 m apart, so a 700 a few minutes ahead
# of the 2 was never compared there.
PLACE_M = 250


def _metres(a: dict, b: dict) -> float:
    dlat = math.radians(b["lat"] - a["lat"])
    dlon = math.radians(b["lon"] - a["lon"]) * math.cos(math.radians((a["lat"] + b["lat"]) / 2))
    return 6371000 * math.hypot(dlat, dlon)


def _nearby(tt, stop_id: str, walk_m: int) -> list:
    """[(atco, metres on foot)] the reader would walk to, nearest first, this
    stop first. On foot is the straight line times WALK_DETOUR."""
    here = tt.stops.get(stop_id) or {}
    out = [(stop_id, 0.0)]
    if walk_m <= 0 or here.get("lat") is None:
        return out
    for atco, s in tt.stops.items():
        if atco == stop_id or s.get("lat") is None:
            continue
        d = _metres(here, s) * WALK_DETOUR
        if d <= walk_m:
            out.append((atco, d))
    return sorted(out, key=lambda x: x[1])


def service_day_and_call(tt, trip_id: str, stop_id: str, now: datetime,
                         aimed: Optional[datetime] = None) -> tuple:
    """(service day, the call's seconds on that day's clock) of the journey a
    reader is looking at: the running day and call at `stop_id` that is at
    `aimed` (within two minutes), or without it the one nearest `now`. A 24:10
    at five past midnight is yesterday's, on yesterday's calendar (28 November
    2026). Every call at the stop is considered: a loop passes some stops
    twice, and the second call is a different departure. (None, None) when
    nothing fits."""
    calls = [s for s, a in (tt.trip_stops_for(trip_id) or []) if a == stop_id and s is not None]
    if not calls:
        return None, None
    service = (tt.trips.get(trip_id) or {}).get("service_id", "")
    target = (aimed or now).timestamp()
    best = None
    for k in (-1, 0, 1):
        day = now.date() + timedelta(days=k)
        if not tt.runs_on(service, day):
            continue
        for secs in calls:
            gap = abs(_service_origin(day) + secs - target)
            if best is None or gap < best[0]:
                best = (gap, day, secs)
    if best is None or (aimed is not None and best[0] > 120):
        return None, None
    return best[1], best[2]


def service_day_for(tt, trip_id: str, stop_id: str, now: datetime,
                    aimed: Optional[datetime] = None) -> Optional[date]:
    """The service day alone (service_day_and_call)."""
    return service_day_and_call(tt, trip_id, stop_id, now, aimed)[0]


def _place(tt, atco: str) -> frozenset:
    """The poles that are one place to a passenger: `atco` and every other of
    its name within PLACE_M. Cached on the timetable."""
    cache = getattr(tt, "_overtaken_places", None)
    if cache is None:
        by_name: dict = {}
        for a, s in tt.stops.items():
            by_name.setdefault(s.get("name") or "", []).append(a)
        cache = {"": by_name}
        try:
            tt._overtaken_places = cache
        except AttributeError:
            pass
    if atco not in cache:
        here = tt.stops.get(atco) or {}
        out = {atco}
        if here.get("lat") is not None and here.get("name"):
            for a in cache[""].get(here["name"], ()):
                s = tt.stops.get(a) or {}
                if a != atco and s.get("lat") is not None and _metres(here, s) <= PLACE_M:
                    out.add(a)
        cache[atco] = frozenset(out)
    return cache[atco]


def _furthest_lead(tt, other: str, board: str, dep0: int, shift: int, ahead: list):
    """(index, when, where, gain): the furthest place ahead of the slower bus
    that the later one reaches MIN_GAIN_SECS or more sooner, on the slower
    one's clock. `ahead` is the slower bus's [(when, atco, place)] after the
    boarding stop. None when it is never that far ahead.

    The furthest such place, not where the two part: on 29 November 2026 the
    2 reached Olive Road minutes before the 46 it followed out of Holmbush,
    and the 46 had caught up by the time the routes parted."""
    ocalls = [(s, a) for s, a in (tt.trip_stops_for(other) or []) if s is not None]
    j = next((k for k, (s, a) in enumerate(ocalls) if a == board and s == dep0), None)
    if j is None:
        return None
    first: dict = {}
    for s, a in ocalls[j + 1:]:
        first.setdefault(a, s + shift)
    found = None
    for i, (slow_s, at, place) in enumerate(ahead):
        times = [first[p] for p in place if p in first]
        if times and slow_s - min(times) >= MIN_GAIN_SECS:
            found = (i, min(times), at, slow_s - min(times))
    return found


def overtaken_by(tt, trip_id: str, stop_id: str, day, walk: str = "0",
                 at_secs: Optional[int] = None) -> Optional[dict]:
    """The best later bus that beats `trip_id`, on service day `day`, boarded
    at `stop_id`, to the furthest stop they share; None when none gains
    MIN_GAIN_SECS.

    Every time is in seconds on `day`'s own GTFS clock. The next service
    day's 00:05 is 86,700 there, so it can overtake a 23:55, and each later bus
    runs on its own day's calendar."""
    walk_m = WALKS.get(walk, 0)
    calls = [(s, a) for s, a in (tt.trip_stops_for(trip_id) or []) if s is not None]
    # The call asked about (`at_secs`), not the first: a loop calls twice.
    idx = next((i for i, (s_, a) in enumerate(calls) if a == stop_id and (at_secs is None or s_ == at_secs)), None)
    if idx is None or idx == len(calls) - 1:
        return None
    slow_dep = calls[idx][0]
    ahead = [(s, a, _place(tt, a)) for s, a in calls[idx + 1:]]
    trip = tt.trips.get(trip_id) or {}
    base = _service_origin(day)
    # Yesterday's, today's and tomorrow's service days on today's clock: not
    # always 86,400 apart, because the clocks change.
    days = [(day + timedelta(days=k), _service_origin(day + timedelta(days=k)) - base) for k in (-1, 0, 1)]
    runs: dict = {}
    best = None
    for board, metres in _nearby(tt, stop_id, walk_m):
        walk_secs = metres / WALK_M_PER_MIN * 60
        for dep0, other in tt.stop_times_for(board):
            o = tt.trips.get(other) or {}
            for on, shift in days:
                dep = dep0 + shift
                if (other == trip_id and shift == 0) or dep <= slow_dep + walk_secs or dep > slow_dep + WINDOW_SECS:
                    continue
                key = (o.get("service_id", ""), on)
                if key not in runs:
                    runs[key] = tt.runs_on(*key)
                if not runs[key]:
                    continue
                lead = _furthest_lead(tt, other, board, dep0, shift, ahead)
                if lead is None:
                    continue
                far, at_s, at, gain = lead
                # The bus that stays ahead furthest, then the biggest lead
                # there, then the sooner one to catch.
                rank = (far, gain, -dep)
                if best is None or rank > best["_rank"]:
                    route = tt.routes.get(o.get("route_id", "")) or {}
                    best = {"_rank": rank, "trip_id": other, "service": route.get("short_name", ""),
                            "operator": tt.noc_for_route(o.get("route_id", "")) if hasattr(tt, "noc_for_route") else "",
                            "departs_secs": dep, "board_atco": board,
                            "board_name": (tt.stops.get(board) or {}).get("name", board),
                            "walk_metres": round(metres / 10) * 10,
                            "at_atco": at, "at_name": (tt.stops.get(at) or {}).get("name", at),
                            "slow_arrives_secs": ahead[far][0], "fast_arrives_secs": at_s,
                            "gain_secs": int(gain)}
    if best is None:
        return None
    best.pop("_rank")
    slow_route = tt.routes.get(trip.get("route_id", "")) or {}
    best["slow_service"] = slow_route.get("short_name", "")
    best["slow_operator"] = tt.noc_for_route(trip.get("route_id", "")) if hasattr(tt, "noc_for_route") else ""
    best["same_operator"] = best["operator"] == best["slow_operator"]
    best["basis"] = "timetable"
    return best
