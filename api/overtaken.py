"""A later, faster bus: "This 6 will be overtaken by the 14:20 1X".

25 November 2026 feedback: an express is often quicker than the bus before
it, and a passenger at the stop cannot see that from a list of times. On a
weekday the 1X overtakes 22 of the 57 westbound 6s between Churchill Square
and Portslade station, and the 2 overtakes 15 of the 46 46s between the Old
Steine and the Holmbush Centre (docs/reliability/express-shortcuts-2026-11.md).

For one departure, this finds the bus leaving after it, from the same stop
or one within the walk the reader allows, that reaches the furthest stop the
two share sooner. It is the timetable's answer, said as such: it changes no
bus, so no second fare and no connection to miss, and a late express can
still lose the race.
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
# planning allowance, not a measured route. Codex's review of 28 November
# 2026: a straight 150 m can be far longer across a railway or a main road.
# The hint says "about", and the reader can always choose "at this stop".
WALK_DETOUR = 1.3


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


def service_day_for(tt, trip_id: str, stop_id: str, now: datetime,
                    aimed: Optional[datetime] = None) -> Optional[date]:
    """The service day of the journey a reader is looking at: the running day
    whose call at `stop_id` is at `aimed` (within two minutes), or without it
    the running day whose call is nearest `now`. A 24:10 at five past midnight
    is yesterday's, on yesterday's calendar (Codex review, 28 November 2026)."""
    secs = next((s for s, a in (tt.trip_stops_for(trip_id) or []) if a == stop_id and s is not None), None)
    if secs is None:
        return None
    service = (tt.trips.get(trip_id) or {}).get("service_id", "")
    target = (aimed or now).timestamp()
    best = None
    for k in (-1, 0, 1):
        day = now.date() + timedelta(days=k)
        if not tt.runs_on(service, day):
            continue
        gap = abs(_service_origin(day) + secs - target)
        if best is None or gap < best[0]:
            best = (gap, day)
    if best is None or (aimed is not None and best[0] > 120):
        return None
    return best[1]


def _reaches(tt, other: str, board: str, dep0: int, shift: int, ahead: dict, order: dict):
    """(when, where) the later bus reaches the furthest stop it shares with
    the slower one, on the slower one's clock: where the two part, or the end.
    None when they share no stop ahead."""
    ocalls = [(s, a) for s, a in (tt.trip_stops_for(other) or []) if s is not None]
    j = next((k for k, (s, a) in enumerate(ocalls) if a == board and s == dep0), None)
    if j is None:
        return None
    shared = [(s + shift, a) for s, a in ocalls[j + 1:] if a in ahead]
    if not shared:
        return None
    return max(shared, key=lambda x: order[x[1]])


def overtaken_by(tt, trip_id: str, stop_id: str, day, walk: str = "0") -> Optional[dict]:
    """The best later bus that beats `trip_id`, on service day `day`, boarded
    at `stop_id`, to the furthest stop they share; None when none gains
    MIN_GAIN_SECS.

    Every time is in seconds on `day`'s own GTFS clock. The next service
    day's 00:05 is 86,700 there, so it can overtake a 23:55, and each later bus
    runs on its own day's calendar."""
    walk_m = WALKS.get(walk, 0)
    calls = [(s, a) for s, a in (tt.trip_stops_for(trip_id) or []) if s is not None]
    idx = next((i for i, (_s, a) in enumerate(calls) if a == stop_id), None)
    if idx is None or idx == len(calls) - 1:
        return None
    slow_dep = calls[idx][0]
    ahead = {a: s for s, a in calls[idx + 1:]}
    order = {a: i for i, (_s, a) in enumerate(calls)}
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
                reached = _reaches(tt, other, board, dep0, shift, ahead, order)
                if reached is None:
                    continue
                at_s, at = reached
                gain = ahead[at] - at_s
                if gain < MIN_GAIN_SECS:
                    continue
                if best is None or gain > best["gain_secs"] or (gain == best["gain_secs"] and dep < best["_dep"]):
                    route = tt.routes.get(o.get("route_id", "")) or {}
                    best = {"_dep": dep, "trip_id": other, "service": route.get("short_name", ""),
                            "operator": tt.noc_for_route(o.get("route_id", "")) if hasattr(tt, "noc_for_route") else "",
                            "departs_secs": dep, "board_atco": board,
                            "board_name": (tt.stops.get(board) or {}).get("name", board),
                            "walk_metres": round(metres / 10) * 10,
                            "at_atco": at, "at_name": (tt.stops.get(at) or {}).get("name", at),
                            "slow_arrives_secs": ahead[at], "fast_arrives_secs": at_s, "gain_secs": int(gain)}
    if best is None:
        return None
    best.pop("_dep")
    slow_route = tt.routes.get(trip.get("route_id", "")) or {}
    best["slow_service"] = slow_route.get("short_name", "")
    best["slow_operator"] = tt.noc_for_route(trip.get("route_id", "")) if hasattr(tt, "noc_for_route") else ""
    best["same_operator"] = best["operator"] == best["slow_operator"]
    best["basis"] = "timetable"
    return best
