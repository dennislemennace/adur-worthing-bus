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
from typing import Optional

# How long after the slower bus a faster one is still worth waiting for.
WINDOW_SECS = 20 * 60
# Not worth saying for less.
MIN_GAIN_SECS = 2 * 60
# Walking speed for "up to 5 minutes' walk": 80 m a minute, a slow pace.
WALK_M_PER_MIN = 80
WALKS = {"0": 0, "200": 200, "5min": 5 * WALK_M_PER_MIN}


def _metres(a: dict, b: dict) -> float:
    dlat = math.radians(b["lat"] - a["lat"])
    dlon = math.radians(b["lon"] - a["lon"]) * math.cos(math.radians((a["lat"] + b["lat"]) / 2))
    return 6371000 * math.hypot(dlat, dlon)


def _nearby(tt, stop_id: str, walk_m: int) -> list:
    """[(atco, metres)] the reader would walk to, nearest first, this stop first."""
    here = tt.stops.get(stop_id) or {}
    out = [(stop_id, 0.0)]
    if walk_m <= 0 or here.get("lat") is None:
        return out
    for atco, s in tt.stops.items():
        if atco == stop_id or s.get("lat") is None:
            continue
        d = _metres(here, s)
        if d <= walk_m:
            out.append((atco, d))
    return sorted(out, key=lambda x: x[1])


def overtaken_by(tt, trip_id: str, stop_id: str, day, walk: str = "0") -> Optional[dict]:
    """The best later bus that beats `trip_id`, boarded at `stop_id`, to the
    furthest stop they share; None when none gains MIN_GAIN_SECS."""
    walk_m = WALKS.get(walk, 0)
    calls = [(s, a) for s, a in (tt.trip_stops_for(trip_id) or []) if s is not None]
    idx = next((i for i, (_s, a) in enumerate(calls) if a == stop_id), None)
    if idx is None or idx == len(calls) - 1:
        return None
    slow_dep = calls[idx][0]
    ahead = {a: s for s, a in calls[idx + 1:]}
    order = {a: i for i, (_s, a) in enumerate(calls)}
    trip = tt.trips.get(trip_id) or {}
    best = None
    for board, metres in _nearby(tt, stop_id, walk_m):
        walk_secs = metres / WALK_M_PER_MIN * 60
        for dep, other in tt.stop_times_for(board):
            if other == trip_id or dep <= slow_dep + walk_secs or dep > slow_dep + WINDOW_SECS:
                continue
            o = tt.trips.get(other) or {}
            if not tt.runs_on(o.get("service_id", ""), day):
                continue
            ocalls = [(s, a) for s, a in (tt.trip_stops_for(other) or []) if s is not None]
            j = next((k for k, (s, a) in enumerate(ocalls) if a == board and s == dep), None)
            if j is None:
                continue
            shared = [(s, a) for s, a in ocalls[j + 1:] if a in ahead]
            if not shared:
                continue
            # The furthest stop both reach, in the slower bus's order: where
            # the two part, or the end.
            at_s, at = max(shared, key=lambda x: order[x[1]])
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
