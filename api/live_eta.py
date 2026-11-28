"""When a tracked bus is likely to reach each stop still ahead of it.

One method, shared by the Bus tab's list of upcoming stops and the stop board's
estimates, so the two can never tell a passenger different things about the
same bus.

**The method.** A bus whose feed names the journey it is running carries its
lateness, measured where it last reported against that journey's timetable, on
the bus's own clock (`main._attach_declared_journeys`). Where it is between two
stops, the timetable's time for that point is taken in proportion along the
stretch between them (`trip_match.scheduled_at_position`); a bus stood at a
timing point before its time counts as on time, because it will wait there. Every stop still ahead
is estimated at its timetabled time plus a share of that lateness:

* a late bus passes on four fifths of its lateness (`ROAD_LATE_SHARE`), after
  any change in lateness measured on other days beyond its last timing point
  (api/recovery.py);
* an early bus is assumed to stay early only until its next timing point, and
  on time from there on, because UK buses must not leave a timing point early
  and drivers wait at them. Early is never scaled.

**Which way it is wrong.** Early, by design: the estimate more often says the
bus comes sooner than it does than later. Timetables carry slack and late buses
make some of it up, so passing on all of a bus's lateness, as this did until
3 November 2026, showed it later than it came, and a bus shown later than it
comes is a bus missed; one shown sooner is a short wait. On the replayed days
four fifths cut "came before the time shown" from 5.4% to 3.4% of estimates and
took those within RTIG's window from 77.3% to 72.0%
(docs/reliability/next-journey-2026-11-03.md): accuracy given up for fewer
missed buses. About one estimate in thirty is still wrong the costly way.

**Stale reports.** The feed runs a median three minutes behind. A stop whose
estimate is already more than a minute gone is marked `passed`: the bus has
probably been by, even though its last report put it short of the stop.

A bus whose journey is only inferred gets no estimate at all. Inference picks
the right departure about four times in five, which is good enough to show the
stops ahead but not to say how late the bus is running.

**Diversions.** Where a recorded diversion is in force (api/diversions.py), a
bus that has not yet reached it gets an allowance at the stops beyond: a low
figure measured from the buses that went round it, so the estimate stays on
the later side of the bus. A bus already on it counts for its own lateness or
the allowance, whichever is more. Stops it does not call at get no estimate.
"""

from datetime import datetime, timedelta
from typing import Optional

from api import diversions, recovery, trip_match
from api.trip_match import LONDON

# How long after an estimated time a stop is treated as already passed.
PASSED_GRACE_SECS = 60


def place_on_day(secs: int, now: datetime) -> datetime:
    """A GTFS time (which may run past 24:00) as the London instant nearest now.

    Tried against yesterday's, today's and tomorrow's service days, because at
    00:10 a 24:05 belongs to yesterday and at 23:50 a 00:05 to tomorrow.
    """
    now_local = now.astimezone(LONDON)
    best = None
    for offset in (-1, 0, 1):
        day = now_local.date() + timedelta(days=offset)
        when = datetime.fromtimestamp(trip_match._service_origin(day) + secs, LONDON)
        if best is None or abs(when.timestamp() - now_local.timestamp()) < abs(best.timestamp() - now_local.timestamp()):
            best = when
    return best


def next_call(tt, calls: list, vehicle: dict) -> Optional[int]:
    """Index of the first call the bus has not yet reached, by position.

    The nearest stop, moved on by one if the bus is already beyond it towards
    the next. None when the bus has no position or no stop on the journey has
    one.
    """
    lat, lon = vehicle.get("latitude"), vehicle.get("longitude")
    near = trip_match.nearest_call(tt, {"calls": calls}, lat, lon)
    if near is None:
        return None
    if trip_match.past_pole(tt, vehicle, calls, near):
        return near + 1
    return near


# How much of a late bus's lateness an estimate passes on. A bus shown later
# than it comes is a bus missed; one shown sooner is a short wait. Four fifths,
# chosen by the maintainer on 3 November 2026: on the replayed days 80% cut
# "came before the time shown" from 5.4% to 3.4% of estimates, and took those
# within RTIG's window from 77.3% to 72.0%
# (docs/reliability/next-journey-2026-11-03.md). Early is never scaled.
ROAD_LATE_SHARE = 0.8
ROAD_CAUTION_SECS = 0


def projected_lateness(lateness: int, timing_points: list, start: int, count: int) -> list:
    """Lateness expected at each call from `start` to the end of the journey.

    Late carries forward unchanged here; `project_trip` then passes on only
    `ROAD_LATE_SHARE` of it. Early carries forward only until the first
    timing point at or after `start`, and is zero from there on. Where the
    timetable does not say which stops are timing points, early carries all the
    way, which errs towards telling people to be there sooner.
    """
    out = []
    held = False
    for j in range(start, count):
        if lateness < 0 and not held and j < len(timing_points) and timing_points[j] == 1:
            held = True
        out.append(0 if (lateness < 0 and held) else lateness)
    return out


def project_trip(tt, trip_id: str, vehicle: dict, now: datetime,
                 diversions_doc: Optional[dict] = None,
                 recovery_doc: Optional[dict] = None,
                 share: float = ROAD_LATE_SHARE) -> list:
    """The stops still ahead of `vehicle` on `trip_id`, with estimates where honest.

    Each row: `stop_id, stop_name, seq, scheduled, expected, lateness_secs,
    timing_point, passed, is_next, is_terminus`, plus `allowance_secs` and
    `allowance_reason` where a diversion allowance is included, and
    `not_served` for a stop the diversion skips. The first row is the last stop
    the bus has passed, when there is one, so a reader can see where it is.
    A passed row carries `departed`, when the bus left it by its own lateness
    (unscaled: it is already past), where the feed gives one.
    `expected` and `lateness_secs` are None unless the feed named the journey
    and it carries a lateness. `share` of any lateness is passed on
    (ROAD_LATE_SHARE); 1.0 gives the bus's own arrival, unscaled.
    """
    calls = [(secs, atco) for secs, atco in (tt.trip_stops_for(trip_id) or [])
             if secs is not None]
    if not calls:
        return []
    start = next_call(tt, calls, vehicle)
    if start is None:
        return []
    start = min(start, len(calls) - 1)

    declared = (vehicle.get("trip_source") in trip_match.DECLARED_SOURCES
                and vehicle.get("trip_id") == trip_id)
    lateness = vehicle.get("lateness_secs") if declared else None
    tps = list(tt.timepoints_by_call(trip_id) or []) if hasattr(tt, "timepoints_by_call") else []
    if len(tps) != len(calls):
        tps = []
    projected = (projected_lateness(int(lateness), tps, start, len(calls))
                 if lateness is not None else [None] * (len(calls) - start))
    # Anchor the whole journey once; individual calls must never change day.
    origin = vehicle.get('service_origin_epoch')
    if origin is None:
        origin = place_on_day(calls[start][0], now).timestamp() - calls[start][0]
    # How lateness has changed beyond the last timing point the bus passed,
    # on other days (api/recovery.py): late buses make up time, some lose it.
    if recovery_doc and lateness is not None and tps:
        anchor = max((i for i in range(start) if tps[i] == 1), default=None)
        route_id = (tt.trips.get(trip_id) or {}).get("route_id", "")
        projected = recovery.apply(projected, recovery.adjustments(
            recovery_doc, tt.noc_for_route(route_id) if hasattr(tt, "noc_for_route") else "",
            (tt.routes.get(route_id) or {}).get("short_name", ""), calls, tps, anchor, start,
            int(lateness), recovery.service_day(origin)))

    # The bus's own lateness, before the caution below: what a passed stop's
    # time is worked out from, since that one has already happened.
    own = list(projected)
    # Scaled once, here, so a diversion allowance is weighed against what the
    # board will show rather than the lateness it was scaled from.
    projected = [max(0, round(p * share) - ROAD_CAUTION_SECS) if p is not None and p > 0 else p
                 for p in projected]
    allowance = _allowances(tt, trip_id, calls, start, origin, lateness, projected,
                            diversions_doc, now)
    closed = allowance.pop("not_served", set())
    reason = allowance.pop("reason", "")

    def row(j, late, passed):
        secs, atco = calls[j]
        if j in closed:
            late = None
        extra = allowance.get(j, 0) if late is not None else 0
        late = late + extra if late is not None else None
        scheduled = datetime.fromtimestamp(origin + secs, LONDON)
        expected = datetime.fromtimestamp(origin + secs + late, LONDON) if late is not None else None
        return {**({"allowance_secs": extra, "allowance_reason": reason} if extra else {}),
                **({"not_served": True} if j in closed else {}),
            "stop_id": atco,
            "stop_name": (tt.stops.get(atco) or {}).get("name", atco),
            "seq": j,
            "scheduled": scheduled.isoformat(),
            "expected": expected.isoformat() if expected else None,
            "lateness_secs": late,
            "timing_point": (tps[j] == 1) if tps and tps[j] is not None else None,
            "passed": passed,
            "is_next": False,
            "is_terminus": j == len(calls) - 1,
        }

    def departed(j, late, by):
        # Never later than when the bus was known to be past it.
        if late is None or j in closed:
            return None
        return datetime.fromtimestamp(min(origin + calls[j][0] + late, by), LONDON).isoformat()

    rows = []
    reported = _report_time(vehicle) or now
    if start > 0:
        r = row(start - 1, None, True)
        left = departed(start - 1, lateness, min(reported.timestamp(), now.timestamp()))
        if left:
            r["departed"] = left
        rows.append(r)
    cutoff = now.timestamp() - PASSED_GRACE_SECS
    for k, j in enumerate(range(start, len(calls))):
        r = row(j, projected[k], False)
        if r["expected"] and datetime.fromisoformat(r["expected"]).timestamp() < cutoff:
            r["passed"] = True
            left = departed(j, own[k], now.timestamp())
            if left:
                r["departed"] = left
        rows.append(r)
    # Only the most recent passed stop is worth showing: it says where the bus is.
    last_passed = max((i for i, r in enumerate(rows) if r["passed"]), default=None)
    if last_passed is not None:
        rows = rows[last_passed:]
    for r in rows:
        if not r["passed"] and not r.get("not_served"):
            r["is_next"] = True
            break
    return rows


def _report_time(vehicle: dict) -> Optional[datetime]:
    try:
        return datetime.fromisoformat(str(vehicle.get("recorded_at")).replace("Z", "+00:00"))
    except ValueError:
        return None


def _allowances(tt, trip_id, calls, start, origin, lateness, projected, doc, now) -> dict:
    """`{call index: seconds}` to add for a diversion in force, plus
    `not_served` (call indexes) and `reason`. Empty when none applies."""
    if not doc:
        return {}
    trip = tt.trips.get(trip_id) or {}
    route_id = trip.get("route_id", "")
    service = (tt.routes.get(route_id) or {}).get("short_name", "")
    operator = tt.noc_for_route(route_id) if hasattr(tt, "noc_for_route") else ""
    plan = diversions.plan_for_trip(doc, operator, service,
                                    [atco for _secs, atco in calls], now)
    if not plan:
        return {}
    out = {"not_served": plan["not_served"], "reason": plan["reason"]}
    if lateness is None or start > plan["points"][0][0]:
        # No lateness to add to, or the bus is past the diversion and its own
        # lateness already carries what it lost there.
        return out
    secs = [s for s, _atco in calls]
    entry_at = origin + secs[plan["entry"]] + max(int(lateness), 0)
    day = datetime.fromtimestamp(origin + 12 * 3600, LONDON).date()
    day_type = "weekday" if day.weekday() < 5 else "weekend"
    period = diversions.period_for(entry_at)
    on_it = start > plan["entry"]
    for k, j in enumerate(range(start, len(calls))):
        extra = diversions.extra_at(plan, j, day_type, period, secs)
        if extra <= 0:
            continue
        if on_it:
            # Already going round: what it has lost so far is in its lateness,
            # so it counts for that or the allowance, whichever is more.
            extra = max(0, extra - max(projected[k] or 0, 0))
        if extra:
            out[j] = extra
    return out


# How much of the late start a bus's previous journey implies is passed on.
# Being wrong about the bus (a swap, a driver change, a journey it never ran)
# shows a late time for a bus that comes on time, and the reader misses it:
# the costly way to be wrong. Replayed on 29 October to 1 November 2026
# (docs/reliability/next-journey-2026-11-03.md), passing on all of it left 3.5%
# of these estimates later than the bus came; half left 1.5%, still more often
# within RTIG's window than the timetable for every operator (69.9% against 66.0%).
PREVIOUS_JOURNEY_SHARE = 0.5
PREVIOUS_JOURNEY_SLACK_SECS = 0


def from_previous_journey(tt, vehicle: dict, now: datetime, day,
                          diversions_doc: Optional[dict] = None,
                          recovery_doc: Optional[dict] = None,
                          turnarounds_doc: Optional[dict] = None) -> Optional[dict]:
    """The journey this bus works next, and how late it will start it.

    Which journey: what buses ending here have gone on to
    (`Timetable.next_by_turnaround`, api/turnarounds.py), for every operator,
    else the operator's block (`Timetable.next_in_block`, Stagecoach and
    Compass), which named the right journey less often (86% against 97% for
    Stagecoach, 22 October to 1 November 2026). The next journey leaves its
    first stop at its timetabled time, or when this bus gets there from the end
    of the journey it is on now, whichever is later: no break allowed for at
    the stand, so if anything the board says the bus comes sooner than it does,
    which is the safe way to be wrong. RTIG's "cross journey prediction"
    (RTIGT041-1.0, 3.4): without it a bus station shows no live time until the
    bus has set off. It can be wrong in ways an estimate on the road cannot (a
    driver change, a swapped bus, a journey cut short: RTIGT041 3.6.6), so the
    board marks it.

    `{"trip_id", "lateness_secs"}`, or None when the bus names no journey,
    has no estimate for its last stop, or works nothing after it.
    """
    trip_id = vehicle.get("trip_id")
    if not trip_id or vehicle.get("trip_source") not in trip_match.DECLARED_SOURCES:
        return None
    nxt = None
    if turnarounds_doc and hasattr(tt, "next_by_turnaround"):
        nxt = tt.next_by_turnaround(trip_id, day, turnarounds_doc)
    if not nxt and hasattr(tt, "next_in_block"):
        nxt = tt.next_in_block(trip_id, day)
    if not nxt:
        return None
    # The bus's own arrival, unscaled: PREVIOUS_JOURNEY_SHARE was measured on it.
    rows = project_trip(tt, trip_id, vehicle, now, diversions_doc, recovery_doc, share=1.0)
    last = rows[-1] if rows else None
    if not last or not last["is_terminus"] or last["passed"] or not last["expected"]:
        return None
    arrives = datetime.fromisoformat(last["expected"])
    starts = place_on_day(nxt["depart_secs"], now)
    return {"trip_id": nxt["trip_id"],
            "lateness_secs": max(0, round((arrives - starts).total_seconds() * PREVIOUS_JOURNEY_SHARE
                                          - PREVIOUS_JOURNEY_SLACK_SECS))}


# How far from a stop a bus must be seen before the board says it has left:
# twice AT_STOP_KM ("stood at the pole"). A fix wanders 10 to 20 m, and a bus
# pulled up just beyond the flag is still boarding. Codex's review of 28
# November 2026 found a fix 1.1 m past the pole read as "Departed 14:03" for
# a bus due at 14:04 that had not moved.
DEPARTED_CLEAR_KM = 2 * trip_match.AT_STOP_KM


def departed_at(tt, trip_id: str, vehicle: dict, stop_id: str, aimed: datetime,
                now: datetime, beyond_next: bool = False) -> Optional[str]:
    """When the bus on `trip_id` left `stop_id`, the call timetabled at
    `aimed`, if that stop is behind it: by the bus's own lateness, never
    later than its last report. None when the feed did not name the journey
    or give a lateness, the stop is still ahead of the bus, or the bus is
    within DEPARTED_CLEAR_KM of it.

    `beyond_next` asks for more: the bus past the following stop as well. The
    board asks it when a live prediction still has the bus to come, so that
    one position does not overrule it.

    The board keeps a departed bus for two minutes as "Departed 14:33"
    (25 November 2026 feedback), and says that only where a tracked bus was
    seen past the stop.
    """
    if not (vehicle.get("trip_source") in trip_match.DECLARED_SOURCES
            and vehicle.get("trip_id") == trip_id):
        return None
    lateness = vehicle.get("lateness_secs")
    if lateness is None:
        return None
    pole = tt.stops.get(stop_id) or {}
    lat, lon = vehicle.get("latitude"), vehicle.get("longitude")
    if pole.get("lat") is None or lat is None or lon is None:
        return None
    if trip_match.km(lat, lon, pole["lat"], pole["lon"]) < DEPARTED_CLEAR_KM:
        return None
    calls = [(secs, atco) for secs, atco in (tt.trip_stops_for(trip_id) or []) if secs is not None]
    start = next_call(tt, calls, vehicle) if calls else None
    if start is None:
        return None
    anchor = calls[min(start, len(calls) - 1)][0]
    origin = vehicle.get("service_origin_epoch")
    if origin is None:
        origin = place_on_day(anchor, now).timestamp() - anchor
    by = min((_report_time(vehicle) or now).timestamp(), now.timestamp())
    for i, (secs, atco) in enumerate(calls[:start]):
        if atco == stop_id and abs(origin + secs - aimed.timestamp()) <= 60:
            if beyond_next and i + 1 >= start:
                return None
            return datetime.fromtimestamp(min(origin + secs + int(lateness), by), LONDON).isoformat()
    return None


def estimate_at(tt, trip_id: str, vehicle: dict, stop_id: str,
                aimed: datetime, now: datetime,
                diversions_doc: Optional[dict] = None,
                recovery_doc: Optional[dict] = None) -> Optional[dict]:
    """The estimate for one call of one journey, if it is still ahead of the bus.

    Matched on the stop and its timetabled time, because a looping journey can
    call at the same stop twice. None when there is no honest estimate: the
    journey is not declared, the bus has passed the stop, or it isn't on it.
    """
    for r in project_trip(tt, trip_id, vehicle, now, diversions_doc, recovery_doc):
        if r["stop_id"] != stop_id or r["passed"] or r["expected"] is None:
            continue
        if abs(datetime.fromisoformat(r["scheduled"]).timestamp() - aimed.timestamp()) <= 60:
            return r
    return None
