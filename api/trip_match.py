"""Deciding which scheduled journey a tracked bus is running.

The feed says where a bus is, which service it calls itself, and little else.
It does not say which departure it is: `DatedVehicleJourneyRef` carries the
operator's own journey number ("39"), which matches no GTFS trip id here — 0 of
256 in a live sample. So the journey has to be inferred from position and time,
and everything the site measures rests on that inference.

This module is the inference, shared by the two things that need it:

* `corridor_gaps.py`, live, for the next hour at three poles in each direction;
* the nightly processor, over a day of recorded snapshots, for punctuality.

They must agree. A live alert the published figures could not reproduce would be
the first thing an operator picks apart, so the matching lives in one place and
is tested once.

**How a bus is placed.** For each journey the bus could be running by service
number, find that journey's nearest scheduled stop to the bus. Reject it if the
bus is further than 400 m from every stop on it, or if the journey is due at
that stop more than 25 minutes ago or more than 5 minutes from now. The
asymmetry is deliberate: buses run late far more often than early, and a bus
placed on a departure that has not left yet invents a gap where none exists.
Where the feed sends a heading, a journey going the other way along the road is
rejected too — the two poles of a coast-road stop are metres apart.

Then each bus takes at most one journey and each journey at most one bus, best
fit first, so two buses reporting the same position cannot both claim it.
"""

import math
import re
import weakref
from datetime import datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

LONDON = ZoneInfo("Europe/London")

# Late by up to 25 minutes; early by no more than 5. See the note above.
MATCH_TOLERANCE_SECS = 25 * 60
EARLY_TOLERANCE_SECS = 5 * 60
# A bus further than this from every stop on a journey is not running it.
MAX_OFF_ROUTE_KM = 0.4

# Coaches and airport shuttles call at these poles but are not local buses:
# they need their own ticket and are not what anyone at a bus stop is waiting for.
COACH_NOCS = frozenset({"NATX", "FLIX", "OXBC", "GHOP", "BMCS", "UNTM"})

# The ways a live bus's journey is known from the operator rather than guessed
# by us. "feed": GTFS-RT named a trip id we hold. "feed_start": SIRI-VM named it
# by line, first stop and scheduled start, and exactly one journey fits (see
# `journey_by_start`). "feed_moved": the bus named a journey of its route it
# had long outlived, and the one of that route due where it is was claimed by
# no bus (main._move_outlived_declarations; live views only, so no recorded
# or scored minute ever carries it). Anything that trusts a bus's own
# lateness checks this.
DECLARED_SOURCES = frozenset({"feed", "feed_start", "feed_moved"})


# Operators whose buses the site has always named "OP-number". On 2 November
# 2026 Stagecoach's buses began arriving twice in BODS, a few seconds apart,
# once as "SCSO-10952" and once as "10952".
PREFIXED_REFS = frozenset({"SCSO", "SCSC"})


def merge_double_reports(vehicles: list) -> list:
    """One report per bus. Reports of one operator whose refs differ only by
    that operator's "OP-" prefix are one bus: the latest is kept, under the
    name the site has always used for it, so a bus keeps one identity on the
    map, in a followed link and in the night's figures whichever feed reported
    it. Order is kept; a report with no ref is left alone."""
    out, at = [], {}
    for v in vehicles:
        op = str(v.get("operator_ref") or "")
        ref = str(v.get("vehicle_ref") or "")
        if not ref:
            out.append(v)
            continue
        number = ref[len(op) + 1:] if op and ref.upper().startswith(op.upper() + "-") else ref
        v = {**v, "vehicle_ref": f"{op}-{number}" if op in PREFIXED_REFS else number}
        key = (op, number)
        if key not in at:
            at[key] = len(out)
            out.append(v)
        elif _reported(v) > _reported(out[at[key]]):
            out[at[key]] = v
    return out


def _reported(v) -> float:
    """When a report was made, as an epoch; the two feeds need not write the
    time alike ("Z" or "+00:00"), and a recorded GTFS-RT report carries only
    its epoch."""
    if v.get("recorded_epoch") is not None:
        return float(v["recorded_epoch"])
    try:
        return datetime.fromisoformat(str(v.get("recorded_at")).replace("Z", "+00:00")).timestamp()
    except (TypeError, ValueError):
        return float("-inf")


def clock(secs: int) -> str:
    secs = int(secs) % 86400
    return f"{secs // 3600:02d}:{secs % 3600 // 60:02d}"


def km(lat1, lon1, lat2, lon2) -> float:
    dlat = (lat2 - lat1) * 111.0
    dlon = (lon2 - lon1) * 111.0 * math.cos(math.radians((lat1 + lat2) / 2))
    return math.hypot(dlat, dlon)


def bearing(lat1, lon1, lat2, lon2) -> float:
    dlon = (lon2 - lon1) * math.cos(math.radians((lat1 + lat2) / 2))
    return math.degrees(math.atan2(dlon, lat2 - lat1)) % 360


def service_keys(name: str) -> set:
    """"025" and "25", "N700" and "700": the feed and the timetable disagree."""
    name = (name or "").strip().upper()
    if not name:
        return set()
    zero = name.lstrip("0") or name
    keys = {name, zero}
    for k in list(keys):
        if len(k) > 1 and k[0] == "N" and k[1:].isdigit():
            keys.add(k[1:])
    return keys


def service_days(today):
    """Today, and yesterday's service still running past midnight.

    GTFS writes half past midnight as 24:30 on the previous day's service, so a
    bus on the road at 00:30 belongs to yesterday. The shift converts such a
    time to seconds from today's midnight, where it can be compared with now.
    """
    return ((today, 0), (today - timedelta(days=1), 86400))


def build_instances(tt, today, atcos, window):
    """Every scheduled call at `atcos` inside `window`, and the journeys making them.

    Returns `(instances, scheduled)`. A journey instance is keyed by
    `(trip_id, service day)` because the same trip id can run on both days at
    once around midnight, and those are different buses.

    `window` is `(lo, hi)` in seconds from today's midnight; `atcos` the stops
    worth looking at. Coaches are left out entirely.
    """
    lo, hi = window
    days = service_days(today)
    runs: dict = {}

    def running(service_id, day):
        key = (service_id, day)
        if key not in runs:
            runs[key] = tt.runs_on(service_id, day)
        return runs[key]

    instances: dict = {}
    scheduled: dict = {atco: [] for atco in atcos}
    for atco in atcos:
        for secs, trip_id in tt.stop_times_for(atco):
            if secs is None:
                continue
            trip = tt.trips.get(trip_id) or {}
            if tt.noc_for_route(trip.get("route_id", "")) in COACH_NOCS:
                continue
            for day, shift in days:
                t = secs - shift
                if not (lo <= t <= hi):
                    continue
                if not running(trip.get("service_id", ""), day):
                    continue
                key = (trip_id, day)
                scheduled[atco].append((t, key))
                instances.setdefault(key, {"shift": shift, "trip": trip})
    for atco in scheduled:
        scheduled[atco].sort()

    for key, inst in instances.items():
        calls = tt.trip_stops_for(key[0])
        inst["calls"] = [(secs - inst["shift"], atco) for secs, atco in calls
                         if secs is not None]
        route = tt.routes.get(inst["trip"].get("route_id", "")) or {}
        inst["service"] = route.get("short_name", "")
        inst["keys"] = service_keys(inst["service"])
        inst["first"] = inst["calls"][0][0] if inst["calls"] else None
    return instances, scheduled


def _service_origin(day) -> int:
    """GTFS's origin for a service day, noon less twelve hours, as a UTC epoch.

    The same origin as `scripts/observation_contract.service_origin`, which the
    live API cannot import.
    """
    return int(datetime.combine(day, time(12), LONDON).timestamp()) - 43_200


def declared_start(start_date, start_time, service_day, first_secs):
    """How a declared start names one journey: "local", "utc", or None.

    GTFS-RT writes `start_date` and `start_time` in the timetable's own terms:
    the service day, and local seconds that run past 24:00 after midnight. The
    Stagecoach, Metrobus and Compass journeys in the BODS feed write the
    departure as a UTC date and time instead — an hour early all summer, and
    dated the next day once it is past midnight in UTC. Read only as local
    time, every such declaration contradicted its own journey and the bus was
    discarded.

    Both readings are exact, against the journey's scheduled first departure.
    A start that matches neither names some other run of the trip, and
    returns None. So does a start that cannot be checked at all.
    """
    valid = re.fullmatch(r"(\d+):([0-5]\d):([0-5]\d)", start_time) if start_time else None
    if (start_time and not valid) or first_secs is None:
        return None
    start_secs = int(valid[1]) * 3600 + int(valid[2]) * 60 + int(valid[3]) if valid else None
    ymd = start_date.replace("-", "")
    if ((not ymd or ymd == service_day.strftime("%Y%m%d"))
            and (start_secs is None or start_secs == first_secs)):
        return "local"
    if start_secs is None:
        return None
    departs = _service_origin(service_day) + first_secs
    if ymd:
        try:
            utc_day = datetime.strptime(ymd, "%Y%m%d").replace(tzinfo=timezone.utc)
        except ValueError:
            return None
        return "utc" if int(utc_day.timestamp()) + start_secs == departs else None
    return "utc" if start_secs % 86_400 == departs % 86_400 else None


def place_declared(tt, vehicles, instances, now):
    """Place the buses that say which journey they are running.

    GTFS-RT carries a `trip_id`. Measured over our box, 256 of 259 vehicles
    carry one and 184 name a journey we hold — against 0 of 256 for SIRI-VM's
    own journey reference, which is why everything else here infers.

    A declared journey needs no tolerance window, so nothing it produces is
    censored: a bus 40 minutes late is 40 minutes late, not a bus running early
    on the next departure. Returns `(placed, claimed vehicle indices)`.

    The same trip id can exist on two service days at once around midnight, so
    the day whose scheduled span sits nearest `now` wins. A declared start date
    or time narrows that first, read as local or UTC (see `declared_start`),
    and each vehicle is marked with the reading that placed it.
    """
    by_trip = {}
    for key in instances:
        by_trip.setdefault(key[0], []).append(key)

    placed, claimed = {}, set()
    for vi, v in enumerate(vehicles):
        trip = (v.get("trip_id") or "").strip()
        candidates = by_trip.get(trip) if trip else None
        if trip and v.get("schedule_relationship", 0) not in (None, 0):
            claimed.add(vi)  # new/cancelled instance has no usable static schedule
            continue
        if not candidates:
            # No id we hold. SIRI-VM may still name the journey by its line,
            # first stop and start; if not, the bus is still usable for
            # exploratory inference, never certified as declared.
            key = _start_key(tt, v, instances)
            if key is None:
                if trip:
                    v.setdefault("identity_flags", []).append("unresolved_declared_trip")
                continue
            v["declared_by"] = "start"
        else:
            start_date, start_time = v.get("start_date") or "", v.get("start_time") or ""
            readings = {}
            if start_date or start_time:
                calls = tt.trip_stops_for(trip)
                first = calls[0][0] if calls else None
                readings = {k: declared_start(start_date, start_time, k[1], first)
                            for k in candidates}
                candidates = [k for k in candidates if readings[k]]
                if not candidates:
                    # A start this journey does not have names another instance —
                    # a frequency or replacement run, or another day. Do not
                    # silently infer one.
                    v["declared_start"] = "contradicts"
                    claimed.add(vi)
                    continue
            report_now = v.get("recorded_secs")
            report_now = now if report_now is None else report_now
            key = min(candidates, key=lambda k: _span_distance(instances[k], report_now))
            if readings:
                v["declared_start"] = readings[key]
        if key in placed:
            claimed.add(vi)
            other = vehicles[placed[key][0]]
            if v.get("vehicle_ref") != other.get("vehicle_ref"):
                v.setdefault("identity_flags", []).append("conflicting_declared_vehicles")
                other.setdefault("identity_flags", []).append("conflicting_declared_vehicles")
            continue                      # two buses claiming one journey
        idx = nearest_call(tt, instances[key], v.get("latitude"), v.get("longitude"))
        if idx is None:
            continue
        placed[key] = (vi, idx)
        claimed.add(vi)
    return placed, claimed


def _start_key(tt, v, instances):
    """The journey instance SIRI-VM names this bus by, if exactly one and held."""
    start = _instant(v.get("origin_aimed_departure"))
    if start is None:
        return None
    key = instance_by_start(tt, v.get("operator_ref"), v.get("service_ref"),
                            v.get("origin_ref"), start)
    return key if key in instances else None


def journey_by_start(tt, operator, service, origin, start):
    """The one journey a bus names by its line, first stop and start, or None.

    SIRI-VM gives each bus's `LineRef`, `OriginRef` and
    `OriginAimedDepartureTime`: the operator's own statement of the journey,
    without an id. GTFS-RT's id is normally better, but it depends on BODS
    publishing the timetable the id comes from. Stagecoach re-published every
    timetable on 6 October 2026; BODS left Stagecoach South out of its GTFS,
    gave their buses ids found nowhere, and by 9 October no id at all. All 46
    of their buses between Worthing and Brighton still named exactly one
    journey in our timetable this way.

    Believed only when exactly one journey of this operator and service leaves
    `origin` at that second on a day it runs. Two journeys, or none, and the
    bus is left to inference. A start after midnight is tried on the evening
    before's service as well, where GTFS writes it as 24:xx. "700" also finds
    "N700": Stagecoach drop the N, our timetable keeps it.
    """
    found = instance_by_start(tt, operator, service, origin, start)
    return found[0] if found else None


def instance_by_start(tt, operator, service, origin, start):
    """`(trip id, service day)` for `journey_by_start`, or None.

    The nightly processor keys journeys by service day, since one trip id can
    be on the road twice around midnight; the live map needs only the id.
    """
    if not (operator and service and origin and start):
        return None
    local = start.astimezone(LONDON)
    secs = local.hour * 3600 + local.minute * 60 + local.second
    names = {service} | service_keys(service)
    names |= {"N" + name for name in names if name.isdigit()}
    found = set()
    for day, shift in service_days(local.date()):
        for name in names:
            for trip_id in _starts(tt, name).get((origin, secs + shift), ()):
                trip = tt.trips.get(trip_id) or {}
                if (tt.noc_for_route(trip.get("route_id", "")) == operator
                        and tt.runs_on(trip.get("service_id", ""), day)):
                    found.add((trip_id, day))
    return next(iter(found)) if len(found) == 1 else None


# `{timetable: (its trips, {service: {(first stop, first secs): [trip ids]}})}`.
# A day of recorded snapshots asks this about 80,000 times, mostly the same
# journeys minute after minute, and the 700 alone has 3,279 trips to walk. The
# trips dict is kept beside each index so a timetable reloaded in place, as the
# live API's is each week, is indexed afresh rather than answered from the old.
_START_INDEX = weakref.WeakKeyDictionary()


def _starts(tt, service):
    try:
        trips, by_service = _START_INDEX.get(tt, (None, None))
    except TypeError:                   # not weak-referenceable: no cache
        trips, by_service = None, None
    if trips is not tt.trips:
        trips, by_service = tt.trips, {}
        try:
            _START_INDEX[tt] = (trips, by_service)
        except TypeError:
            pass
    if service not in by_service:
        index = {}
        for trip_id, first_stop, _last, first_secs in tt.service_endpoints(service):
            index.setdefault((first_stop, first_secs), []).append(trip_id)
        by_service[service] = index
    return by_service[service]


def _instant(text):
    """An ISO 8601 instant from SIRI-VM as an aware datetime, or None."""
    if not text:
        return None
    try:
        when = datetime.fromisoformat(text.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return when if when.tzinfo else None


def _span_distance(inst, now):
    """How far `now` sits outside a journey's scheduled span. Zero if inside."""
    calls = inst.get("calls") or []
    if not calls:
        return 86_400
    first, last = calls[0][0], calls[-1][0]
    if now < first:
        return first - now
    if now > last:
        return now - last
    return 0


def nearest_call(tt, inst, lat, lon):
    """Which of a journey's calls the bus is closest to, or None."""
    if lat is None or lon is None:
        return None
    best_i, best_d = None, None
    for i, (_secs, atco) in enumerate(inst.get("calls") or []):
        stop = tt.stops.get(atco) or {}
        if stop.get("lat") is None:
            continue
        d = km(lat, lon, stop["lat"], stop["lon"])
        if best_d is None or d < best_d:
            best_i, best_d = i, d
    return best_i


def place_vehicles(tt, vehicles, instances, now, times=None,
                   skip_vehicles=(), skip_journeys=()) -> dict:
    """Which journey each tracked bus is running, at the moment `now`.

    Returns `{(trip_id, day): (vehicle index, index of its nearest call)}`. Both
    sides are exclusive: one bus, one journey.

    `times` optionally gives a per-vehicle moment — the time each position was
    *recorded*, rather than when it was read. The live monitor has no use for
    it: it acts on the newest positions it has, and treating a stale one as
    current is the conservative error there. The nightly processor must pass it.
    The feed runs a median 186 seconds behind, measured, and judging a
    three-minute-old position against the current clock does not merely blur
    the match — it moves the bus a consistent three minutes down the timetable,
    onto the following journey. That misattribution makes late buses look early.
    """
    options = []
    for vi, v in enumerate(vehicles):
        # Buses that already declared their journey, and the journeys they
        # took, are out of the running: inference exists to fill the gaps the
        # feed leaves, not to argue with what it states.
        if vi in skip_vehicles:
            continue
        if (v.get("operator_ref") or "").upper() in COACH_NOCS:
            continue
        vkeys = service_keys(v.get("service_ref"))
        vlat, vlon = v.get("latitude"), v.get("longitude")
        if not vkeys or vlat is None or vlon is None:
            continue
        dest = (v.get("destination") or "").replace("_", " ").strip().lower()
        heading = v.get("bearing")
        # Feeds send 0 for "no heading". Trusting it would rule out every
        # bus on an east-west road and invent the gap this reports.
        if not heading:
            heading = None
        per_vehicle = []
        for key, inst in instances.items():
            if key in skip_journeys:
                continue
            if not (vkeys & inst["keys"]) or not inst["calls"]:
                continue
            best_i, best_d = None, None
            for i, (_secs, atco) in enumerate(inst["calls"]):
                s = tt.stops.get(atco) or {}
                if s.get("lat") is None:
                    continue
                d = km(vlat, vlon, s["lat"], s["lon"])
                if best_d is None or d < best_d:
                    best_i, best_d = i, d
            if best_i is None or best_d > MAX_OFF_ROUTE_KM:
                continue
            lateness = (times[vi] if times else now) - inst["calls"][best_i][0]
            if not (-EARLY_TOLERANCE_SECS <= lateness <= MATCH_TOLERANCE_SECS):
                continue
            # A bus on the other side of the road sits within metres of this
            # trip's poles. Its heading, when the feed sends one, rules it out.
            if heading is not None and not heading_agrees(tt, inst["calls"], best_i, heading):
                continue
            headsign = (inst["trip"].get("headsign") or "").lower()
            last = (tt.stops.get(inst["calls"][-1][1]) or {}).get("name", "").lower()
            dir_match = bool(dest) and (dest in headsign or dest in last
                                        or (headsign and headsign in dest)
                                        or (last and last in dest))
            per_vehicle.append((abs(lateness), key, best_i, dir_match))
        # Where the destination names a trip, only trips it names are in the
        # running; otherwise a fresher trip the other way could win on time.
        if any(m for *_, m in per_vehicle):
            per_vehicle = [p for p in per_vehicle if p[3]]
        for score, key, idx, _m in per_vehicle:
            options.append((score, vi, key, idx))

    placed: dict = {}
    used = set()
    for score, vi, key, idx in sorted(options, key=lambda o: o[0]):
        if vi in used or key in placed:
            continue
        placed[key] = (vi, idx)
        used.add(vi)
    return placed


def heading_agrees(tt, calls, i, heading) -> bool:
    j, k = (i, i + 1) if i + 1 < len(calls) else (i - 1, i)
    if j < 0:
        return True
    a = tt.stops.get(calls[j][1]) or {}
    b = tt.stops.get(calls[k][1]) or {}
    if a.get("lat") is None or b.get("lat") is None:
        return True
    if km(a["lat"], a["lon"], b["lat"], b["lon"]) < 0.02:
        return True
    diff = abs((bearing(a["lat"], a["lon"], b["lat"], b["lon"]) - float(heading) + 180) % 360 - 180)
    return diff <= 90


def past_pole(tt, vehicle, calls, p) -> bool:
    """Nearest stop is the pole itself: has the bus gone by it yet?"""
    if p + 1 >= len(calls):
        return False
    pole = tt.stops.get(calls[p][1]) or {}
    nxt = tt.stops.get(calls[p + 1][1]) or {}
    if pole.get("lat") is None or nxt.get("lat") is None:
        return False
    return (km(vehicle["latitude"], vehicle["longitude"], nxt["lat"], nxt["lon"])
            < km(pole["lat"], pole["lon"], nxt["lat"], nxt["lon"]))


# A bus this close to a stop is at it: stood at the pole, not approaching.
AT_STOP_KM = 0.03


def scheduled_at_position(tt, calls, i, vehicle) -> float:
    """When the timetable has a bus where this one is, in GTFS seconds.

    Between the stop it last passed and the one it is making for, in
    proportion to how far along that stretch it is, as bustimes.org measures
    it. Judged at the nearest stop instead, a bus just short of a stop always
    read early and one just past it late, by up to half the time between them.

    `i` is the journey's call nearest the bus. The stretch is measured as the
    crow flies, which is fair where stops are close together, as they are here.
    """
    if past_pole(tt, vehicle, calls, i):
        a, b = i, i + 1
    elif i > 0:
        a, b = i - 1, i
    else:
        return calls[0][0]
    sa = tt.stops.get(calls[a][1]) or {}
    sb = tt.stops.get(calls[b][1]) or {}
    lat, lon = vehicle.get("latitude"), vehicle.get("longitude")
    if None in (sa.get("lat"), sb.get("lat"), lat, lon):
        return calls[i][0]
    cos = math.cos(math.radians(sa["lat"]))
    bx, by = (sb["lon"] - sa["lon"]) * cos, sb["lat"] - sa["lat"]
    px, py = (lon - sa["lon"]) * cos, lat - sa["lat"]
    length2 = bx * bx + by * by
    if length2 * 111.0 ** 2 < 0.02 ** 2:
        return calls[b][0]
    t = min(1.0, max(0.0, (px * bx + py * by) / length2))
    return calls[a][0] + t * (calls[b][0] - calls[a][0])


def waiting_at_timing_point(tt, calls, i, vehicle, timing_points) -> bool:
    """Stood at a timing point: a bus there early waits for its time."""
    if not timing_points or i >= len(timing_points) or timing_points[i] != 1:
        return False
    stop = tt.stops.get(calls[i][1]) or {}
    if stop.get("lat") is None or vehicle.get("latitude") is None:
        return False
    return km(vehicle["latitude"], vehicle["longitude"], stop["lat"], stop["lon"]) <= AT_STOP_KM
