"""Correct BODS's GTFS calendars where its conversion is shown to be wrong.

The curated entries live in data/timetable_corrections.json, each with its
evidence, caveats, source and the feed version it was checked against. The
kinds, all from the 2026 holiday season (docs/reliability/
bods-2026-holiday-conversion.md):

``move_exception``
    BODS's feed put TransXChange's NewYearsEve on 1 December 2026, so calendars
    that skip New Year's Eve skipped 1 December instead, and services that run
    only on New Year's Eve ran on 1 December. Each calendar's 1 December
    exception moves to 31 December. Where the calendar ends before then, or
    already says the same about 31 December, the misplaced date is dropped. A
    1 December exception beside one of the same kind on 30 November or 2
    December is a run of dates, not New Year's Eve, and is left alone. With
    ``fill_date_lists``, a service dated day by day (school days) that runs on
    30 November, 2 December and 8 December but has nothing on 1 December gets
    1 December back: the same removal, made inside a list of dates.

    Applied only while the feed still shows the error: enough calendars that
    treat Christmas Eve and 1 December alike, against few that treat Christmas
    Eve and 31 December alike outside school-holiday runs. A corrected feed
    turns this off by itself.

``restore_only_day``
    A calendar of a fortnight or less with no running day left, whose removals
    include 25 December or 1 January on a day its pattern runs: the services
    that run only on Christmas Day or New Year's Day. Those days are put back.
    A calendar that also stops on an ordinary day (one not in ``holidays``) is
    a timetable that was replaced, not a holiday service, and is left alone.

``drop_overlap_duplicates``
    Two timetable periods of one operator that both claim the day one ends and
    the next begins (Brighton & Hove's Sundays to 20 December and from 20
    December 2026) list each journey twice that day. Within the entry's dates,
    where every journey the ending period runs that day has a twin in the
    operator's next period (same route, leaving the same first stop at the same
    time: the same bus), the ending period stands down for that day, and the day
    runs as the next period has it (B&H's from 20 December leaves out Chesham
    Street on 204 journeys). One journey without a twin is a real change: both
    periods are left alone.

``run_like``
    An operator says on its own pages how it runs a day ("Friday 1st January -
    Sunday service"), but its data for the day is (almost) empty. Its calendars
    that run on the entry's reference day run on the day too. Routes in
    ``except_routes`` (overnight buses that "will not run") are moved to an
    identical copy of a shared calendar first, so they stay off that day and
    every other day is unchanged. With ``only_routes`` (route numbers) or
    ``only_route_ids`` (for one of several routes with the same number), every
    other route of the operator is held back the same way, and only the named
    routes' journeys are measured against ``max_share``. Another operator's
    journeys on a shared calendar are always held back.

    With ``instead_of``, the data gives the day another day's buses by mistake
    (Compass's Sunday routes on Christmas Eve): they come off first, on the
    same terms as ``no_service`` below, or the entry stands down.

    ``last_buses`` are the last departures the operator lists for the day: per
    route and first stop, nothing leaves later. One with ``ends_at`` runs only
    that far, as a copy of the journey for that day under its own ``headsign``.

``no_service``
    An operator says it runs nothing on ``dates``, but its data lists some of
    the buses of ``like_date``. They come off. Applied only while every journey
    listed that day is also one of ``like_date``'s, the sign of the mistake: a
    timetable of the day's own is left alone.

``add_journeys``
    The operator's timetable for ``date`` is on its own website but not in its
    data. ``sheets`` holds it as printed: a row per timing point, a time or a
    dash per journey, and two rows for a stop where the bus waits (arrives,
    leaves). Each journey takes the stops, line and destination of the route's
    commonest pattern that calls at its printed stops and ends at the last of
    them; a stop in between keeps its usual share of the time. A route with any
    journey of its own in the data that day is left alone. Unless every journey
    fits a pattern, none is added: a day with part of its buses would read as
    the whole day.

``notice``
    The operator's day cannot be rebuilt from its data (a Saturday service with
    an early finish; special timetables): nothing is changed, and the day is
    recorded so the board can say why that operator's times are missing.

``run_like`` and ``notice`` stand down by themselves once the operator's journeys
on the day are more than ``max_share`` of those on the reference day: the data
has been fixed.

Nothing here guesses beyond the entries: a date not named in a correction is
never touched. Every change is returned for the timetable's corrections table,
by date and operator, so a board on that day can say the times were corrected.
"""

from __future__ import annotations

import json
import logging
from collections import Counter, defaultdict
from datetime import date, timedelta
from itertools import pairwise
from pathlib import Path
from statistics import median

DATA = Path(__file__).resolve().parent.parent / "data" / "timetable_corrections.json"
WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")

log = logging.getLogger("timetable_corrections")


def load(path: Path = DATA) -> list:
    return json.loads(Path(path).read_text(encoding="utf-8"))["corrections"]


def _day(stamp: str) -> date:
    return date(int(stamp[:4]), int(stamp[4:6]), int(stamp[6:8]))


def _stamp(day: date) -> str:
    return day.strftime("%Y%m%d")


def _in_range(cal: dict, stamp: str) -> bool:
    return cal["start_date"] <= stamp <= cal["end_date"]


def _pattern_runs(cal: dict, day: date) -> bool:
    return _in_range(cal, _stamp(day)) and str(cal.get(WEEKDAYS[day.weekday()], "0")) == "1"


def _runs(cal, exc: dict, stamp: str) -> bool:
    """GTFS's rule: an exception decides the day; otherwise the weekly pattern."""
    if stamp in exc:
        return exc[stamp] == "1"
    return cal is not None and _pattern_runs(cal, _day(stamp))


def signature(calendar: dict, calendar_dates: dict, entry: dict) -> tuple:
    """(calendars treating the pair date and the wrong date alike,
    calendars treating the pair date and the right date alike outside school runs).
    Only calendars whose range covers both dates count."""
    sig = entry["signature"]
    wrong, right, pair = entry["from_date"], entry["to_date"], sig["pair_date"]
    school = sig.get("school_dates", [])
    before, after = _stamp(_day(wrong) - timedelta(days=1)), _stamp(_day(wrong) + timedelta(days=1))
    with_wrong = with_right = 0
    for sid, exc in calendar_dates.items():
        cal = calendar.get(sid)
        if cal is None or not (_in_range(cal, wrong) and _in_range(cal, right)):
            continue
        kind = exc.get(pair)
        if kind is None:
            continue
        # A removal in a run of removed days is an ordinary break, which the
        # mover leaves alone; it is no evidence of the error either.
        if exc.get(wrong) == kind and exc.get(before) != kind and exc.get(after) != kind:
            with_wrong += 1
        if exc.get(right) == kind and not any(exc.get(s) == kind for s in school):
            with_right += 1
    return with_wrong, with_right


def move_exception(calendar: dict, calendar_dates: dict, entry: dict) -> list:
    """[(service_id, "moved" | "dropped")], changing `calendar_dates` in place."""
    wrong, right = entry["from_date"], entry["to_date"]
    before, after = _stamp(_day(wrong) - timedelta(days=1)), _stamp(_day(wrong) + timedelta(days=1))
    changed = []
    for sid, exc in calendar_dates.items():
        kind = exc.get(wrong)
        if kind is None or exc.get(before) == kind or exc.get(after) == kind:
            continue
        there = exc.get(right)
        if there is not None and there != kind:
            continue        # the feed says the opposite on the right day: leave both
        cal = calendar.get(sid)
        del exc[wrong]
        if there is None and (cal is None or _in_range(cal, right)):
            exc[right] = kind
            changed.append((sid, "moved"))
        else:
            changed.append((sid, "dropped"))
    if entry.get("fill_date_lists"):
        # Services dated day by day (school days, mostly) had the same date
        # taken out of their list: an unbroken run either side of it and the
        # same weekday a week later, with nothing said about the day itself.
        week_on = _stamp(_day(wrong) + timedelta(days=7))
        for sid, exc in calendar_dates.items():
            if sid in calendar or wrong in exc:
                continue
            if exc.get(before) == exc.get(after) == exc.get(week_on) == "1":
                exc[wrong] = "1"
                changed.append((sid, "filled"))
    return changed


def restore_only_day(calendar: dict, calendar_dates: dict, entry: dict) -> list:
    """[(service_id, date restored)], changing `calendar_dates` in place."""
    span = int(entry.get("max_span_days", 14))
    holidays = set(entry.get("holidays") or []) | set(entry["dates"])
    changed = []
    for sid, exc in calendar_dates.items():
        cal = calendar.get(sid)
        if cal is None:
            continue
        start, end = _day(cal["start_date"]), _day(cal["end_date"])
        days = (end - start).days + 1
        if days < 1 or days > span:
            continue
        if any(v == "1" for v in exc.values()):
            continue        # it runs on a day of its own, inside its dates or not
        # Every day its pattern runs must be a removed holiday. One still
        # running means it is not an only-day service; an ordinary day removed
        # means the timetable was replaced (Stagecoach's 63 and 70, December 2026).
        pattern = [_stamp(d) for d in (start + timedelta(days=i) for i in range(days)) if _pattern_runs(cal, d)]
        if any(exc.get(stamp) != "0" or stamp not in holidays for stamp in pattern):
            continue
        for stamp in entry["dates"]:
            if exc.get(stamp) == "0" and _pattern_runs(cal, _day(stamp)):
                del exc[stamp]
                changed.append((sid, stamp))
    return changed


def drop_overlap_duplicates(timetable: dict, entry: dict) -> list:
    """[(service_id, date)] where an ending period stood down for the day the
    next one begins, changing `timetable["calendar_dates"]` in place."""
    calendar, calendar_dates = timetable["calendar"], timetable["calendar_dates"]
    first, last = entry["from_date"], entry["to_date"]
    noc_of_route = {rid: (r.get("noc") or "?") for rid, r in timetable["routes"].items()}
    ending, starting = defaultdict(list), defaultdict(list)     # date -> [service_id]
    for sid, cal in calendar.items():
        if first <= cal["end_date"] <= last:
            ending[cal["end_date"]].append(sid)
        if first <= cal["start_date"] <= last:
            starting[cal["start_date"]].append(sid)
    days = sorted(d for d in ending if d in starting)
    if not days:
        return []
    wanted = {sid for d in days for sid in ending[d] + starting[d]}
    trips_of = defaultdict(list)                                # service_id -> [trip_id]
    for tid, trip in timetable["trips"].items():
        if trip.get("service_id") in wanted:
            trips_of[trip["service_id"]].append(tid)
    want_trips = {tid for tids in trips_of.values() for tid in tids}
    calls = defaultdict(list)                                   # trip_id -> [(seq, stop, secs)]
    for stop_id, entries in timetable["stop_times"].items():
        for secs, tid, seq, *_ in entries:
            if tid in want_trips:
                calls[tid].append((seq, stop_id, secs))

    def journeys(sid: str) -> Counter:
        """The buses a service runs: (noc, route, first stop, its time) -> count."""
        out = Counter()
        for tid in trips_of.get(sid, []):
            route = timetable["trips"][tid].get("route_id", "")
            if calls[tid]:
                _seq, stop, secs = min(calls[tid])
                out[(noc_of_route.get(route, "?"), route, stop, secs)] += 1
        return out

    changed = []
    for day in days:
        runs = [s for s in ending[day] + starting[day] if _runs(calendar.get(s), calendar_dates.get(s, {}), day)]
        new = Counter()
        for sid in starting[day]:
            if sid in runs and sid not in ending[day]:
                new.update(journeys(sid))
        for sid in ending[day]:
            if sid not in runs or sid in starting[day]:
                continue
            mine = journeys(sid)
            if mine and all(new[k] >= n for k, n in mine.items()):
                new.subtract(mine)          # each of the next period's journeys stands in once
                calendar_dates.setdefault(sid, {})[day] = "0"
                changed.append((sid, day))
    return changed


def _service_trips(timetable: dict) -> dict:
    """service_id -> Counter({noc: trips})."""
    noc_of_route = {rid: (r.get("noc") or "?") for rid, r in timetable["routes"].items()}
    out = defaultdict(Counter)
    for trip in timetable["trips"].values():
        out[trip.get("service_id", "")][noc_of_route.get(trip.get("route_id", ""), "?")] += 1
    return out


def _wanted_routes(timetable: dict, entry: dict) -> set:
    """The operator's route_ids an entry covers: those it names, or all of them."""
    names, ids = set(entry.get("only_routes") or []), set(entry.get("only_route_ids") or [])
    return {rid for rid, r in timetable["routes"].items() if r.get("noc") == entry["noc"]
            and ((not names and not ids) or r.get("short_name") in names or rid in ids)}


def _running(timetable: dict, routes: set, stamp: str) -> set:
    """The trip_ids of those routes that run on the day."""
    calendar, calendar_dates = timetable["calendar"], timetable["calendar_dates"]
    runs = {}
    out = set()
    for tid, trip in timetable["trips"].items():
        if trip.get("route_id") in routes:
            sid = trip.get("service_id", "")
            if sid not in runs:
                runs[sid] = _runs(calendar.get(sid), calendar_dates.get(sid, {}), stamp)
            if runs[sid]:
                out.add(tid)
    return out


def _journeys(timetable: dict) -> dict:
    """trip_id -> (route_id, first stop, its time): which bus it is, whatever
    calendar it is on."""
    first = {}
    for stop_id, entries in (timetable.get("stop_times") or {}).items():
        for secs, tid, seq, *_ in entries:
            if tid not in first or seq < first[tid][0]:
                first[tid] = (seq, stop_id, secs)
    trips = timetable["trips"]
    return {tid: (trips[tid].get("route_id", ""), stop, secs)
            for tid, (_seq, stop, secs) in first.items() if tid in trips}


def _by_service(timetable: dict) -> dict:
    """service_id -> [trip_id]."""
    out = defaultdict(list)
    for tid, trip in timetable["trips"].items():
        out[trip.get("service_id", "")].append(tid)
    return out


def _free_name(timetable: dict, name: str) -> str:
    """`name`, numbered if a service already uses it: a name in use would
    overwrite another service's calendar."""
    used = (set(timetable["calendar"]) | set(timetable["calendar_dates"])
            | {t.get("service_id", "") for t in timetable["trips"].values()})
    free, n = name, 2
    while free in used:
        free, n = f"{name}~{n}", n + 1
    return free


def _set_day(timetable: dict, sid: str, day: str, kind: str, stay: list, name: str) -> None:
    """Make service `sid` run ("1") or not ("0") on `day`. The journeys in
    `stay` keep the days they had: they move to an identical copy first."""
    calendar, calendar_dates = timetable["calendar"], timetable["calendar_dates"]
    if stay:
        twin = _free_name(timetable, f"{sid}~{name}")
        if sid in calendar:
            calendar[twin] = dict(calendar[sid])
        calendar_dates[twin] = dict(calendar_dates.get(sid, {}))
        for tid in stay:
            timetable["trips"][tid]["service_id"] = twin
    calendar_dates.setdefault(sid, {})[day] = kind


def _clock(text: str) -> int:
    """"21:20" (or "24:15", past midnight) as seconds of the service day."""
    hours, minutes = text.split(":")
    return int(hours) * 3600 + int(minutes) * 60


def take_off(timetable: dict, entry: dict, day: str, like: str) -> list | None:
    """[service_id] taken off `day`, where the data gives the operator that
    day the buses of `like` by mistake. None when a journey that day is not one
    of `like`'s: the day has a timetable of its own, and is left alone."""
    routes = _wanted_routes(timetable, entry)
    journey = _journeys(timetable)
    on_day, on_like = _running(timetable, routes, day), _running(timetable, routes, like)
    if not {journey.get(t) for t in on_day} <= {journey.get(t) for t in on_like}:
        return None
    changed = []
    for sid, tids in sorted(_by_service(timetable).items()):
        if on_day.intersection(tids):
            _set_day(timetable, sid, day, "0", [t for t in tids if t not in on_day], entry["id"])
            changed.append(sid)
    return changed


def _shortened(timetable: dict, cut: dict, sid: str) -> None:
    """Add to service `sid` a copy of each journey in `cut` ({trip_id: its last
    bus entry}) that ends at the entry's `ends_at`, under its headsign."""
    trips, stop_times = timetable["trips"], timetable["stop_times"]
    calls = defaultdict(list)
    for stop_id, entries in stop_times.items():
        for e in entries:
            if e[1] in cut:
                calls[e[1]].append((e[2], stop_id, e))
    for tid, bus in cut.items():
        ends = [seq for seq, stop_id, _e in calls[tid] if stop_id == bus["ends_at"]]
        if not ends:
            log.warning("The %s from %s at %s does not call at %s: left out",
                        bus["route"], bus["from"], bus["time"], bus["ends_at"])
            continue
        copy = f"{tid}~{sid}"
        trips[copy] = {**trips[tid], "service_id": sid, "headsign": bus["headsign"]}
        for seq, stop_id, e in calls[tid]:
            if seq <= min(ends):
                stop_times[stop_id].append((e[0], copy, *e[2:]))


def run_like(timetable: dict, entry: dict) -> list:
    """[service_id] now running on entry["date"] because it runs on entry["like_date"]."""
    calendar, calendar_dates, trips = timetable["calendar"], timetable["calendar_dates"], timetable["trips"]
    day, like, route = entry["date"], entry["like_date"], timetable["routes"]
    wanted = _wanted_routes(timetable, entry)
    held_back = set(entry.get("except_routes", []))
    last = {(b["route"], b["from"]): b for b in entry.get("last_buses", [])}

    # A journey the operator's data already runs on the day (same route, first
    # stop and time) is not added again: at the stand-down share some are
    # already there, and copying the whole reference day ran them twice.
    journey = _journeys(timetable)
    mine = {rid for rid, r in route.items() if r.get("noc") == entry["noc"]}
    already = {journey.get(t) for t in _running(timetable, mine, day)} - {None}

    def is_held(tid):
        rid = trips[tid].get("route_id", "")
        return (rid not in wanted or route[rid].get("short_name") in held_back
                or journey.get(tid) in already or tid in late or tid in cut)

    # After the last bus the operator lists from a stop, nothing leaves it; the
    # last one itself may stop short, and then only its shortened copy runs.
    late, cut = set(), {}
    if last:
        for tid in _running(timetable, wanted, like):
            bus = journey.get(tid)
            end = last.get((route[trips[tid]["route_id"]].get("short_name"), bus[1])) if bus else None
            if end is None or is_held(tid):
                continue
            if bus[2] > _clock(end["time"]):
                late.add(tid)
            elif bus[2] == _clock(end["time"]) and "ends_at" in end:
                cut[tid] = end

    changed = []
    for sid, tids in sorted(_by_service(timetable).items()):
        exc = calendar_dates.get(sid, {})
        if not _runs(calendar.get(sid), exc, like) or _runs(calendar.get(sid), exc, day):
            continue
        held = [t for t in tids if is_held(t)]
        if len(held) == len(tids):
            continue
        _set_day(timetable, sid, day, "1", held, entry["id"])
        changed.append(sid)
    if cut:
        short = _free_name(timetable, entry["id"])
        calendar_dates[short] = {day: "1"}
        _shortened(timetable, cut, short)
        changed.append(short)
    return changed


def _printed_journeys(calls: list) -> list:
    """The journeys of a printed timetable, one per column: its stops in order
    as {stop_id: (arrives, leaves)}, and the stops it passes without calling."""
    out = []
    for cells in zip(*(row["times"].split() for row in calls), strict=True):
        printed = [i for i, cell in enumerate(cells) if cell != "-"]
        times = defaultdict(list)
        for i in printed:
            times[calls[i]["stop"]].append(_clock(cells[i]))
        left_out = {calls[i]["stop"] for i in range(printed[0], printed[-1])} - set(times)
        out.append(({stop: (t[0], t[-1]) for stop, t in times.items()}, left_out))
    return out


def _places(pattern: tuple, times: dict, left_out: set) -> list | None:
    """Where a printed journey's stops come in a route's pattern of stops, or
    None when the pattern is not that journey's."""
    places = []
    for stop in times:
        after = places[-1] + 1 if places else 0
        if stop not in pattern[after:]:
            return None
        places.append(pattern.index(stop, after))
    if places[-1] != len(pattern) - 1 or left_out.intersection(pattern[places[0]:]):
        return None
    return places


def add_journeys(timetable: dict, entry: dict) -> list:
    """[trip_id] added to entry["date"] from the operator's own sheets."""
    trips, stop_times, day = timetable["trips"], timetable["stop_times"], entry["date"]
    routes = {sheet["route_id"] for sheet in entry["sheets"]}
    running = {trips[tid]["route_id"] for tid in _running(timetable, routes, day)}
    usual = defaultdict(list)       # trip_id -> [(stop order, stop, its time)]
    for stop_id, entries in stop_times.items():
        for secs, tid, seq, *_ in entries:
            if trips.get(tid, {}).get("route_id") in routes:
                usual[tid].append((seq, stop_id, secs))
    patterns = defaultdict(lambda: defaultdict(list))       # route_id -> {its stops: [trip_id]}
    for tid, calls in usual.items():
        calls.sort()
        patterns[trips[tid]["route_id"]][tuple(stop for _seq, stop, _secs in calls)].append(tid)

    new = []
    for sheet in entry["sheets"]:
        route = sheet["route_id"]
        if route in running:
            log.info("Correction %s: the data has the %s on %s, so it is left alone", entry["id"], sheet["route"], day)
            continue
        for times, left_out in _printed_journeys(sheet["calls"]):
            fits = [(pattern, places) for pattern in patterns[route]
                    if (places := _places(pattern, times, left_out))]
            start = next(iter(times.values()))[1]
            if not fits:
                log.warning("Correction %s: not applied, no %s in the data has the stops of the one printed at %02d:%02d",
                            entry["id"], sheet["route"], start // 3600, start % 3600 // 60)
                return []
            pattern, places = max(fits, key=lambda f: (f[1][0] == 0, len(patterns[route][f[0]]), f[0]))
            alike = sorted(patterns[route][pattern])
            due = [[secs for _seq, _stop, secs in usual[tid]] for tid in alike]
            calls = [(pattern[places[0]], start, 1)]
            for (i, (_, leaves)), (j, (arrives, next_leaves)) in pairwise(zip(places, times.values())):
                for k in range(i + 1, j):
                    # The middle journey's share: a few in the feed have a run of stops all at one minute.
                    share = median([(t[k] - t[i]) / (t[j] - t[i]) for t in due if t[j] > t[i]] or [0])
                    calls.append((pattern[k], min(leaves + round(share * (next_leaves - leaves) / 60) * 60, arrives), 0))
                calls.append((pattern[j], next_leaves, 1))
            new.append((alike[0], sheet["route"], calls))
    if not new:
        return []
    service = _free_name(timetable, entry["id"])
    timetable["calendar_dates"][service] = {day: "1"}
    added = []
    for n, (like, short, calls) in enumerate(new, 1):
        tid = f"{service}:{short}:{n}"
        trips[tid] = {**{k: v for k, v in trips[like].items() if k != "block_id"}, "service_id": service}
        for seq, (stop, secs, timed) in enumerate(calls):
            stop_times[stop].append((secs, tid, seq, timed))
        added.append(tid)
    return added


def apply(timetable: dict, corrections: list | None = None) -> list:
    """Apply every correction to `timetable` (the build's dict) and return the
    rows for its corrections table: one per changed date, correction and operator."""
    corrections = load() if corrections is None else corrections
    calendar, calendar_dates = timetable["calendar"], timetable["calendar_dates"]
    noc_of_route = {rid: (r.get("noc") or "?") for rid, r in timetable["routes"].items()}
    trips = defaultdict(Counter)        # service_id -> {noc: trips}
    for trip in timetable["trips"].values():
        trips[trip.get("service_id", "")][noc_of_route.get(trip.get("route_id", ""), "?")] += 1
    tally = defaultdict(lambda: [set(), 0])     # (date, id, noc) -> [services, trips]
    for entry in corrections:
        before = {sid: dict(exc) for sid, exc in calendar_dates.items()}
        if entry["kind"] == "move_exception":
            with_wrong, with_right = signature(calendar, calendar_dates, entry)
            sig = entry["signature"]
            if with_wrong < sig["min_calendars"] or with_wrong < sig["min_ratio"] * with_right:
                log.info("Correction %s: not applied, the feed no longer shows the error "
                         "(%d calendars pair %s with %s, %d with %s)", entry["id"], with_wrong,
                         sig["pair_date"], entry["from_date"], with_right, entry["to_date"])
                continue
            move_exception(calendar, calendar_dates, entry)
            dates = [entry["from_date"], entry["to_date"]]
        elif entry["kind"] == "restore_only_day":
            restore_only_day(calendar, calendar_dates, entry)
            dates = list(entry["dates"])
        elif entry["kind"] == "drop_overlap_duplicates":
            dates = sorted({day for _sid, day in drop_overlap_duplicates(timetable, entry)})
        elif entry["kind"] == "no_service":
            noc = entry["noc"]
            for day in entry["dates"]:
                off = take_off(timetable, entry, day, entry["like_date"])
                if not off:
                    log.info("Correction %s: not applied on %s, %s", entry["id"], day,
                             f"{noc} has a timetable of its own" if off is None else f"{noc} has no journeys")
                    continue
                trips = _service_trips(timetable)
                row = tally[(day, entry["id"], noc)]
                row[0].update(off)
                row[1] += sum(trips[sid].get(noc, 0) for sid in off)
                log.info("Correction %s: %d journeys of %s taken off %s", entry["id"], row[1], noc, day)
            continue
        elif entry["kind"] == "add_journeys":
            added = add_journeys(timetable, entry)
            if added:
                tally[(entry["date"], entry["id"], entry["noc"])] = [
                    {timetable["trips"][tid]["service_id"] for tid in added}, len(added)]
                trips = _service_trips(timetable)
            log.info("Correction %s: %d journeys of %s added on %s", entry["id"], len(added), entry["noc"], entry["date"])
            continue
        elif entry["kind"] in ("run_like", "notice"):
            day, like, noc = entry["date"], entry["like_date"], entry["noc"]
            wanted = _wanted_routes(timetable, entry)
            on_like = len(_running(timetable, wanted, like))
            if on_like and entry.get("instead_of") and \
                    take_off(timetable, entry, day, entry["instead_of"]) is None:
                log.info("Correction %s: not applied, %s has a timetable of its own on %s", entry["id"], noc, day)
                continue
            on_day = len(_running(timetable, wanted, day))
            if not on_like or on_day > entry["max_share"] * on_like:
                log.info("Correction %s: not applied, %s's data has %d journeys on %s against %d on %s",
                         entry["id"], noc, on_day, day, on_like, like)
                continue
            if entry["kind"] == "notice":
                tally[(day, entry["id"], noc)]          # recorded for the board, nothing changed
                log.info("Correction %s: notice for %s on %s (%d journeys against %d on %s)",
                         entry["id"], noc, day, on_day, on_like, like)
                continue
            moved = run_like(timetable, entry)
            trips = _service_trips(timetable)            # the held-back routes now have their own calendar
            for sid in moved:
                row = tally[(day, entry["id"], noc)]
                row[0].add(sid)
                row[1] += trips[sid].get(noc, 0)
            log.info("Correction %s: %s runs %d calendars of %s on %s", entry["id"], noc, len(moved), like, day)
            continue
        else:
            raise ValueError(f"unknown correction kind {entry['kind']!r} in {entry['id']}")
        # A change is recorded only where it changes whether the service runs
        # that day: a Saturday calendar's removal of a Tuesday mattered to no one.
        changes = [(sid, stamp) for sid, exc in calendar_dates.items() if exc != before.get(sid, {})
                   for stamp in dates
                   if _runs(calendar.get(sid), before.get(sid, {}), stamp) != _runs(calendar.get(sid), exc, stamp)]
        mine = defaultdict(set)
        for sid, stamp in changes:
            for noc, n in trips.get(sid, {}).items():
                row = tally[(stamp, entry["id"], noc)]
                row[0].add(sid)
                row[1] += n
                mine[noc].add(sid)
        log.info("Correction %s: %d calendar changes (%s)", entry["id"], len(changes),
                 ", ".join(f"{noc} {len(s)} calendars" for noc, s in sorted(mine.items())) or "none")
    summaries = {e["id"]: e for e in corrections}
    return [{"date": stamp, "id": cid, "noc": noc, "services": len(sids), "trips": n,
             "summary": summaries[cid]["summary"], "url": summaries[cid]["url"]}
            for (stamp, cid, noc), (sids, n) in sorted(tally.items())]
