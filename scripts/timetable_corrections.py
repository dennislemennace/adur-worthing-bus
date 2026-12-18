"""Correct BODS's GTFS calendars where its conversion is shown to be wrong.

The curated entries live in data/timetable_corrections.json, each with its
evidence, caveats, source and the feed version it was checked against. Two
kinds, both from the 2026 holiday season (docs/reliability/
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
    every other day is unchanged. With ``only_routes``, every other route of
    the operator is held back the same way, and only the named routes'
    journeys are measured against ``max_share``.

``notice``
    The operator's day cannot be rebuilt from its data (a Saturday service with
    an early finish; special timetables): nothing is changed, and the day is
    recorded so the board can say why that operator's times are missing.

Both stand down by themselves once the operator's journeys on the day are more
than ``max_share`` of those on the reference day: the data has been fixed.

Nothing here guesses beyond the entries: a date not named in a correction is
never touched. Every change is returned for the timetable's corrections table,
by date and operator, so a board on that day can say the times were corrected.
"""

from __future__ import annotations

import json
import logging
from collections import Counter, defaultdict
from datetime import date, timedelta
from pathlib import Path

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
        runs = False
        for i in range(days):
            d = start + timedelta(days=i)
            kind = exc.get(_stamp(d))
            if kind == "1" or (kind is None and _pattern_runs(cal, d)):
                runs = True
                break
        if runs:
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


def operator_trips(timetable: dict, noc: str, stamp: str, routes=None) -> int:
    """How many of the operator's journeys run on the day; with `routes`, only
    those routes' journeys."""
    calendar, calendar_dates = timetable["calendar"], timetable["calendar_dates"]
    if routes is None:
        return sum(n.get(noc, 0) for sid, n in _service_trips(timetable).items()
                   if _runs(calendar.get(sid), calendar_dates.get(sid, {}), stamp))
    wanted = {rid for rid, r in timetable["routes"].items()
              if r.get("noc") == noc and r.get("short_name") in set(routes)}
    return sum(1 for trip in timetable["trips"].values()
               if trip.get("route_id") in wanted
               and _runs(calendar.get(trip.get("service_id", "")),
                         calendar_dates.get(trip.get("service_id", ""), {}), stamp))


def run_like(timetable: dict, entry: dict) -> list:
    """[service_id] now running on entry["date"] because it runs on entry["like_date"]."""
    calendar, calendar_dates, trips = timetable["calendar"], timetable["calendar_dates"], timetable["trips"]
    noc, day, like = entry["noc"], entry["date"], entry["like_date"]
    held_back = set(entry.get("except_routes", []))
    only = set(entry["only_routes"]) if entry.get("only_routes") else None
    route = timetable["routes"]

    # A journey the operator's data already runs on the day (same route, first
    # stop and time) is not added again: at the stand-down share some are
    # already there, and copying the whole reference day ran them twice.
    first = {}
    for stop_id, entries in (timetable.get("stop_times") or {}).items():
        for secs, tid, seq, *_ in entries:
            if tid not in first or seq < first[tid][0]:
                first[tid] = (seq, stop_id, secs)

    def journey(tid):
        f = first.get(tid)
        return (trips[tid].get("route_id", ""), f[1], f[2]) if f else None

    already = {journey(t) for t, trip in trips.items()
               if (route.get(trip.get("route_id", "")) or {}).get("noc") == noc
               and _runs(calendar.get(trip.get("service_id", "")), calendar_dates.get(trip.get("service_id", ""), {}), day)
               and journey(t) is not None}

    def is_held(tid):
        name = (route.get(trips[tid].get("route_id", "")) or {}).get("short_name")
        return (name in held_back or (only is not None and name not in only)
                or journey(tid) in already)

    used = set(calendar) | set(calendar_dates) | {t.get("service_id", "") for t in trips.values()}

    by_service = defaultdict(list)
    for tid, trip in trips.items():
        by_service[trip.get("service_id", "")].append(tid)
    changed = []
    for sid, tids in sorted(by_service.items()):
        if any((route.get(trips[t].get("route_id", "")) or {}).get("noc") != noc for t in tids):
            continue                    # never another operator's buses
        exc = calendar_dates.get(sid, {})
        if not _runs(calendar.get(sid), exc, like) or _runs(calendar.get(sid), exc, day):
            continue
        held = [t for t in tids if is_held(t)]
        if len(held) == len(tids):
            continue
        if held:
            # A fresh name: one already in use would overwrite another
            # service's calendar.
            twin, n = f"{sid}~{entry['id']}", 2
            while twin in used:
                twin, n = f"{sid}~{entry['id']}~{n}", n + 1
            used.add(twin)
            if sid in calendar:
                calendar[twin] = dict(calendar[sid])
            calendar_dates[twin] = dict(exc)
            for t in held:
                trips[t]["service_id"] = twin
        calendar_dates.setdefault(sid, {})[day] = "1"
        changed.append(sid)
    return changed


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
        elif entry["kind"] in ("run_like", "notice"):
            day, like, noc = entry["date"], entry["like_date"], entry["noc"]
            only = entry.get("only_routes")
            on_day, on_like = (operator_trips(timetable, noc, day, only),
                               operator_trips(timetable, noc, like, only))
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
