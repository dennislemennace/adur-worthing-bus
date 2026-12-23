"""Tests for what survives the GTFS pipeline.

Three properties, none of which a row count can see:

  * a service day runs past midnight, and 24:05 is not 00:05,
  * the order stops are called at is the feed's, not a re-derivation, and
  * a service with no calendar row does not therefore run every day.

The first two are tested by round-tripping a small GTFS archive through the
real ingest and the real SQLite converter, because the defect lived in the
seam between them: each half looked reasonable alone.

Run with:  pytest
"""

import csv
import io
import sqlite3
import sys
import threading
import zipfile
from datetime import date, datetime
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import build_timetable as bt      # noqa: E402
import json_to_sqlite as j2s      # noqa: E402


# ── A GTFS archive small enough to reason about ─────────────

# Inside the West Sussex prefix so the ingest keeps them, and inside the
# bounding box so nothing else filters them out.
STOPS = [
    ("4400A", "Stop A", 50.82, -0.37),
    ("4400B", "Stop B", 50.82, -0.30),
    ("4400C", "Stop C", 50.82, -0.20),
]

# The trip that breaks things: it starts before midnight and finishes after.
# GTFS says exactly this — hours run past 24 within a service day — and the
# order below is the order the buses call, whatever the clock says.
OVERNIGHT = [
    ("T_NIGHT", 1, "4400A", "23:55:00"),
    ("T_NIGHT", 2, "4400B", "24:05:00"),
    ("T_NIGHT", 3, "4400C", "24:10:00"),
]

# Two stops timed to the same minute: nothing but stop_sequence can order
# these, so sorting on departure time is a coin toss.
SAME_MINUTE = [
    ("T_TIE", 1, "4400A", "09:00:00"),
    ("T_TIE", 2, "4400B", "09:00:00"),
    ("T_TIE", 3, "4400C", "09:01:00"),
]

# Written to the file out of order, which a feed is entitled to do.
SHUFFLED = [
    ("T_SHUF", 3, "4400C", "14:20:00"),
    ("T_SHUF", 1, "4400A", "14:00:00"),
    ("T_SHUF", 2, "4400B", "14:10:00"),
]


# Two trips on two routes that share the number 5, run by different
# companies. A {short_name: noc} map has one slot for both of them.
SHARED_NUMBER = [
    ("T_FIVE_A", 1, "4400A", "10:00:00"),
    ("T_FIVE_A", 2, "4400B", "10:10:00"),
    ("T_FIVE_B", 1, "4400B", "11:00:00"),
    ("T_FIVE_B", 2, "4400C", "11:10:00"),
]


def _csv(rows, header):
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(header)
    w.writerows(rows)
    return buf.getvalue()


@pytest.fixture(scope="module")
def monkeypatch_module():
    mp = pytest.MonkeyPatch()
    yield mp
    mp.undo()


@pytest.fixture(scope="module")
def db_path(gtfs_zip, tmp_path_factory, monkeypatch_module):
    monkeypatch_module.setenv("SKIP_OSRM", "1")
    tt = bt.parse_gtfs(str(gtfs_zip))
    out = tmp_path_factory.mktemp("db") / "timetable.sqlite"
    j2s.convert(tt, out)
    return out


@pytest.fixture(scope="module")
def gtfs_zip(tmp_path_factory):
    path = tmp_path_factory.mktemp("gtfs") / "feed.zip"
    trips = sorted({r[0] for r in OVERNIGHT + SAME_MINUTE + SHUFFLED})
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("agency.txt", _csv(
            [("AG1", "Test Operator", "TSTO"),
             ("AG2", "Other Operator", "OTHR")],
            ["agency_id", "agency_name", "agency_noc"]))
        z.writestr("stops.txt", _csv(
            STOPS, ["stop_id", "stop_name", "stop_lat", "stop_lon"]))
        # R2 and R3 share the number 5. Nothing but the route each trip
        # belongs to can say which company runs it.
        z.writestr("routes.txt", _csv(
            [("R1", "AG1", "700", "Coast", 3),
             ("R2", "AG1", "5",   "Inland", 3),
             ("R3", "AG2", "5",   "Other 5", 3)],
            ["route_id", "agency_id", "route_short_name", "route_long_name",
             "route_type"]))
        z.writestr("trips.txt", _csv(
            [(t, "R1", "SVC1", "Somewhere", "") for t in trips]
            + [("T_FIVE_A", "R2", "SVC1", "Inland", ""),
               ("T_FIVE_B", "R3", "SVC1", "Other 5", "")],
            ["trip_id", "route_id", "service_id", "trip_headsign", "shape_id"]))
        z.writestr("stop_times.txt", _csv(
            [(t, seq, sid, hms, hms)
             for (t, seq, sid, hms) in OVERNIGHT + SAME_MINUTE + SHUFFLED
             + SHARED_NUMBER],
            ["trip_id", "stop_sequence", "stop_id", "arrival_time",
             "departure_time"]))
        z.writestr("calendar.txt", _csv(
            [("SVC1", 1, 1, 1, 1, 1, 1, 1, "20260101", "20271231")],
            ["service_id", "monday", "tuesday", "wednesday", "thursday",
             "friday", "saturday", "sunday", "start_date", "end_date"]))
    return path


@pytest.fixture(scope="module")
def db(db_path):
    """The archive above, through the real ingest and the real converter."""
    con = sqlite3.connect(db_path)
    yield con
    con.close()


def calls(con, trip_id):
    """The stops of one trip, in the order the database says they are called."""
    return list(con.execute(
        "SELECT s.stop_id, st.dep_secs FROM stop_times st "
        "JOIN trips t ON t.tid = st.tid JOIN stops s ON s.sid = st.sid "
        "WHERE t.trip_id = ? ORDER BY st.seq", (trip_id,)))


# ── Service-day time ────────────────────────────────────────

def test_a_time_past_midnight_is_not_folded_into_the_morning():
    # 24:05 is five past midnight *at the end of this service day*. Folding it
    # to 00:05 files it under the wrong day and sorts it before the 23:55 it
    # follows.
    assert bt._hms_to_secs("24:05:00") == 24 * 3600 + 5 * 60
    assert bt._hms_to_secs("25:30:00") == 25 * 3600 + 30 * 60
    assert bt._hms_to_secs("23:55:00") == 23 * 3600 + 55 * 60


def test_an_overnight_trip_keeps_its_order(db):
    assert [c[0] for c in calls(db, "T_NIGHT")] == ["4400A", "4400B", "4400C"]


def test_an_overnight_trip_keeps_its_times(db):
    times = dict(calls(db, "T_NIGHT"))
    assert times["4400A"] == 23 * 3600 + 55 * 60
    assert times["4400B"] == 24 * 3600 + 5 * 60, "24:05 was folded to 00:05"
    assert times["4400C"] == 24 * 3600 + 10 * 60


# ── Stop order is the feed's, not a re-derivation ───────────

def test_stops_timed_to_the_same_minute_keep_their_sequence(db):
    assert [c[0] for c in calls(db, "T_TIE")] == ["4400A", "4400B", "4400C"]


def test_rows_written_out_of_order_are_restored_by_sequence(db):
    assert [c[0] for c in calls(db, "T_SHUF")] == ["4400A", "4400B", "4400C"]


def test_the_trips_first_departure_is_the_first_stop_not_the_earliest(db):
    # trip_endpoints drives GTFS-RT matching. On an overnight trip the earliest
    # departure_time and the first stop are different rows.
    row = db.execute(
        "SELECT s.stop_id, te.first_secs FROM trip_endpoints te "
        "JOIN trips t ON t.tid = te.tid JOIN stops s ON s.sid = te.first_sid "
        "WHERE t.trip_id = 'T_NIGHT'").fetchone()
    assert row[0] == "4400A"
    assert row[1] == 23 * 3600 + 55 * 60


# ── Calendars ───────────────────────────────────────────────

def test_a_service_with_no_calendar_row_does_not_run_every_day():
    """GTFS allows a service defined only by `calendar_dates`. An unlisted
    date is not permission to run — it is the absence of permission."""
    from api.timetable_db import Timetable
    tt = Timetable.__new__(Timetable)
    tt.calendar = {}
    tt.calendar_dates = {"SVC_X": {"20260907": "1"}}

    assert tt.runs_on("SVC_X", date(2026, 9, 7)) is True, "the added date"
    assert tt.runs_on("SVC_X", date(2026, 9, 8)) is False, \
        "a date the service was never added to"
    assert tt.runs_on("SVC_UNKNOWN", date(2026, 9, 8)) is False, \
        "a service with no calendar and no exceptions at all"


# ── Which days a build can measure at all ───────────────────
#
# A BODS bundle looks forward. The build fetched on 20 September 2026 described
# 20260920 to 20270621 and said nothing about the 18th, so processing the 18th
# against it left every service inactive: nothing scheduled, nothing matched,
# and a summary of zeroes that every downstream check found self-consistent.


def _windowed(calendar, calendar_dates=None):
    from api.timetable_db import Timetable
    tt = Timetable.__new__(Timetable)
    tt.calendar = calendar
    tt.calendar_dates = calendar_dates or {}
    return tt


def test_the_service_window_spans_every_calendar():
    # Several service_ids cover term time, holidays and seasonal variations, so
    # the window is the union rather than any one row's.
    tt = _windowed({"TERM": {"start_date": "20260920", "end_date": "20261218"},
                    "HOLS": {"start_date": "20261219", "end_date": "20270621"}})
    assert tt.service_window() == ("20260920", "20270621")


def test_a_date_before_the_window_is_not_covered():
    # The actual failure: this build cannot say anything about 18 September.
    tt = _windowed({"S": {"start_date": "20260920", "end_date": "20270621"}})
    assert tt.covers_day(date(2026, 9, 18)) is False
    assert tt.covers_day(date(2026, 9, 19)) is False
    assert tt.covers_day(date(2026, 9, 20)) is True, "the first day it describes"
    assert tt.covers_day(date(2027, 6, 21)) is True, "the last day it describes"
    assert tt.covers_day(date(2027, 6, 22)) is False


def test_a_service_dated_only_by_exception_still_bounds_the_window():
    # GTFS permits a service with no calendar row at all. Ignoring
    # calendar_dates would report no window and refuse a day it can measure.
    tt = _windowed({}, {"SVC_X": {"20260907": "1", "20260910": "1"}})
    assert tt.service_window() == ("20260907", "20260910")
    assert tt.covers_day(date(2026, 9, 7)) is True
    assert tt.covers_day(date(2026, 9, 8)) is False, "the gap between additions is not a service calendar"


def test_a_build_with_no_dated_calendar_covers_nothing():
    # Answering True here would be the dangerous default: it would wave through
    # exactly the silent-zero publication this exists to stop. Refusing to
    # measure is recoverable; publishing nothing while claiming a day is not.
    tt = _windowed({})
    assert tt.service_window() == (None, None)
    assert tt.covers_day(date(2026, 9, 20)) is False


def test_a_blank_date_is_not_mistaken_for_a_boundary():
    # An empty string sorts before every real date, so a single blank would
    # otherwise make the window start at "" and cover everything.
    tt = _windowed({"S": {"start_date": "", "end_date": "20270621"},
                    "T": {"start_date": "20260920", "end_date": "20270621"}})
    assert tt.service_window() == ("20260920", "20270621")
    assert tt.covers_day(date(2026, 9, 18)) is False


# ── Departure boards span the service day, not the clock day ─

class _FakeTimetable:
    def noc_for_route(self, route_id):
        return "SCSO"

    def trip_stops_for(self, trip_id):
        return []

    """Just enough Timetable for _departures_for_stop.

    One stop, one trip: the 23:55 from Stop A that reaches Stop B at 24:05 —
    five past midnight, still part of the previous day's service.
    """
    def __init__(self, calendar, calendar_dates):
        self.stops = {"4400B": {"name": "Stop B"}}
        self.trips = {"T_NIGHT": {"route_id": "R1", "service_id": "SVC1"}}
        self.routes = {"R1": {"short_name": "700", "noc": "TSTO"}}
        self.calendar = calendar
        self.calendar_dates = calendar_dates

    def stop_times_for(self, stop_id):
        if stop_id != "4400B":
            return []
        return [(24 * 3600 + 5 * 60, "T_NIGHT")]

    def runs_on(self, service_id, day):
        from api.timetable_db import service_runs_on
        return service_runs_on(self.calendar, self.calendar_dates,
                               service_id, day)


EVERY_DAY = {"SVC1": {
    "monday": "1", "tuesday": "1", "wednesday": "1", "thursday": "1",
    "friday": "1", "saturday": "1", "sunday": "1",
    "start_date": "20260101", "end_date": "20271231",
}}


def _board_at(monkeypatch, when):
    """The departure board for Stop B, with the clock frozen at `when`."""
    import api.main as main

    class FrozenDatetime(main.datetime):
        @classmethod
        def now(cls, tz=None):
            return when if tz is None else when.astimezone(tz)

    monkeypatch.setattr(main, "datetime", FrozenDatetime)
    return main._departures_for_stop(_FakeTimetable(EVERY_DAY, {}), "4400B")


def test_a_bus_after_midnight_shows_on_the_board_just_before_midnight(monkeypatch):
    # 23:50. The 00:05 departure is fifteen minutes away and inside the two
    # hour lookahead. Storing it as 00:05 put it fourteen hours in the past.
    from datetime import datetime
    from api.main import UK_TZ
    board = _board_at(monkeypatch, datetime(2026, 9, 8, 23, 50, tzinfo=UK_TZ))
    assert [d["service"] for d in board["departures"]] == ["700"], \
        "the bus fifteen minutes away was not on the board"
    assert board["departures"][0]["aimed_departure"].startswith("2026-09-09T00:05")


def test_a_bus_after_midnight_still_shows_just_after_midnight(monkeypatch):
    # 00:01 on the 9th. This departure belongs to the 8th's service day, so a
    # board that only ever looks at today's calendar cannot find it.
    from datetime import datetime
    from api.main import UK_TZ
    board = _board_at(monkeypatch, datetime(2026, 9, 9, 0, 1, tzinfo=UK_TZ))
    assert [d["service"] for d in board["departures"]] == ["700"], \
        "the previous service day was not consulted after midnight"


def test_an_exception_only_service_does_not_run_on_an_unlisted_date(monkeypatch):
    """The other half of the same bug: no base calendar meant "runs always"."""
    from datetime import datetime
    import api.main as main
    from api.main import UK_TZ

    when = datetime(2026, 9, 9, 12, 0, tzinfo=UK_TZ)

    class FrozenDatetime(main.datetime):
        @classmethod
        def now(cls, tz=None):
            return when if tz is None else when.astimezone(tz)

    monkeypatch.setattr(main, "datetime", FrozenDatetime)

    class Midday(_FakeTimetable):
        def stop_times_for(self, stop_id):
            return [(12 * 3600 + 30 * 60, "T_NIGHT")]

    # Added for 7 September only. Nothing says it runs on the 9th.
    tt = Midday({}, {"SVC1": {"20260907": "1"}})
    assert main._departures_for_stop(tt, "4400B")["departures"] == [], \
        "a service with no calendar row was reported as running today"

    # And it does run on the date it was actually added to.
    added = datetime(2026, 9, 7, 12, 0, tzinfo=UK_TZ)

    class FrozenAdded(main.datetime):
        @classmethod
        def now(cls, tz=None):
            return added if tz is None else added.astimezone(tz)

    monkeypatch.setattr(main, "datetime", FrozenAdded)
    assert len(main._departures_for_stop(tt, "4400B")["departures"]) == 1


# ── A busy stop ─────────────────────────────────────────────

class _BusyStop(_FakeTimetable):
    """A bus a minute, 11:30 to 14:00: Old Steine once every route was held."""
    def stop_times_for(self, stop_id):
        return [(secs, "T_NIGHT") for secs in range(11 * 3600 + 1800, 14 * 3600, 60)]


def test_a_busy_stop_still_shows_the_buses_to_come(monkeypatch):
    # 12:13. Fifteen buses were due in the grace window behind now; capping
    # before dropping the departed ones left the board with none of ours.
    from datetime import datetime
    import api.main as main
    from api.main import UK_TZ
    when = datetime(2026, 9, 9, 12, 13, tzinfo=UK_TZ)

    class FrozenDatetime(main.datetime):
        @classmethod
        def now(cls, tz=None):
            return when if tz is None else when.astimezone(tz)

    monkeypatch.setattr(main, "datetime", FrozenDatetime)
    base = main._departures_for_stop(_BusyStop(EVERY_DAY, {}), "4400B")
    board = main._public_departures(main._drop_departed(base, now=when))
    times = [d["aimed_departure"][11:16] for d in board["departures"]]
    assert len(times) == main.BOARD_ROWS and times[0] == "12:13", \
        f"the busy board showed {times}"
    assert "_services" not in board, "the internal service list reached readers"


def test_rows_in_utc_and_uk_time_sort_as_moments():
    import api.main as main
    board = main._public_departures({"departures": [
        {"service": "46", "aimed_departure": "2026-09-29T12:09:00+00:00"},
        {"service": "21", "aimed_departure": "2026-09-29T13:00:00+01:00"},
    ]})
    assert [d["service"] for d in board["departures"]] == ["21", "46"], \
        "13:09 BST, written in UTC, sorted ahead of 13:00 BST"


def test_the_board_runs_soonest_first_by_live_time():
    import api.main as main
    board = main._public_departures({"departures": [
        {"service": "5", "aimed_departure": "2026-09-29T14:42:00+01:00",
         "expected_departure": "2026-09-29T15:00:12+01:00"},
        {"service": "1", "aimed_departure": "2026-09-29T15:00:00+01:00",
         "expected_departure": "2026-09-29T15:00:00+01:00"},
        {"service": "7", "aimed_departure": "2026-09-29T14:59:00+01:00"},
        {"service": "700", "aimed_departure": "2026-09-29T14:58:00+01:00",
         "expected_departure": "2026-09-29T13:57:00+00:00"},
    ]})
    assert [d["service"] for d in board["departures"]] == ["700", "7", "1", "5"], \
        "a late bus sat above the ones leaving before it"


def test_a_prediction_for_a_held_line_is_not_added_as_a_stranger(monkeypatch):
    # The 46 is in our timetable here, just not in the rows that made the
    # board. Its prediction must not be appended as a line we do not hold,
    # with no operator and no journey behind it.
    import asyncio
    import api.main as main
    monkeypatch.setattr(main, "NEXTBUSES_APP_ID", "id")
    monkeypatch.setattr(main, "NEXTBUSES_APP_KEY", "key")
    main._cache.clear()
    soon = (main.datetime.now(main.timezone.utc) + main.timedelta(minutes=2))
    later = soon + main.timedelta(minutes=30)
    main.cache_set("nb:4400B", [
        {"service": "46", "aimed": later.isoformat(), "expected": later.isoformat()},
        {"service": "99", "aimed": later.isoformat(), "expected": later.isoformat()},
    ], 60)
    base = {"departures": [{"service": "7", "operator": "BHBC",
                            "aimed_departure": soon.isoformat()}],
            "_services": ["7", "46"]}
    out = asyncio.run(main._apply_live_overlay(base, "4400B"))
    assert [d["service"] for d in out["departures"]] == ["7", "99"]


# ── Operator identity ───────────────────────────────────────

def _timetable_over(db_path):
    """A Timetable bound to a local file, with no freshness fetch.

    The constructor would otherwise consider downloading a release asset,
    which a test has no business doing.
    """
    from api.timetable_db import Timetable
    tt = Timetable.__new__(Timetable)
    tt.db_path = Path(db_path)
    tt._con = sqlite3.connect(db_path)
    # Queries go through the per-thread connection; these are what __init__
    # would have set up.
    tt._local = threading.local()
    tt._generation = 0
    tt._noc_by_rid = None
    tt._noc_map = None
    tt.routes = {
        route_id: {"short_name": short, "_rid": rid}
        for rid, route_id, short in tt._con.execute(
            "SELECT rid, route_id, short_name FROM routes")
    }
    tt.trips = {
        trip_id: {"route_id": route_id}
        for trip_id, route_id in tt._con.execute(
            "SELECT t.trip_id, r.route_id FROM trips t JOIN routes r ON r.rid = t.rid")
    }
    return tt


def test_two_operators_sharing_a_route_number_keep_their_own_identity(db_path):
    """A route number is not a company.

    `noc_for_short_name` collapses the routes table into one
    {short_name: noc} map, so of two companies running a "5" only one
    survives — and the direct-journey response used that map to decide which
    operator's tickets are valid for the passenger's trip.
    """
    tt = _timetable_over(db_path)
    a = tt.trips["T_FIVE_A"]["route_id"]
    b = tt.trips["T_FIVE_B"]["route_id"]
    assert a != b, "fixture: the two trips must be on different routes"

    assert tt.noc_for_route(a) == "TSTO"
    assert tt.noc_for_route(b) == "OTHR"

    # The collapsed lookup cannot tell them apart: one answer for both.
    collapsed = tt.noc_for_short_name("5")
    assert collapsed in ("TSTO", "OTHR")
    assert tt.noc_for_route(a) != tt.noc_for_route(b), \
        "the two companies were given the same operator code"


def test_an_unknown_route_has_no_operator_rather_than_a_wrong_one(db_path):
    tt = _timetable_over(db_path)
    assert tt.noc_for_route("NO_SUCH_ROUTE") == ""


# ── A delayed bus is still a bus that has not left ──────────

def test_a_delayed_departure_survives_its_scheduled_time():
    """Scheduled 12:00, running ten minutes late, and it is 12:05.

    The passenger is standing at the stop and the bus has not arrived. The
    board dropped it, because the scheduled time was filtered against the
    clock before the prediction was applied — so the row vanished at exactly
    the moment it mattered most.
    """
    import api.main as main
    base = {
        "stop_name": "Marine Parade",
        "departures": [{
            "service": "700", "destination": "Brighton",
            "aimed_departure":    "2026-09-08T12:00:00+01:00",
            "expected_departure": "2026-09-08T12:10:00+01:00",
            "status": "Late", "delay_seconds": 600,
        }],
    }
    at_1205 = datetime(2026, 9, 8, 12, 5, tzinfo=main.UK_TZ)
    kept = main._drop_departed(base, now=at_1205)
    assert len(kept["departures"]) == 1, "a bus still due in five minutes was removed"


def test_a_bus_that_has_actually_gone_is_removed():
    import api.main as main
    base = {
        "stop_name": "Marine Parade",
        "departures": [
            {"service": "700", "aimed_departure": "2026-09-08T12:00:00+01:00",
             "expected_departure": None},
            {"service": "9", "aimed_departure": "2026-09-08T12:30:00+01:00",
             "expected_departure": None},
        ],
    }
    at_1205 = datetime(2026, 9, 8, 12, 5, tzinfo=main.UK_TZ)
    kept = main._drop_departed(base, now=at_1205)
    assert [d["service"] for d in kept["departures"]] == ["9"]


def test_an_early_running_bus_is_judged_on_its_expected_time_too():
    import api.main as main
    base = {"departures": [{
        "service": "700",
        "aimed_departure":    "2026-09-08T12:10:00+01:00",
        "expected_departure": "2026-09-08T12:02:00+01:00",   # ran early, gone
    }]}
    at_1205 = datetime(2026, 9, 8, 12, 5, tzinfo=main.UK_TZ)
    assert main._drop_departed(base, now=at_1205)["departures"] == []


# ── A schedule is worth serving on its own ──────────────────

def test_the_departure_board_does_not_require_a_live_vehicle_key():
    """`/api/departures` reads SQLite and, optionally, a predictions API.

    It never touches BODS — that key is for the live vehicle map — yet the
    route refused with 503 when it was absent. A local server with a perfectly
    good timetable returned nothing at all.
    """
    from fastapi.testclient import TestClient
    import api.main as main

    called = {}

    def fake_board(tt, stop_id):
        called["stop"] = stop_id
        return {"stop_name": "Test Stop", "departures": []}

    orig_key, orig_board = main.BODS_API_KEY, main._departures_for_stop
    main.BODS_API_KEY = ""
    main._departures_for_stop = fake_board
    try:
        with TestClient(main.app) as client:
            res = client.get("/api/departures", params={"stopId": "4400ZZ"})
        assert res.status_code != 503, \
            "the schedule was withheld because a live-vehicle key was missing"
    finally:
        main.BODS_API_KEY = orig_key
        main._departures_for_stop = orig_board


# ── The gate that would have caught all of this ─────────────

def test_the_release_check_passes_a_correctly_built_database(db_path):
    import check_timetable
    assert check_timetable.main(Path(db_path), allow_small=True) == 0


def test_the_release_check_rejects_a_database_with_folded_overnight_times(db_path, tmp_path):
    """The check that would have stopped the defect reaching a release.

    Reproduces what the old pipeline produced: every time modulo 86400, and
    stop order re-derived by sorting on it.
    """
    import shutil
    import check_timetable

    broken = tmp_path / "folded.sqlite"
    shutil.copy(db_path, broken)
    con = sqlite3.connect(broken)
    con.execute("UPDATE stop_times SET dep_secs = dep_secs % 86400")
    con.commit()
    con.close()

    assert check_timetable.main(broken, allow_small=True) == 1


def test_the_release_check_rejects_a_service_nothing_describes(db_path, tmp_path):
    import shutil
    import check_timetable

    broken = tmp_path / "uncalendared.sqlite"
    shutil.copy(db_path, broken)
    con = sqlite3.connect(broken)
    con.execute("DELETE FROM calendar")
    con.commit()
    con.close()

    assert check_timetable.main(broken, allow_small=True) == 1


# ── Live vehicle fields ─────────────────────────────────────

def test_a_direction_code_is_never_shown_as_a_destination():
    """Brighton & Hove publish non-timetabled workings — rail replacement and
    their City Sightseeing tour — with no `DestinationName`. The parser fell
    back to `DirectionRef`, whose value in this feed is the literal string
    "Destination", so the map showed buses "going to Destination". A direction
    code is not a place, and no fallback makes it one.
    """
    import xml.etree.ElementTree as ET
    import api.main as main

    ns = {"s": main.SIRI_NS}
    xml = f"""<Siri xmlns="{main.SIRI_NS}"><ServiceDelivery>
      <VehicleMonitoringDelivery><VehicleActivity>
        <MonitoredVehicleJourney>
          <PublishedLineName>RTL</PublishedLineName>
          <OperatorRef>BHBC</OperatorRef>
          <DirectionRef>Destination</DirectionRef>
          <VehicleLocation><Latitude>50.83</Latitude><Longitude>-0.17</Longitude></VehicleLocation>
          <VehicleRef>1021</VehicleRef>
        </MonitoredVehicleJourney>
      </VehicleActivity></VehicleMonitoringDelivery>
    </ServiceDelivery></Siri>"""

    root = ET.fromstring(xml)
    mvj = root.find(".//s:MonitoredVehicleJourney", ns)

    def jtext(tag):
        el = mvj.find(f"s:{tag}", ns)
        return el.text.strip() if el is not None and el.text else ""

    assert jtext("DirectionRef") == "Destination", "fixture: the feed really says this"
    # The parser's rule, asserted directly: no DestinationName means no
    # destination, not a direction code wearing one's clothes.
    source = (Path(main.__file__)).read_text()
    # A coach's is said as a place (data/place_names.json, 6 November 2026);
    # the field is still DestinationName and nothing else.
    import re
    from api import place_names
    assert re.search(r'"destination":\s+(place_names\.coach_destination\()?jtext\("DestinationName"\)', source), \
        "the destination field has a fallback again"
    assert 'jtext("DestinationName") or jtext("DirectionRef")' not in source
    assert place_names.coach_destination("", "BHBC") == ("", ""), "no destination became one"


# ── Coverage: "not running" is not "not described" ───────────

def _coverage_db(tmp_path_factory, monkeypatch_module, routes, calendars, day_stamp="20260922"):
    """A tiny build whose only variable is what each route's calendar says."""
    monkeypatch_module.setenv("SKIP_OSRM", "1")
    feed = tmp_path_factory.mktemp("cov") / "feed.zip"
    stop = ("4400SH01", "Shoreham High Street", 50.8320, -0.2750)
    with zipfile.ZipFile(feed, "w") as z:
        z.writestr("agency.txt", _csv([("AG1", "Coast Buses", "SCSO"),
                                       ("AG2", "City Buses", "BHBC")],
                                      ["agency_id", "agency_name", "agency_noc"]))
        z.writestr("stops.txt", _csv([stop], ["stop_id", "stop_name",
                                              "stop_lat", "stop_lon"]))
        z.writestr("routes.txt", _csv(
            [(rid, ag, short, "", 3) for rid, ag, short in routes],
            ["route_id", "agency_id", "route_short_name",
             "route_long_name", "route_type"]))
        z.writestr("trips.txt", _csv(
            [(f"T_{rid}", rid, f"S_{rid}", "Somewhere", "") for rid, _, _ in routes],
            ["trip_id", "route_id", "service_id", "trip_headsign", "shape_id"]))
        z.writestr("stop_times.txt", _csv(
            [(f"T_{rid}", 1, stop[0], "09:00:00", "09:00:00") for rid, _, _ in routes],
            ["trip_id", "stop_sequence", "stop_id", "arrival_time", "departure_time"]))
        z.writestr("calendar.txt", _csv(
            [(f"S_{rid}", 1, 1, 1, 1, 1, 1, 1, start, end)
             for rid, (start, end) in calendars.items()],
            ["service_id", "monday", "tuesday", "wednesday", "thursday",
             "friday", "saturday", "sunday", "start_date", "end_date"]))
    out = tmp_path_factory.mktemp("covdb") / "timetable.sqlite"
    j2s.convert(bt.parse_gtfs(str(feed)), out)
    from api.timetable_db import Timetable
    return Timetable(out, allow_fetch=False)


def test_a_service_that_has_not_started_yet_does_not_block_publication(
        tmp_path_factory, monkeypatch_module):
    """The 25X runs one week from 27 September. On the 22nd it is simply not
    running, and the timetable says so — that is a fact about the network, not
    a hole in the data. Blocking on it stopped the nightly publish every night
    until term began."""
    tt = _coverage_db(
        tmp_path_factory, monkeypatch_module,
        routes=[("R700", "AG1", "700"), ("R25X", "AG2", "25X")],
        calendars={"R700": ("20260901", "20270101"),
                   "R25X": ("20260927", "20261003")})
    assert tt.uncovered_cohorts(date(2026, 9, 22), ["4400SH01"]) == []


def test_a_service_whose_timetable_ran_out_still_blocks(
        tmp_path_factory, monkeypatch_module):
    """The other direction, and the one worth stopping for: an operator's data
    has expired inside an otherwise current build, so measuring the day would
    publish a zero for a service that really ran."""
    tt = _coverage_db(
        tmp_path_factory, monkeypatch_module,
        routes=[("R700", "AG1", "700"), ("R049", "AG2", "49")],
        calendars={"R700": ("20260901", "20270101"),
                   "R049": ("20260801", "20260910")})
    assert tt.uncovered_cohorts(date(2026, 9, 22), ["4400SH01"]) == [["BHBC", "49"]]


def test_a_seasonal_service_that_has_ended_does_not_block_while_its_operator_runs_on(
        tmp_path_factory, monkeypatch_module):
    """Brighton & Hove's CSS ran to 1 November 2026 and stopped for the winter,
    and every nightly publish from the 2nd failed on it (3 to 7 November): its
    dates had run out, so it read as stale data. It was not. The operator's
    other routes run on in the same build, so its data is current, and the
    route has simply finished. Stale data is an operator whose routes have all
    run out (the test above), not one route that ended."""
    tt = _coverage_db(
        tmp_path_factory, monkeypatch_module,
        routes=[("R700", "AG1", "700"), ("R002", "AG2", "2"), ("RCSS", "AG2", "CSS")],
        calendars={"R700": ("20261022", "20270726"),
                   "R002": ("20261022", "20270726"),
                   "RCSS": ("20261022", "20261101")})
    assert tt.uncovered_cohorts(date(2026, 11, 6), ["4400SH01"]) == []
    # Reported, not hidden: the nightly says which routes have finished.
    assert tt.ended_cohorts(date(2026, 11, 6), ["4400SH01"]) == [["BHBC", "CSS"]]


def test_a_build_describing_no_local_service_blocks_every_cohort(
        tmp_path_factory, monkeypatch_module):
    """The original failure: the wrong build for the day. Every local cohort is
    silent about it, so there is nothing to measure against and a published
    zero would read as "no service"."""
    tt = _coverage_db(
        tmp_path_factory, monkeypatch_module,
        routes=[("R700", "AG1", "700"), ("R25X", "AG2", "25X")],
        calendars={"R700": ("20261001", "20270101"),
                   "R25X": ("20261001", "20261003")})
    assert tt.uncovered_cohorts(date(2026, 9, 22), ["4400SH01"]) == [
        ["BHBC", "25X"], ["SCSO", "700"]]


def _operators_db(path, end_date="20261101"):
    """Two operators' worth of calendars: one weekday-and-weekend service that
    ends on `end_date`, and one that runs on for months."""
    con = sqlite3.connect(path)
    con.executescript("""
        CREATE TABLE routes (rid INTEGER, route_id TEXT, short_name TEXT, long_name TEXT, noc TEXT);
        CREATE TABLE trips (tid INTEGER, trip_id TEXT, rid INTEGER, service_id TEXT, headsign TEXT,
                            shape_id TEXT, block_id TEXT);
        CREATE TABLE calendar (service_id TEXT, monday INT, tuesday INT, wednesday INT, thursday INT,
                               friday INT, saturday INT, sunday INT, start_date TEXT, end_date TEXT);
        CREATE TABLE calendar_dates (service_id TEXT, date TEXT, exception INT);
        INSERT INTO routes VALUES (1, 'R1', '1', '', 'BHBC'), (2, 'R700', '700', '', 'SCSO');
        INSERT INTO trips VALUES (1, 'T1', 1, 'BH', '', '', ''), (2, 'T700', 2, 'SC', '', '', '');
    """)
    con.execute("INSERT INTO calendar VALUES ('BH', 1,1,1,1,1,1,1, '20261004', ?)", (end_date,))
    con.execute("INSERT INTO calendar VALUES ('SC', 1,1,1,1,1,1,1, '20261004', '20270704')")
    con.commit()
    return con


def test_the_release_check_refuses_calendars_that_run_out_within_a_fortnight(tmp_path):
    """The 4 October build's Brighton & Hove calendars ended on 1 November,
    two days before Euro Bus Expo, and nothing noticed: three weekly rebuilds
    had failed for other reasons and the old file kept serving."""
    from datetime import date
    import check_timetable

    con = _operators_db(tmp_path / "t.sqlite")
    required = ("BHBC", "SCSO", ("SCSO", "700"))
    clear = check_timetable.forward_coverage(con, date(2026, 10, 18), 14, required)
    assert clear == {"BHBC": [], "SCSO": [], ("SCSO", "700"): []}
    gaps = check_timetable.forward_coverage(con, date(2026, 10, 25), 14, required)
    assert [d.isoformat() for d in gaps["BHBC"]][:2] == ["2026-11-02", "2026-11-03"]
    assert gaps["SCSO"] == [] and gaps[("SCSO", "700")] == []
    missing = check_timetable.forward_coverage(con, date(2026, 10, 18), 14, ("METR",))
    assert len(missing["METR"]) == 14, "an operator missing from the feed is a gap on every day"


def test_a_build_no_worse_than_the_live_timetable_is_not_refused(tmp_path):
    """22 November 2026: BODS's New Year's Eve fault left 1 December without
    Brighton & Hove trips in every candidate and in the timetable being served
    alike. Refusing the candidate kept the site on an older timetable with the
    same gap, so a gap now fails the check only where the candidate is worse."""
    from datetime import date
    import check_timetable

    served = _operators_db(tmp_path / "served.sqlite", end_date="20261101")
    same = _operators_db(tmp_path / "same.sqlite", end_date="20261101")
    worse = _operators_db(tmp_path / "worse.sqlite", end_date="20261028")
    better = _operators_db(tmp_path / "better.sqlite", end_date="20270101")
    start = date(2026, 10, 25)
    required = ("BHBC", "SCSO", ("SCSO", "700"))
    live = check_timetable.forward_coverage(served, start, 14, required)
    gaps = lambda con: check_timetable.forward_coverage(con, start, 14, required)  # noqa: E731
    assert check_timetable.regressions(gaps(same), live) == {}
    assert check_timetable.regressions(gaps(better), live) == {}
    got = check_timetable.regressions(gaps(worse), live)
    assert list(got) == ["BHBC"] and got["BHBC"][0] == date(2026, 10, 29)

    failures, warnings = check_timetable.coverage_failures(same, start, served)
    assert failures == [] and warnings and warnings[0].startswith("BHBC has no trips")
    failures, _ = check_timetable.coverage_failures(worse, start, served)
    assert failures and "that the timetable being served covers" in failures[0]
    failures, _ = check_timetable.coverage_failures(same, start)
    assert failures, "with nothing to compare with, the check stays strict"
    workflow = (Path(__file__).resolve().parent.parent / ".github/workflows/update-timetable.yml").read_text()
    assert "check_timetable.py data/timetable.sqlite --served served-timetable.sqlite" in workflow
    assert "gh release download timetable-latest -p timetable.sqlite -O served-timetable.sqlite" in workflow


def test_a_published_holiday_gap_does_not_refuse_the_build(tmp_path, monkeypatch):
    """A day an operator is known not to run (EXPECTED_GAPS) should not refuse a
    build; here, the 700 on New Year's Day. Any other day missing is still a
    fault."""
    from datetime import date
    import check_timetable

    monkeypatch.setattr(check_timetable, "EXPECTED_GAPS", {("SCSO", "700"): {date(2027, 1, 1)}})
    served = _operators_db(tmp_path / "served.sqlite", end_date="20270101")
    candidate = _operators_db(tmp_path / "candidate.sqlite", end_date="20270101")
    for con in (served, candidate):  # Stagecoach's other routes run every day
        con.execute("INSERT INTO routes VALUES (3, 'R1', '1', '', 'SCSO')")
        con.execute("INSERT INTO trips VALUES (3, 'T1S', 3, 'SC1', '', '', '')")
        con.execute("INSERT INTO calendar VALUES ('SC1', 1,1,1,1,1,1,1, '20261004', '20270704')")
        con.commit()
    candidate.execute("INSERT INTO calendar_dates VALUES ('SC', '20270101', 2)")
    candidate.commit()
    start = date(2026, 12, 25)
    failures, warnings = check_timetable.coverage_failures(candidate, start, served)
    assert failures == [], "an expected gap doesn't refuse the build"
    lost = [w for w in warnings if w.startswith("SCSO route 700")]
    assert lost and "2027-01-01" in lost[0], \
        "but losing a day the served timetable runs is said, never silent"
    same = _operators_db(tmp_path / "same.sqlite", end_date="20270101")
    same.execute("INSERT INTO routes VALUES (3, 'R1', '1', '', 'SCSO')")
    same.execute("INSERT INTO trips VALUES (3, 'T1S', 3, 'SC1', '', '', '')")
    same.execute("INSERT INTO calendar VALUES ('SC1', 1,1,1,1,1,1,1, '20261004', '20270704')")
    same.execute("INSERT INTO calendar_dates VALUES ('SC', '20270101', 2)")
    same.commit()
    _, warnings = check_timetable.coverage_failures(candidate, start, same)
    assert not [w for w in warnings if w.startswith("SCSO")], "a gap both share and that is expected is quiet"
    candidate.execute("INSERT INTO calendar_dates VALUES ('SC', '20261231', 2)")
    failures, _ = check_timetable.coverage_failures(candidate, start, served)
    assert failures and "SCSO route 700" in failures[0] and "2026-12-31" in failures[0]


def test_the_nightly_watch_raises_a_notice_while_calendars_run_out(tmp_path):
    from datetime import date
    import check_timetable
    import notify_warnings

    _operators_db(tmp_path / "t.sqlite").close()
    notices = tmp_path / "notices.tsv"
    assert check_timetable.coverage_notices(tmp_path / "t.sqlite", notices, today=date(2026, 10, 25)) == 0
    got = notify_warnings.read_notices(notices.read_text())
    assert got["timetable-expiry:bhbc"].startswith("The timetable being served has no BHBC trips from 2026-11-02")
    assert got["timetable-expiry:scso"] is None and got["timetable-expiry:scso-700"] is None
    workflow = (Path(__file__).resolve().parent.parent / ".github/workflows/process-snapshots.yml").read_text()
    assert 'check_timetable.py "$WATCHED" --notices "$NOTICES"' in workflow
