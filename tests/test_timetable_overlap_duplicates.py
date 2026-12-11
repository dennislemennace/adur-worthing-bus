"""A day two timetable periods both claim runs each journey once, not twice.

In BODS's south-east GTFS as built on 9 December 2026, Brighton & Hove's Sunday
service for 29 November to 20 December and the one for 20 to 26 December both
run on Sunday 20 December, with the same 2,165 journeys leaving the same first stops at the same
times (204 of them leave out Chesham Street in the later period). Boards and
the device packs would list every bus that day twice. Where one period ends on
the day the next begins, and every journey the ending one runs that day has a
twin in the next (same route, first stop and time), the ending one stands down
for that day. One journey without a twin is a real difference: left alone.

Run with:  pytest tests/test_timetable_overlap_duplicates.py
"""

import csv
import io
import sys
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import build_timetable as bt      # noqa: E402

DAY = "20261220"
ID = "bods-2026-overlap-day-duplicates"

# service_id: (route, Sunday-only calendar start, end, [first departure times])
SERVICES = {
    "OLD":  ("R7", "20261129", DAY, ["09:00:00", "10:00:00"]),
    "NEW":  ("R7", DAY, "20261226", ["09:00:00", "10:00:00"]),
    # The same bus, retimed after its first stop in the next period: still a twin.
    "OLDS": ("R9", "20261129", DAY, ["08:00:00"]),
    "NEWS": ("R9", DAY, "20261226", ["08:00:00"]),
    # The next period runs only some of the same journeys: a real change, left alone.
    "OLDP": ("R8", "20261129", DAY, ["09:00:00", "11:00:00"]),
    "NEWP": ("R8", DAY, "20261226", ["09:00:00"]),
    # A boundary outside the correction's window is not this correction's business.
    "OLDX": ("R7", "20260531", "20260607", ["12:00:00"]),
    "NEWX": ("R7", "20260607", "20260614", ["12:00:00"]),
}
STOPS = [("4400AAA", "First", 50.83, -0.40), ("4400BBB", "Second", 50.82, -0.38)]


def _csv(rows, header):
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(header)
    w.writerows(rows)
    return buf.getvalue()


def _later(t: str, minutes: int) -> str:
    h, m, s = map(int, t.split(":"))
    m += minutes
    return f"{h + m // 60:02d}:{m % 60:02d}:{s:02d}"


@pytest.fixture(scope="module")
def timetable(tmp_path_factory):
    path = tmp_path_factory.mktemp("gtfs") / "feed.zip"
    trips, times = [], []
    for sid, (route, _s, _e, starts) in sorted(SERVICES.items()):
        for i, t in enumerate(starts):
            tid = f"T{sid}{i}"
            trips.append((tid, route, sid, "Marina", ""))
            on = 15 if sid == "NEWS" else 10
            times += [(tid, 0, "4400AAA", t, t, 1), (tid, 1, "4400BBB", _later(t, on), _later(t, on), 1)]
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("agency.txt", _csv([("AG1", "Brighton & Hove", "BHBC")],
                                      ["agency_id", "agency_name", "agency_noc"]))
        z.writestr("stops.txt", _csv(STOPS, ["stop_id", "stop_name", "stop_lat", "stop_lon"]))
        z.writestr("routes.txt", _csv([("R7", "AG1", "7", "Hove - Marina", 3), ("R8", "AG1", "8", "Hove - Marina", 3),
                                       ("R9", "AG1", "9", "Hove - Marina", 3)],
                                      ["route_id", "agency_id", "route_short_name", "route_long_name", "route_type"]))
        z.writestr("trips.txt", _csv(trips, ["trip_id", "route_id", "service_id", "trip_headsign", "shape_id"]))
        z.writestr("stop_times.txt", _csv(times, ["trip_id", "stop_sequence", "stop_id", "arrival_time",
                                                  "departure_time", "timepoint"]))
        z.writestr("calendar.txt", _csv(
            [(sid, 0, 0, 0, 0, 0, 0, 1, start, end) for sid, (_r, start, end, _t) in SERVICES.items()],
            ["service_id", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday",
             "start_date", "end_date"]))
        z.writestr("calendar_dates.txt", _csv([], ["service_id", "date", "exception_type"]))
    mp = pytest.MonkeyPatch()
    mp.setenv("SKIP_OSRM", "1")
    try:
        yield bt.parse_gtfs(str(path))
    finally:
        mp.undo()


def _exc(tt, sid):
    return tt["calendar_dates"].get(sid, {})


def test_the_ending_period_stands_down_on_the_shared_day(timetable):
    assert _exc(timetable, "OLD").get(DAY) == "0"
    assert DAY not in _exc(timetable, "NEW")       # the new period's journeys run


def test_the_same_bus_retimed_after_its_first_stop_is_still_a_twin(timetable):
    # B&H's period from 20 December leaves out Chesham Street on 204 journeys: still one bus each.
    assert _exc(timetable, "OLDS").get(DAY) == "0"
    assert DAY not in _exc(timetable, "NEWS")


def test_a_partial_match_is_a_real_change_and_is_left_alone(timetable):
    assert DAY not in _exc(timetable, "OLDP")
    assert DAY not in _exc(timetable, "NEWP")


def test_a_boundary_outside_the_window_is_left_alone(timetable):
    assert _exc(timetable, "OLDX") == {} and _exc(timetable, "NEWX") == {}


def test_the_change_is_recorded_for_the_board(timetable):
    rows = [r for r in timetable["corrections"] if r["id"] == ID]
    assert [(r["date"], r["noc"], r["services"], r["trips"]) for r in rows] == [(DAY, "BHBC", 2, 3)]
    assert "twice" in rows[0]["summary"]
