"""An operator whose buses stop reporting is said so, and test data is not a bus.

On 29 November 2026 Brighton & Hove's and Compass's positions stopped reaching
BODS at 23:00 while Stagecoach's kept coming. Every B&H report then aged past
the five-minute limit, so the map silently showed no B&H buses at all, beside
a "DummyOperator" bus that someone's test data had put in the feed.

Run with:  pytest
"""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

import api.main as main                                        # noqa: E402
from test_vehicle_duplicates import activity, siri             # noqa: E402

NOW = datetime(2026, 11, 29, 23, 9, 0, tzinfo=timezone.utc)


def at(minutes_ago):
    return (NOW.timestamp() - minutes_ago * 60)


def stamp(minutes_ago):
    return datetime.fromtimestamp(at(minutes_ago), timezone.utc).isoformat()


FEED = siri(
    # Brighton & Hove: three buses until 23:00, then nothing.
    activity("401", "BHBC", "1", stamp(9)), activity("402", "BHBC", "7", stamp(9.5)),
    activity("403", "BHBC", "25", stamp(30)),
    # Yesterday's last positions are still in the feed, and say nothing about tonight.
    activity("404", "BHBC", "N7", stamp(23 * 60)),
    # Stagecoach is reporting.
    activity("SCSO-10952", "SCSO", "700", stamp(0.2)), activity("SCSO-10953", "SCSO", "700", stamp(20)),
    # Somebody's test vehicle.
    activity("123456", "DummyOperator", "11", stamp(3)),
)


def test_test_data_is_not_drawn_as_a_bus():
    vehicles = main._parse_siri_vm(FEED, now=NOW)
    assert {v["operator_ref"] for v in vehicles} == {"SCSO"}, "a test vehicle reached the map"


def test_the_parser_records_when_each_operator_last_reported():
    status = {}
    main._parse_siri_vm(FEED, now=NOW, status=status)
    assert status["BHBC"]["fresh"] == 0 and status["BHBC"]["recent"] == 3, status["BHBC"]
    assert status["BHBC"]["newest"] == datetime.fromtimestamp(at(9), timezone.utc)
    assert status["SCSO"]["fresh"] == 1 and status["SCSO"]["recent"] == 2
    assert "DummyOperator" not in status


def test_an_operator_that_went_quiet_mid_service_is_named():
    status = {}
    main._parse_siri_vm(FEED, now=NOW, status=status)
    running = {"BHBC": 12, "SCSO": 6}
    quiet = main.quiet_operators(status, lambda noc: running.get(noc, 0), NOW)
    assert [q["operator"] for q in quiet] == ["BHBC"], quiet
    assert quiet[0]["last_report"] == datetime.fromtimestamp(at(9), timezone.utc).isoformat()
    assert quiet[0]["buses_last_hour"] == 3


def test_an_operator_whose_day_is_over_is_not_called_quiet():
    status = {}
    main._parse_siri_vm(FEED, now=NOW, status=status)
    assert main.quiet_operators(status, lambda noc: 0, NOW) == [], \
        "buses that have finished for the night were reported as a fault"


def test_a_failing_timetable_check_names_nobody():
    status = {}
    main._parse_siri_vm(FEED, now=NOW, status=status)

    def broken(_noc):
        raise RuntimeError("no timetable")
    assert main.quiet_operators(status, broken, NOW) == []


DB = ROOT / "data" / "timetable.sqlite"


@pytest.mark.skipif(not DB.exists(), reason="data/timetable.sqlite is a build artefact and isn't present")
def test_the_timetable_counts_an_operators_trips_started_in_the_last_hour():
    from api.timetable_db import Timetable
    tt = Timetable(DB)
    if not tt.ok():
        pytest.skip("timetable did not open")
    # A weekday lunchtime the timetable covers: Brighton & Hove start dozens
    # of journeys an hour. A fixed date (2 December) stopped working once the
    # weekly timetable moved past it, so it is the next ordinary weekday from
    # today, skipping Christmas to New Year's Day.
    day = datetime.now(timezone.utc).date()
    while day.weekday() >= 5 or (day.month, day.day) >= (12, 24) or (day.month, day.day) <= (1, 1):
        day += timedelta(days=1)
    noon = datetime(day.year, day.month, day.day, 12, 0, tzinfo=timezone.utc)
    assert tt.trips_started("BHBC", noon, 3600) > 20
    assert tt.trips_started("NOSUCH", noon, 3600) == 0
