"""A bus that has left stays on the board for two minutes, saying so.

25 November 2026 feedback: a departure vanished from the board the moment it
was due, and the reader could not tell a bus gone from one never coming. Up
to two rows, each for two minutes: "Departed 14:33" where a tracked bus was
seen past the stop, "14:30 · no live position" otherwise.
"""

import sys
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

import api.main as main                                          # noqa: E402
from api import live_eta                                         # noqa: E402
from test_live_eta import FakeTimetable, at, declared            # noqa: E402

NOW = datetime(2026, 9, 8, 12, 5, tzinfo=main.UK_TZ)


def row(service, hh, mm, ss=0, **over):
    return {"service": service, "aimed_departure": datetime(2026, 9, 8, hh, mm, ss, tzinfo=main.UK_TZ).isoformat(),
            "expected_departure": None, "status": "Scheduled", **over}


def test_buses_gone_in_the_last_two_minutes_stay_marked_at_most_two():
    base = {"departures": [row("1", 12, 2), row("2", 12, 3, 30), row("3", 12, 4), row("4", 12, 4, 30),
                           row("5", 12, 9)]}
    out = main._drop_departed(base, now=NOW, keep_departed=True)["departures"]
    assert [d["service"] for d in out] == ["3", "4", "5"], "the two most recent gone, then what is to come"
    assert [d.get("departed") for d in out] == [True, True, None]
    assert all("departed_at" not in d for d in out), "a departure time claimed for buses nobody saw"


def test_the_whole_board_default_still_drops_them():
    base = {"departures": [row("3", 12, 4), row("5", 12, 9)]}
    assert [d["service"] for d in main._drop_departed(base, now=NOW)["departures"]] == ["5"]


def test_a_cancelled_or_closed_row_is_not_said_to_have_departed():
    base = {"departures": [row("3", 12, 4, status="Cancelled"), row("4", 12, 4, not_served=True)]}
    assert main._drop_departed(base, now=NOW, keep_departed=True)["departures"] == []


def test_a_bus_seen_past_the_stop_has_departed_even_before_its_time():
    # Running early: the timetable says 12:08, the bus went at 12:03.
    seen = row("700", 12, 8, departed_at=datetime(2026, 9, 8, 12, 3, tzinfo=main.UK_TZ).isoformat())
    [out] = main._drop_departed({"departures": [seen]}, now=NOW, keep_departed=True)["departures"]
    assert out["departed"] is True and out["departed_at"].startswith("2026-09-08T12:03")


def test_when_a_tracked_bus_left_a_stop_behind_it():
    tt = FakeTimetable()                          # the 14:00, a stop every two minutes
    bus = declared(180, lat=50.834, recorded_at=at(14, 12).isoformat())     # 3 min late, at stop 4
    left = live_eta.departed_at(tt, "VJ_1400", bus, "STOP2", at(14, 4), at(14, 12))
    assert left and left.startswith("2026-09-18T14:07"), "14:04 plus its three minutes"
    assert live_eta.departed_at(tt, "VJ_1400", bus, "STOP6", at(14, 12), at(14, 12)) is None, \
        "a stop still ahead of the bus"
    assert live_eta.departed_at(tt, "VJ_1400", {**bus, "trip_source": None}, "STOP2", at(14, 4), at(14, 12)) is None, \
        "a journey the feed did not name"


def test_a_bus_just_past_the_pole_is_still_at_the_stop():
    # Codex review, 28 November 2026: a fix 1.1 m beyond the flag moved the
    # bus on to the next call, and the board said "Departed 14:03" for a bus
    # due at 14:04 that was still boarding.
    tt = FakeTimetable()                          # STOP2 at 14:04, STOP3 111 m on
    waiting = declared(0, lat=50.83201, recorded_at=at(14, 3).isoformat())
    assert live_eta.departed_at(tt, "VJ_1400", waiting, "STOP2", at(14, 4), at(14, 3)) is None
    gone = declared(0, lat=50.83308, recorded_at=at(14, 5).isoformat())     # 120 m on
    left = live_eta.departed_at(tt, "VJ_1400", gone, "STOP2", at(14, 4), at(14, 5))
    assert left and left.startswith("2026-09-18T14:04")


def test_a_live_prediction_needs_more_than_one_stop_of_evidence_to_overrule():
    # A prediction still to come is kept unless the bus is past the next stop too.
    tt = FakeTimetable()
    one_on = declared(0, lat=50.8326, recorded_at=at(14, 5).isoformat())      # 67 m on, short of STOP3
    assert live_eta.departed_at(tt, "VJ_1400", one_on, "STOP2", at(14, 4), at(14, 5), beyond_next=True) is None
    two_on = declared(0, lat=50.83415, recorded_at=at(14, 7).isoformat())
    assert live_eta.departed_at(tt, "VJ_1400", two_on, "STOP2", at(14, 4), at(14, 7), beyond_next=True)
