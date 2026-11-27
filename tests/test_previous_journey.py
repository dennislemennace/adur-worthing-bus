"""Estimates before a journey starts, from the bus that works it next
(live_eta.from_previous_journey, main._apply_own_feed_estimates).

Only for operators switched on after the night's scoring showed they beat the
timetable, and marked as what they are."""

import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from api import main                                               # noqa: E402

NOW = datetime(2026, 10, 26, 11, 0, tzinfo=timezone.utc)
BUS = {"trip_id": "T1", "trip_source": "feed", "lateness_secs": 300, "operator_ref": "SCSC", "vehicle_ref": "B1"}


class TT:
    trips = {"T1": {"service_id": "S"}}

    def runs_on(self, *_a):
        return True


def board():
    return {"departures": [{"_trip_id": "T2", "aimed_departure": "2026-10-26T12:00:00+00:00",
                            "status": "Scheduled"}]}


def test_a_journey_no_bus_is_on_yet_starts_as_late_as_its_bus_will_get_there(monkeypatch):
    monkeypatch.setattr(main, "cache_get", lambda _k: {"vehicles": [BUS]})
    monkeypatch.setattr(main, "PREVIOUS_JOURNEY_OPERATORS", frozenset({"SCSO"}))
    monkeypatch.setattr(main.live_eta, "from_previous_journey",
                        lambda *_a, **_k: {"trip_id": "T2", "lateness_secs": 240})
    row = main._apply_own_feed_estimates(board(), TT(), "A", NOW)["departures"][0]
    assert row["live_source"] == "previous_journey", "the board could not tell it from a bus on the road"
    assert row["expected_departure"].startswith("2026-10-26T12:04")
    assert row["status"] == "Late" and row["vehicle_ref"] == "B1"


def test_off_for_operators_not_switched_on(monkeypatch):
    monkeypatch.setattr(main, "cache_get", lambda _k: {"vehicles": [BUS]})
    monkeypatch.setattr(main, "PREVIOUS_JOURNEY_OPERATORS", frozenset())
    monkeypatch.setattr(main.live_eta, "from_previous_journey",
                        lambda *_a, **_k: {"trip_id": "T2", "lateness_secs": 240})
    row = main._apply_own_feed_estimates(board(), TT(), "A", NOW)["departures"][0]
    assert "expected_departure" not in row, "an operator nobody had checked was estimated"


class Starts(TT):
    """T1 starts at 10:00, T2 (the row's) at 11:30; T1b is T1 published again
    under another id, as operators do."""
    trips = {"T1": {"service_id": "S"}, "T1b": {"service_id": "S"}, "T2": {"service_id": "S"}}
    _starts = {"T1": 36000, "T1b": 36000, "T2": 41400}

    def trip_stops_for(self, trip):
        return [(self._starts[trip], "X")] if trip in self._starts else []


def test_a_row_whose_bus_is_still_on_its_previous_journey_says_so(monkeypatch):
    # 25 November feedback: a later departure on the board opened its bus's
    # current journey, on the other end of the loop, not the one chosen.
    monkeypatch.setattr(main, "cache_get", lambda _k: {"vehicles": [BUS]})
    monkeypatch.setattr(main, "PREVIOUS_JOURNEY_OPERATORS", frozenset())
    named = {"departures": [{"_trip_id": "T2", "aimed_departure": "2026-10-26T12:00:00+00:00",
                             "expected_departure": "2026-10-26T12:05:00+00:00", "vehicle_ref": "B1"}]}
    row = main._apply_own_feed_estimates(named, Starts(), "A", NOW)["departures"][0]
    assert row.get("bus_on_previous_journey") is True
    assert row.get("bus_current_trip") == "T1"


def test_a_bus_on_the_same_journey_under_another_id_is_not_on_its_previous_one(monkeypatch):
    monkeypatch.setattr(main, "cache_get", lambda _k: {"vehicles": [{**BUS, "trip_id": "T1b"}]})
    monkeypatch.setattr(main, "PREVIOUS_JOURNEY_OPERATORS", frozenset())
    named = {"departures": [{"_trip_id": "T1", "aimed_departure": "2026-10-26T10:30:00+00:00",
                             "expected_departure": "2026-10-26T10:35:00+00:00", "vehicle_ref": "B1"}]}
    row = main._apply_own_feed_estimates(named, Starts(), "A", NOW)["departures"][0]
    assert "bus_on_previous_journey" not in row


def test_a_previous_journey_estimate_names_its_bus_as_on_its_previous_journey(monkeypatch):
    monkeypatch.setattr(main, "cache_get", lambda _k: {"vehicles": [BUS]})
    monkeypatch.setattr(main, "PREVIOUS_JOURNEY_OPERATORS", frozenset({"SCSO"}))
    monkeypatch.setattr(main.live_eta, "from_previous_journey",
                        lambda *_a, **_k: {"trip_id": "T2", "lateness_secs": 240})
    row = main._apply_own_feed_estimates(board(), TT(), "A", NOW)["departures"][0]
    assert row["bus_on_previous_journey"] is True and row["bus_current_trip"] == "T1"
