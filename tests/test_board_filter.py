"""A board filtered to one route looks further ahead than the whole board.

25 November 2026 feedback: with the 37 chosen at a stop the 1 also serves,
the board showed one 37. The fifteen rows of the next two hours were nearly
all 1s, and the filter then hid them. Filtered on the server, before the
cap, the board shows the route's next five departures within six hours.
"""

import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import api.main as main                                          # noqa: E402

STOP = "4400F"
EVERY_DAY = {"SVC": {"monday": "1", "tuesday": "1", "wednesday": "1", "thursday": "1",
                     "friday": "1", "saturday": "1", "sunday": "1",
                     "start_date": "20260101", "end_date": "20271231"}}


class BusyStop:
    """The 1 every 10 minutes from 06:00 to 22:00 (BHBC), the 37 every two
    hours from 07:30 (BHBC), and a Stagecoach 37 at 12:15 (another operator,
    the same number): 54 departures between 10:00 and 18:00, 4 of them 37s."""

    def __init__(self):
        self.stops = {STOP: {"name": "Busy Stop"}}
        self.routes = {"R1": {"short_name": "1"}, "R37": {"short_name": "37"}, "S37": {"short_name": "37"}}
        self.trips, self._times = {}, []
        for i, secs in enumerate(range(6 * 3600, 22 * 3600, 600)):
            self._add(f"ONE{i}", "R1", secs, "Hove")
        for i, secs in enumerate(range(7 * 3600 + 1800, 22 * 3600, 7200)):
            self._add(f"TSV{i}", "R37", secs, "Hollingbury")
        self._add("SC37", "S37", 12 * 3600 + 900, "Shoreham")
        self.calendar, self.calendar_dates = EVERY_DAY, {}

    def _add(self, trip, route, secs, headsign):
        self.trips[trip] = {"route_id": route, "service_id": "SVC", "headsign": headsign}
        self._times.append((secs, trip))

    def stop_times_for(self, stop_id):
        return sorted(self._times) if stop_id == STOP else []

    def trip_stops_for(self, trip_id):
        return [(0, STOP)]

    def noc_for_route(self, route_id):
        return "SCSO" if route_id == "S37" else "BHBC"

    def runs_on(self, service_id, day):
        from api.timetable_db import service_runs_on
        return service_runs_on(self.calendar, self.calendar_dates, service_id, day)


def frozen(monkeypatch, hour=10, minute=0):
    when = datetime(2026, 12, 2, hour, minute, tzinfo=timezone.utc)

    class Frozen(main.datetime):
        @classmethod
        def now(cls, tz=None):
            return when if tz is None else when.astimezone(tz)
    monkeypatch.setattr(main, "datetime", Frozen)
    return when


def upcoming(board, when):
    return [d for d in board["departures"] if main._parse_iso_datetime(d["aimed_departure"]) >= when]


def test_the_whole_board_shows_the_next_two_hours(monkeypatch):
    when = frozen(monkeypatch)
    rows = upcoming(main._departures_for_stop(BusyStop(), STOP), when)
    assert len(rows) == 14, "13 of the 1 and one 37 in the two hours from 10:00"
    assert [d["service"] for d in rows].count("37") == 1, "the case the feedback describes"


def test_one_route_chosen_shows_its_next_five_within_six_hours(monkeypatch):
    when = frozen(monkeypatch)
    rows = upcoming(main._departures_for_stop(BusyStop(), STOP, service="37", operator="BHBC"), when)
    assert [d["service"] for d in rows] == ["37"] * 3, "the 37s of the next six hours, and only them"
    assert [d["aimed_departure"][11:16] for d in rows] == ["11:30", "13:30", "15:30"]
    assert all(d["operator"] == "BHBC" for d in rows), "Stagecoach's 37 on a board filtered to B&H's"


def test_a_frequent_route_chosen_stops_at_five(monkeypatch):
    when = frozen(monkeypatch)
    rows = upcoming(main._departures_for_stop(BusyStop(), STOP, service="1"), when)
    assert len(rows) == 5 and {d["service"] for d in rows} == {"1"}


def test_a_route_number_two_operators_share_is_both_without_an_operator(monkeypatch):
    when = frozen(monkeypatch)
    rows = upcoming(main._departures_for_stop(BusyStop(), STOP, service="37"), when)
    assert {d["operator"] for d in rows} == {"BHBC", "SCSO"}


def test_rows_another_source_adds_are_filtered_too():
    board = {"departures": [{"service": "37", "operator": "BHBC"}, {"service": "1", "operator": "BHBC"},
                            {"service": "37", "operator": "SCSO"}]}
    kept = main._only_route(board, "37", "BHBC")["departures"]
    assert kept == [{"service": "37", "operator": "BHBC"}]
