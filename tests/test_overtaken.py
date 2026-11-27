"""A later, faster bus (api/overtaken.py): "This 6 will be overtaken by the 1X"."""

import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from api import overtaken                                         # noqa: E402

DAY = date(2026, 12, 2)


class Corridor:
    """A, B, C along one road, and D 150 m from A. The 6 calls at A, B, C,
    ten minutes apart; the 1X leaves A three minutes later and reaches C in
    nine; the 25 leaves D a minute later still and reaches C in eight."""

    def __init__(self):
        self.stops = {"A": {"name": "Churchill Square", "lat": 50.8230, "lon": -0.1450},
                      "B": {"name": "Middle", "lat": 50.8230, "lon": -0.1550},
                      "C": {"name": "Portslade Station", "lat": 50.8230, "lon": -0.1650},
                      "D": {"name": "Round the corner", "lat": 50.82435, "lon": -0.1450}}
        self.routes = {"R6": {"short_name": "6"}, "R1X": {"short_name": "1X"}, "R25": {"short_name": "25"}}
        t = 36000
        self.trips = {"SIX": {"route_id": "R6", "service_id": "S"}, "ONEX": {"route_id": "R1X", "service_id": "S"},
                      "TWOFIVE": {"route_id": "R25", "service_id": "S"},
                      "SLOWER": {"route_id": "R6", "service_id": "S"}}
        self._calls = {"SIX": [(t, "A"), (t + 600, "B"), (t + 1200, "C")],
                       "ONEX": [(t + 180, "A"), (t + 720, "C")],
                       "TWOFIVE": [(t + 600, "D"), (t + 1080, "C")],
                       "SLOWER": [(t + 300, "A"), (t + 1500, "C")]}

    def trip_stops_for(self, trip):
        return self._calls.get(trip, [])

    def stop_times_for(self, stop):
        return sorted((s, t) for t, calls in self._calls.items() for s, a in calls if a == stop)

    def runs_on(self, service_id, day):
        return True

    def noc_for_route(self, route_id):
        return "BHBC"


def test_the_later_express_that_beats_it_is_found():
    r = overtaken.overtaken_by(Corridor(), "SIX", "A", DAY)
    assert r["service"] == "1X" and r["at_name"] == "Portslade Station"
    assert r["gain_secs"] == 480, "the 6 at C at +20, the 1X at +12"
    assert r["basis"] == "timetable" and r["same_operator"] is True
    assert r["walk_metres"] == 0


def test_a_bus_round_the_corner_counts_only_within_the_walk_allowed():
    tt = Corridor()
    tt._calls["ONEX"] = [(36180, "A"), (37000, "C")]          # the 1X gains 200 s
    tt._calls["TWOFIVE"] = [(36600, "D"), (36900, "C")]        # the 25 would gain 300 s
    assert overtaken.overtaken_by(tt, "SIX", "A", DAY)["service"] == "1X", "the 25's stop is not this one"
    far = overtaken.overtaken_by(tt, "SIX", "A", DAY, walk="200")
    assert far["service"] == "25" and far["walk_metres"] == 150 and far["board_name"] == "Round the corner"


def test_a_slower_later_bus_and_a_small_gain_are_not_offered():
    tt = Corridor()
    del tt._calls["ONEX"]
    assert overtaken.overtaken_by(tt, "SIX", "A", DAY) is None, "a later, slower 6 offered as faster"
    tt._calls["ONEX"] = [(36180, "A"), (37140, "C")]           # one minute sooner only
    assert overtaken.overtaken_by(tt, "SIX", "A", DAY) is None
