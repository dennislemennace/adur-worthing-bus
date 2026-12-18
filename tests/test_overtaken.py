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
    assert far["service"] == "25" and far["walk_metres"] == 200 and far["board_name"] == "Round the corner", \
        "150 m as the crow flies, about 200 m on foot"


def test_a_slower_later_bus_and_a_small_gain_are_not_offered():
    tt = Corridor()
    del tt._calls["ONEX"]
    assert overtaken.overtaken_by(tt, "SIX", "A", DAY) is None, "a later, slower 6 offered as faster"
    tt._calls["ONEX"] = [(36180, "A"), (37140, "C")]           # one minute sooner only
    assert overtaken.overtaken_by(tt, "SIX", "A", DAY) is None


# ── Places, not poles (29 November 2026 feedback) ─────────────────────────
# "2/700 from Shoreham High St to Brighton and 2/46 from Holmbush to Hove:
# later buses that arrive earlier are not mentioned." Two causes in the real
# timetable: the 700 and the 2 stop at different Churchill Square poles 150 m
# apart, and the 2 is ahead of the 46 at Olive Road but not where they part.

def test_a_later_bus_at_another_pole_of_the_same_stop_still_counts():
    tt = Corridor()
    tt.stops["C2"] = {"name": "Portslade Station", "lat": 50.8230, "lon": -0.1630}    # 140 m from C
    tt._calls["ONEX"] = [(36180, "A"), (36720, "C2")]
    r = overtaken.overtaken_by(tt, "SIX", "A", DAY)
    assert r and r["service"] == "1X" and r["at_name"] == "Portslade Station" and r["gain_secs"] == 480, r
    tt = Corridor()
    tt.stops["C2"] = {"name": "Somewhere else", "lat": 50.8230, "lon": -0.1630}
    tt._calls["ONEX"] = [(36180, "A"), (36720, "C2")]
    assert overtaken.overtaken_by(tt, "SIX", "A", DAY) is None, "a different stop 140 m away is not the same place"


def test_a_lead_part_of_the_way_is_said_where_it_still_holds():
    tt = Corridor()
    tt._calls["ONEX"] = [(36180, "A"), (36420, "B"), (37500, "C")]   # 3 min ahead at B, 5 behind at C
    r = overtaken.overtaken_by(tt, "SIX", "A", DAY)
    assert r and r["at_name"] == "Middle" and r["gain_secs"] == 180, r
    tt._calls["TWOFIVE"] = [(36240, "A"), (36480, "B"), (37080, "C")]  # 2 min ahead at B, still 2 at C
    r = overtaken.overtaken_by(tt, "SIX", "A", DAY)
    assert r["service"] == "25" and r["at_name"] == "Portslade Station", \
        "the bus that stays ahead further is the one to name"


# ── Around midnight (review, 28 November 2026) ──────────────────────

class Overnight(Corridor):
    """The 6 at 23:55 on DAY; the 1X at 00:05 on the next service day, which
    reaches C three minutes before the 6. And a Saturday-only 6 at 24:10."""

    def __init__(self):
        super().__init__()
        self._calls = {"SIX": [(86100, "A"), (86700, "B"), (87300, "C")],
                       "ONEX": [(300, "A"), (720, "C")],
                       "SATLATE": [(87000, "A"), (88200, "C")]}
        self.trips["SATLATE"] = {"route_id": "R6", "service_id": "SAT"}

    def runs_on(self, service_id, day):
        return service_id != "SAT" or day.weekday() == 5


def test_an_express_after_midnight_overtakes_the_last_bus_of_the_day():
    r = overtaken.overtaken_by(Overnight(), "SIX", "A", DAY)
    assert r and r["service"] == "1X", "the next service day's 00:05 was never looked at"
    assert r["gain_secs"] == 180
    assert r["departs_secs"] == 86400 + 300, "the 00:05 placed on the 23:55's own clock"


def test_a_journey_after_midnight_is_on_yesterdays_service_day():
    from datetime import datetime
    from api.trip_match import LONDON
    tt = Overnight()
    sunday_small_hours = datetime(2026, 12, 6, 0, 5, tzinfo=LONDON)        # Saturday's 24:10 is due
    assert overtaken.service_day_for(tt, "SATLATE", "A", sunday_small_hours) == date(2026, 12, 5)
    evening = datetime(2026, 12, 2, 23, 50, tzinfo=LONDON)
    assert overtaken.service_day_for(tt, "SIX", "A", evening) == DAY
    aimed = datetime(2026, 12, 2, 23, 55, tzinfo=LONDON)
    assert overtaken.service_day_for(tt, "SIX", "A", evening, aimed=aimed) == DAY


def test_a_walk_is_the_straight_line_allowing_for_streets():
    # the review: 150 m as the crow flies can be far more on foot. Counted
    # as 1.3 times the straight line, and said to be about that.
    tt = Corridor()
    tt._calls["ONEX"] = [(36180, "A"), (37000, "C")]
    tt._calls["TWOFIVE"] = [(36600, "D"), (36900, "C")]
    far = overtaken.overtaken_by(tt, "SIX", "A", DAY, walk="200")
    assert far["service"] == "25" and far["walk_metres"] == 200, "150 m straight is about 195 m on foot"
    tt.stops["D"]["lat"] = 50.8230 + 0.0015                                # 167 m straight, 217 m on foot
    assert overtaken.overtaken_by(tt, "SIX", "A", DAY, walk="200")["service"] == "1X"


def test_the_endpoint_asks_on_the_departures_own_service_day(monkeypatch):
    import asyncio
    from datetime import datetime
    import api.main as main
    from api.trip_match import LONDON

    class Late(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 2, 23, 50, tzinfo=LONDON)

    async def tt():
        return Overnight()
    keys = []
    monkeypatch.setattr(main, "_get_timetable", tt)
    monkeypatch.setattr(main, "datetime", Late)
    monkeypatch.setattr(main, "cache_get", lambda k: keys.append(k))
    monkeypatch.setattr(main, "cache_set", lambda *_a: None)
    out = asyncio.run(main.get_overtaken(tripId="SIX", stopId="A", walk="0",
                                         aimed="2026-12-02T23:55:00+00:00"))
    assert out["overtaken"]["service"] == "1X"
    assert out["overtaken"]["departs"].startswith("2026-12-03T00:05"), "the 00:05 put on the wrong day"
    assert keys and keys[0].endswith(":2026-12-02"), "the cache would share one answer across days"


def test_a_stop_the_journey_calls_at_twice_is_judged_at_the_call_asked_about():
    """The lookup took the first call at the stop. Asked about the second (a
    loop back through A at 10:15), it found no service day for the exact time
    and answered "no later bus"."""
    from datetime import datetime
    tt = Corridor()
    t = 36000
    tt._calls["LOOP"] = [(t, "A"), (t + 450, "B"), (t + 900, "A"), (t + 1500, "C")]
    tt.trips["LOOP"] = {"route_id": "R6", "service_id": "S"}
    tt._calls["EXPRESS"] = [(t + 960, "A"), (t + 1260, "C")]
    tt.trips["EXPRESS"] = {"route_id": "R1X", "service_id": "S"}
    from zoneinfo import ZoneInfo
    second = datetime(DAY.year, DAY.month, DAY.day, 10, 15, tzinfo=ZoneInfo("Europe/London"))
    day, secs = overtaken.service_day_and_call(tt, "LOOP", "A", second, second)
    assert (day, secs) == (DAY, t + 900)
    r = overtaken.overtaken_by(tt, "LOOP", "A", DAY, at_secs=t + 900)
    assert r and r["service"] == "1X", "the express after the second call is found"
