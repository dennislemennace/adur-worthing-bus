"""Days an operator says it runs, but BODS's timetable data leaves (almost) empty.

Christmas 2026-27, checked 11 December 2026 on the operators' own pages against
our build of 9 December:

* Metrobus: "Friday 1st January - Sunday service" (metrobus.co.uk/christmas),
  yet its Christmas-week Sunday calendar, dated 27 December to 1 January,
  removes 1 January and nothing else runs: no Metrobus bus at all that day.
* Stagecoach South: Boxing Day is a "Sunday service except overnight buses",
  yet its data has 10 journeys (route 70) against 788 on Sunday 27 December.
* Stagecoach South: Christmas Eve is a "Saturday service with early finish"
  and New Year's Day has special timetables on four routes; neither is in its
  data, and neither can be rebuilt from it, so the board says why the times
  are missing instead.

`run_like` runs the operator's calendars of a reference day on the day as
well; `notice` changes nothing and only records the day for the board. Both
stand down by themselves once the operator's data for the day is no longer
near-empty against the reference day.

Run with:  pytest tests/test_timetable_operator_days.py
"""

import copy
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import timetable_corrections as tc      # noqa: E402


def _cal(start, end, **days):
    return {**{d: "0" for d in tc.WEEKDAYS}, **days, "start_date": start, "end_date": end}


def _timetable():
    """Metrobus: a Christmas-week Sunday calendar that removes 1 January.
    Stagecoach: one Sunday calendar shared by a day route and its overnight N
    route, plus a route that already runs on Boxing Day."""
    return {
        "routes": {"M10": {"noc": "METR", "short_name": "10"}, "S700": {"noc": "SCSO", "short_name": "700"},
                   "SN700": {"noc": "SCSO", "short_name": "N700"}, "S70": {"noc": "SCSO", "short_name": "70"}},
        "trips": {
            "m1": {"route_id": "M10", "service_id": "MXSUN"},
            "m2": {"route_id": "M10", "service_id": "MXSUN"},
            "s1": {"route_id": "S700", "service_id": "SSUN"},
            "s2": {"route_id": "S700", "service_id": "SSUN"},
            "s3": {"route_id": "S700", "service_id": "SSUN"},
            "n1": {"route_id": "SN700", "service_id": "SSUN"},
            "b1": {"route_id": "S70", "service_id": "S70DAYS"},
        },
        "calendar": {
            "MXSUN": _cal("20261227", "20270101", sunday="1"),
            "SSUN": _cal("20261127", "20270827", sunday="1"),
        },
        "calendar_dates": {
            "MXSUN": {"20261228": "1", "20270101": "0"},
            "SSUN": {"20261226": "0"},
            "S70DAYS": {"20261226": "1", "20261227": "1"},
        },
        "stop_times": {},
    }


METR_NYD = {"id": "metr-nyd", "kind": "run_like", "noc": "METR", "date": "20270101", "like_date": "20261227",
            "max_share": 0.25, "summary": "Metrobus runs a Sunday service.", "url": "u"}
SCSO_BOXING = {"id": "scso-boxing", "kind": "run_like", "noc": "SCSO", "date": "20261226", "like_date": "20261227",
               "except_routes": ["N700"], "max_share": 0.25, "summary": "Stagecoach runs a Sunday service.",
               "url": "u"}
SCSO_EVE = {"id": "scso-eve", "kind": "notice", "noc": "SCSO", "date": "20261224", "like_date": "20261227",
            "max_share": 0.25, "summary": "Stagecoach's Christmas Eve times are not in its data.", "url": "u"}


def _runs(tt, sid, stamp):
    return tc._runs(tt["calendar"].get(sid), tt["calendar_dates"].get(sid, {}), stamp)


def test_metrobus_runs_its_sunday_service_on_new_years_day():
    tt = _timetable()
    rows = tc.apply(tt, [METR_NYD])
    assert _runs(tt, "MXSUN", "20270101")
    assert _runs(tt, "MXSUN", "20261227") and not _runs(tt, "MXSUN", "20261229")   # other days alone
    assert [(r["date"], r["noc"], r["services"], r["trips"]) for r in rows] == [("20270101", "METR", 1, 2)]


def test_stagecoach_boxing_day_runs_sunday_buses_but_not_the_overnight_route():
    tt = _timetable()
    rows = tc.apply(tt, [SCSO_BOXING])
    assert _runs(tt, "SSUN", "20261226")
    night = tt["trips"]["n1"]["service_id"]
    assert night != "SSUN", "the N700 is moved to its own copy of the calendar"
    assert not _runs(tt, night, "20261226")
    for day in ("20261227", "20261220", "20270103", "20261229"):   # the copy runs exactly as before
        assert _runs(tt, night, day) == _runs(tt, "SSUN", day)
    assert {t["service_id"] for k, t in tt["trips"].items() if k.startswith("s")} == {"SSUN"}
    assert [(r["date"], r["noc"], r["services"], r["trips"]) for r in rows] == [("20261226", "SCSO", 1, 3)]


SCSO_NYE = {"id": "scso-nye", "kind": "run_like", "noc": "SCSO", "date": "20261231", "like_date": "20270103",
            "only_routes": ["700", "N700"], "max_share": 0.25,
            "summary": "Stagecoach runs a Saturday service on the 700.", "url": "u"}


def test_a_route_limited_day_runs_only_the_named_routes():
    """31 December 2026: Stagecoach's page gives the Worthing area a Saturday
    service, N700 included, but its data has no 700, N700 or 701 that day while
    other Stagecoach routes run. The operator as a whole is above max_share, so
    only the named routes are measured and moved."""
    tt = _timetable()
    tt["routes"]["S9"] = {"noc": "SCSO", "short_name": "9"}
    for t in ("x1", "x2", "x3", "x4", "x5", "x6", "x7", "x8"):   # a busy route sharing the calendar
        tt["trips"][t] = {"route_id": "S9", "service_id": "SSUN"}
    tt["trips"]["x0"] = {"route_id": "S9", "service_id": "S9DAYS"}
    tt["calendar_dates"]["S9DAYS"] = {"20261231": "1", "20270103": "1"}
    rows = tc.apply(tt, [SCSO_NYE])
    assert _runs(tt, "SSUN", "20261231")
    assert {tt["trips"][t]["service_id"] for t in ("s1", "s2", "s3", "n1")} == {"SSUN"}
    other = tt["trips"]["x1"]["service_id"]
    assert other != "SSUN" and not _runs(tt, other, "20261231"), "route 9 is moved off the day"
    for day in ("20270103", "20261220", "20261226"):
        assert _runs(tt, other, day) == _runs(tt, "SSUN", day)
    assert [(r["date"], r["noc"], r["services"], r["trips"]) for r in rows] == [("20261231", "SCSO", 1, 4)]


def test_a_notice_changes_nothing_and_is_recorded_for_the_board():
    tt = _timetable()
    before = copy.deepcopy(tt)
    rows = tc.apply(tt, [SCSO_EVE])
    assert tt == before
    assert [(r["date"], r["id"], r["noc"], r["services"], r["trips"]) for r in rows] == \
        [("20261224", "scso-eve", "SCSO", 0, 0)]


def test_a_day_the_operator_has_fixed_is_left_alone():
    tt = _timetable()
    tt["calendar_dates"]["MXSUN"]["20270101"] = "1"        # the feed now runs New Year's Day
    tt["calendar_dates"]["SSUN"]["20261226"] = "1"         # and Boxing Day
    tt["calendar_dates"]["SSUN"]["20261224"] = "1"         # and Christmas Eve
    before = copy.deepcopy(tt)
    assert tc.apply(tt, [METR_NYD, SCSO_BOXING, SCSO_EVE]) == []
    assert tt == before


def test_the_board_names_an_operator_that_normally_serves_the_stop_even_with_no_buses_today():
    from api import main

    class TT:
        corrections = {"20261224": [{"date": "20261224", "id": "scso-eve", "noc": "SCSO",
                                     "summary": "Stagecoach's Christmas Eve times are not in its data.", "url": "u"}]}

    here = [{"service": "700", "operator": "SCSO"}]
    note = main._correction_note(TT(), date(2026, 12, 24), [], here)
    assert note["timetable_correction"]["summary"].startswith("Stagecoach")
    assert main._correction_note(TT(), date(2026, 12, 24), [], [{"service": "7", "operator": "BHBC"}]) == {}
    assert main._correction_note(TT(), date(2026, 12, 24), []) == {}


def test_a_twin_calendar_never_takes_an_id_already_in_use():
    """The copy for held-back routes was named service~entry. A calendar already
    using that name, on another route, was overwritten and lost its own days."""
    tt = _timetable()
    clash = "SSUN~scso-boxing"
    tt["routes"]["S10"] = {"noc": "SCSO", "short_name": "10"}
    tt["trips"]["c1"] = {"route_id": "S10", "service_id": clash}
    tt["calendar"][clash] = _cal("20261127", "20270827")
    tt["calendar_dates"][clash] = {"20270104": "1"}
    tc.apply(tt, [SCSO_BOXING])
    assert tt["calendar_dates"][clash] == {"20270104": "1"}, "the other route's calendar is untouched"
    assert tt["trips"]["c1"]["service_id"] == clash
    night = tt["trips"]["n1"]["service_id"]
    assert night not in ("SSUN", clash) and not _runs(tt, night, "20261226")


def test_a_day_already_partly_in_the_data_gets_no_second_copy_of_its_journeys():
    """At exactly the stand-down share the rule stays on, and used to add every
    journey of the reference day, so one already in the data for the day ran
    twice (two buses at 25:00)."""
    tt = {"routes": {"R7": {"noc": "SCSO", "short_name": "700"}},
          "trips": {f"s{i}": {"route_id": "R7", "service_id": "SAT"} for i in range(4)},
          "calendar": {"SAT": _cal("20261127", "20270827", saturday="1")},
          "calendar_dates": {"EVE": {"20261231": "1"}},
          "stop_times": {"STOP_A": [(6 * 3600 + i * 3600, f"s{i}", 1) for i in range(3)] + [(25 * 3600, "s3", 1)]}}
    tt["trips"]["e1"] = {"route_id": "R7", "service_id": "EVE"}
    tt["stop_times"]["STOP_A"].append((25 * 3600, "e1", 1))
    entry = {"id": "nye", "kind": "run_like", "noc": "SCSO", "date": "20261231", "like_date": "20270102",
             "only_routes": ["700"], "max_share": 0.25, "summary": "s", "url": "u"}
    tc.apply(tt, [entry])
    at_25 = [tid for secs, tid, *_ in tt["stop_times"]["STOP_A"] if secs == 25 * 3600
             and _runs(tt, tt["trips"][tid]["service_id"], "20261231")]
    assert len(at_25) == 1, f"two buses at 25:00 on New Year's Eve: {at_25}"
    on_day = [t for t, trip in tt["trips"].items() if _runs(tt, trip["service_id"], "20261231")]
    assert sorted(on_day) == ["e1", "s0", "s1", "s2"], "the three missing journeys are added, no more"
