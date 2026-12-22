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

Checked again 22 December 2026, days the data fills with the wrong buses:

* Compass: no buses on Christmas Day or Boxing Day, yet its data runs Sunday's
  47 and 52 on both (`no_service`); Christmas Eve and New Year's Eve are school
  holiday weekdays, yet its data has only Sunday's 37, 37B, 47 and 52 (`run_like`
  with `instead_of`, and `last_buses` for Christmas Eve's early finish).
* Stagecoach South: an older weekday timetable for the 63 and 70, replaced
  before Christmas, was taken for a Christmas Day service and put back.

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


# ── Days filled with the wrong buses (checked 22 December 2026) ──────────────

def _compass():
    """Compass's Sunday 47 runs on Christmas Day by mistake, from a calendar it
    shares here with another operator's bus; its weekday 47 is a longer list."""
    weekday = {"monday": "1", "tuesday": "1", "wednesday": "1", "thursday": "1", "friday": "1"}
    h = 3600
    tt = {
        "routes": {"C47": {"noc": "COMT", "short_name": "47"}, "C16": {"noc": "COMT", "short_name": "16"},
                   "O1": {"noc": "OTHR", "short_name": "1"}},
        "trips": {"sun1": {"route_id": "C47", "service_id": "SUN", "headsign": "East Saltdean"},
                  "sun2": {"route_id": "C47", "service_id": "SUN", "headsign": "East Saltdean"},
                  "oth1": {"route_id": "O1", "service_id": "SUN", "headsign": "Elsewhere"},
                  "wk16": {"route_id": "C16", "service_id": "WK", "headsign": "Worthing"},
                  **{f"wk{n}": {"route_id": "C47", "service_id": "WK", "headsign": "East Saltdean"}
                     for n in (19, 20, 21, 22)}},
        "calendar": {"SUN": _cal("20261122", "20270922", sunday="1"),
                     "WK": _cal("20261122", "20270922", **weekday)},
        "calendar_dates": {"SUN": {d: "1" for d in ("20261224", "20261225", "20261226")},
                           "WK": {d: "0" for d in ("20261224", "20261225")}},
        "stop_times": {"HOVE": [(9 * h, "sun1", 1, 1), (15 * h, "sun2", 1, 1), (9 * h, "oth1", 1, 1),
                                (7 * h, "wk16", 1, 1)]
                       + [(n * h + 1200, f"wk{n}", 1, 1) for n in (19, 20, 21, 22)],
                       "STATION": [(n * h + 3000, f"wk{n}", 2, 1) for n in (19, 20, 21, 22)],
                       "SALTDEAN": [(n * h + 5000, f"wk{n}", 3, 1) for n in (19, 20, 21, 22)]},
    }
    return tt


COMT_NONE = {"id": "comt-none", "kind": "no_service", "noc": "COMT", "dates": ["20261225", "20261226"],
             "like_date": "20261227", "summary": "Compass runs no buses today.", "url": "u"}
COMT_EVE = {"id": "comt-eve", "kind": "run_like", "noc": "COMT", "date": "20261224", "like_date": "20270218",
            "instead_of": "20261227", "max_share": 0.25, "summary": "Compass runs a school holiday service.",
            "url": "u", "last_buses": [{"route": "47", "from": "HOVE", "time": "21:20", "ends_at": "STATION",
                                        "headsign": "Brighton Station"}]}


def _on(tt, day, noc="COMT"):
    """The operator's journeys on the day."""
    return sorted(t for t, trip in tt["trips"].items()
                  if tt["routes"][trip["route_id"]]["noc"] == noc and _runs(tt, trip["service_id"], day))


def test_buses_the_operator_says_do_not_run_come_off_christmas_day():
    tt = _compass()
    assert _on(tt, "20261225") == ["sun1", "sun2"], "the fault: Sunday's buses on Christmas Day"
    rows = tc.apply(tt, [COMT_NONE])
    assert _on(tt, "20261225") == _on(tt, "20261226") == []
    assert _on(tt, "20261227") == ["sun1", "sun2"], "Sunday itself is unchanged"
    for day in ("20261225", "20261226", "20261227"):
        assert _on(tt, day, "OTHR") == ["oth1"], "another operator's bus on the same calendar still runs"
    assert [(r["date"], r["noc"], r["trips"]) for r in rows] == [("20261225", "COMT", 2), ("20261226", "COMT", 2)]


def test_a_christmas_day_timetable_of_its_own_is_left_alone():
    """The sign of the fault is that every bus that day is a Sunday bus. One
    that is not means the operator has given the day its own timetable."""
    tt = _compass()
    tt["trips"]["xmas"] = {"route_id": "C47", "service_id": "XMAS", "headsign": "East Saltdean"}
    tt["calendar_dates"]["XMAS"] = {"20261225": "1"}
    tt["stop_times"]["HOVE"].append((10 * 3600, "xmas", 1, 1))
    rows = tc.apply(tt, [COMT_NONE])
    assert _on(tt, "20261225") == ["sun1", "sun2", "xmas"]
    assert _on(tt, "20261226") == [], "Boxing Day still shows the fault, so it is still corrected"
    assert [r["date"] for r in rows] == ["20261226"]


def test_a_weekday_given_sundays_buses_runs_the_holiday_weekday_up_to_the_last_buses():
    """Christmas Eve 2026: Compass's data has Sunday's buses, its page a school
    holiday service whose last 47 from West Hove, 21:20, stops short."""
    tt = _compass()
    rows = tc.apply(tt, [COMT_EVE])
    on = _on(tt, "20261224")
    assert not {"sun1", "sun2"} & set(on), "Sunday's buses are off"
    assert {"wk16", "wk19", "wk20"} <= set(on)
    assert not {"wk21", "wk22"} & set(on), "the 22:20 does not run, nor the 21:20 beyond Brighton Station"
    (short,) = set(on) - {"wk16", "wk19", "wk20"}
    calls = sorted((e[2], stop, e[0]) for stop, es in tt["stop_times"].items() for e in es if e[1] == short)
    assert calls == [(1, "HOVE", 21 * 3600 + 1200), (2, "STATION", 21 * 3600 + 3000)]
    assert tt["trips"][short]["headsign"] == "Brighton Station" and tt["trips"][short]["route_id"] == "C47"
    assert _on(tt, "20270218") == ["wk16", "wk19", "wk20", "wk21", "wk22"], "the reference day keeps every bus"
    assert tt["trips"]["wk21"]["headsign"] == "East Saltdean"
    assert _on(tt, "20261227") == ["sun1", "sun2"] and _on(tt, "20261224", "OTHR") == ["oth1"]
    assert [(r["date"], r["noc"], r["trips"]) for r in rows] == [("20261224", "COMT", 4)]


def test_a_christmas_eve_the_operator_has_fixed_is_left_alone():
    tt = _compass()
    tt["calendar_dates"]["WK"]["20261224"] = "1"
    tt["calendar_dates"]["SUN"]["20261224"] = "0"
    before = copy.deepcopy(tt)
    assert tc.apply(tt, [COMT_EVE]) == []
    assert tt == before


def test_nothing_comes_off_when_there_is_no_reference_day_to_put_in_its_place():
    tt = _compass()
    before = copy.deepcopy(tt)
    assert tc.apply(tt, [{**COMT_EVE, "like_date": "20280218"}]) == []
    assert tt == before


def test_two_routes_of_one_number_are_told_apart_by_their_id():
    """Stagecoach South has three routes numbered 700. On New Year's Eve the one
    through Worthing runs a full Saturday; the one through Bognor Regis does not."""
    tt = _timetable()
    tt["routes"]["S700B"] = {"noc": "SCSO", "short_name": "700"}
    tt["trips"]["bog"] = {"route_id": "S700B", "service_id": "SSUN"}
    entry = {k: v for k, v in SCSO_NYE.items() if k != "only_routes"}
    tc.apply(tt, [{**entry, "only_routes": ["N700"], "only_route_ids": ["S700"]}])
    assert _on(tt, "20261231", "SCSO") == ["n1", "s1", "s2", "s3"]
    assert "bog" in _on(tt, "20270103", "SCSO")


def test_a_calendar_shared_with_another_operator_runs_only_the_named_operators_buses():
    """The national file gives operators with the same days one calendar. It
    used to be passed over whole, so the 700's journeys on it stayed missing."""
    tt = _timetable()
    tt["routes"]["C16"] = {"noc": "COMT", "short_name": "16"}
    tt["trips"]["c1"] = {"route_id": "C16", "service_id": "SSUN"}
    tc.apply(tt, [SCSO_BOXING])
    assert {"s1", "s2", "s3"} <= set(_on(tt, "20261226", "SCSO"))
    assert _on(tt, "20261226", "COMT") == [] and _on(tt, "20261227", "COMT") == ["c1"]


def test_a_weekday_timetable_replaced_before_christmas_is_not_a_christmas_day_service():
    """Stagecoach's old weekday 63 and 70 (22 December to 2 January) had every
    weekday taken out when a new one replaced it. That left it no running day,
    like a service that runs only on Christmas Day, and the correction put 25
    December and 1 January back: 52 buses a day that do not run."""
    entry = next(e for e in tc.load() if e["kind"] == "restore_only_day")
    calendar = {"OLD": _cal("20261222", "20270102", monday="1", tuesday="1", wednesday="1", thursday="1", friday="1"),
                "XMAS": _cal("20261220", "20261226", friday="1"),
                "NYD": _cal("20261231", "20270102", monday="1", friday="1")}
    weekdays = ("20261222", "20261223", "20261224", "20261225", "20261228", "20261229", "20261230", "20261231", "20270101")
    dates = {"OLD": {d: "0" for d in weekdays}, "XMAS": {"20261225": "0"}, "NYD": {"20270101": "0"}}
    changed = tc.restore_only_day(calendar, dates, entry)
    assert sorted(changed) == [("NYD", "20270101"), ("XMAS", "20261225")]
    assert dates["OLD"] == {d: "0" for d in weekdays}


def test_a_day_an_operator_does_not_run_is_no_reason_to_refuse_the_build():
    """The release check wants every main operator on each of the next 14 days.
    Taking Compass's wrong buses off Christmas Day would have failed it, and the
    site would have gone on showing them."""
    import check_timetable
    none = [e for e in tc.load() if e["kind"] == "no_service"]
    assert none, "nothing to check"
    for e in none:
        if e["noc"] in check_timetable.REQUIRED:
            days = {date(int(d[:4]), int(d[4:6]), int(d[6:])) for d in e["dates"]}
            assert days <= check_timetable.EXPECTED_GAPS.get(e["noc"], set()), e["id"]
    assert date(2027, 1, 1) in check_timetable.EXPECTED_GAPS.get("SCSO", set()), \
        "Stagecoach's New Year's Day timetables are not in the data, so a build without them is no worse"
    assert date(2026, 12, 31) not in check_timetable.EXPECTED_GAPS.get("SCSO", set())
