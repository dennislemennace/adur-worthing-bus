"""Which figure speaks for a stretch of the delay map: one winner per slot,
chosen from traversals the current timetable still promises."""
from datetime import date, timedelta
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "tests"))

from test_process_snapshots import DAY, monkeypatch_module, tt  # noqa: E402,F401

import delay_selection as sel  # noqa: E402

FLOOR = {"journeys": 30, "distinct_days": 5}


def _westbound(tt):
    import process_snapshots as ps
    schedule = ps.record_schedule(tt, DAY)
    pattern_id, pattern = next((k, p) for k, p in schedule["patterns"].items() if p["direction"] == "westbound")
    return pattern_id, pattern


def rows_for(pattern_id, pattern, day, version, trip_id, start, i=0, j=10, section=600, late=(120, 240),
             operator="SCSO", service="700"):
    """One declared journey over the timing points i and j of a fixture pattern."""
    from observation_contract import service_origin
    base = service_origin(day)
    out = []
    for order, (k, scheduled, lateness) in enumerate(((i, start, late[0]), (j, start + section, late[1]))):
        epoch = base + scheduled + lateness
        out.append({"day": day, "trip_id": trip_id, "operator": operator, "service": service,
                    "route_pattern": pattern_id, "direction": pattern["direction"], "atco": pattern["atcos"][k],
                    "stop_name": f"Stop {k}", "stop_index": k, "timing_point_order": order,
                    "timepoint": 1, "estimated": False, "match": "declared", "vehicle": f"V{trip_id}",
                    "scheduled_secs": scheduled, "observed_secs": scheduled + lateness,
                    "scheduled_epoch": base + scheduled, "observed_epoch": epoch,
                    "lateness_secs": lateness, "observed_interval_epoch": [epoch, epoch + 30],
                    "quality_flags": [], "source_reports": [{"object": "rt/x.pb", "sha256": "a" * 64}],
                    "data_version": version, "method_version": 7, "source_file_sha256": "b" * 64})
    return out


def weekday_rows(pattern_id, pattern, days, per_day, version="build-1", late=(120, 240)):
    rows = []
    for n, day in enumerate(days):
        for k in range(per_day):
            start = 36000 + 600 * k          # the fixture's 10:00, 10:10, ... departures
            rows += rows_for(pattern_id, pattern, day, version, f"W{n}-{k}", start, late=late)
    return rows


def map_doc(tt, tmp_path, rows, day=DAY, **kw):
    from build_delay_hotspots import build_hotspots, build_map
    result = build_hotspots(rows, {})
    build_map(result, tt, day, tmp_path, **kw)
    return json.loads((tmp_path / "hotspot-map-700-SCSO.json").read_text())


def stretch_of(doc, pattern, i=0, j=10):
    return next(s for s in doc["stretches"] if (s["from_atco"], s["to_atco"]) == (pattern["atcos"][i], pattern["atcos"][j]))


SIX_WEEKDAYS = ["2026-09-04", "2026-09-07", "2026-09-08", "2026-09-09", "2026-09-10", "2026-09-11"]


def test_a_newer_weekend_observation_cannot_hide_a_weekday_figure(tt, tmp_path):
    pattern_id, pattern = _westbound(tt)
    rows = weekday_rows(pattern_id, pattern, SIX_WEEKDAYS, 6)          # 36 journeys over six weekdays
    # One weekend journey the day after, from another timetable build: a different era.
    rows += rows_for(pattern_id, pattern, "2026-09-12", "build-2", "SAT", 36000, section=660)
    doc = map_doc(tt, tmp_path, rows)
    stretch = stretch_of(doc, pattern)
    got = sel.resolve(doc, stretch["id"], {"day_type": "weekday", "resolution": "period", "period": "10-16"})
    assert got["kind"] == "direct", got
    assert got["cell"]["journeys"] == 36 and got["cell"]["distinct_days"] == 6


def test_the_same_winner_whatever_the_order_of_the_input(tt, tmp_path):
    pattern_id, pattern = _westbound(tt)
    rows = weekday_rows(pattern_id, pattern, SIX_WEEKDAYS, 6)
    rows += rows_for(pattern_id, pattern, "2026-09-12", "build-2", "SAT", 36000, section=660)
    a = map_doc(tt, tmp_path / "a", rows)
    b = map_doc(tt, tmp_path / "b", list(reversed(rows)))
    assert a["cells"] == b["cells"]


# ── The rules, one at a time, on synthetic traversals ─────────────────────

def leg(day, trip, gained=60, pattern="P", i=0, j=10, era="e1", family=5, start=36000, duration=600,
        operator="SCSO", version="b1", entry_hour=None):
    from observation_contract import service_origin
    entry = service_origin(day) + start + 120
    if entry_hour is not None:
        entry = service_origin(day) + entry_hour * 3600 + 120
    return {"day": day, "trip_id": trip, "journey_id": [day, trip, operator], "operator": operator,
            "route_pattern": pattern, "from_sequence": i, "to_sequence": j, "schedule_era": era,
            "method_family": family, "method_version": 7, "data_version": version,
            "gained_secs": gained, "entry_epoch": entry, "scheduled_depart_secs": start,
            "scheduled_secs": duration, "day_type": sel.day_type(day)}


def days_back(n, to=date(2026, 12, 18), weekdays_only=True):
    out, d = [], to
    while len(out) < n:
        if not weekdays_only or d.weekday() < 5:
            out.append(d.isoformat())
        d -= timedelta(days=1)
    return out


def sample(journeys, days, **kw):
    ds = days_back(days)
    return [leg(ds[k % days], f"T{k}", **kw) for k in range(journeys)]


MAP_DAY = date(2026, 12, 18)


@pytest.mark.parametrize("journeys,days,ok", [(29, 10, False), (50, 4, False), (30, 5, True)])
def test_thirty_journeys_on_five_dates_is_the_floor(journeys, days, ok):
    assert sel.choose(sample(journeys, days), FLOOR, MAP_DAY)["sample_sufficient"] is ok


def test_the_same_journey_twice_counts_once_and_leaves_the_median_alone():
    legs = sample(30, 5, gained=60)
    again = [dict(l, data_version="b2", gained_secs=9999) for l in legs[:10]]   # a second build carrying them
    got = sel.choose(legs + again, FLOOR, MAP_DAY)
    assert got["journeys"] == 30 and got["median_gained_secs"] == 60 and got["duplicates_dropped"] == 10


def test_the_winner_does_not_depend_on_the_order():
    legs = sample(30, 5, era="e1") + sample(30, 5, era="e2", gained=200)
    a, b = sel.choose(legs, FLOOR, MAP_DAY), sel.choose(list(reversed(legs)), FLOOR, MAP_DAY)
    assert (a["candidate_id"], a["median_gained_secs"]) == (b["candidate_id"], b["median_gained_secs"])


def test_two_qualifying_variants_in_different_bands_are_flagged_not_mixed():
    legs = sample(30, 5, pattern="A", gained=30) + sample(30, 5, pattern="B", gained=200)
    got = sel.choose(legs, FLOOR, MAP_DAY)
    assert got["variant_conflict"] == ["green", "red"]
    assert got["median_gained_secs"] in (30, 200) and got["journeys"] == 30


def test_eras_pool_only_within_one_pattern_and_call_pair_and_method_family():
    pooled = sample(15, 5, era="e1") + [dict(l, trip_id=l["trip_id"] + "b", schedule_era="e2")
                                         for l in sample(15, 5)]
    got = sel.choose(pooled, FLOOR, MAP_DAY)
    assert got["sample_sufficient"] and got["selection"] == "pooled_eras" and got["eras_pooled"] == 2
    for apart in ({"i": 0, "j": 20}, {"pattern": "Q"}, {"family": 8}):
        split = sample(15, 5) + [dict(leg(l["day"], l["trip_id"] + "b", **apart)) for l in sample(15, 5)]
        assert not sel.choose(split, FLOOR, MAP_DAY)["sample_sufficient"], apart


def test_a_changed_promise_does_not_count_today():
    promises = {sel.promise_key("P", 0, 10, "weekday", 36000, 600)}
    assert sel.eligibility(leg("2026-12-16", "T"), promises) is None
    assert sel.eligibility(leg("2026-12-16", "T", duration=660), promises) == "no_current_promise"
    assert sel.eligibility(leg("2026-12-16", "T", start=36600), promises) == "no_current_promise"
    assert sel.eligibility(leg("2026-12-16", "T", i=0, j=20), promises) == "no_current_promise"


def test_a_late_bus_is_never_moved_to_an_easier_period():
    promises = {sel.promise_key("P", 0, 10, "weekday", 9 * 3600 + 3000, 600)}      # due 09:50
    late = leg("2026-12-16", "T", start=9 * 3600 + 3000, entry_hour=10)            # entered at 10:02
    assert sel.eligibility(late, promises) == "scheduled_and_observed_period_differ"


def test_after_midnight_times_keep_their_service_day_and_their_clock_hour():
    # 24:50 on the Friday's timetable is 00:50 on Saturday morning: Friday's weekday service, "other".
    promises = {sel.promise_key("P", 0, 10, "weekday", 24 * 3600 + 3000, 600)}
    friday = leg("2026-12-18", "N", start=24 * 3600 + 3000)
    assert friday["day_type"] == "weekday"
    assert sel.eligibility(friday, promises) is None
    assert sel.period_of_hour((24 * 3600 + 3000) // 3600) == "other"


@pytest.mark.parametrize("day,hour", [("2026-03-29", 9), ("2026-10-25", 9)])   # spring forward, fall back
def test_observed_entry_reads_the_london_clock_across_both_clock_changes(day, hour):
    from observation_contract import service_origin
    from datetime import datetime
    from observation_contract import LONDON
    epoch = datetime(*map(int, day.split("-")), hour, 5, tzinfo=LONDON).timestamp()
    assert sel.entry_period(epoch) == "08-10"
    assert service_origin(day) <= epoch


def test_windows_are_calendar_days_and_the_shortest_that_reaches_the_floor_is_used():
    recent = [leg(d, f"R{d}-{n}") for d in days_back(5) for n in range(6)]          # 30 over 5 recent days
    assert sel.choose(recent, FLOOR, MAP_DAY)["window_days"] == 63
    old = MAP_DAY - timedelta(days=63)            # just outside 63 days, inside 90
    thin = [leg(d, f"R{d}-{n}") for d in days_back(4) for n in range(6)] + \
        [leg(old.isoformat(), f"O{n}") for n in range(6)]
    got = sel.choose(thin, FLOOR, MAP_DAY)
    assert got["window_days"] == 90 and got["sample_sufficient"]
    edge = MAP_DAY - timedelta(days=62)           # the first day inside 63
    inside = [leg(d, f"R{d}-{n}") for d in days_back(4) for n in range(6)] + \
        [leg(edge.isoformat(), f"E{n}") for n in range(6)]
    assert sel.choose(inside, FLOOR, MAP_DAY)["window_days"] == 63


def test_older_evidence_alone_is_flagged_and_never_coloured_as_current():
    old = [leg((MAP_DAY - timedelta(days=40 + d)).isoformat(), f"O{d}-{n}") for d in range(5) for n in range(6)]
    got = sel.choose(old, FLOOR, MAP_DAY)
    assert got["sample_sufficient"] and got.get("historical_only") is True


def test_two_operators_on_one_route_number_stay_apart(tt, tmp_path):
    pattern_id, pattern = _westbound(tt)
    rows = weekday_rows(pattern_id, pattern, SIX_WEEKDAYS, 6)
    other = [dict(r, operator="BHBC", trip_id="X" + r["trip_id"], vehicle="X" + r["vehicle"])
             for r in weekday_rows(pattern_id, pattern, SIX_WEEKDAYS, 6, late=(0, 900))]
    from build_delay_hotspots import build_hotspots, build_map
    build_map(build_hotspots(rows + other, {}), tt, DAY, tmp_path)
    doc = json.loads((tmp_path / "hotspot-map-700-SCSO.json").read_text())
    s = stretch_of(doc, pattern)
    got = sel.resolve(doc, s["id"], {"day_type": "weekday", "resolution": "period", "period": "10-16"})
    assert got["cell"]["median_gained_secs"] == 120 and got["cell"]["journeys"] == 36


def test_context_is_a_whole_day_figure_and_never_a_period_one(tt, tmp_path):
    pattern_id, pattern = _westbound(tt)
    doc = map_doc(tt, tmp_path, weekday_rows(pattern_id, pattern, SIX_WEEKDAYS, 6), context=True)
    s = stretch_of(doc, pattern)
    ctx = [c for c in doc["context_cells"] if c["stretch"] == s["id"]]
    assert len(ctx) == 1 and ctx[0]["resolution"] == "day" and ctx[0]["latest"] is False
    assert not any(c["resolution"] == "day" for c in doc["cells"])
    # An old reader keeps only `cells`: it never sees the context.
    legacy = sel.legacy_cell_for(doc, s["id"], {"day_type": "weekday", "resolution": "period", "period": "08-10"})
    assert legacy is None


CASES = json.loads((ROOT / "tests" / "fixtures" / "delay_selection_cases.json").read_text())


@pytest.mark.parametrize("case", CASES["cases"], ids=lambda c: c["name"])
def test_python_resolves_the_shared_cases_as_app_js_does(case):
    # tests/test_delay_selection.mjs runs the same cases through app.js delayResolve.
    got = sel.resolve(CASES["docs"][case["doc"]], case["stretch"], case["slot"])
    assert got["kind"] == case["kind"]
    assert (got["cell"] or {}).get("id") == case["cell"]
    assert (got["context"] or {}).get("id") == case["context"]


def test_the_published_map_check_refuses_context_passed_off_as_a_period_figure():
    import check_published as checks
    stretch = {"id": "S", "geometry": [[50.8, -0.3], [50.81, -0.3]]}
    good = {"floor": FLOOR, "selection_version": 2, "stretches": [stretch],
            "cells": [{"stretch": "S", "resolution": "period", "period": "08-10", "day_type": "weekday",
                       "winner": True, "journeys": 40, "distinct_days": 6, "sample_sufficient": True}],
            "context_cells": [{"stretch": "S", "resolution": "day", "day_type": "weekday", "latest": False,
                               "journeys": 90, "distinct_days": 9, "sample_sufficient": True}]}

    def problems(doc):
        fails = checks.Failures()
        checks.check_hotspot_map(doc, "m.json", fails)
        return fails.items

    assert not problems(good)
    in_cells = json.loads(json.dumps(good))
    in_cells["cells"].append(dict(good["context_cells"][0], winner=True))
    assert problems(in_cells)
    overclaim = json.loads(json.dumps(good))
    overclaim["context_cells"][0]["distinct_days"] = 3
    assert problems(overclaim)
    nowhere = json.loads(json.dumps(good))
    nowhere["context_cells"][0]["stretch"] = "elsewhere"
    assert problems(nowhere)
    twice = json.loads(json.dumps(good))
    twice["cells"].append(dict(good["cells"][0], journeys=31))
    assert problems(twice)


def test_a_built_map_passes_the_publication_check(tt, tmp_path):
    import check_published as checks
    pattern_id, pattern = _westbound(tt)
    rows = weekday_rows(pattern_id, pattern, SIX_WEEKDAYS, 6)
    rows += rows_for(pattern_id, pattern, "2026-09-12", "build-2", "SAT", 36000, section=660)
    doc = map_doc(tt, tmp_path, rows, context=True)
    fails = checks.Failures()
    raw = (tmp_path / "hotspot-map-700-SCSO.json").read_bytes()
    checks.check_hotspot_map(doc, "hotspot-map-700-SCSO.json", fails, raw=raw)
    assert fails.items == []


def test_ward_figures_count_only_a_current_direct_figure():
    from build_ward_delays import counted_cell
    base = {"stretch": "S", "resolution": "period", "period": "08-10", "day_type": "weekday",
            "winner": True, "latest": True, "journeys": 40, "distinct_days": 8, "median_gained_secs": 90}
    doc = {"floor": FLOOR, "selection_version": 2,
           "cells": [dict(base, historical_only=True, sample_sufficient=False)],
           "context_cells": [dict(base, resolution="day", latest=False, winner=None, sample_sufficient=True)]}
    assert counted_cell(doc, "S", "weekday", "08-10", FLOOR) is None      # older evidence, and context: neither
    doc["cells"] = [dict(base, sample_sufficient=True)]
    assert counted_cell(doc, "S", "weekday", "08-10", FLOOR)["journeys"] == 40


# ── The recording box: each day against the box it was recorded with ──────

class _Stops:
    def __init__(self, stops):
        self.stops = stops


WEST = _Stops({"4400WO0013": {"lat": 50.831919, "lon": -0.421517},     # Tesco, Durrington
               "4400WO0306": {"lat": 50.8160159, "lon": -0.4299886},  # Aldsworth Avenue
               "4400WO0528": {"lat": 50.834006, "lon": -0.423615},    # Adelaide Close
               "4400WO0284": {"lat": 50.8136577, "lon": -0.4007123},  # Wallace Avenue: already inside
               "far": {"lat": 50.83, "lon": -0.44}})


def test_the_usual_box_leaves_the_western_stops_out(monkeypatch):
    import process_snapshots as ps
    monkeypatch.delenv("RECORD_BBOX", raising=False)
    assert set(ps.stops_in_box(WEST)) == {"4400WO0284"}
    assert (ps.BOX_MIN_LON, ps.BOX_MAX_LON, ps.BOX_MIN_LAT, ps.BOX_MAX_LAT) == \
        (sel.RECORDING_BOX["west"], sel.RECORDING_BOX["east"], sel.RECORDING_BOX["south"], sel.RECORDING_BOX["north"])


def test_a_pilot_box_applies_from_its_date_and_old_days_keep_their_own(monkeypatch):
    import process_snapshots as ps
    monkeypatch.setenv("RECORD_BBOX", "-0.435,50.78,-0.10,50.87")
    monkeypatch.setenv("RECORD_BBOX_FROM", "2027-01-10")
    assert set(ps.stops_in_box(WEST, date(2027, 1, 10))) == {"4400WO0013", "4400WO0306", "4400WO0528", "4400WO0284"}
    assert set(ps.stops_in_box(WEST, date(2027, 1, 9))) == {"4400WO0284"}, "an old day took the new box"
    assert ps.recording_box(date(2027, 1, 10))["west"] == -0.435


@pytest.mark.parametrize("bad", ["-0.40,50.78,-0.10,50.87", "-0.6,50.78,-0.10,50.87", "nonsense"])
def test_a_pilot_box_that_does_not_only_widen_is_ignored(monkeypatch, bad):
    import process_snapshots as ps
    monkeypatch.setenv("RECORD_BBOX", bad)
    monkeypatch.setenv("RECORD_BBOX_FROM", "2027-01-10")
    assert set(ps.stops_in_box(WEST, date(2027, 2, 1))) == {"4400WO0284"}


def test_a_pilot_box_needs_its_start_date(monkeypatch):
    import process_snapshots as ps
    monkeypatch.setenv("RECORD_BBOX", "-0.435,50.78,-0.10,50.87")
    monkeypatch.delenv("RECORD_BBOX_FROM", raising=False)
    assert set(ps.stops_in_box(WEST, date(2027, 2, 1))) == {"4400WO0284"}


# ── Three switches, each off by default; native-only without them ─────────

def _build(tt, tmp_path, rows, **kw):
    from build_delay_hotspots import build_hotspots, build_map
    build_map(build_hotspots(rows, {}), tt, DAY, tmp_path, **kw)
    return json.loads((tmp_path / "hotspot-map-700-SCSO.json").read_text())


def test_without_its_switch_no_context_is_written(tt, tmp_path):
    pattern_id, pattern = _westbound(tt)
    doc = _build(tt, tmp_path, weekday_rows(pattern_id, pattern, SIX_WEEKDAYS, 6))
    assert doc.get("context_cells", []) == []
    with_context = _build(tt, tmp_path / "c", weekday_rows(pattern_id, pattern, SIX_WEEKDAYS, 6), context=True)
    assert with_context["context_cells"]


def test_the_old_selection_can_be_chosen_back(tt, tmp_path):
    pattern_id, pattern = _westbound(tt)
    rows = weekday_rows(pattern_id, pattern, SIX_WEEKDAYS, 6)
    rows += rows_for(pattern_id, pattern, "2026-09-12", "build-2", "SAT", 36000, section=660)
    doc = _build(tt, tmp_path, rows, selection="legacy")
    assert "selection_version" not in doc
    s = stretch_of(doc, pattern)
    assert sel.resolve(doc, s["id"], {"day_type": "weekday", "resolution": "period", "period": "10-16"})["kind"] == "none"
