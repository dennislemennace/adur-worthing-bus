"""The locality browser's wards and their bus service (data/localities.json).

Each ward's bus figures are copied from the Sussex ward figures
(data/regional/ward_buses_sussex.json), never recounted, so a ward's card in
Route view and its row on compare.html always match (owner's decision, 17
December 2026). Asked for on 6 November 2026.

Run with:  pytest
"""

import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import build_localities as bl  # noqa: E402

WEEK = {"monday": "2026-11-02", "saturday": "2026-11-07", "sunday": "2026-11-08"}


def square(lon, lat, size=0.01):
    return [[[lon, lat], [lon + size, lat], [lon + size, lat + size], [lon, lat + size], [lon, lat]]]


def ward(code, name, district, lon, lat):
    return {"type": "Feature", "properties": {"WD25CD": code, "WD25NM": name, "LAD25CD": "x", "LAD25NM": district},
            "geometry": {"type": "Polygon", "coordinates": square(lon, lat)}}


def day(departures, stops, first=None, last=None):
    return {"departures": departures, "departures_per_stop": round(departures / stops, 1) if stops else None,
            "routes": 1 if departures else 0, "route_list": ["700"] if departures else [], "first": first,
            "last": last, "departures_after_2300": 0, "night": 0}


def buses():
    """The Sussex ward figures, as scripts/regional/build_ward_buses.py writes them."""
    return {
        "generated_on": "2026-11-01", "measured_week": WEEK,
        "data_version": {"network": "Sussex network built 2026-11-01 from the BODS South East GTFS (sha256 0123456789ab)"},
        "wards": {
            "E05000001": {"name": "Alpha", "district": "Adur", "stops": 2, "stop_list": ["A1", "A2"],
                          "days": {"monday": day(4, 2, "08:00", "03:55"), "saturday": day(0, 2),
                                   "sunday": day(0, 2)}},
            "E05000002": {"name": "Beta", "district": "Brighton and Hove", "stops": 1, "stop_list": ["B1"],
                          "days": {d: day(1, 1, "08:30", "08:30") for d in ("monday", "saturday", "sunday")}},
            "E05000003": {"name": "Far East", "district": "Brighton and Hove", "stops": 0, "stop_list": [],
                          "days": {d: day(0, 0) for d in ("monday", "saturday", "sunday")}},
        },
    }


GEO = {"features": [ward("E05000001", "Alpha", "Adur", -0.30, 50.80),
                    ward("E05000002", "Beta", "Brighton and Hove", -0.20, 50.80),
                    ward("E05000003", "Far East", "Brighton and Hove", -0.06, 50.80),
                    ward("E05000004", "Elsewhere", "Arun", -0.31, 50.80)]}


def test_a_ward_copies_its_figures_from_the_sussex_ward_figures():
    osm = {"A1": {"shelter": "yes", "wheelchair": "yes"}, "A2": {"wheelchair": "no"}, "X9": {"shelter": "yes"}}
    reps = {"generated_on": "2026-09-07", "areas": {"E05000001": {
        "council": "Adur District Council", "members": [{"name": "A Person", "party": "Ind", "url": "https://x",
                                                          "email": "never@copied.example"}]}}}
    doc = bl.build(GEO, buses(), osm, reps, "2026-11-06")
    assert [w["name"] for w in doc["wards"]] == ["Alpha", "Beta"], \
        "a ward centred outside the area, or outside the three districts, was kept"
    a = doc["wards"][0]
    assert a["stops"] == 2 and a["days"] == buses()["wards"]["E05000001"]["days"], "the card recounted its buses"
    assert a["access"] == {"stops_in_osm": 2, "shelter_yes": 1, "step_free_recorded": 2, "step_free_yes": 1}, \
        "shelters and step-free access are taken over the stops the figures counted, and only those"
    assert a["councillors"]["members"] == [{"name": "A Person", "party": "Ind", "url": "https://x"}]
    assert "email" not in json.dumps(doc), "councillors' addresses are not repeated here"
    assert a["rings"][0][0] == [50.8, -0.3], "rings are [lat, lon], like the site's other shapes"
    assert doc["measured_week"] == WEEK
    assert doc["buses_source"]["file"] == "data/regional/ward_buses_sussex.json"
    assert "built 2026-11-01" in doc["buses_source"]["network"]


def test_a_ward_with_no_sussex_figures_stops_the_build():
    figures = buses()
    del figures["wards"]["E05000002"]
    with pytest.raises(ValueError, match="Beta"):
        bl.build(GEO, figures, {}, {}, "2026-11-06")


def test_the_published_cards_are_the_sussex_figures():
    path = ROOT / "data" / "localities.json"
    doc = json.loads(path.read_text(encoding="utf-8"))
    sussex = json.loads((ROOT / "data" / "regional" / "ward_buses_sussex.json").read_text(encoding="utf-8"))
    assert doc["measured_week"] == {d: sussex["measured_week"][d] for d in ("monday", "saturday", "sunday")}, \
        "the ward cards and the Sussex ward figures describe different weeks"
    for w in doc["wards"]:
        s = sussex["wards"][w["code"]]
        assert (w["stops"], w["days"]) == (s["stops"], s["days"]), \
            f"{w['name']}'s card differs from its Sussex figures: rebuild with scripts/build_localities.py"
    assert "Open Government Licence" in doc["source"]["licence"] and doc["caveats"]
    assert doc["count"] == len(doc["wards"]) >= 40
    for w in doc["wards"]:
        assert re.fullmatch(r"E05\d{6}", w["code"]), w["name"]
        assert w["rings"] and all(len(r) >= 4 for r in w["rings"]), w["name"]
        for d in ("monday", "saturday", "sunday"):
            first = w["days"][d]["first"]
            assert first is None or re.fullmatch(r"\d\d:\d\d", first), (w["name"], d)
    assert "\u2014" not in path.read_text(encoding="utf-8")


def test_the_cards_are_rebuilt_with_the_figures_they_copy():
    """In the Sussex network's run, after the ward figures and before the
    comparisons; the timetable run no longer touches them, so the two
    workflows cannot write different weeks over each other."""
    wf = (ROOT / ".github" / "workflows" / "sussex-network.yml").read_text(encoding="utf-8")
    order = [wf.index(s) for s in ("scripts/regional/build_ward_buses.py", "scripts/build_localities.py",
                                   "scripts/build_comparisons.py")]
    assert order == sorted(order)
    commit = wf[wf.index("Commit the stop lists and ward figures"):]
    for f in ("data/regional/ward_buses_sussex.json", "data/localities.json", "data/comparisons.json"):
        assert f in commit.split("git commit")[0], f
    timetable = (ROOT / ".github" / "workflows" / "update-timetable.yml").read_text(encoding="utf-8")
    assert "build_localities.py" not in timetable and "build_comparisons.py" not in timetable


def test_a_week_the_ons_does_not_answer_keeps_last_weeks_boundaries(tmp_path):
    first = bl.build({"features": [ward("E05000001", "Alpha", "Adur", -0.30, 50.80)]}, buses(), {}, {}, "2026-11-06")
    saved = tmp_path / "localities.json"
    saved.write_text(json.dumps(first))
    again = bl.build(bl.previous_wards(saved), buses(), {}, {}, "2026-11-13")
    assert [w["rings"] for w in again["wards"]] == [w["rings"] for w in first["wards"]]
    assert again["wards"][0]["days"] == first["wards"][0]["days"]
