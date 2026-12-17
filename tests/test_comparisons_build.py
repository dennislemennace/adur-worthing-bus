"""The comparison page's figures (scripts/build_comparisons.py): the published
file is what the build makes from this week's Sussex ward figures and the
census, a district is all of its wards summed before dividing, and every
ward's figures are the ones its card in Route view shows."""
import json
import math
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from build_comparisons import build  # noqa: E402

BUS = json.loads((ROOT / "data/regional/ward_buses_sussex.json").read_text())
CEN = json.loads((ROOT / "data/regional/ward_census_sussex.json").read_text())
LOC = json.loads((ROOT / "data/localities.json").read_text())  # the ward cards in Route view
PUB = json.loads((ROOT / "data/comparisons.json").read_text())
DFT = json.loads((ROOT / "data/dft_bus_by_authority.json").read_text())


def test_the_published_file_is_what_the_build_makes_from_this_weeks_inputs():
    made = build(BUS, CEN, today=PUB["generated_on"], dft=DFT)
    assert made == PUB, "data/comparisons.json is stale: run scripts/build_comparisons.py"


def test_a_district_sums_all_its_wards_before_dividing():
    made = build(BUS, CEN)
    districts = [a for a in made["areas"] if a["level"] == "district"]
    assert len(districts) == 13, "every Sussex district and borough"
    for area in districts:
        wards = [(code, w) for code, w in BUS["wards"].items() if w["district"] == area["name"]]
        assert area["wards"] == len(wards)
        dep = sum(w["days"]["monday"]["departures"] for _, w in wards)
        stops = sum(w["stops"] for _, w in wards)
        res = sum(CEN["wards"][code]["residents"] for code, _ in wards)
        assert area["values"]["per_stop_monday"] == round(dep / stops, 1)  # as build_localities.py rounds
        assert area["values"]["per_1000_residents_monday"] == math.floor(dep * 10000 / res + 0.5) / 10
        routes = set().union(*(w["days"]["monday"]["route_list"] for _, w in wards))
        assert area["values"]["routes_monday"] == len(routes)


def test_a_wards_figures_match_its_card():
    """Route view's card shows the published ward figures (data/localities.json)
    and rounds per resident half up (app.js areaPerResident) from the ward
    census (data/ward_census.json): this page must never disagree with it,
    even on a tie."""
    made = {a["id"]: a for a in PUB["areas"]}
    card_census = json.loads((ROOT / "data/ward_census.json").read_text())["wards"]
    for w in LOC["wards"]:
        v = made[w["code"]]["values"]
        res = card_census[w["code"]]["residents"]
        for day in ("monday", "saturday", "sunday"):
            assert v[f"per_stop_{day}"] == w["days"][day]["departures_per_stop"], (w["name"], day)
            assert v[f"per_1000_residents_{day}"] == math.floor(w["days"][day]["departures"] * 10000 / res + 0.5) / 10
        assert v["residents_per_stop"] == math.floor(res / w["stops"] + 0.5)
        assert v["last_monday"] == w["days"]["monday"]["last"]


def test_the_last_bus_is_counted_in_the_passengers_day():
    """A bus at 00:21 is later than one at 23:50: the day runs 04:00 to 04:00."""
    loc = {"measured_week": {"monday": "2026-12-07"}, "wards": {
        "E05000001": {"name": "A", "district": "D", "stops": 1,
                      "days": {"monday": {"departures": 1, "route_list": ["1"], "last": "23:50", "night": 0}}},
        "E05000002": {"name": "B", "district": "D", "stops": 1,
                      "days": {"monday": {"departures": 1, "route_list": ["2"], "last": "00:21", "night": 1}}},
    }}
    cen = {"wards": {c: {"households": 10, "households_no_car": 1, "residents": 20, "residents_65_plus": 2}
                     for c in ("E05000001", "E05000002")}}
    district = next(a for a in build(loc, cen)["areas"] if a["level"] == "district")
    assert district["values"]["last_monday"] == "00:21"
    assert district["values"]["night_monday"] == 1


def test_a_councils_figures_are_dfts_own_with_dfts_population():
    """Miles per resident divide DfT's vehicle miles by DfT's own population
    (journeys / journeys per head), so both sides of the ratio are DfT's."""
    made = {a["id"]: a for a in build(BUS, CEN, dft=DFT)["areas"]}
    for a in DFT["areas"]:
        v = made[f"{a['level']}-" + a["name"].lower().replace(" and ", "-and-").replace(" ", "-")]["values"]
        latest = a["journeys_per_head"][max(a["journeys_per_head"])]
        population = a["journeys_millions"] * 1e6 / latest
        assert v["journeys_per_head"] == round(latest, 1)
        assert v["vehicle_miles_per_head"] == round(a["vehicle_miles_millions"] * 1e6 / population, 1)
        assert v["supported_share"] == round(a["supported_share"] * 100, 1)
        before = a["journeys_per_head"]["2020"]
        assert v["journeys_per_head_change"] == round((latest - before) * 100 / before, 1)
    ws = made["council-west-sussex"]["values"]
    assert 800_000 < DFT["areas"][0]["journeys_millions"] * 1e6 / DFT["areas"][0]["journeys_per_head"]["2026"] < 1_000_000, \
        "West Sussex's population from DfT's own figures should be about 900,000"
    assert ws["journeys_per_head"] > 0
