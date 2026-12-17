"""Bus Service Watch's scorer (scripts/snls/score.py) against the DfT manual's
own worked example (EP manual pp. 51-55), and the Bus Service Watch model fixed
on 17 December 2026 (docs/snls/DECISIONS.md D-08, D-09, D-21)."""
import os
import sys
from fractions import Fraction as F
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, os.environ.get("SNLS_SCRIPTS", str(ROOT / "scripts")))

from snls.score import load, score, score_all  # noqa: E402

CARD = load(ROOT / "config" / "snls" / "scorecard.json")

# The manual's six routes (p. 54), as its descriptions.
ROUTES = {
    "A": {"purpose": "urban_work_peak", "need": "above_average_low_income", "alternatives": "no_direct", "patronage": "over_20000"},
    "B": {"purpose": "rural_work_peak", "need": "high_deprivation_or_low_car", "alternatives": "none", "patronage": "10001_to_20000"},
    "C": {"purpose": "rural_shopping_offpeak", "need": "mixed_deprivation", "alternatives": "interchange", "patronage": "1000_or_fewer"},
    "D": {"purpose": "education", "need": "very_high_deprivation_very_low_car", "alternatives": "infrequent", "patronage": "1001_to_5000"},
    "E": {"purpose": "healthcare", "need": "low_deprivation_high_car", "alternatives": "frequent_direct", "patronage": "5001_to_10000"},
    "F": {"purpose": "urban_work_peak", "need": "very_high_deprivation_very_low_car", "alternatives": "infrequent", "patronage": "over_20000"},
}
NO_PASSENGERS = {r: {**d, "patronage": None} for r, d in ROUTES.items()}


def passing(model, routes):
    return sorted(r for r, d in routes.items() if score(CARD, model, d)["passes"])


def test_the_worked_example_is_reproduced_exactly():
    """p. 54: combined scores 15, 17, 8, 14, 10, 15 out of 20, cut-off 15;
    p. 55 lists A, B and F."""
    sums = {r: score(CARD, "worked_example", d)["total"] * 4 for r, d in ROUTES.items()}
    assert sums == {"A": 15, "B": 17, "C": 8, "D": 14, "E": 10, "F": 15}
    assert passing("worked_example", ROUTES) == ["A", "B", "F"]


def test_the_manual_as_written_lists_only_b():
    """The manual's own weights, applied: the list differs from its example."""
    totals = {r: score(CARD, "manual", d)["total"] for r, d in ROUTES.items()}
    assert totals["A"] == F("3.65") and totals["B"] == F("4.25") and totals["F"] == F("3.65")
    assert passing("manual", ROUTES) == ["B"]


def test_the_bus_service_watch_model_as_fixed():
    totals = {r: score(CARD, "bus_service_watch", d)["total"] for r, d in ROUTES.items()}
    assert totals == {"A": F("3.95"), "B": F("4.25"), "C": F("2.05"), "D": F("3.9"), "E": F("2.725"), "F": F("4.2")}
    assert passing("bus_service_watch", ROUTES) == ["A", "B", "D", "F"]


def test_without_passenger_numbers_the_weights_scale_up_and_the_pass_mark_holds():
    """D-09: passengers left out, 30/25/25 becomes 37.5/31.25/31.25; the pass
    mark stays 3.75 of 5."""
    r = score(CARD, "manual", NO_PASSENGERS["A"])
    assert r["left_out"] == ["patronage"] and r["pass_mark"] == F("3.75")
    assert {m: c["weight"] for m, c in r["contributions"].items()} == \
        {"purpose": F(3, 8), "need": F(5, 16), "alternatives": F(5, 16)}
    assert passing("manual", NO_PASSENGERS) == ["B", "D"]
    assert passing("worked_example", NO_PASSENGERS) == ["B", "D"]
    assert passing("bus_service_watch", NO_PASSENGERS) == ["B", "D", "F"]
    assert score(CARD, "bus_service_watch", NO_PASSENGERS["F"])["total"] == 4
    assert score(CARD, "bus_service_watch", NO_PASSENGERS["A"])["total"] == F("3.6875")


def test_passes_under_counts_the_models():
    assert {r: score_all(CARD, d)["passes_under"] for r, d in NO_PASSENGERS.items()} == \
        {"A": 0, "B": 3, "C": 0, "D": 3, "E": 0, "F": 1}


def test_our_model_differs_from_the_manual_only_where_decided():
    """D-21, fixed 17 December 2026. A silent edit to the bands or weights
    would change every published score; this makes it a visible decision."""
    assert CARD["fixed_on"] == "2026-12-17" and CARD["version"] == 1 and CARD["pass_fraction"] == "0.75"
    manual, ours = CARD["models"]["manual"], CARD["models"]["bus_service_watch"]
    assert ours["weights"] == manual["weights"]
    changed = {(m, d): (manual["bands"][m][d], v) for m, bands in ours["bands"].items()
               for d, v in bands.items() if manual["bands"][m][d] != v}
    assert changed == {("purpose", "urban_work_peak"): ("3", "4"),
                       ("purpose", "urban_shopping_offpeak"): ("1", "2"),
                       ("need", "low_deprivation_high_car"): ("1", "1.5"),
                       ("alternatives", "infrequent"): ("2", "3")}
    assert len(ours["changes_from_manual"]) == len(changed)


def test_a_description_the_scorecard_does_not_have_is_refused():
    with pytest.raises(KeyError):
        score(CARD, "manual", {**ROUTES["A"], "purpose": "leisure"})
    with pytest.raises(ValueError):
        score(CARD, "manual", {"purpose": None})
