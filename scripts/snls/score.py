"""Score a bus service three ways (docs/snls/DECISIONS.md D-08).

Each service is described once, by which description it meets in each of the
scorecard's tables (config/snls/scorecard.json): its journey purpose, the need
where it runs, its alternatives and, where an LTA supplies them, its annual
passengers. Each model turns those descriptions into scores from its own band
table, weights them, and compares the total with a pass mark at the same
fraction of its maximum.

Arithmetic is exact (fractions), because the worked example's route A sits
exactly on the pass mark and a float would decide it by rounding error.
A metric with no data is left out and the other weights are scaled up in
proportion (D-09).
"""
from __future__ import annotations

import json
from fractions import Fraction
from pathlib import Path

SCORECARD = Path(__file__).resolve().parents[2] / "config" / "snls" / "scorecard.json"


def load(path: Path = SCORECARD) -> dict:
    card = json.loads(Path(path).read_text())
    for model in card["models"].values():
        if model["bands"] == "manual":
            model["bands"] = card["models"]["manual"]["bands"]
    return card


def score(card: dict, model_id: str, described: dict[str, str | None]) -> dict:
    """One model's score for one service. `described` maps each metric to a
    description id, or None where there is no data."""
    model = card["models"][model_id]
    used = {m: d for m, d in described.items() if d is not None}
    unknown = set(described) - set(card["metrics"])
    if unknown:
        raise KeyError(f"no such metric: {sorted(unknown)}")
    if not used:
        raise ValueError("no metric has data")
    weights = {m: Fraction(model["weights"][m]) for m in used}
    total_weight = sum(weights.values())
    contributions = {}
    for m, d in used.items():
        if d not in model["bands"][m]:
            raise KeyError(f"{m}: no such description {d!r}")
        w = weights[m] / total_weight
        contributions[m] = {"description": d, "score": Fraction(model["bands"][m][d]), "weight": w}
    total = sum(c["score"] * c["weight"] for c in contributions.values())
    top = max(Fraction(v) for m in used for v in model["bands"][m].values())
    pass_mark = Fraction(card["pass_fraction"]) * top
    return {"model": model_id, "label": model["label"], "total": total, "pass_mark": pass_mark,
            "passes": total >= pass_mark, "contributions": contributions,
            "left_out": sorted(m for m, d in described.items() if d is None)}


def score_all(card: dict, described: dict[str, str | None]) -> dict:
    """All three models, and how many the service passes under."""
    results = {m: score(card, m, described) for m in card["models"]}
    return {"models": results, "passes_under": sum(r["passes"] for r in results.values()),
            "of": len(results)}
