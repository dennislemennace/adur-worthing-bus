#!/usr/bin/env python3
"""Write data/comparisons.json: the figures compare.html puts side by side.

Every ward this site covers, and each district summed from those wards, with
its buses (data/localities.json: one dated week of the published timetable)
and its people (data/ward_census.json: Census 2021). Each measure says what
is divided by what and how, and the file says which data, as of when, and
which way each known bias runs (.claude/skills/evidence-provenance). Asked
for on 16 and 17 December 2026 ("regional statistical comparison tool").

A district here is the wards this site covers in it, summed, never the whole
council: the page names how many wards that is. Once the Sussex network build
(docs/plans/BUS_SERVICE_WATCH.md, W1.1) gives every ward its buses, the same
file grows to every Sussex ward and district (docs/plans/COMPARISON_TOOL.md).

Rebuilt weekly after scripts/build_localities.py, so the two never describe
different weeks.

    python scripts/build_comparisons.py [--localities data/localities.json]
        [--census data/ward_census.json] [--out data/comparisons.json]
"""
from __future__ import annotations

import argparse
import json
import math
import re
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DAYS = (("monday", "weekday"), ("saturday", "Saturday"), ("sunday", "Sunday"))

MEASURES = [
    *[{
        "id": f"per_stop_{day}",
        "label": f"Buses per stop, {name}",
        "unit": "departures per stop",
        "numerator": f"scheduled departures at the area's stops on the measured {name}",
        "denominator": "stops in the area with at least one departure that week",
        "method": ("Each bus calling at a stop is one departure. Departures on the dated day, by each trip's "
                   "calendar and its exceptions, divided by the stops in the area that had any departure that "
                   "week. A district adds up its wards' departures and stops before dividing."),
        "decimals": 1, "chart": True, "kind": "number", "source": "localities",
    } for day, name in DAYS],
    *[{
        "id": f"per_1000_residents_{day}",
        "label": f"Buses at its stops per 1,000 residents, {name}",
        "unit": "departures per 1,000 residents",
        "numerator": f"scheduled departures at the area's stops on the measured {name}",
        "denominator": "usual residents, Census 2021, in thousands",
        "method": ("The same departures, divided by the area's usual residents at Census 2021 and multiplied "
                   "by 1,000. A bus counts once at each stop it calls at in the area."),
        "decimals": 1, "chart": True, "kind": "number", "source": "localities+census",
    } for day, name in DAYS],
    {
        "id": "residents_per_stop",
        "label": "Residents per stop",
        "unit": "residents per stop",
        "numerator": "usual residents, Census 2021",
        "denominator": "stops in the area with at least one departure in the measured week",
        "method": "Residents at Census 2021 divided by the stops that had any departure in the measured week.",
        "decimals": 0, "chart": True, "kind": "number", "source": "localities+census",
    },
    {
        "id": "routes_monday",
        "label": "Routes, weekday",
        "unit": "routes",
        "numerator": "different route numbers calling at the area's stops on the measured weekday",
        "denominator": None,
        "method": "Distinct route numbers with a departure in the area on the day. A district counts each route once.",
        "decimals": 0, "chart": True, "kind": "number", "source": "localities",
    },
    *[{
        "id": f"last_{day}",
        "label": f"Last bus, {name}",
        "unit": "time",
        "numerator": None, "denominator": None,
        "method": ("The last departure from any of the area's stops before 04:00 the next morning: a day runs "
                   "from 04:00 to 04:00, as a passenger lives it."),
        "decimals": None, "chart": False, "kind": "time", "source": "localities",
    } for day, name in (("monday", "weekday"), ("sunday", "Sunday"))],
    {
        "id": "night_monday",
        "label": "Buses through the night, weekday",
        "unit": "departures between 00:30 and 04:30",
        "numerator": "scheduled departures at the area's stops between 00:30 and 04:30 after the measured weekday",
        "denominator": None,
        "method": ("Departures between half past midnight and half past four, as Route view's Areas card counts "
                   "them. A count, not a rate: an area with more stops has more to count. Where it is not zero, "
                   "the last bus can be as late as 03:59."),
        "decimals": 0, "chart": True, "kind": "number", "source": "localities",
    },
    {
        "id": "households_no_car_pct",
        "label": "Households with no car or van",
        "unit": "% of households",
        "numerator": "households with no car or van, Census 2021 (TS045)",
        "denominator": "households, Census 2021",
        "method": "Census 2021 output areas summed to the ward by the ONS best-fit lookup, then divided.",
        "decimals": 1, "chart": True, "kind": "percent", "source": "census",
    },
    {
        "id": "residents_65_plus_pct",
        "label": "Residents aged 65 or over",
        "unit": "% of residents",
        "numerator": "usual residents aged 65 or over, Census 2021 (TS007A)",
        "denominator": "usual residents, Census 2021",
        "method": "Census 2021 output areas summed to the ward by the ONS best-fit lookup, then divided.",
        "decimals": 1, "chart": True, "kind": "percent", "source": "census",
    },
]

CAVEATS = [
    {"text": "Scheduled departures from the published timetable for one dated week, not buses that ran.",
     "direction": "overstates service wherever buses are cancelled, on both sides of any comparison"},
    {"text": "A bus counts once at each stop it calls at, so an area with stops close together along a busy "
             "road scores higher per resident than one with the same buses and fewer stops.",
     "direction": "favours areas with closely spaced stops; buses per stop corrects for this, so read both"},
    {"text": "Wards that reach beyond the area this site's timetable covers are under-counted, and are marked.",
     "direction": "understates service in the marked wards"},
    {"text": "Residents are from Census 2021. Where more people live in an area now, the figure per resident "
             "today is lower than shown.",
     "direction": "overstates service per resident in areas that have grown since 2021"},
    {"text": "Census figures are output areas fitted wholly to one ward (the ONS best-fit lookup), so they can "
             "differ slightly from any figure published for the ward directly.",
     "direction": "small, either way"},
    {"text": "A district is the wards this site covers in it, summed, not the whole council. The page says how "
             "many wards that is.",
     "direction": "depends on the wards left out"},
]


def _clock(t: str | None) -> int | None:
    """Minutes into the passenger's day, which runs 04:00 to 04:00."""
    if not t or not re.fullmatch(r"\d\d:\d\d", t):
        return None
    m = int(t[:2]) * 60 + int(t[3:])
    return m + 1440 if m < 240 else m


def _round(v: float | None, decimals: int | None):
    """Half up, as the ward card rounds in app.js (Math.round), so the card and
    this page never disagree by a tenth on a tie (Python's round() goes to even)."""
    if v is None:
        return None
    scale = 10 ** (decimals or 0)
    out = math.floor(v * scale + 0.5) / scale
    return int(out) if not decimals else out


def _values(parts: list[dict], census: dict) -> dict:
    """The measures for one area made of one or more wards."""
    stops = sum(w["stops"] for w in parts)
    people = [census.get(w["code"]) for w in parts]
    have_census = all(p is not None for p in people)
    residents = sum(p["residents"] for p in people) if have_census else 0
    households = sum(p["households"] for p in people) if have_census else 0
    out: dict = {}
    for day, _ in DAYS:
        dep = sum(((w.get("days") or {}).get(day) or {}).get("departures") or 0 for w in parts)
        # Rounded exactly as each figure is rounded where the site already shows it: per stop as
        # build_localities.py does (Python round), per 1,000 residents as the ward card does in app.js
        # (half up), so a ward never reads one figure on its card and another here.
        out[f"per_stop_{day}"] = round(dep / stops, 1) if stops else None
        out[f"per_1000_residents_{day}"] = math.floor(dep * 10000 / residents + 0.5) / 10 if residents else None
    out["residents_per_stop"] = _round(residents / stops, 0) if residents and stops else None
    routes = set()
    for w in parts:
        routes.update(((w.get("days") or {}).get("monday") or {}).get("route_list") or [])
    out["routes_monday"] = len(routes)
    for day in ("monday", "sunday"):
        lasts = [((w.get("days") or {}).get(day) or {}).get("last") for w in parts]
        lasts = [t for t in lasts if _clock(t) is not None]
        out[f"last_{day}"] = max(lasts, key=_clock) if lasts else None
    out["night_monday"] = sum(((w.get("days") or {}).get("monday") or {}).get("night") or 0 for w in parts)
    out["households_no_car_pct"] = (_round(sum(p["households_no_car"] for p in people) * 100 / households, 1)
                                    if households else None)
    out["residents_65_plus_pct"] = (_round(sum(p["residents_65_plus"] for p in people) * 100 / residents, 1)
                                    if residents else None)
    return out


def _slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


def build(localities: dict, census_doc: dict, today: str | None = None) -> dict:
    census = census_doc.get("wards") or {}
    wards = sorted(localities.get("wards") or [], key=lambda w: (w["district"], w["name"]))
    areas = []
    districts: dict[str, list[dict]] = {}
    for w in wards:
        districts.setdefault(w["district"], []).append(w)
    for name, parts in sorted(districts.items()):
        areas.append({"id": f"district-{_slug(name)}", "level": "district", "name": name, "district": name,
                      "wards": len(parts), "partial": any(not w.get("inside", True) for w in parts),
                      "values": _values(parts, census)})
    for w in wards:
        areas.append({"id": w["code"], "level": "ward", "name": w["name"], "district": w["district"], "wards": 1,
                      "partial": not w.get("inside", True), "values": _values([w], census)})
    week = localities.get("measured_week") or {}
    return {
        "_comment": ("Areas side by side for compare.html, written by scripts/build_comparisons.py from "
                     "data/localities.json and data/ward_census.json. Do not edit by hand. Schema checked by "
                     "tests/test_curated_data.py; figures by tests/test_comparisons_build.py."),
        "generated_on": today or date.today().isoformat(),
        "as_of": week.get("monday") or localities.get("generated_on"),
        "data_version": {
            "timetable": (f"published timetable for the week of {week.get('monday')} (Saturday {week.get('saturday')}, "
                          f"Sunday {week.get('sunday')}), ward figures built {localities.get('generated_on')}"),
            "census": f"Census 2021 (census day {census_doc.get('census_day')}), built {census_doc.get('generated_on')}",
        },
        "sources": {
            "localities": {"file": "data/localities.json", "boundaries": (localities.get("source") or {}).get("dataset")},
            "census": {"file": "data/ward_census.json",
                       "datasets": [s.get("name") for s in census_doc.get("sources") or []]},
        },
        "caveats": CAVEATS,
        "measures": MEASURES,
        "areas": areas,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--localities", default=str(ROOT / "data/localities.json"))
    ap.add_argument("--census", default=str(ROOT / "data/ward_census.json"))
    ap.add_argument("--out", default=str(ROOT / "data/comparisons.json"))
    args = ap.parse_args()
    doc = build(json.loads(Path(args.localities).read_text()), json.loads(Path(args.census).read_text()))
    Path(args.out).write_text(json.dumps(doc, ensure_ascii=False, indent=1) + "\n")
    wards = sum(1 for a in doc["areas"] if a["level"] == "ward")
    print(f"comparisons: {wards} wards, {len(doc['areas']) - wards} districts, week of {doc['as_of']} -> {args.out}")


if __name__ == "__main__":
    main()
