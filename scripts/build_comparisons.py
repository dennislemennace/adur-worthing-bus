#!/usr/bin/env python3
"""Write data/comparisons.json: the figures compare.html puts side by side.

Every one of Sussex's 264 wards, and each of its 13 districts and boroughs
summed from all of its wards, with its buses (data/regional/ward_buses_sussex.json:
whole routes from the Sussex network, one dated week) and its people
(data/regional/ward_census_sussex.json: Census 2021); the three councils and
England outside London from DfT's own statistics. Each measure says what is
divided by what and how, and the file says which data, as of when, and which
way each known bias runs. Asked for on 16
and 17 December 2026 ("regional statistical comparison tool").

Route view's ward cards (scripts/build_localities.py) copy the same ward
figures, in the same weekly run (.github/workflows/sussex-network.yml), so a
ward's card and its row here always match (owner's decision, 17 December 2026).

    python scripts/build_comparisons.py [--buses data/regional/ward_buses_sussex.json]
        [--census data/regional/ward_census_sussex.json] [--out data/comparisons.json]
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
        "decimals": 1, "chart": True, "kind": "number", "source": "ward_buses", "levels": ["ward", "district"],
    } for day, name in DAYS],
    *[{
        "id": f"per_1000_residents_{day}",
        "label": f"Buses at its stops per 1,000 residents, {name}",
        "unit": "departures per 1,000 residents",
        "numerator": f"scheduled departures at the area's stops on the measured {name}",
        "denominator": "usual residents, Census 2021, in thousands",
        "method": ("The same departures, divided by the area's usual residents at Census 2021 and multiplied "
                   "by 1,000. A bus counts once at each stop it calls at in the area."),
        "decimals": 1, "chart": True, "kind": "number", "source": "ward_buses+census", "levels": ["ward", "district"],
    } for day, name in DAYS],
    {
        "id": "residents_per_stop",
        "label": "Residents per stop",
        "unit": "residents per stop",
        "numerator": "usual residents, Census 2021",
        "denominator": "stops in the area with at least one departure in the measured week",
        "method": "Residents at Census 2021 divided by the stops that had any departure in the measured week.",
        "decimals": 0, "chart": True, "kind": "number", "source": "ward_buses+census", "levels": ["ward", "district"],
    },
    {
        "id": "routes_monday",
        "label": "Routes, weekday",
        "unit": "routes",
        "numerator": "different route numbers calling at the area's stops on the measured weekday",
        "denominator": None,
        "method": "Distinct route numbers with a departure in the area on the day. A district counts each route once.",
        "decimals": 0, "chart": True, "kind": "number", "source": "ward_buses", "levels": ["ward", "district"],
    },
    *[{
        "id": f"last_{day}",
        "label": f"Last bus, {name}",
        "unit": "time",
        "numerator": None, "denominator": None,
        "method": ("The last departure from any of the area's stops before 04:00 the next morning: a day runs "
                   "from 04:00 to 04:00, as a passenger lives it."),
        "decimals": None, "chart": False, "kind": "time", "source": "ward_buses", "levels": ["ward", "district"],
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
        "decimals": 0, "chart": True, "kind": "number", "source": "ward_buses", "levels": ["ward", "district"],
    },
    {
        "id": "households_no_car_pct",
        "label": "Households with no car or van",
        "unit": "% of households",
        "numerator": "households with no car or van, Census 2021 (TS045)",
        "denominator": "households, Census 2021",
        "method": "Census 2021 output areas summed to the ward by the ONS best-fit lookup, then divided.",
        "decimals": 1, "chart": True, "kind": "percent", "source": "census", "levels": ["ward", "district"],
    },
    {
        "id": "residents_65_plus_pct",
        "label": "Residents aged 65 or over",
        "unit": "% of residents",
        "numerator": "usual residents aged 65 or over, Census 2021 (TS007A)",
        "denominator": "usual residents, Census 2021",
        "method": "Census 2021 output areas summed to the ward by the ONS best-fit lookup, then divided.",
        "decimals": 1, "chart": True, "kind": "percent", "source": "census", "levels": ["ward", "district"],
    },
]

COUNCIL_LEVELS = ["council", "comparator"]
COUNCIL_MEASURES = [
    {
        "id": "journeys_per_head", "label": "Bus journeys per resident a year",
        "unit": "journeys per resident", "numerator": "estimated passenger journeys on local buses in the area",
        "denominator": "the area's population (DfT)",
        "method": "DfT table BUS01f as published, for the latest year ending March.",
        "decimals": 1, "chart": True, "kind": "number", "source": "dft", "levels": COUNCIL_LEVELS,
    },
    {
        "id": "journeys_per_head_change", "label": "Change in journeys per resident since the year to March 2020",
        "unit": "% change", "numerator": "journeys per resident in the latest year, less the year to March 2020",
        "denominator": "journeys per resident in the year to March 2020, the last before the pandemic",
        "method": "From DfT table BUS01f. Negative means fewer journeys per resident than before the pandemic.",
        "decimals": 1, "chart": False, "kind": "percent", "source": "dft", "levels": COUNCIL_LEVELS,
    },
    {
        "id": "vehicle_miles_per_head", "label": "Bus miles run per resident a year",
        "unit": "vehicle miles per resident", "numerator": "estimated vehicle miles on local bus services in the area (DfT BUS02c)",
        "denominator": "the area's population, as DfT's journeys divided by its journeys per head (BUS01e / BUS01f)",
        "method": "Total local bus vehicle miles divided by DfT's own population for the area, so both sides are DfT's.",
        "decimals": 1, "chart": True, "kind": "number", "source": "dft", "levels": COUNCIL_LEVELS,
    },
    {
        "id": "supported_share", "label": "Share of bus miles the council pays for",
        "unit": "% of vehicle miles", "numerator": "vehicle miles on services the local authority supports",
        "denominator": "all local bus vehicle miles in the area",
        "method": "DfT table BUS02c_mi, 'Proportion supported', as published.",
        "decimals": 1, "chart": True, "kind": "percent", "source": "dft", "levels": COUNCIL_LEVELS,
    },
]

CAVEATS = [
    {"text": "Scheduled departures from the published timetable for one dated week, not buses that ran.",
     "direction": "overstates service wherever buses are cancelled, on both sides of any comparison"},
    {"text": "A bus counts once at each stop it calls at, so an area with stops close together along a busy "
             "road scores higher per resident than one with the same buses and fewer stops.",
     "direction": "favours areas with closely spaced stops; buses per stop corrects for this, so read both"},
    {"text": "Whole routes from the Sussex network: a bus counts at every Sussex stop it calls at, wherever its "
             "route starts or ends.",
     "direction": "none from where a route runs; see the next caveats for how stops are counted"},
    {"text": "Long-distance coaches outside the BODS bus feed, such as FlixBus, are not counted: these are local "
             "and regional buses, as in DfT's statistics.",
     "direction": "understates departures slightly at the few stops coaches call at, mostly in central Brighton"},
    {"text": "Residents are from Census 2021. Where more people live in an area now, the figure per resident "
             "today is lower than shown.",
     "direction": "overstates service per resident in areas that have grown since 2021"},
    {"text": "Census figures are output areas fitted wholly to one ward (the ONS best-fit lookup), so they can "
             "differ slightly from any figure published for the ward directly.",
     "direction": "small, either way"},
    {"text": "A district or borough adds up all of its wards' stops, departures and residents before dividing. "
             "It is the district or borough council's area, not the county council's, whose own figures (DfT) are "
             "listed separately.",
     "direction": "none from coverage: every ward in the district is counted"},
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
        # scripts/regional/build_ward_buses.py does (Python round), per 1,000 residents as the ward card does in app.js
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


def _council_areas(dft: dict) -> list[dict]:
    """Councils and comparators from DfT's published statistics."""
    out = []
    for a in dft.get("areas") or []:
        per_head = a["journeys_per_head"]
        years = sorted(per_head)
        latest, before = per_head[years[-1]], per_head.get("2020")
        population = a["journeys_millions"] * 1e6 / latest
        out.append({"id": f"{a['level']}-{_slug(a['name'])}", "level": a["level"], "name": a["name"],
                    "district": a["name"], "wards": 0, "code": a["code"],
                    "values": {
                        "journeys_per_head": round(latest, 1),
                        "journeys_per_head_change": round((latest - before) * 100 / before, 1) if before else None,
                        "vehicle_miles_per_head": round(a["vehicle_miles_millions"] * 1e6 / population, 1),
                        "supported_share": round(a["supported_share"] * 100, 1)}})
    return out


def _slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


def build(buses: dict, census_doc: dict, today: str | None = None, dft: dict | None = None) -> dict:
    """`buses`: data/regional/ward_buses_sussex.json; `census_doc`: its census twin."""
    census = census_doc.get("wards") or {}
    wards = sorted(({"code": code, **w} for code, w in (buses.get("wards") or {}).items()),
                   key=lambda w: (w["district"], w["name"]))
    areas = []
    districts: dict[str, list[dict]] = {}
    for w in wards:
        districts.setdefault(w["district"], []).append(w)
    for name, parts in sorted(districts.items()):
        areas.append({"id": f"district-{_slug(name)}", "level": "district", "name": name, "district": name,
                      "wards": len(parts), "values": _values(parts, census)})
    for w in wards:
        areas.append({"id": w["code"], "level": "ward", "name": w["name"], "district": w["district"], "wards": 1,
                      "values": _values([w], census)})
    week = buses.get("measured_week") or {}
    dft = dft or {}
    areas = _council_areas(dft) + areas
    return {
        "_comment": ("Areas side by side for compare.html, written by scripts/build_comparisons.py from "
                     "data/regional/ward_buses_sussex.json and data/regional/ward_census_sussex.json. Do not edit "
                     "by hand. Schema checked by tests/test_curated_data.py; figures by "
                     "tests/test_comparisons_build.py."),
        "generated_on": today or date.today().isoformat(),
        # When the figures were worked out; the week they describe is apart
        # from it, and can be a future week (a feed covers the weeks ahead).
        "as_of": today or date.today().isoformat(),
        "measured_week": week,
        "data_version": {
            "timetable": (f"published timetable for the week of {week.get('monday')} (Saturday {week.get('saturday')}, "
                          f"Sunday {week.get('sunday')}), whole routes, ward figures built {buses.get('generated_on')}"
                          + (f"; {(buses.get('data_version') or {}).get('network')}"
                             if (buses.get("data_version") or {}).get("network") else "")),
            "census": f"Census 2021 (census day {census_doc.get('census_day')}), built {census_doc.get('generated_on')}",
            **({"dft": f"DfT bus statistics, {dft.get('year')}, read {dft.get('checked_on')}"} if dft else {}),
        },
        "sources": {
            "buses": {"file": "data/regional/ward_buses_sussex.json", "stops": "data/stop_report/stops/*.json"},
            "census": {"file": "data/regional/ward_census_sussex.json",
                       "datasets": [s.get("name") for s in census_doc.get("sources") or []]},
            **({"dft": {"file": "data/dft_bus_by_authority.json", "source_url": (dft.get("source") or {}).get("source_url"),
                        "licence": (dft.get("source") or {}).get("licence")}} if dft else {}),
        },
        "caveats": CAVEATS + [{"text": f"Council figures: {c}",
                               "direction": "indeterminate: it could favour any of the councils compared"}
                              for c in dft.get("caveats", [])],
        "measures": MEASURES + (COUNCIL_MEASURES if dft else []),
        "areas": areas,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--buses", default=str(ROOT / "data/regional/ward_buses_sussex.json"))
    ap.add_argument("--census", default=str(ROOT / "data/regional/ward_census_sussex.json"))
    ap.add_argument("--dft", default=str(ROOT / "data/dft_bus_by_authority.json"))
    ap.add_argument("--out", default=str(ROOT / "data/comparisons.json"))
    args = ap.parse_args()
    dft = json.loads(Path(args.dft).read_text()) if Path(args.dft).exists() else None
    doc = build(json.loads(Path(args.buses).read_text()), json.loads(Path(args.census).read_text()), dft=dft)
    Path(args.out).write_text(json.dumps(doc, ensure_ascii=False, indent=1) + "\n")
    wards = sum(1 for a in doc["areas"] if a["level"] == "ward")
    councils = sum(1 for a in doc["areas"] if a["level"] in COUNCIL_LEVELS)
    print(f"comparisons: {wards} wards, {len(doc['areas']) - wards - councils} districts, {councils} councils and comparators, "
          f"week of {doc['measured_week'].get('monday')} -> {args.out}")


if __name__ == "__main__":
    main()
