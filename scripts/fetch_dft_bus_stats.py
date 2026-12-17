#!/usr/bin/env python3
"""Write data/dft_bus_by_authority.json: DfT's published bus statistics for the
Sussex councils and their comparators, for the compare page's council level
(docs/plans/COMPARISON_TOOL.md, step 2).

By hand, about once a year when DfT publishes its annual bus statistics (the
tables were last updated on GOV.UK on 9 December 2026). Reads three tables:
- BUS01e: passenger journeys, millions;
- BUS01f: passenger journeys per head;
- BUS02c_mi: vehicle miles by service type, millions, with the share the
  council supports.

DfT's population is recovered as journeys / journeys per head, so the derived
vehicle miles per head use DfT's own denominator. Standard library only: ODS
is a zip of XML.

    python scripts/fetch_dft_bus_stats.py [--bus01 bus01.ods] [--bus02 bus02_mi.ods]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from datetime import date
from io import BytesIO
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PAGE = "https://www.gov.uk/government/statistical-data-sets/bus-statistics-data-tables"
BUS01 = "https://assets.publishing.service.gov.uk/media/6b0057695c66964971d168f5/bus01.ods"
BUS02 = "https://assets.publishing.service.gov.uk/media/6b005769e43662b58d10762e/bus02_mi.ods"
AREAS = [  # ONS code, level
    ("E10000032", "council"), ("E10000011", "council"), ("E06000043", "council"),
    ("E47000021", "comparator"), ("E92000002", "comparator"), ("E92000001", "comparator"),
]
NS = {"t": "urn:oasis:names:tc:opendocument:xmlns:table:1.0"}
T = "{%s}" % NS["t"]
O = "{urn:oasis:names:tc:opendocument:xmlns:office:1.0}"


def sheet_rows(data: bytes, name: str) -> list[list[str]]:
    root = ET.fromstring(zipfile.ZipFile(BytesIO(data)).read("content.xml"))
    sheet = next(s for s in root.iter(T + "table") if s.get(T + "name") == name)
    rows = []
    for row in sheet.findall("t:table-row", NS):
        cells = []
        for c in row.findall("t:table-cell", NS):
            rep = min(int(c.get(T + "number-columns-repeated", "1")), 64)
            v = c.get(O + "value")
            if v is None:
                v = "".join(t for t in c.itertext()).strip()
            cells.extend([v] * rep)
        rows.append(cells)
    return rows


def table(data: bytes, name: str) -> tuple[list[str], dict[str, list[str]]]:
    """The header row (starting "Area code") and each row keyed by area code."""
    rows = sheet_rows(data, name)
    i = next(i for i, r in enumerate(rows) if r and r[0] == "Area code")
    header = [re.sub(r"\s*\[note \d+\]", "", h).strip() for h in rows[i]]
    return header, {r[0]: r for r in rows[i + 1:] if r and re.fullmatch(r"E\d{8}", r[0] or "")}


def num(v: str) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None  # [x], [z] and the like


def build(bus01: bytes, bus02: bytes, today: str) -> dict:
    h_e, e = table(bus01, "BUS01e")
    h_f, f = table(bus01, "BUS01f")
    h_m, m = table(bus02, "BUS02c_mi")
    latest = max(int(h) for h in h_f if re.fullmatch(r"\d{4}", h))
    areas = []
    for code, level in AREAS:
        fr, er, mr = f[code], e[code], m[code]
        areas.append({
            "code": code, "name": fr[1], "level": level,
            "journeys_per_head": {y: round(num(fr[h_f.index(y)]), 2) for y in ("2020", str(latest - 1), str(latest))},
            "journeys_millions": round(num(er[h_e.index(str(latest))]), 3),
            "vehicle_miles_millions": round(num(mr[h_m.index("Total")]), 3),
            "supported_share": round(num(mr[h_m.index("Proportion supported")]), 4),
        })
    return {
        "_comment": ("DfT's annual bus statistics for the Sussex councils and comparators, for compare.html's council "
                     "level. Written by scripts/fetch_dft_bus_stats.py from the published tables; do not edit by hand. "
                     "Years are years ending March. Schema checked by tests/test_curated_data.py."),
        "source": {"name": "Department for Transport, Bus statistics data tables", "source_url": PAGE,
                   "licence": "Open Government Licence v3.0",
                   "files": [{"tables": "BUS01e, BUS01f", "url": BUS01, "sha256": hashlib.sha256(bus01).hexdigest()},
                             {"tables": "BUS02c_mi", "url": BUS02, "sha256": hashlib.sha256(bus02).hexdigest()}]},
        "checked_on": today,
        "year": f"year ending March {latest}",
        "caveats": [
            "DfT estimates from operators' returns, with some imputation, revised in later releases.",
            "Journeys and miles are counted where the bus runs, so a route across a boundary counts in each area it serves.",
            "A city and a county are not alike: Brighton & Hove's density favours it against either county. The like pair is West Sussex and East Sussex.",
        ],
        "areas": areas,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--bus01"); ap.add_argument("--bus02")
    ap.add_argument("--out", default=str(ROOT / "data/dft_bus_by_authority.json"))
    a = ap.parse_args()
    get = lambda path, url: Path(path).read_bytes() if path else urllib.request.urlopen(url, timeout=60).read()  # noqa: E731
    doc = build(get(a.bus01, BUS01), get(a.bus02, BUS02), date.today().isoformat())
    Path(a.out).write_text(json.dumps(doc, ensure_ascii=False, indent=1) + "\n")
    print(f"{len(doc['areas'])} areas, {doc['year']} -> {a.out}")


if __name__ == "__main__":
    main()
