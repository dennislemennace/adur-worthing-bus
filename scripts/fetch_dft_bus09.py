#!/usr/bin/env python3
"""DfT's official bus punctuality table (BUS09) for our area, as a backdrop.

The Department for Transport publishes, once a year, each local authority's
own estimate of bus punctuality: BUS09a, the share of non-frequent services on
time (1 minute early to 5 minutes 59 seconds late, the window this site uses),
and BUS09b, the average excess waiting time on frequent services. They are
returns from councils' own monitoring, by county or unitary authority, for
the year ending March; Adur and Worthing are inside West Sussex's figure and
are never shown apart. They cannot be compared with this site's figures, which
are measured per stop and per route from the buses' own positions (see the
caveats written into the output).

This reads the gov.uk page of bus statistics tables, follows its BUS09 link,
reads the spreadsheet (an ODS file, read here with the standard library) and
writes data/dft_bus09.json: England, Brighton and Hove, West Sussex and East
Sussex, every year, with the file's address, SHA-256, publication date and
DfT's own notes. "[x]" (not available) is kept as null, never filled.

    python scripts/fetch_dft_bus09.py [--ods FILE --file-url URL] [--out data/dft_bus09.json]

Two requests a run (the page and the file), with a named User-Agent. DfT
updates the table each November.
"""

import argparse
import hashlib
import io
import json
import re
import sys
import urllib.request
import zipfile
from datetime import date
from pathlib import Path
from xml.etree import ElementTree as ET

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "dft_bus09.json"
PAGE = "https://www.gov.uk/government/statistical-data-sets/bus-statistics-data-tables"
UA = {"User-Agent": "adur-worthing-bus/1.0 (DfT BUS09 table, run by hand; "
                    "+https://github.com/dennislemennace/adur-worthing-bus)"}
LINK = re.compile(r'href="(https://assets\.publishing\.service\.gov\.uk/[^"]+/bus09\.ods)"')
# England first, then the authorities whose buses this site follows.
AREAS = {
    "E92000001": "England",
    "E06000043": "Brighton and Hove",
    "E10000032": "West Sussex",
    "E10000011": "East Sussex",
}
TABLES = {"BUS09a": "percent of non-frequent services on time",
          "BUS09b": "average excess waiting time on frequent services, minutes"}
# BUS09b is by authority only: it has no England row.
REQUIRED = {"BUS09a": tuple(AREAS), "BUS09b": tuple(c for c in AREAS if c != "E92000001")}
YEAR = re.compile(r"(19|20)\d\d")

_T = "{urn:oasis:names:tc:opendocument:xmlns:table:1.0}"
_X = "{urn:oasis:names:tc:opendocument:xmlns:text:1.0}"
_O = "{urn:oasis:names:tc:opendocument:xmlns:office:1.0}"


def _cell(c) -> str:
    value = c.get(_O + "value")
    if value is not None:
        return value
    return " ".join("".join(p.itertext()) for p in c.iter(_X + "p")).strip()


def read_ods(data: bytes) -> dict:
    """{sheet name: [[cell text, ...], ...]} from an ODS file's bytes."""
    root = ET.fromstring(zipfile.ZipFile(io.BytesIO(data)).read("content.xml"))
    sheets = {}
    for table in root.iter(_T + "table"):
        rows = []
        for r in table.iter(_T + "table-row"):
            row, blanks = [], 0
            for c in r:
                if c.tag not in (_T + "table-cell", _T + "covered-table-cell"):
                    continue
                # Runs of cells are written once with a repeat count. Blanks are
                # held until a value follows, so a run inside the row keeps every
                # later value in its own column, and the long run that ends a
                # row is never expanded.
                repeat = int(c.get(_T + "number-columns-repeated", "1"))
                text = _cell(c)
                if not text:
                    blanks += repeat
                    continue
                row += [""] * blanks + [text] * repeat
                blanks = 0
            if row:
                rows.append(row)
        sheets[table.get(_T + "name")] = rows
    return sheets


def _number(text: str):
    """'84' -> 84.0, '76.599999999999994' -> 76.6, '[x]' -> None."""
    try:
        return round(float(text), 1)
    except ValueError:
        return None


def table_rows(rows: list, required=tuple(AREAS)) -> dict:
    """{area code: {"name", "by_year_ending_march"}} for AREAS, from one sheet.

    The header is the first row with five or more year cells. BUS09b carries a
    region column and BUS09a does not, so the name is the cell before the first
    year. BUS09b has no England row, so only the authorities are required there."""
    header = next(r for r in rows if sum(bool(YEAR.fullmatch(c)) for c in r) >= 5)
    first = next(i for i, c in enumerate(header) if YEAR.fullmatch(c))
    years = header[first:]
    out = {}
    for r in rows:
        if r and r[0] in AREAS and r[0] not in out:
            out[r[0]] = {"name": r[first - 1],
                         "by_year_ending_march": {y: _number(v) for y, v in zip(years, r[first:])}}
    missing = sorted(set(required) - set(out))
    if missing:
        raise SystemExit(f"BUS09 sheet lacks {missing}: the table's layout has changed")
    return out


def build(ods: bytes, page_url: str, file_url: str, checked_on: str) -> dict:
    sheets = read_ods(ods)
    cover = [" ".join(r) for r in sheets.get("Cover_Sheet", [])]
    published = next((re.sub(r"^Last updated:?\s*", "", c) for c in cover
                      if c.startswith("Last updated")), None)
    notes = {r[0]: r[1] for r in sheets.get("Notes", []) if len(r) >= 2 and r[0].isdigit()}
    tables = {}
    for name, unit in TABLES.items():
        rows = sheets[name]
        title = next((r[0] for r in rows if r and r[0].startswith("Estimated")), name)
        tables[name] = {"title": title, "unit": unit, "areas": table_rows(rows, REQUIRED[name])}
    return {
        "_comment": "DfT's BUS09 bus punctuality table for England and the authorities this site "
                    "covers, written by scripts/fetch_dft_bus09.py. A backdrop, never a comparison: "
                    "see caveats.",
        "source": "Department for Transport, Bus statistics data tables, BUS09: Bus reliability "
                  "and punctuality (DfT punctuality survey to local authorities)",
        "page_url": page_url,
        "file_url": file_url,
        "file_sha256": hashlib.sha256(ods).hexdigest(),
        "published": published,
        "checked_on": checked_on,
        "licence": "Open Government Licence v3.0",
        "attribution": "Contains public sector information licensed under the Open Government "
                       "Licence v3.0. Source: Department for Transport.",
        "notes": notes,
        "caveats": [
            "Each authority's own estimate from its own monitoring and sample, for the year "
            "ending March; DfT publishes no sample sizes.",
            "BUS09a covers non-frequent services only; much of Brighton and Hove's network is "
            "frequent, so its figure describes a minority of its buses.",
            "By county or unitary authority: Adur and Worthing are inside West Sussex's figure "
            "and are not shown apart.",
            "Not comparable with this site's figures, which are measured per stop and route "
            "from recorded bus positions over weeks.",
            "null means DfT marked the cell [x], not available.",
        ],
        "tables": tables,
    }


def _get(url: str) -> bytes:
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as resp:
        return resp.read()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--ods", type=Path, help="a BUS09 file already downloaded (skips the page)")
    ap.add_argument("--file-url", default="", help="with --ods: the address it came from")
    ap.add_argument("--out", type=Path, default=OUT)
    a = ap.parse_args(argv)
    if a.ods:
        ods, file_url = a.ods.read_bytes(), a.file_url
    else:
        links = sorted(set(LINK.findall(_get(PAGE).decode("utf-8", "replace"))))
        if len(links) != 1:
            raise SystemExit(f"expected one bus09.ods link on {PAGE}, found {links}")
        file_url = links[0]
        ods = _get(file_url)
    doc = build(ods, PAGE, file_url, date.today().isoformat())
    a.out.write_text(json.dumps(doc, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    on_time = doc["tables"]["BUS09a"]["areas"]
    print(f"wrote {a.out} (published {doc['published']}); non-frequent on time, year ending "
          "March 2026: " + ", ".join(f"{v['name']} {v['by_year_ending_march'].get('2026')}"
                                     for v in on_time.values()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
