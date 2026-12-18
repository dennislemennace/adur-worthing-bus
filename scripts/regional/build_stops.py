#!/usr/bin/env python3
"""Write data/stop_report/stops/{440,149,140}.json: every Sussex bus stop with
its routes, operators, NaPTAN details, ward and district.

Stop Report: the app finds a stop and words
its emails from these ("High Street (Stop A, buses heading west)"), and routes
shelter reports by district. The comparison tool's Sussex wards (step 3) use
the same ward assignment. One file per ATCO area, so the web page loads only
the county it needs.

Inputs:
- the Sussex network (scripts/regional/build_network.py): which stops have
  buses, and which routes and operators call at each;
- NaPTAN for ATCO areas 140, 149 and 440 (keyless CSV): stop code, indicator,
  bearing, street and locality;
- ONS Wards (May 2025) for the 13 Sussex districts: each stop's ward and
  district by its position.

    python scripts/regional/build_stops.py [--gtfs build/regional/sussex_bus.gtfs.zip]
        [--naptan saved.csv] [--wards saved.geojson]
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import urllib.parse
import urllib.request
import zipfile
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from build_evidence import in_rings  # noqa: E402

AREAS = {"440": "West Sussex", "149": "Brighton & Hove", "140": "East Sussex"}
DISTRICTS = ["Adur", "Arun", "Chichester", "Crawley", "Horsham", "Mid Sussex", "Worthing",
             "Brighton and Hove", "Eastbourne", "Hastings", "Lewes", "Rother", "Wealden"]
NAPTAN_URL = "https://naptan.api.dft.gov.uk/v1/access-nodes?dataFormat=csv&atcoAreaCodes=140,149,440"
WARDS_URL = ("https://services1.arcgis.com/ESMARspQHYMw9BZ9/arcgis/rest/services/"
             "WD_MAY_2025_UK_BGC_V2/FeatureServer/0/query")
FIELDS = ["atco", "naptan", "name", "indicator", "bearing", "street", "locality", "district", "ward",
          "lat", "lon", "routes", "operators"]
UA = {"User-Agent": "adur-worthing-bus build (Sussex stops for Stop Report)"}


def _rows(z, name):
    with z.open(name) as f:
        yield from csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig", newline=""))


def network_stops(gtfs: Path) -> tuple[dict, list[str]]:
    """{atco: {name, lat, lon, routes: set, ops: set}} for Sussex stops with a bus, and the operator names."""
    with zipfile.ZipFile(gtfs) as z:
        agency = {r.get("agency_id", ""): r["agency_name"] for r in _rows(z, "agency.txt")}
        routes = {r["route_id"]: (r.get("route_short_name") or r.get("route_long_name") or "", agency.get(r.get("agency_id", ""), ""))
                  for r in _rows(z, "routes.txt")}
        trip_route = {r["trip_id"]: r["route_id"] for r in _rows(z, "trips.txt")}
        stops = {r["stop_id"]: {"name": r["stop_name"], "lat": float(r["stop_lat"]), "lon": float(r["stop_lon"]),
                                "routes": set(), "ops": set()}
                 for r in _rows(z, "stops.txt") if r["stop_id"][:3] in AREAS and r.get("stop_lat")}
        for r in _rows(z, "stop_times.txt"):
            s = stops.get(r["stop_id"])
            if s is not None:
                name, op = routes[trip_route[r["trip_id"]]]
                s["routes"].add(name)
                s["ops"].add(op)
    served = {a: s for a, s in stops.items() if s["routes"]}
    return served, sorted({op for s in served.values() for op in s["ops"] if op})


# A download that matches fewer of an area's stops than this is broken (an
# error page, a truncated file), not NaPTAN: the build stops rather than
# rewriting the stop list without codes, streets or bearings.
MIN_NAPTAN_SHARE = 0.9
MIN_STOPS_TO_JUDGE = 20
NAPTAN_COLUMNS = ("ATCOCode", "NaptanCode", "CommonName", "Indicator", "Street", "LocalityName", "Bearing")


def naptan_coverage_ok(matched: int, total: int) -> bool:
    return total < MIN_STOPS_TO_JUDGE or matched >= MIN_NAPTAN_SHARE * total


def parse_naptan(text: str) -> dict:
    reader = csv.DictReader(io.StringIO(text))
    missing = [c for c in NAPTAN_COLUMNS if c not in (reader.fieldnames or [])]
    if missing:
        raise ValueError(f"NaPTAN download is not the stops CSV (no {', '.join(missing)} column)")
    out = {}
    for r in reader:
        atco = (r.get("ATCOCode") or "").strip()
        if atco:
            out[atco] = {k: (r.get(c) or "").strip() for k, c in (
                ("naptan", "NaptanCode"), ("name", "CommonName"), ("indicator", "Indicator"),
                ("street", "Street"), ("locality", "LocalityName"), ("bearing", "Bearing"))}
    return out


def fetch_wards() -> dict:
    where = "LAD25NM IN ({})".format(", ".join(f"'{d}'" for d in DISTRICTS))
    q = urllib.parse.urlencode({"where": where, "outFields": "WD25CD,WD25NM,LAD25NM", "outSR": 4326,
                                "geometryPrecision": 5, "f": "geojson"})
    with urllib.request.urlopen(urllib.request.Request(f"{WARDS_URL}?{q}", headers=UA), timeout=120) as r:
        return json.loads(r.read().decode("utf-8"))


def ward_index(geojson: dict) -> list:
    """[(min_lon, min_lat, max_lon, max_lat, rings, code, district)] for a box test before the ring test."""
    out = []
    for f in geojson.get("features") or []:
        g, p = f.get("geometry"), f.get("properties") or {}
        if not g:
            continue
        rings = g["coordinates"] if g["type"] == "Polygon" else [r for poly in g["coordinates"] for r in poly]
        xs = [x for ring in rings for x, _ in ring]; ys = [y for ring in rings for _, y in ring]
        out.append((min(xs), min(ys), max(xs), max(ys), rings, p["WD25CD"], p["LAD25NM"]))
    return out


def locate(index: list, lon: float, lat: float) -> tuple[str, str]:
    for x0, y0, x1, y1, rings, code, district in index:
        if x0 <= lon <= x1 and y0 <= lat <= y1 and in_rings(rings, lon, lat):
            return code, district
    return "", ""


def build(gtfs: Path, naptan_text: str, wards: dict, today: str | None = None) -> dict[str, dict]:
    stops, operators = network_stops(gtfs)
    op_index = {o: i for i, o in enumerate(operators)}
    naptan = parse_naptan(naptan_text)
    index = ward_index(wards)
    files = {}
    for prefix, area in AREAS.items():
        rows = []
        for atco in sorted(a for a in stops if a.startswith(prefix)):
            s, n = stops[atco], naptan.get(atco, {})
            ward, district = locate(index, s["lon"], s["lat"])
            rows.append([atco, n.get("naptan", ""), n.get("name") or s["name"], n.get("indicator", ""), n.get("bearing", ""),
                         n.get("street", ""), n.get("locality", ""), district, ward, round(s["lat"], 5), round(s["lon"], 5),
                         sorted(s["routes"], key=lambda r: (len(r), r)), sorted(op_index[o] for o in s["ops"] if o)])
        matched = sum(1 for r in rows if r[1] or naptan.get(r[0]))
        if not naptan_coverage_ok(matched, len(rows)):
            raise ValueError(f"NaPTAN matched {matched} of {len(rows)} {area} stops: the download looks broken")
        files[prefix] = {
            "_comment": (f"Every {area} bus stop with a bus in the Sussex network, for Stop Report. Written by "
                         "scripts/regional/build_stops.py; do not edit by hand. Each stop is a row in the order of 'fields'; "
                         "'operators' holds indexes into the operator list. Schema checked by tests/test_curated_data.py."),
            "built_on": today or date.today().isoformat(), "area": area, "atco_prefix": prefix,
            "source": {"network": "BODS South East GTFS via scripts/regional/build_network.py",
                       "naptan": NAPTAN_URL, "wards": "ONS Wards (May 2025) UK BGC V2",
                       "licence": "Open Government Licence v3.0 (BODS, NaPTAN, ONS); ONS and OS Crown copyright"},
            "fields": FIELDS, "operators": operators, "stops": rows}
    return files


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--gtfs", default=str(ROOT / "build/regional/sussex_bus.gtfs.zip"))
    ap.add_argument("--naptan"); ap.add_argument("--wards")
    ap.add_argument("--out", default=str(ROOT / "data/stop_report/stops"))
    a = ap.parse_args()
    if a.naptan:
        naptan = Path(a.naptan).read_text(encoding="utf-8-sig")
    else:
        with urllib.request.urlopen(urllib.request.Request(NAPTAN_URL, headers=UA), timeout=120) as r:
            naptan = r.read().decode("utf-8-sig")
    wards = json.loads(Path(a.wards).read_text()) if a.wards else fetch_wards()
    files = build(Path(a.gtfs), naptan, wards)
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    for prefix, doc in files.items():
        p = out / f"{prefix}.json"
        p.write_text(json.dumps(doc, ensure_ascii=False, separators=(",", ":")) + "\n")
        located = sum(1 for s in doc["stops"] if s[7])
        print(f"{doc['area']}: {len(doc['stops'])} stops, {located} placed in a district, {p.stat().st_size:,} bytes -> {p}")


if __name__ == "__main__":
    main()
