#!/usr/bin/env python3
"""Bus Service Watch: every Sussex output area as an origin, with who lives
there.

One row per Census 2021 output area in the 13 Sussex districts:

- where: the ONS population-weighted centroid when a saved copy is given
  (`--centroids`, columns OA21CD, lat, lon), otherwise the point the ONS
  boundary file gives for the area, which lies inside it but is not weighted
  by where people live. Every row says which (`centroid`);
- who: residents, households, households with no car or van, residents 65
  and over (all from build/regional/census_sussex_oa.csv, written by
  scripts/build_ward_census.py --sussex --oa-out), residents under 16 (TS007B;
  the ONS publishes no single years of age, so no under-18 count, for an area
  this small), residents disabled under the Equality Act (TS038);
- how deprived: the 2025 Index of Multiple Deprivation decile of the area's
  LSOA (1 = the most deprived tenth of England);
- the ONS 2021 rural-urban class of the area.

Any area missing from any table stops the build, and so does a district whose
residents differ from the Census's own district total by more than 0.5%. Writes build/snls/origins.csv (large, not committed)
and data/snls/origins_summary.json (small, committed: counts, sources, method).

    python scripts/snls/origins.py [--centroids saved_pwc.csv] [--imd saved_file7.csv]
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import urllib.parse
import urllib.request
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from build_ward_census import NOMIS, NOMIS_PAGE, SUSSEX, UA, get  # noqa: E402

AREAS_URL = ("https://services1.arcgis.com/ESMARspQHYMw9BZ9/arcgis/rest/services/"
             "OA_2021_EW_BGC_V2_RUC/FeatureServer/0/query")
IMD_URL = ("https://assets.publishing.service.gov.uk/media/691ded56d140bbbaa59a2a7d/"
           "File_7_IoD2025_All_Ranks_Scores_Deciles_Population_Denominators.csv")
IMD_DECILE = "Index of Multiple Deprivation (IMD) Decile (where 1 is most deprived 10% of LSOAs)"
AGE_BROAD, DISABILITY, AGE_BANDS = "NM_2018_1", "NM_2056_1", "NM_2020_1"
FIELDS = ["oa", "lsoa", "ward", "district", "lat", "lon", "centroid", "residents", "households",
          "households_no_car", "residents_65_plus", "residents_under_16", "residents_disabled", "imd_decile",
          "ruc21", "ruc21_name"]


def sum_by_area(nomis_csv: str, bands: int | None = None) -> dict[str, int]:
    """`{area code: total}` over every row of a Nomis CSV (GEOGRAPHY_CODE, ..., OBS_VALUE).
    With `bands`, each area must have exactly that many distinct categories, none twice: a
    truncated download would otherwise undercount an area with nothing to say so."""
    out: dict[str, int] = {}
    seen: dict[str, set] = {}
    for r in csv.DictReader(io.StringIO(nomis_csv)):
        area = r["GEOGRAPHY_CODE"]
        category = tuple(v for k, v in r.items() if k not in ("GEOGRAPHY_CODE", "OBS_VALUE"))
        if category in seen.setdefault(area, set()):
            raise ValueError(f"{area} has the category {category} twice")
        seen[area].add(category)
        out[area] = out.get(area, 0) + int(float(r["OBS_VALUE"]))
    if bands is not None:
        short = sorted(a for a, cats in seen.items() if len(cats) != bands)
        if short:
            raise ValueError(f"{len(short)} areas lack some of the {bands} categories, among them {', '.join(short[:5])}")
    return out


def imd_deciles(file7_csv: str) -> dict[str, int]:
    return {r["LSOA code (2021)"]: int(r[IMD_DECILE]) for r in csv.DictReader(io.StringIO(file7_csv))}


def build_rows(census: list[dict], areas: dict, under_16: dict, disabled: dict, imd: dict,
               district_of_ward: dict, centroids: dict) -> list[dict]:
    rows, missing = [], []
    for c in census:
        oa = c["oa"]
        a = areas.get(oa)
        if a is None or oa not in under_16 or oa not in disabled or a["lsoa"] not in imd \
                or c["ward"] not in district_of_ward:
            missing.append(oa)
            continue
        lat, lon = centroids.get(oa, (a["lat"], a["lon"]))
        rows.append({"oa": oa, "lsoa": a["lsoa"], "ward": c["ward"], "district": district_of_ward[c["ward"]],
                     "lat": lat, "lon": lon,
                     "centroid": "population_weighted" if oa in centroids else "ons_boundary_point",
                     "residents": int(c["residents"]), "households": int(c["households"]),
                     "households_no_car": int(c["households_no_car"]),
                     "residents_65_plus": int(c["residents_65_plus"]),
                     "residents_under_16": under_16[oa], "residents_disabled": disabled[oa],
                     "imd_decile": imd[a["lsoa"]], "ruc21": a["ruc21"], "ruc21_name": a["ruc21_name"]})
    if missing:
        raise ValueError(f"{len(missing)} output areas lack a figure, among them {', '.join(missing[:5])}")
    return rows


def district_check(rows: list[dict], census_totals: dict[str, float], expected: set | None = None) -> dict:
    """Each district's residents summed from its areas against the Census's own
    district total; raises if any differs by more than 0.5%. With `expected`,
    every one of those districts must have a total and areas: an empty or
    partial table used to pass with nothing checked."""
    if expected is not None:
        if not census_totals:
            raise ValueError("no totals to check the districts against")
        missing = sorted(set(expected) - set(census_totals)) + \
            sorted(d for d in expected if not any(r["district"] == d for r in rows))
        if missing:
            raise ValueError(f"no total or no areas for {', '.join(dict.fromkeys(missing))}")
    out, bad = {}, []
    for name, total in sorted(census_totals.items()):
        summed = sum(r["residents"] for r in rows if r["district"] == name)
        diff = (summed - total) / total if total else 1.0
        ok = abs(diff) <= 0.005
        out[name] = {"output_areas": sum(1 for r in rows if r["district"] == name), "residents": summed,
                     "census_total": total, "difference_pct": round(diff * 100, 3), "within_half_a_percent": ok}
        if not ok:
            bad.append(f"{name} ({diff:+.2%})")
    if bad:
        raise ValueError(f"residents differ from the Census by more than 0.5% in {', '.join(bad)}")
    return out


def centroid_summary(rows: list[dict]) -> tuple:
    """(what the points are, the caveat for them), by count: one weighted
    centroid in a file of thousands used to label every area weighted."""
    weighted = sum(1 for r in rows if r["centroid"] == "population_weighted")
    boundary = {"text": "Where the ONS population-weighted centroid isn't used, an area sits at a point the ONS "
                        "boundary file gives, inside the area but not weighted to where people live.",
                "direction": "small in towns, where areas are a few streets; in large rural areas it can put people "
                             "further from, or nearer to, a stop than they live"}
    weighted_caveat = {"text": "Population-weighted centroids: everyone in an area is placed at one point.",
                       "direction": "small; larger in big rural areas"}
    if weighted == len(rows):
        return "population-weighted (ONS)", [weighted_caveat]
    if weighted == 0:
        return "the ONS boundary file's point inside each area (not population-weighted)", [boundary]
    return (f"mixed: {weighted} of {len(rows)} areas population-weighted (ONS), the rest the boundary file's point",
            [weighted_caveat, boundary])


# --- fetching (not under test: each answer is checked by build_rows) ---

def fetch_areas(codes: list[str]) -> dict:
    """Posted, not fetched: 200 codes in a GET address are too long for ArcGIS,
    which answers such a request with a 404."""
    out = {}
    for i in range(0, len(codes), 200):
        batch = codes[i:i + 200]
        body = urllib.parse.urlencode({"where": "OA21CD IN ({})".format(",".join(f"'{c}'" for c in batch)),
                                       "outFields": "OA21CD,LSOA21CD,LAT,LONG,RUC21CD,RUC21NM",
                                       "returnGeometry": "false", "f": "json"}).encode()
        req = urllib.request.Request(AREAS_URL, data=body, headers=UA)
        with urllib.request.urlopen(req, timeout=120) as resp:
            page = json.loads(resp.read().decode("utf-8"))
        for f in page.get("features") or []:
            a = f["attributes"]
            out[a["OA21CD"]] = {"lsoa": a["LSOA21CD"], "lat": round(a["LAT"], 6), "lon": round(a["LONG"], 6),
                                "ruc21": a["RUC21CD"], "ruc21_name": a["RUC21NM"]}
    return out


def fetch_nomis(dataset: str, column: str, codes: str) -> str:
    """Output areas in the Sussex districts, only the categories asked for, a page at a time."""
    geography = ",".join(f"{c}TYPE150" for c in SUSSEX)
    header, rows, offset = None, [], 0
    while True:
        q = urllib.parse.urlencode({"geography": geography, "measures": 20100, column: codes,
                                    "recordoffset": offset, "select": f"geography_code,{column}_name,obs_value"})
        lines = get(f"{NOMIS.format(dataset)}?{q}").splitlines()
        if not lines:
            break
        header = header or lines[0]
        page = [x for x in lines[1:] if x.strip()]
        rows.extend(page)
        if len(page) < NOMIS_PAGE:
            break
        offset += len(page)
    return "\n".join([header or ""] + rows) + "\n"


def fetch_district_totals() -> dict[str, int]:
    q = urllib.parse.urlencode({"geography": ",".join(SUSSEX), "measures": 20100, "c2021_age_19": 0,
                                "select": "geography_code,obs_value"})
    return {SUSSEX[r["GEOGRAPHY_CODE"]]: int(r["OBS_VALUE"])
            for r in csv.DictReader(io.StringIO(get(f"{NOMIS.format(AGE_BANDS)}?{q}")))}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--census-oa", default=str(ROOT / "build/regional/census_sussex_oa.csv"))
    ap.add_argument("--centroids", help="ONS OA 2021 population-weighted centroids, saved as CSV (OA21CD, lat, lon)")
    ap.add_argument("--imd", default=str(ROOT / "build/snls/iod2025_file7.csv"))
    ap.add_argument("--out", default=str(ROOT / "build/snls/origins.csv"))
    ap.add_argument("--summary", default=str(ROOT / "data/snls/origins_summary.json"))
    a = ap.parse_args()
    census = list(csv.DictReader(open(a.census_oa, encoding="utf-8")))
    wards = json.loads((ROOT / "data/regional/ward_buses_sussex.json").read_text())["wards"]
    district_of_ward = {code: w["district"] for code, w in wards.items()}
    centroids = {}
    if a.centroids:
        for r in csv.DictReader(open(a.centroids, encoding="utf-8-sig")):
            centroids[r["OA21CD"]] = (round(float(r["lat"]), 6), round(float(r["lon"]), 6))
    imd_text = Path(a.imd).read_text(encoding="utf-8-sig") if Path(a.imd).exists() else get(IMD_URL)
    print(f"{len(census)} output areas; fetching the ONS areas, two Nomis tables and the district totals")
    rows = build_rows(census, fetch_areas([c["oa"] for c in census]),
                      sum_by_area(fetch_nomis(AGE_BROAD, "c2021_age_12a", "1...3"), bands=3),
                      sum_by_area(fetch_nomis(DISABILITY, "c2021_disability_5", "1001"), bands=1),
                      imd_deciles(imd_text), district_of_ward, centroids)
    districts = district_check(rows, fetch_district_totals(), expected=set(SUSSEX.values()))
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
    kind, centroid_caveats = centroid_summary(rows)
    summary = {
        "_comment": "Written by scripts/snls/origins.py; the rows are in build/snls/origins.csv. Do not edit by hand.",
        "generated_on": date.today().isoformat(),
        "output_areas": len(rows), "residents": sum(r["residents"] for r in rows),
        "centroids": kind,
        "method": ("Census 2021 output areas in the 13 Sussex districts, each placed at its centroid, with residents, "
                   "households, households with no car or van, residents 65+ and under 16, residents disabled under "
                   "the Equality Act, the IMD 2025 decile of its LSOA, and its 2021 rural-urban class. Each "
                   "district's residents are checked against the Census's own district total (within 0.5%)."),
        "districts": districts,
        "sources": [
            {"name": "Census 2021 TS045, TS007A (via build/regional/census_sussex_oa.csv), TS007B and TS038 (Nomis)",
             "url": "https://www.nomisweb.co.uk/", "licence": "Open Government Licence v3.0"},
            {"name": "ONS Output Areas (December 2021) boundaries with 2021 rural-urban classification",
             "url": AREAS_URL.rsplit("/query", 1)[0], "licence": "Open Government Licence v3.0; OS and ONS Crown copyright"},
            {"name": "English Indices of Deprivation 2025, File 7 (MHCLG, corrected 17 November 2025)",
             "url": IMD_URL, "licence": "Open Government Licence v3.0"},
        ],
        "caveats": [
            *centroid_caveats,
            {"text": "Census 2021 counts people where they lived in March 2021.",
             "direction": "areas that have grown since are under-counted"},
        ],
    }
    Path(a.summary).parent.mkdir(parents=True, exist_ok=True)
    Path(a.summary).write_text(json.dumps(summary, ensure_ascii=False, indent=1) + "\n")
    print(f"{len(rows)} origins, {summary['residents']:,} residents -> {a.out}; summary -> {a.summary}")


if __name__ == "__main__":
    main()
