"""Bus Service Watch origins (scripts/snls/origins.py): every Sussex
output area with who lives there, joined by code, and refused if any table
misses an area or a district's people stop adding up to the Census."""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from snls import origins as o  # noqa: E402

CENSUS = [{"oa": "E00000001", "ward": "E05000001", "households": "100", "households_no_car": "20",
           "residents": "250", "residents_65_plus": "40"},
          {"oa": "E00000002", "ward": "E05000002", "households": "50", "households_no_car": "5",
           "residents": "120", "residents_65_plus": "30"}]
AREAS = {"E00000001": {"lsoa": "E01000001", "lat": 50.81, "lon": -0.37, "ruc21": "UN1", "ruc21_name": "Urban: Nearer to a major town or city"},
         "E00000002": {"lsoa": "E01000002", "lat": 50.95, "lon": -0.50, "ruc21": "RLN1", "ruc21_name": "Larger rural: Nearer to a major town or city"}}
UNDER_16 = ("GEOGRAPHY_CODE,C2021_AGE_12A_NAME,OBS_VALUE\nE00000001,Aged 4 years and under,3\n"
            "E00000001,Aged 10 to 15 years,4\nE00000002,Aged 5 to 9 years,2\n")
DISABLED = "GEOGRAPHY_CODE,C2021_DISABILITY_5_NAME,OBS_VALUE\nE00000001,Disabled under the Equality Act,45\nE00000002,Disabled under the Equality Act,30\n"
IMD = ("LSOA code (2021),LSOA name (2021),Index of Multiple Deprivation (IMD) Decile (where 1 is most deprived 10% of LSOAs)\n"
       "E01000001,A 001A,2\nE01000002,B 001A,9\n")
DISTRICT = {"E05000001": "Worthing", "E05000002": "Horsham"}


def test_each_area_is_joined_by_its_codes():
    rows = o.build_rows(CENSUS, AREAS, o.sum_by_area(UNDER_16), o.sum_by_area(DISABLED), o.imd_deciles(IMD),
                        DISTRICT, centroids={})
    a, b = rows
    assert a["residents_under_16"] == 7 and b["residents_under_16"] == 2, "the bands up to 15, summed"
    assert a["residents_disabled"] == 45 and a["imd_decile"] == 2 and b["imd_decile"] == 9, \
        "deprivation comes through the area's LSOA"
    assert (a["district"], a["ruc21"]) == ("Worthing", "UN1")
    assert a["centroid"] == "ons_boundary_point", "without the population-weighted file, say which point it is"


def test_a_population_weighted_centroid_replaces_the_boundary_point():
    rows = o.build_rows(CENSUS, AREAS, o.sum_by_area(UNDER_16), o.sum_by_area(DISABLED), o.imd_deciles(IMD),
                        DISTRICT, centroids={"E00000001": (50.812, -0.371)})
    assert (rows[0]["lat"], rows[0]["lon"], rows[0]["centroid"]) == (50.812, -0.371, "population_weighted")
    assert rows[1]["centroid"] == "ons_boundary_point"


def test_an_area_missing_from_any_table_stops_the_build():
    with pytest.raises(ValueError, match="E00000002"):
        o.build_rows(CENSUS, AREAS, o.sum_by_area(UNDER_16), {"E00000001": 45}, o.imd_deciles(IMD), DISTRICT, {})
    with pytest.raises(ValueError, match="E00000002"):
        o.build_rows(CENSUS, {"E00000001": AREAS["E00000001"]}, o.sum_by_area(UNDER_16), o.sum_by_area(DISABLED),
                     o.imd_deciles(IMD), DISTRICT, {})


def test_each_districts_people_add_up_to_the_census():
    """The acceptance test: within 0.5% of the Census per district."""
    rows = o.build_rows(CENSUS, AREAS, o.sum_by_area(UNDER_16), o.sum_by_area(DISABLED), o.imd_deciles(IMD),
                        DISTRICT, {})
    ok = o.district_check(rows, {"Worthing": 250, "Horsham": 120.5})
    assert all(d["within_half_a_percent"] for d in ok.values())
    with pytest.raises(ValueError, match="Horsham"):
        o.district_check(rows, {"Worthing": 250, "Horsham": 122})


def test_an_area_missing_an_age_band_is_refused_not_undercounted():
    """E00000002 has one band of the three up to 15: summed as it stood, its
    children were undercounted with nothing to say so."""
    with pytest.raises(ValueError, match="E00000002"):
        o.sum_by_area(UNDER_16, bands=3)
    full = UNDER_16 + "E00000001,Aged 5 to 9 years,1\nE00000002,Aged 4 years and under,1\nE00000002,Aged 10 to 15 years,1\n"
    assert o.sum_by_area(full, bands=3) == {"E00000001": 8, "E00000002": 4}
    with pytest.raises(ValueError, match="twice"):
        o.sum_by_area(full + "E00000001,Aged 5 to 9 years,1\n", bands=3)


def test_every_sussex_district_must_be_checked():
    """An empty or partial table of district totals passed with nothing checked."""
    rows = o.build_rows(CENSUS, AREAS, o.sum_by_area(UNDER_16), o.sum_by_area(DISABLED), o.imd_deciles(IMD),
                        DISTRICT, {})
    with pytest.raises(ValueError, match="Horsham"):
        o.district_check(rows, {"Worthing": 250}, expected={"Worthing", "Horsham"})
    with pytest.raises(ValueError, match="no totals"):
        o.district_check(rows, {}, expected={"Worthing", "Horsham"})


def test_a_partial_centroid_file_keeps_the_boundary_point_caveat():
    rows = o.build_rows(CENSUS, AREAS, o.sum_by_area(UNDER_16), o.sum_by_area(DISABLED), o.imd_deciles(IMD),
                        DISTRICT, centroids={"E00000001": (50.812, -0.371)})
    kind, caveats = o.centroid_summary(rows)
    assert "1 of 2" in kind
    assert any("boundary" in c["text"] for c in caveats), "an area still at a boundary point keeps its caveat"
