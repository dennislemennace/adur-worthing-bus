"""The Sussex stop lists (scripts/regional/build_stops.py, for Stop Report):
each stop with a bus gets its NaPTAN details, routes, operators, ward and
district, split by ATCO area."""
import csv
import io
import sys
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from regional.build_stops import FIELDS, build  # noqa: E402


def _csv(rows, header):
    b = io.StringIO()
    w = csv.writer(b, lineterminator="\n")
    w.writerow(header)
    w.writerows(rows)
    return b.getvalue()


def gtfs(path):
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("agency.txt", _csv([("SC", "Stagecoach South"), ("BH", "Brighton & Hove Buses")], ["agency_id", "agency_name"]))
        z.writestr("routes.txt", _csv([("R700", "SC", "700"), ("R2", "BH", "2"), ("R12X", "BH", "12X")],
                                      ["route_id", "agency_id", "route_short_name"]))
        z.writestr("trips.txt", _csv([("R700", "T1"), ("R2", "T2"), ("R12X", "T3")], ["route_id", "trip_id"]))
        z.writestr("stops.txt", _csv([("4400AD0204", "High St", 50.5, -0.5), ("149000000001", "Clock Tower", 50.5, 0.5),
                                      ("4400AD0999", "No buses", 50.5, -0.4), ("1400ZZ0001", "Off the map", 52.0, 0.0)],
                                     ["stop_id", "stop_name", "stop_lat", "stop_lon"]))
        z.writestr("stop_times.txt", _csv([("T1", "4400AD0204"), ("T2", "4400AD0204"), ("T3", "4400AD0204"),
                                           ("T2", "149000000001"), ("T1", "1400ZZ0001")], ["trip_id", "stop_id"]))
    return path


NAPTAN = _csv([("4400AD0204", "wsxgpgad", "High Street", "Stop A", "Brunswick Road", "Shoreham-by-Sea", "W")],
              ["ATCOCode", "NaptanCode", "CommonName", "Indicator", "Street", "LocalityName", "Bearing"])
SQUARE = lambda x0, x1: [[[x0, 50.0], [x1, 50.0], [x1, 51.0], [x0, 51.0], [x0, 50.0]]]  # noqa: E731
WARDS = {"features": [
    {"properties": {"WD25CD": "E05000001", "WD25NM": "West ward", "LAD25NM": "Adur"}, "geometry": {"type": "Polygon", "coordinates": SQUARE(-1.0, 0.0)}},
    {"properties": {"WD25CD": "E05000002", "WD25NM": "East ward", "LAD25NM": "Brighton and Hove"}, "geometry": {"type": "Polygon", "coordinates": SQUARE(0.0, 1.0)}},
]}


def test_each_stop_with_a_bus_gets_its_details_ward_and_district(tmp_path):
    files = build(gtfs(tmp_path / "net.zip"), NAPTAN, WARDS, today="2026-12-17")
    ws = files["440"]
    assert ws["area"] == "West Sussex" and ws["fields"] == FIELDS
    rows = {r[0]: dict(zip(FIELDS, r)) for r in ws["stops"]}
    assert set(rows) == {"4400AD0204"}, "a stop no bus calls at is left out"
    s = rows["4400AD0204"]
    assert (s["naptan"], s["name"], s["indicator"], s["street"], s["locality"], s["bearing"]) == \
        ("wsxgpgad", "High Street", "Stop A", "Brunswick Road", "Shoreham-by-Sea", "W")
    assert (s["district"], s["ward"]) == ("Adur", "E05000001")
    assert s["routes"] == ["2", "12X", "700"], "shortest names first, then in order"
    assert [ws["operators"][i] for i in s["operators"]] == ["Brighton & Hove Buses", "Stagecoach South"]


def test_without_naptan_the_timetable_name_is_kept_and_an_unplaced_stop_has_no_district(tmp_path):
    files = build(gtfs(tmp_path / "net.zip"), NAPTAN, WARDS)
    bh = dict(zip(FIELDS, files["149"]["stops"][0]))
    assert (bh["name"], bh["naptan"], bh["district"]) == ("Clock Tower", "", "Brighton and Hove")
    off = dict(zip(FIELDS, files["140"]["stops"][0]))
    assert (off["district"], off["ward"]) == ("", ""), "outside every ward: said, not guessed"


def test_an_error_page_from_naptan_stops_the_build_rather_than_blanking_every_stop(tmp_path):
    """A 200 response holding an error page parsed as no stops at all, and
    every Sussex stop list was rewritten without codes, streets or bearings."""
    import pytest
    from regional.build_stops import naptan_coverage_ok, parse_naptan
    with pytest.raises(ValueError, match="ATCOCode"):
        parse_naptan("<html><body>Service unavailable</body></html>")
    with pytest.raises(ValueError):
        build(gtfs(tmp_path / "net.zip"), "<html>error</html>", WARDS)
    assert naptan_coverage_ok(matched=1900, total=2000)
    assert not naptan_coverage_ok(matched=0, total=2000), "a whole area unmatched is a broken download"
    assert naptan_coverage_ok(matched=0, total=1), "a handful of stops can't judge a download"
