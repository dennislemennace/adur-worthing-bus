"""The Sussex network build (scripts/regional/build_network.py, for Bus
Service Watch): routes serving Sussex or its buffer are kept whole, routes far
away are dropped, and the output is a consistent GTFS."""
import csv
import io
import sys
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from regional.build_network import build  # noqa: E402

STOPS = [  # stop_id, lat, lon
    ("4400AD0001", 50.83, -0.27),   # Lancing, West Sussex
    ("149000000001", 50.83, -0.14), # Brighton
    ("140000000001", 50.87, 0.01),  # Lewes, East Sussex
    ("4000000001", 50.95, -0.40),   # Surrey-side stop inside the 10 km buffer (ATCO 400 is not Sussex)
    ("490000000001", 51.50, -0.12), # London, far beyond the buffer
    ("2400A0000001", 51.28, 1.08),  # Canterbury, Kent, far away
    ("2400A0000002", 51.30, 1.10),
]
TRIPS = [  # route, trip, service, stops in order
    ("R_SUSSEX", "T1", "S1", ["4400AD0001", "149000000001"]),
    ("R_BUFFER", "T2", "S2", ["4000000001", "4000000001"]),
    ("R_KENT", "T3", "S3", ["2400A0000001", "2400A0000002"]),
    ("R_LONDON", "T4", "S1", ["140000000001", "149000000001", "490000000001"]),
]


def _csv(rows, header):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(header)
    w.writerows(rows)
    return buf.getvalue()


def fixture(path: Path) -> Path:
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("agency.txt", _csv([("A", "Agency", "https://example.org", "Europe/London")],
                                      ["agency_id", "agency_name", "agency_url", "agency_timezone"]))
        z.writestr("stops.txt", _csv([(s, s, la, lo, "") for s, la, lo in STOPS],
                                     ["stop_id", "stop_name", "stop_lat", "stop_lon", "parent_station"]))
        z.writestr("routes.txt", _csv([(r, "A", r, 3) for r in sorted({t[0] for t in TRIPS})],
                                      ["route_id", "agency_id", "route_short_name", "route_type"]))
        z.writestr("trips.txt", _csv([(r, s, t, "SH1") for r, t, s, _ in TRIPS],
                                     ["route_id", "service_id", "trip_id", "shape_id"]))
        z.writestr("stop_times.txt", _csv(
            [(t, f"08:{i:02d}:00", f"08:{i:02d}:00", s, i + 1) for _, t, _, ss in TRIPS for i, s in enumerate(ss)],
            ["trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence"]))
        z.writestr("calendar.txt", _csv([(s, 1, 1, 1, 1, 1, 0, 0, "20261201", "20270131") for s in ("S1", "S2", "S3")],
                                        ["service_id", "monday", "tuesday", "wednesday", "thursday", "friday",
                                         "saturday", "sunday", "start_date", "end_date"]))
        z.writestr("calendar_dates.txt", _csv([("S3", "20261225", 2)], ["service_id", "date", "exception_type"]))
        z.writestr("frequencies.txt", _csv([], ["trip_id", "start_time", "end_time", "headway_secs"]))
        z.writestr("shapes.txt", _csv([("SH1", 50.8, -0.2, 1)], ["shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence"]))
    return path


def read(z, name):
    return list(csv.DictReader(io.TextIOWrapper(z.open(name), encoding="utf-8")))


def test_sussex_and_buffer_routes_are_kept_whole_and_far_routes_dropped(tmp_path):
    out = tmp_path / "sussex.zip"
    summary = build(fixture(tmp_path / "se.zip"), out)
    with zipfile.ZipFile(out) as z:
        routes = {r["route_id"] for r in read(z, "routes.txt")}
        assert routes == {"R_SUSSEX", "R_BUFFER", "R_LONDON"}, "Kent is outside Sussex and its buffer"
        london = [r["stop_id"] for r in read(z, "stop_times.txt") if r["trip_id"] == "T4"]
        assert london == ["140000000001", "149000000001", "490000000001"], "a route is kept whole, beyond Sussex"
        assert "490000000001" in {r["stop_id"] for r in read(z, "stops.txt")}
        assert "shapes.txt" not in z.namelist() and "shape_id" not in read(z, "trips.txt")[0]
    assert summary["routes_serving_sussex"] == 2 and summary["routes_only_in_buffer"] == 1


def test_the_output_is_a_consistent_gtfs(tmp_path):
    out = tmp_path / "sussex.zip"
    build(fixture(tmp_path / "se.zip"), out)
    with zipfile.ZipFile(out) as z:
        stops = {r["stop_id"] for r in read(z, "stops.txt")}
        trips = read(z, "trips.txt")
        dated = read(z, "calendar_dates.txt") if "calendar_dates.txt" in z.namelist() else []
        services = {r["service_id"] for r in read(z, "calendar.txt")} | {r["service_id"] for r in dated}
        assert all(r["stop_id"] in stops for r in read(z, "stop_times.txt")), "every stop time has its stop"
        assert all(t["service_id"] in services for t in trips), "every trip has a calendar"
        assert {r["service_id"] for r in read(z, "calendar.txt")} == {"S1", "S2"}, "Kent's calendar goes with Kent"
        assert "calendar_dates.txt" not in z.namelist(), "and so does its exception, leaving the table empty, so out"
        for name in z.namelist():
            assert read(z, name), f"{name} is present but empty: R5 refuses that"
        assert {r["route_id"] for r in read(z, "routes.txt")} == {t["route_id"] for t in trips}


def test_the_archive_is_checked_before_it_is_published(tmp_path):
    """The publication gate ran unit tests on fixtures and the derived files,
    never on the archive itself: a feed with no calendars still built, and the
    rolling release could hold a network with no services running at all."""
    from datetime import date
    from regional.build_network import check
    out = tmp_path / "sussex.zip"
    build(fixture(tmp_path / "se.zip"), out)
    floors = {"routes": 1, "stops": 1, "trips": 1}
    assert check(out, date(2026, 12, 14), floors=floors, days=5) == [], "a good archive passes (weekday-only fixture)"
    assert any("week" in p or "services" in p for p in check(out, date(2027, 3, 1), floors=floors, days=5)), \
        "calendars that have run out are a problem"
    assert any("routes" in p for p in check(out, date(2026, 12, 14))), "the real floors are far above a fixture"
    broken = tmp_path / "no-calendar.zip"
    with zipfile.ZipFile(out) as z, zipfile.ZipFile(broken, "w") as w:
        for name in z.namelist():
            if name != "calendar.txt":
                w.writestr(name, z.read(name))
    assert any("calendar" in p for p in check(broken, date(2026, 12, 14), floors=floors))
    workflow = (ROOT / ".github" / "workflows" / "sussex-network.yml").read_text()
    assert "build_network.py --check" in workflow
