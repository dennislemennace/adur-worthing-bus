#!/usr/bin/env python3
"""Build the Sussex bus network: every route that serves Sussex, whole.

Bus Service Watch's network, shared with the
comparison tool (every Sussex ward) and Stop Report (every Sussex
stop with its routes). The corridor timetable (scripts/build_timetable.py)
keeps only the coast box and trims routes to it, so it cannot answer anything
Sussex-wide; this keeps routes whole.

From the BODS South East GTFS, a route is kept if any of its trips calls at:
- a Sussex stop: ATCO prefix 440 (West Sussex), 149 (Brighton & Hove) or
  140 (East Sussex); or
- any stop within the buffer, Sussex's stop extent widened by BUFFER_KM, so
  the routes a Sussex resident could change to just over the border count as
  alternatives.

A kept route keeps every trip and every stop it calls at, wherever they are:
a scenario that removes a service must see where it goes beyond Sussex.
Calendars, agencies and the rest follow the kept trips. Shapes are dropped
(no consumer needs them; they are most of the file). The output is a valid
GTFS zip, too large for Pages: the workflow will publish it as a release
asset, and only small derived files go to data/.

    python scripts/regional/build_network.py [--gtfs south_east.zip]
        [--out build/regional/sussex_bus.gtfs.zip]
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import math
import sys
import zipfile
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SUSSEX_PREFIXES = ("440", "149", "140")
BUFFER_KM = 10.0
CARRIED = ("agency.txt", "feed_info.txt")  # copied whole if present
KM_PER_DEG_LAT = 111.32


def _rows(z: zipfile.ZipFile, name: str):
    with z.open(name) as f:
        yield from csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig", newline=""))


def _header(z: zipfile.ZipFile, name: str) -> list[str]:
    with z.open(name) as f:
        return next(csv.reader(io.TextIOWrapper(f, encoding="utf-8-sig", newline="")))


def is_sussex(stop_id: str) -> bool:
    return stop_id.startswith(SUSSEX_PREFIXES)


def buffer_box(stops: dict[str, tuple[float, float]], km: float = BUFFER_KM) -> tuple[float, float, float, float]:
    """Sussex's stop extent widened by `km` on every side: (min_lat, max_lat, min_lon, max_lon)."""
    pts = [p for s, p in stops.items() if is_sussex(s)]
    if not pts:
        raise SystemExit("no Sussex stops (ATCO 440, 149, 140) in this feed")
    lats, lons = [p[0] for p in pts], [p[1] for p in pts]
    dlat = km / KM_PER_DEG_LAT
    dlon = km / (KM_PER_DEG_LAT * math.cos(math.radians((min(lats) + max(lats)) / 2)))
    return min(lats) - dlat, max(lats) + dlat, min(lons) - dlon, max(lons) + dlon


def build(src: Path, out: Path) -> dict:
    with zipfile.ZipFile(src) as z:
        names = set(z.namelist())
        for need in ("stops.txt", "routes.txt", "trips.txt", "stop_times.txt"):
            if need not in names:
                raise SystemExit(f"{src} has no {need}")
        stops = {}
        for r in _rows(z, "stops.txt"):
            try:
                stops[r["stop_id"]] = (float(r["stop_lat"]), float(r["stop_lon"]))
            except (KeyError, ValueError):
                continue  # stations without coordinates are not stops buses call at
        lo_lat, hi_lat, lo_lon, hi_lon = buffer_box(stops)
        in_buffer = {s for s, (la, lo) in stops.items()
                     if is_sussex(s) or (lo_lat <= la <= hi_lat and lo_lon <= lo <= hi_lon)}
        trip_route = {r["trip_id"]: r["route_id"] for r in _rows(z, "trips.txt")}
        # Pass 1: which routes call at a Sussex or buffer stop, and which reach Sussex itself.
        kept_routes, sussex_routes = set(), set()
        for r in _rows(z, "stop_times.txt"):
            if r["stop_id"] in in_buffer:
                route = trip_route.get(r["trip_id"])
                if route:
                    kept_routes.add(route)
                    if is_sussex(r["stop_id"]):
                        sussex_routes.add(route)
        kept_trips = {t for t, route in trip_route.items() if route in kept_routes}
        out.parent.mkdir(parents=True, exist_ok=True)
        counts = {}
        with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as w:
            def write(name, header, rows):
                # Streamed into the zip: the feed's stop times are millions of rows.
                n = 0
                with w.open(name, "w", force_zip64=True) as raw:
                    tw = io.TextIOWrapper(raw, encoding="utf-8", newline="")
                    cw = csv.DictWriter(tw, fieldnames=header, extrasaction="ignore", lineterminator="\n")
                    cw.writeheader()
                    for row in rows:
                        cw.writerow(row)
                        n += 1
                    tw.flush()
                    tw.detach()
                counts[name] = n
            # Pass 2: the kept trips' stop times, and the stops they use.
            used_stops = set()
            def kept_stop_times():
                for r in _rows(z, "stop_times.txt"):
                    if r["trip_id"] in kept_trips:
                        used_stops.add(r["stop_id"])
                        yield r
            write("stop_times.txt", _header(z, "stop_times.txt"), kept_stop_times())
            parents = set()
            def kept_stops():
                for r in _rows(z, "stops.txt"):
                    if r["stop_id"] in used_stops:
                        if r.get("parent_station"):
                            parents.add(r["parent_station"])
                        yield r
            stop_rows = list(kept_stops())
            stop_rows += [r for r in _rows(z, "stops.txt") if r["stop_id"] in parents - used_stops]
            write("stops.txt", _header(z, "stops.txt"), stop_rows)
            trips = [r for r in _rows(z, "trips.txt") if r["trip_id"] in kept_trips]
            services = {r["service_id"] for r in trips}
            write("trips.txt", [h for h in _header(z, "trips.txt") if h != "shape_id"], trips)
            routes = [r for r in _rows(z, "routes.txt") if r["route_id"] in kept_routes]
            agencies = {r.get("agency_id", "") for r in routes}
            write("routes.txt", _header(z, "routes.txt"), routes)
            for name in ("calendar.txt", "calendar_dates.txt"):
                if name in names:
                    cal = [r for r in _rows(z, name) if r["service_id"] in services]
                    if cal:
                        write(name, _header(z, name), cal)
            # An optional table with no rows is left out: R5 (r5py) refuses a
            # GTFS with an empty table ("Table is present ... but it has no entries").
            if "frequencies.txt" in names:
                freq = [r for r in _rows(z, "frequencies.txt") if r["trip_id"] in kept_trips]
                if freq:
                    write("frequencies.txt", _header(z, "frequencies.txt"), freq)
            if "agency.txt" in names:
                write("agency.txt", _header(z, "agency.txt"),
                      (r for r in _rows(z, "agency.txt") if not agencies - {""} or r.get("agency_id", "") in agencies))
            if "feed_info.txt" in names:
                info = list(_rows(z, "feed_info.txt"))
                if info:
                    write("feed_info.txt", _header(z, "feed_info.txt"), info)
    sha = hashlib.sha256()
    with open(src, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            sha.update(chunk)
    return {
        "built_on": date.today().isoformat(),
        "source": "BODS South East GTFS", "source_sha256": sha.hexdigest(),
        "sussex_prefixes": list(SUSSEX_PREFIXES), "buffer_km": BUFFER_KM,
        "buffer_box": [round(v, 5) for v in (lo_lat, hi_lat, lo_lon, hi_lon)],
        "routes_serving_sussex": len(sussex_routes), "routes_only_in_buffer": len(kept_routes - sussex_routes),
        "counts": {k.removesuffix(".txt"): v for k, v in counts.items()},
        "output_bytes": out.stat().st_size,
    }


# The least a real week's Sussex network has (17 December 2026: 606 routes,
# 15,847 stops, 148,938 trips), set well below it so ordinary change passes.
FLOORS = {"routes": 200, "stops": 5000, "trips": 30000}


def check(path: Path, start: date, floors: dict | None = None, days: int = 7) -> list[str]:
    """What is wrong with a built network before it is published: too small,
    a trip or stop time pointing at nothing, no calendar, or a day in the next
    week with no services. [] when it can be published."""
    from datetime import timedelta
    floors = FLOORS if floors is None else floors
    problems = []
    with zipfile.ZipFile(path) as z:
        names = set(z.namelist())
        if not ({"calendar.txt", "calendar_dates.txt"} & names):
            return ["no calendar.txt or calendar_dates.txt: no trip can run"]
        routes = {r["route_id"] for r in _rows(z, "routes.txt")}
        stops = {r["stop_id"] for r in _rows(z, "stops.txt")}
        trips = {r["trip_id"]: r for r in _rows(z, "trips.txt")}
        for name, n in (("routes", len(routes)), ("stops", len(stops)), ("trips", len(trips))):
            if n < floors[name]:
                problems.append(f"only {n} {name}, under the floor of {floors[name]}")
        services = set()
        for name in ("calendar.txt", "calendar_dates.txt"):
            if name in names:
                services |= {r["service_id"] for r in _rows(z, name)}
        orphans = sum(1 for t in trips.values() if t["service_id"] not in services or t["route_id"] not in routes)
        if orphans:
            problems.append(f"{orphans} trips have no calendar or no route")
        bad = sum(1 for r in _rows(z, "stop_times.txt") if r["trip_id"] not in trips or r["stop_id"] not in stops)
        if bad:
            problems.append(f"{bad} stop times point at a missing trip or stop")
        sys.path.insert(0, str(ROOT / "scripts"))
        from snls.csa import active_services
        used = {t["service_id"] for t in trips.values()}
        empty = [d.isoformat() for d in (start + timedelta(days=i) for i in range(days))
                 if not (active_services(z, d) & used)]
        if empty:
            problems.append(f"no services run on {len(empty)} of the next {days} days (first {empty[0]}): "
                            "calendars that have run out over the coming week")
    return problems


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--gtfs", help="a downloaded BODS South East GTFS zip (default: download it)")
    ap.add_argument("--out", default=str(ROOT / "build/regional/sussex_bus.gtfs.zip"))
    ap.add_argument("--check", metavar="ZIP", help="check a built network instead of building one; fails if unfit")
    a = ap.parse_args()
    if a.check:
        problems = check(Path(a.check), date.today())
        for p in problems:
            print(f"::error::{p}")
        print("The network can be published." if not problems else f"{len(problems)} problem(s): not published.")
        raise SystemExit(1 if problems else 0)
    src = Path(a.gtfs) if a.gtfs else Path(a.out).with_name("south_east.gtfs.zip")
    if not a.gtfs:
        sys.path.insert(0, str(ROOT / "scripts"))
        from build_timetable import GTFS_URL, download_gtfs
        src.parent.mkdir(parents=True, exist_ok=True)
        download_gtfs(GTFS_URL, str(src))
    summary = build(src, Path(a.out))
    Path(a.out).with_suffix(".summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
