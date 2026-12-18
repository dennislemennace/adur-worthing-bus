#!/usr/bin/env python3
"""Engine trial, engine (a): time r5py on the Sussex network, and check how far
the plain-Python Connection Scan engine (b) agrees with it (decision D-10).

Runs on a GitHub runner (.github/workflows/snls-spike.yml): r5py needs Java
21 and a street map, neither of which belongs on the owner's machine.

Same day, departure and origins as scripts/snls/spike.py (Tuesday 12 January
2027, 08:00, 50 random Sussex stops from seed 17), destinations every Sussex
stop, at most 90 minutes. r5py walks the OpenStreetMap network; engine (b)
uses straight lines, so some difference is expected. The point is its size.

    python scripts/snls/spike_r5py.py --gtfs sussex_bus.gtfs.zip --osm sussex.osm.pbf [--out spike_r5py.json]
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import random
import statistics
import sys
import time
import zipfile
from datetime import date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from snls.csa import INF, Network, secs  # noqa: E402

DAY = date(2027, 1, 12)
DEPART = "08:00:00"
HORIZON_MIN = 90


def without_route(gtfs: Path, short_name: str, out: Path) -> Path:
    """A copy of the GTFS with every trip of the routes called `short_name` removed."""
    with zipfile.ZipFile(gtfs) as z, zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as w:
        read = lambda n: list(csv.DictReader(io.TextIOWrapper(z.open(n), encoding="utf-8-sig")))  # noqa: E731
        routes = {r["route_id"] for r in read("routes.txt") if r.get("route_short_name") == short_name}
        trips = read("trips.txt")
        gone = {t["trip_id"] for t in trips if t["route_id"] in routes}
        for name in z.namelist():
            if name in ("trips.txt", "stop_times.txt"):
                with z.open(name) as f, w.open(name, "w") as raw:
                    tw = io.TextIOWrapper(raw, encoding="utf-8", newline="")
                    reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
                    cw = csv.DictWriter(tw, fieldnames=reader.fieldnames, lineterminator="\n")
                    cw.writeheader()
                    for r in reader:
                        if r["trip_id"] not in gone:
                            cw.writerow(r)
                    tw.flush()
                    tw.detach()
            else:
                w.writestr(name, z.read(name))
    return out


def matrix(r5py, network, points, departure, window_min=10, walk_kmh=None):
    """Travel times in minutes, {(from, to): minutes}, across r5py versions.
    `window_min`: r5py's departure window (its default is 10 minutes; 1 is a
    single departure, like engine (b)). `walk_kmh`: None keeps r5py's 3.6."""
    modes = [r5py.TransportMode.TRANSIT, r5py.TransportMode.WALK]
    kw = dict(origins=points["origins"], destinations=points["destinations"], departure=departure,
              transport_modes=modes, max_time=timedelta(minutes=HORIZON_MIN),
              departure_time_window=timedelta(minutes=window_min))
    if walk_kmh:
        kw["speed_walking"] = walk_kmh
    if hasattr(r5py, "TravelTimeMatrix"):
        df = r5py.TravelTimeMatrix(network, **kw)
    else:  # r5py before 1.0
        df = r5py.TravelTimeMatrixComputer(network, **kw).compute_travel_times()
    df = df.dropna(subset=["travel_time"])
    return {(int(a), int(b)): float(t) for a, b, t in zip(df["from_id"], df["to_id"], df["travel_time"])}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--gtfs", required=True)
    ap.add_argument("--osm", required=True)
    ap.add_argument("--out", default="spike_r5py.json")
    ap.add_argument("--origins", type=int, default=50)
    # Defaults reproduce the first run (17 December 2026). The like-for-like
    # rerun: --window-min 1 --walk-kmh 4.8 --csa-walk-m 800.
    ap.add_argument("--window-min", type=int, default=10, help="r5py's departure window, minutes")
    ap.add_argument("--walk-kmh", type=float, default=None, help="r5py's walking speed (default: r5py's own, 3.6)")
    ap.add_argument("--csa-walk-m", type=float, default=400, help="engine (b)'s longest walking link, metres")
    a = ap.parse_args()
    import geopandas as gpd
    import r5py
    from shapely.geometry import Point

    net_b = Network(a.gtfs, DAY, max_walk_m=a.csa_walk_m)
    sussex = [i for i, s in enumerate(net_b.stop_ids) if s.startswith(("440", "149", "140"))]
    origins = random.Random(17).sample(sussex, a.origins)
    pts = lambda idx: gpd.GeoDataFrame({"id": idx}, geometry=[Point(net_b.coords[i][1], net_b.coords[i][0]) for i in idx], crs="EPSG:4326")  # noqa: E731
    points = {"origins": pts(origins), "destinations": pts(sussex)}
    departure = datetime.combine(DAY, datetime.strptime(DEPART, "%H:%M:%S").time())
    result = {"day": DAY.isoformat(), "depart": DEPART, "origins": a.origins, "destinations": len(sussex),
              "r5py_version": getattr(r5py, "__version__", "?"),
              "settings": {"r5py_window_min": a.window_min, "r5py_walk_kmh": a.walk_kmh or "r5py default (3.6)",
                           "csa_walk_m": a.csa_walk_m, "csa_walk": "straight line x 1.3 at 4.8 km/h"}}

    t0 = time.perf_counter(); network = r5py.TransportNetwork(a.osm, [a.gtfs]); result["network_build_s"] = round(time.perf_counter() - t0, 1)
    t0 = time.perf_counter(); ttm = matrix(r5py, network, points, departure, a.window_min, a.walk_kmh); result["matrix_s"] = round(time.perf_counter() - t0, 1)
    alt = without_route(Path(a.gtfs), "700", Path(a.gtfs).with_name("without_700.gtfs.zip"))
    t0 = time.perf_counter(); network_700 = r5py.TransportNetwork(a.osm, [str(alt)]); result["scenario_build_s"] = round(time.perf_counter() - t0, 1)
    t0 = time.perf_counter(); ttm_700 = matrix(r5py, network_700, points, departure, a.window_min, a.walk_kmh); result["scenario_matrix_s"] = round(time.perf_counter() - t0, 1)

    # Engine (b) on the same pairs. r5py's single departure minute, not a window.
    dep = secs(DEPART)
    diffs, only_r5py, only_csa = [], 0, 0
    for o in origins:
        best = net_b.earliest_arrival({o: dep}, dep, horizon=HORIZON_MIN * 60)
        for d in sussex:
            b = (best[d] - dep) / 60 if best[d] < INF and best[d] - dep <= HORIZON_MIN * 60 else None
            r = ttm.get((o, d))
            if b is not None and r is not None:
                diffs.append(b - r)
            elif r is not None:
                only_r5py += 1
            elif b is not None:
                only_csa += 1
    absd = [abs(x) for x in diffs]
    result["agreement"] = {
        "pairs_both_reach": len(diffs), "reached_only_by_r5py": only_r5py, "reached_only_by_csa": only_csa,
        "median_abs_diff_min": round(statistics.median(absd), 1) if absd else None,
        "csa_minus_r5py_median_min": round(statistics.median(diffs), 1) if diffs else None,
        "within_5_min": round(sum(x <= 5 for x in absd) / len(absd), 3) if absd else None,
        "within_10_min": round(sum(x <= 10 for x in absd) / len(absd), 3) if absd else None}
    changed = sum(1 for o in origins if any(ttm.get((o, d)) != ttm_700.get((o, d)) for d in sussex))
    result["r5py_origins_changed_by_700"] = changed
    Path(a.out).write_text(json.dumps(result, indent=1) + "\n")
    print(json.dumps(result, indent=1))


if __name__ == "__main__":
    main()
