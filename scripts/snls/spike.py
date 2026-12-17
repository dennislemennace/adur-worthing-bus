#!/usr/bin/env python3
"""W0.4 spike, engine (b): time the Connection Scan engine on the Sussex network.

    python scripts/snls/spike.py [--gtfs build/regional/sussex_bus.gtfs.zip] [--day 2027-01-12]

Prints load time, network size, the time of one search (from a Sussex stop at
08:00, scanning 90 minutes), the same with route 700 removed, how many
searches the 700's removal changes, and what a full Sussex run would cost at
these speeds. The numbers go into docs/snls/SPIKE.md.
"""
from __future__ import annotations

import argparse
import random
import statistics
import sys
import time
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from snls.csa import INF, Network, secs  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--gtfs", default=str(ROOT / "build/regional/sussex_bus.gtfs.zip"))
    ap.add_argument("--day", default="2027-01-12")
    ap.add_argument("--origins", type=int, default=50)
    a = ap.parse_args()
    t0 = time.perf_counter()
    net = Network(a.gtfs, date.fromisoformat(a.day))
    load = time.perf_counter() - t0
    sussex = [i for i, s in enumerate(net.stop_ids) if s.startswith(("440", "149", "140"))]
    walks = sum(len(w) for w in net.walks)
    print(f"day {a.day}: {len(net.dep):,} connections, {len(net.trip_route):,} trips, {len(net.stop_ids):,} stops "
          f"({len(sussex):,} in Sussex), {walks:,} walking links; loaded in {load:.1f} s")
    rnd = random.Random(17)
    origins = rnd.sample(sussex, a.origins)
    depart = secs("08:00:00")
    without = net.routes_named("700")
    times, times_700, changed, reach, reach_700 = [], [], 0, [], []
    for o in origins:
        t1 = time.perf_counter()
        base = net.earliest_arrival({o: depart}, depart)
        t2 = time.perf_counter()
        sc = net.earliest_arrival({o: depart}, depart, without=without)
        t3 = time.perf_counter()
        times.append(t2 - t1); times_700.append(t3 - t2)
        within = lambda b: sum(1 for i in sussex if b[i] - depart <= 3600)  # noqa: E731
        reach.append(within(base)); reach_700.append(within(sc))
        changed += any(base[i] != sc[i] for i in sussex)
    q = statistics.median(times)
    print(f"one search: median {q*1000:.0f} ms (max {max(times)*1000:.0f} ms); with route 700 removed "
          f"({len(without)} route ids): median {statistics.median(times_700)*1000:.0f} ms")
    print(f"route 700's removal changes the result from {changed} of {a.origins} origins; "
          f"Sussex stops within an hour, median {statistics.median(reach)} with it, {statistics.median(reach_700)} without")
    # A full run: about 5,500 output areas, 12 departure times (3 windows x 4), 1 baseline + 377 services.
    full = 5500 * 12 * (1 + 377) * q
    print(f"full Sussex run at this speed, no pruning: {full/3600:,.0f} CPU hours; "
          f"on 20 parallel jobs: {full/3600/20:,.1f} hours each (GitHub's limit is 6)")
    pruned = 5500 * 12 * q * (1 + 377 * changed / a.origins)
    print(f"with exact pruning (re-run only the origins a service changes, here {changed/a.origins:.0%}): "
          f"{pruned/3600:,.1f} CPU hours")


if __name__ == "__main__":
    main()
