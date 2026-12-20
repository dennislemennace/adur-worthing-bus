"""Prepare an offline, scoped archive inventory from checksum-pinned WBB releases.

Only dated files supplied locally can attest to missing capture. Other dates
remain unknown. The native trip catalogue is restricted to audited gaps.
"""

import argparse
from datetime import date, datetime, time, timedelta, timezone
import gzip
import json
from pathlib import Path
import re

from backfill_store import RunLock, StoreError, work_dir, write_bytes
from observation_contract import LONDON, digest_file
from plan_delay_backfill import _merge, gaps_from_audit


def trips(schedule, wanted):
    day = date.fromisoformat(schedule["day"])
    for trip, pattern, ref, start, _ in schedule["trips"]:
        route = schedule["patterns"][pattern]
        endpoints = wanted.get((route["operator"], route["service"]))
        if not endpoints:
            continue
        profile = schedule["profiles"][ref]
        points = [
            [i, route["atcos"][i], start + profile["offsets"][i]]
            for i, flag in enumerate(profile["timepoints"])
            if flag == 1
        ]
        if any((a[1], b[1]) in endpoints for a, b in zip(points, points[1:])):
            yield dict(
                trip_id=trip,
                pattern=pattern,
                operator=route["operator"],
                service=route["service"],
                day_type="weekday" if day.weekday() < 5 else "weekend",
                timing_points=points,
            )


def inventory_day(doc, wanted):
    day = doc["day"]
    sources = doc["provenance"]["sources"]
    feed = doc["coverage"]["feeds"]["gtfs_rt"]
    if doc["schedule"]["day"] != day or doc["provenance"]["config"]["corridor_only"]:
        raise StoreError("incomplete or inconsistent native schedule")
    rt = [s["object"] for s in sources if s["object"].startswith("rt/")]
    if not rt or len(rt) != feed["objects_present"]:
        raise StoreError("unverified native capture count")
    stamps = []
    for name in rt:
        match = re.fullmatch(r"rt/" + day + r"/[0-9]{4}-([0-9]{10})\.pb", name)
        if not match:
            raise StoreError("source without an unambiguous UTC minute")
        stamp = int(match[1])
        if datetime.fromtimestamp(stamp, LONDON).date().isoformat() != day:
            raise StoreError("source outside its recording day")
        stamps.append([stamp, stamp + 60])
    # Never infer absence outside this release's London recording date.
    start = datetime.combine(date.fromisoformat(day), time(), LONDON)
    bounds = [int(start.timestamp()), int((start + timedelta(days=1)).timestamp())]
    table = dict(day=day, digest=doc["provenance"]["timetable_sha256"], trips=list(trips(doc["schedule"], wanted)))
    seen = {(r["trip_id"], r["stop_index"]) for r in doc["observations"] if r["day"] == day}
    observed, rejected = [], []
    for trip in table["trips"]:
        tid = trip["trip_id"]
        for a, b in zip(trip["timing_points"], trip["timing_points"][1:]):
            hits = sum((tid, stop[0]) in seen for stop in (a, b))
            if hits:
                (observed if hits == 2 else rejected).append([tid, a[0], b[0]])
    return table, dict(
        observed=observed,
        rejected=rejected,
        pending_repair=bool(feed["parse_errors"]),
        gtfs_rt=dict(captured=_merge(stamps), bounds=bounds),
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for key in ("index", "observations", "audit", "timetable", "map-day", "work-dir"):
        ap.add_argument("--" + key, required=True)
    args = ap.parse_args()
    store = work_dir(args.work_dir)
    index = json.loads(Path(args.index).read_text())
    wanted = {}
    for gap in gaps_from_audit(args.audit):
        wanted.setdefault((gap["operator"], gap["service"]), set()).add((gap["from_atco"], gap["to_atco"]))
    catalog = dict(schema=1, build=index["build_id"], days={}, verified_at=datetime.now(timezone.utc).isoformat())

    def save(name, obj):
        write_bytes(store, store / name, json.dumps(obj, separators=(",", ":")).encode())

    with RunLock(store):
        (store / "timetables").mkdir(exist_ok=True)
        for src in index["observation_sources"]:
            day = date.fromisoformat(src["day"]).isoformat()
            path = Path(args.observations) / f"observations-{day}.json.gz"
            if not path.exists():
                continue
            if digest_file(path) != src["sha256"]:
                raise StoreError("source digest mismatch for " + day)
            with gzip.open(path, "rt") as f:
                doc = json.load(f)
            if doc["day"] != day:
                raise StoreError("wrong service date")
            table, held = inventory_day(doc, wanted)
            held["source_sha256"] = src["sha256"]
            save(f"timetables/{day}.json", table)
            catalog["days"][day] = held
            del doc

        from process_snapshots import record_schedule
        from api.timetable_db import Timetable

        tt = Timetable(Path(args.timetable), allow_fetch=False)
        first = date.fromisoformat(args.map_day)
        current = [trip for i in range(14) for trip in trips(record_schedule(tt, first + timedelta(days=i)), wanted)]
        digest = digest_file(args.timetable)
        catalog["current_timetable_digest"] = digest
        save("current.json", dict(digest=digest, trips=current))
        save("catalog.json", catalog)


if __name__ == "__main__":
    main()
