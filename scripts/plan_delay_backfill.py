"""Plan which missing delay-map evidence is worth asking the archive for. Offline.

    .venv/bin/python scripts/plan_delay_backfill.py --audit audit.csv --catalog catalog.json \\
        --timetables local-timetables --current current.json --map-day 2026-12-18 --out plan.json \\
        [--lookback 63] [--snapshot-bytes 1500000] [--expires-days 7]

No network, ever. The inputs are all local files:

  --audit       the rows of scripts/audit_delay_coverage.py: a slot with status "insufficient"
                and a candidate is a gap; its journeys and distinct_days say the deficit.
  --catalog     what WBB already holds, by service date:
                {"schema": 1, "days": {"2026-11-20": {
                    "gtfs_rt": {"captured": [[start_epoch, end_epoch], ...]},
                    "observed": [[trip_id, from_index, to_index], ...],        # measured natively
                    "rejected": [[trip_id, from_index, to_index, reason], ...], # captured, not accepted
                    "pending_repair": false}}}                                # parser fix awaited
  --timetables  a directory of <date>.json, the timetable each date ran (from that date's WBB build):
                {"day": "2026-11-20", "digest": "<sha256 of the build>", "trips": [
                    {"trip_id", "operator", "service", "pattern", "day_type",
                     "timing_points": [[index, atco, secs_after_service_midnight], ...]}]}
  --current     the same shape for the forward timetable the map is drawn from (its "trips"
                over the forward fortnight): a historical journey counts only if today's
                timetable still promises its departure and section time.

A grey slot alone never authorises a request. A journey is planned only where
its raw feed interval is genuinely missing from the catalogue, it is not
already measured, it was not captured and rejected (that is a matching problem
to fix locally), the date's timetable is known, the identity is unambiguous and
the current timetable still promises it. Slots that could not reach the floor
even with every missing journey are listed as unachievable, not planned. An
empty plan is a success with zero requests.

The plan (schema 1) names its source build, expiry, each target and the
archive windows, merged so that several routes in one window share one
transfer. scripts/fetch_delay_backfill.py --dry-run reads it.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import csv
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from backfill_store import LIMITS, PLAN_SCHEMA  # noqa: E402
from delay_selection import period_of_hour, promise_key  # noqa: E402
from observation_contract import service_origin  # noqa: E402

FLOOR = {"journeys": 30, "distinct_days": 5}
# Reports either side of a section a traversal needs to bound both ends (report
# intervals up to 180 s, and the approach to the first stop).
MARGIN_SECS = 300
SNAPSHOT_SECS = 30           # the archive's snapshots, roughly every 30 seconds
METADATA_RESERVE = 64 * 1024 + 4 * 1024 * 1024
ARCHIVE_METADATA_REQUESTS = 2  # the daily ZIP's tail, then its central directory


def _intervals_cover(intervals, start, end):
    """True when [start, end] lies wholly inside the union of intervals."""
    at = start
    for a, b in sorted(intervals):
        if a > at:
            break
        at = max(at, b)
        if at >= end:
            return True
    return at >= end


def _missing(intervals, start, end):
    """The parts of [start, end] the intervals do not cover."""
    out, at = [], start
    for a, b in sorted(intervals):
        if b <= at:
            continue
        if a > at:
            out.append([at, min(a, end)])
        at = max(at, b)
        if at >= end:
            break
    if at < end:
        out.append([at, end])
    return [w for w in out if w[1] > w[0]]


def _merge(windows):
    merged = []
    for a, b in sorted(windows):
        if merged and a <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], b)
        else:
            merged.append([a, b])
    return merged


def gaps_from_audit(path):
    """Direct gaps, including slots with context, subject to separate inventory proof."""
    with Path(path).open() as f:
        for row in csv.DictReader(f):
            if row.get("status") not in ("insufficient", "context_only", "outside_recording_area"):
                continue
            yield {k: row[k] for k in ("operator", "service", "stretch", "from_atco", "to_atco", "day_type", "period")} | {
                "journeys": int(row.get("journeys") or 0), "distinct_days": int(row.get("distinct_days") or 0)}


def current_promises(current):
    out = set()
    for trip in current.get("trips") or []:
        points = trip["timing_points"]
        for (i, _a, s0), (j, _b, s1) in zip(points, points[1:]):
            out.add(promise_key(trip["pattern"], i, j, trip["day_type"], s0, s1 - s0))
    return out


def plan(gaps, catalog, timetables, current, map_day, lookback=63, snapshot_bytes=1_500_000,
         expires_days=7, now=None):
    now = now or datetime.now(timezone.utc)
    map_day = date.fromisoformat(map_day) if isinstance(map_day, str) else map_day
    promises = current_promises(current)
    if not 1 <= lookback <= 180 or snapshot_bytes <= 0 or not 1 <= expires_days <= 7:
        raise ValueError("invalid lookback, snapshot size or expiry")
    first = map_day - timedelta(days=lookback - 1)
    days = catalog.get("days") or {}
    excluded = defaultdict(int)
    blockers, missing_timetables = [], set()
    targets, unachievable = [], []
    for gap in gaps:
        deficit = {"journeys": max(0, FLOOR["journeys"] - gap["journeys"]),
                   "distinct_days": max(0, FLOOR["distinct_days"] - gap["distinct_days"])}
        if not deficit["journeys"] and not deficit["distinct_days"]:
            excluded["already_qualifies"] += 1
            continue
        candidates = []
        represented = set()
        compatible = set()
        d = first
        while d <= map_day:
            key = d.isoformat()
            d += timedelta(days=1)
            tt = timetables.get(key)
            if ("weekday" if date.fromisoformat(key).weekday() < 5 else "weekend") != gap["day_type"]:
                continue
            if tt is None:
                excluded["no_timetable_for_date"] += 1
                if key not in missing_timetables:
                    missing_timetables.add(key)
                    blockers.append({"date": key, "why": "no historical timetable for this date"})
                continue
            held = days.get(key) or {}
            if held.get("pending_repair"):
                excluded["source_awaiting_parser_repair"] += 1
                continue
            observed = {tuple(x[:3]) for x in held.get("observed") or []}
            rejected = {tuple(x[:3]) for x in held.get("rejected") or []}
            captured = (held.get("gtfs_rt") or {}).get("captured")
            matching = []
            for trip in tt.get("trips") or []:
                if trip.get("operator") != gap["operator"] or trip.get("service") != gap["service"]:
                    continue
                points = trip["timing_points"]
                for (i, a, s0), (j, b, s1) in zip(points, points[1:]):
                    if (a, b) == (gap["from_atco"], gap["to_atco"]) and period_of_hour(int(s0) // 3600) == gap["period"]:
                        matching.append((trip, i, j, s0, s1))
            ids = defaultdict(int)
            for trip, *_rest in matching:
                ids[trip["trip_id"]] += 1
            for trip, i, j, s0, s1 in matching:
                ident = (trip["trip_id"], i, j)
                if ids[trip["trip_id"]] > 1:
                    excluded["ambiguous_identity"] += 1      # the same trip passes the pair twice
                    continue
                if promise_key(trip["pattern"], i, j, gap["day_type"], s0, s1 - s0) not in promises:
                    excluded["no_current_promise"] += 1
                    continue
                compatible.add((trip["pattern"], i, j))
                if ident in observed:
                    represented.add(key)
                    excluded["already_observed_natively"] += 1
                    continue
                if ident in rejected:
                    excluded["captured_but_rejected_fix_locally"] += 1
                    continue
                if not isinstance(captured, list) or not tt.get("digest") or tt.get("day") != key:
                    excluded["unknown_inventory_or_timetable"] += 1
                    continue
                start = service_origin(key) + int(s0) - MARGIN_SECS
                end = service_origin(key) + int(s1) + MARGIN_SECS
                bounds = held["gtfs_rt"].get("bounds")
                if bounds and not bounds[0] <= start < end <= bounds[1]:
                    excluded["outside_verified_capture_date"] += 1
                    continue
                if _intervals_cover(captured, start, end):
                    excluded["captured_locally_investigate_match"] += 1
                    continue
                candidates.append({"date": key, "trip_id": trip["trip_id"], "pattern": trip["pattern"],
                                   "from_index": i, "to_index": j, "scheduled_entry_secs": int(s0),
                                   "scheduled_secs": int(s1 - s0), "utc_start": start, "utc_end": end,
                                   "missing": _missing(captured, start, end),
                                   "timetable_digest": tt.get("digest")})
        if len(compatible) > 1:
            excluded["mixed_patterns_need_separate_deficits"] += 1
            continue
        by_date = defaultdict(list)
        for c in candidates:
            by_date[c["date"]].append(c)
        # The upper bound on what the archive could add: every missing journey, every date
        # (dates may overlap the slot's own, so the true gain can only be smaller).
        if len(candidates) < deficit["journeys"] or len(set(by_date) - represented) < deficit["distinct_days"]:
            unachievable.append({**gap, "deficit": deficit, "missing_journeys": len(candidates),
                                 "missing_dates": len(by_date)})
            continue
        # The fewest journeys that could close both deficits: one per date, newest first, then more.
        chosen, dates = [], sorted(by_date, reverse=True)
        for key in sorted(set(dates) - represented, reverse=True)[:deficit["distinct_days"]]:
            chosen.append(by_date[key][0])
        rest = [c for key in dates for c in by_date[key] if c not in chosen]
        chosen += rest[:max(0, deficit["journeys"] - len(chosen))]
        target_id = hashlib.sha256(json.dumps([gap["operator"], gap["service"], gap["stretch"],
                                               gap["day_type"], gap["period"]]).encode()).hexdigest()[:16]
        for c in chosen:
            targets.append({"target": target_id, **{k: gap[k] for k in ("operator", "service", "stretch", "from_atco",
                                                                         "to_atco", "day_type", "period")},
                            "requested_band": gap["period"], "service_date": c["date"], "expected_trip": c["trip_id"],
                            "pattern": c["pattern"], "call_pair": [c["from_index"], c["to_index"]],
                            "scheduled_entry_secs": c["scheduled_entry_secs"], "scheduled_secs": c["scheduled_secs"],
                            "utc_start": c["utc_start"], "utc_end": c["utc_end"], "missing": c["missing"],
                            "reason": "raw feed interval missing from the catalogue",
                            "current_counts": {"journeys": gap["journeys"], "distinct_days": gap["distinct_days"]},
                            "remaining_deficit": deficit, "historical_timetable_digest": c["timetable_digest"],
                            "source": {"feed": "gtfsrt", "service_date": c["date"]}})
    # Shared bytes fetched once: windows merged per date, every target mapped to its window.
    windows, objects = defaultdict(list), []
    for t in targets:
        # Archive files use UTC dates. A 25:00 departure still belongs to
        # yesterday's service, but its reports live in today's archive.
        for start, end in t["missing"]:
            while start < end:
                utc = datetime.fromtimestamp(start, timezone.utc).date()
                stop = min(end, (start // 86400 + 1) * 86400)
                windows[utc.isoformat()].append([start, stop])
                start = stop
    for key in sorted(windows):
        for a, b in _merge(windows[key]):
            snapshots = (b - a) // SNAPSHOT_SECS + 1
            covered = sorted({t["target"] for t in targets if any(w[0] < b and w[1] > a for w in t["missing"])})
            objects.append({"object": f"gtfsrt/{key}", "date": key, "utc_start": a, "utc_end": b,
                            "estimated_snapshots": snapshots, "estimated_bytes": snapshots * snapshot_bytes,
                            "targets": covered})
    # Rank: targets each window serves per estimated byte, the pilot taking one date.
    for o in objects:
        o["priority"] = round(len(o["targets"]) / max(1, o["estimated_bytes"]) * 1e6, 6)
    objects.sort(key=lambda o: (-o["priority"], o["date"], o["utc_start"]))
    batch, bytes_ = [], METADATA_RESERVE
    for o in objects:
        if ARCHIVE_METADATA_REQUESTS + len(batch) + 1 > LIMITS["requests_per_24h"] or \
                bytes_ + o["estimated_bytes"] > LIMITS["bytes_per_24h"]:
            o["pending"] = "over the pilot limits"
            continue
        # A partial UTC file cannot prove an entire traversal on its own.
        members = [t for t in targets if t["target"] in o["targets"] and
                   t["utc_start"] < o["utc_end"] and t["utc_end"] > o["utc_start"]]
        if len({t["service_date"] for t in members}) != 1 or any(
                t["utc_start"] < o["utc_start"] or t["utc_end"] > o["utc_end"] for t in members):
            o["pending"] = "requires multiple slices for a complete traversal"
            continue
        if batch:
            continue
        batch.append(o)
        bytes_ += o["estimated_bytes"]
    pending = [o for o in objects if o not in batch]
    return {
        "schema": PLAN_SCHEMA, "created": now.isoformat(),
        "expires": (now + timedelta(days=expires_days)).isoformat(),
        "map_day": map_day.isoformat(), "lookback_days": lookback,
        "floor": FLOOR, "snapshot_bytes_assumed": snapshot_bytes,
        "source_build": catalog.get("build"), "current_timetable_digest": current.get("digest"),
        "targets": targets, "objects": objects,
        "batch": [o["object"] + f"@{o['utc_start']}-{o['utc_end']}" for o in batch],
        "estimate": {"requests": (ARCHIVE_METADATA_REQUESTS + len(batch)) if batch else 0,
                     "bytes": bytes_ if batch else 0, "pending_windows": len(pending),
                     "minimum_requests_for_everything": (ARCHIVE_METADATA_REQUESTS * len({o["date"] for o in objects})
                                                         + len(objects)) if objects else 0,
                     "bytes_for_everything": sum(o["estimated_bytes"] for o in objects)},
        "unachievable": unachievable, "excluded": dict(sorted(excluded.items())),
        "blockers": blockers[:50],
        "limits": LIMITS,
    }


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--audit", required=True)
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--timetables", required=True, help="a directory of <date>.json historical timetables")
    ap.add_argument("--current", required=True, help="the forward timetable's trips, the same shape")
    ap.add_argument("--map-day", required=True)
    ap.add_argument("--lookback", type=int, default=63)
    ap.add_argument("--snapshot-bytes", type=int, default=1_500_000,
                    help="an assumed size of one national snapshot, for the estimate (stated in the plan)")
    ap.add_argument("--expires-days", type=int, default=7)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    timetables = {p.stem: json.loads(p.read_text()) for p in Path(a.timetables).glob("*.json")}
    doc = plan(list(gaps_from_audit(a.audit)), json.loads(Path(a.catalog).read_text()), timetables,
               json.loads(Path(a.current).read_text()), a.map_day, a.lookback, a.snapshot_bytes, a.expires_days)
    Path(a.out).write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n")
    e = doc["estimate"]
    print(f"{len(doc['targets'])} target journeys, {len(doc['objects'])} archive windows; pilot batch "
          f"{e['requests']} requests, {e['bytes']} bytes; {len(doc['unachievable'])} slots unachievable; "
          f"excluded {doc['excluded']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
