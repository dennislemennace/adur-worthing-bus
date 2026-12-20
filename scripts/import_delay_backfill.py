"""Import validated archive records into a separate, map-only supplement. Offline.

    .venv/bin/python scripts/import_delay_backfill.py --plan plan.json --receipts receipt.json \\
        --spool DIR/spool/<plan id> --timetable <that date's timetable.sqlite> \\
        --catalog catalog.json --work-dir DIR [--native native.json] --out DIR/supplement

The spool holds what scripts/fetch_delay_backfill.py kept: for each archived
snapshot, the feed header and the planned journeys' own entities, byte for
byte, as a GTFS-RT message named <epoch>.pb. This reads them exactly as WBB
reads its own recordings (scripts/recorded_inputs.py recorded_stream, then
scripts/process_snapshots.py observe_day) against the complete timetable the
date ran, so matching, identity, visit order and time checks are the native
ones and trimming cannot make a match look unique. It is not a normal day of
WBB capture and says so: the archive's cadence is its own, and no coverage or
feed health from it is merged into WBB's.

Kept: the planned trips' rows at the planned call pairs, both ends, nothing
else. Native WBB observations win: a journey WBB measured itself (--native,
[[day, operator, trip_id, stop_index], ...]) is dropped here. Each journey is
counted once. The supplement (schema 1) is written to a temporary directory
and renamed into place, so a failure leaves nothing partial; the same plan and
spool give the same file, byte for byte, and a rerun adds nothing. It never
touches native raw files, release manifests, published observations or the
archive index. Evidence: the receipt's source URL, validator, member names and
digests, the UTC times, the timetable's digest and the processing method.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date
import hashlib
import json
import os
from pathlib import Path
import shutil
import re
import sys
import tempfile

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

from backfill_store import (SUPPLEMENT_SCHEMA, RECEIPT_SCHEMA, StoreError, RunLock, work_dir,  # noqa: E402
                            plan_id as identity, reserve_storage)


def _digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def import_day(plan, receipt, spool, timetable_path, native=(), day=None):
    """(rows, counts) for one service date of the plan: the planned journeys' measured calls."""
    import process_snapshots as ps
    from api.timetable_db import Timetable
    from recorded_inputs import recorded_stream
    if receipt.get("schema") != RECEIPT_SCHEMA or receipt.get("plan") != identity(plan):
        raise StoreError("receipt does not match plan")
    accepted = {key: value for key, value in receipt["windows"].items()
                if key in plan["batch"] and value.get("state") == "accepted"}
    objects = {f"{o['object']}@{o['utc_start']}-{o['utc_end']}": o for o in plan["objects"]}
    targets = [t for t in plan["targets"] if any(
        t["target"] in objects[k]["targets"] and t["expected_trip"] in v["targets"]
        and t["utc_start"] < objects[k]["utc_end"] and t["utc_end"] > objects[k]["utc_start"]
        for k, v in accepted.items())]
    dates = {t["service_date"] for t in targets}
    if len(dates) != 1 or (day and day not in dates):
        raise StoreError("receipt must cover exactly one matching service date")
    day = dates.pop()
    digest = _digest(timetable_path)
    if {t.get("historical_timetable_digest") for t in targets} != {digest}:
        raise StoreError("historical timetable digest mismatch")
    files = []
    for member in receipt.get("members", {}).values():
        stamp = member["message_epoch"]
        path = Path(spool) / f"{stamp}.pb"
        window = objects.get(member.get("window"))
        if (not window or member.get("window") not in accepted or not isinstance(stamp, int)
                or not window["utc_start"] - 120 <= stamp < window["utc_end"] + 120
                or not path.is_file() or path.is_symlink() or _digest(path) != member.get("kept_sha256")):
            raise StoreError("unverified snapshot in receipt")
        files.append((stamp, path))
    if not files or len(set(files)) != len(files) or {p for _, p in files} != set(Path(spool).glob("*.pb")):
        raise StoreError("spool and verified snapshot set differ")
    files.sort()
    counts = Counter(snapshots=len(files))
    tt = Timetable(Path(timetable_path), allow_fetch=False)
    health, manifest = {}, []
    rows, _coverage = ps.observe_day(tt, date.fromisoformat(day),
                                     recorded_stream(tt, date.fromisoformat(day), [], files, health, manifest,
                                                     ps.parse_snapshot))
    # What WBB's loader puts on every row from its file (method, evidence digest): here, the
    # spooled snapshot each row was measured from, so the row names its own evidence.
    spool_digest = {p.stem: _digest(p) for _epoch, p in files}
    pairs = {(t["expected_trip"], i): t for t in targets for i in t["call_pair"]}
    native = {tuple(x) for x in native}
    version = f"timetable.sqlite sha256:{digest}"
    members = (receipt or {}).get("members") or {}
    by_epoch = {m["message_epoch"]: name for name, m in members.items()}
    kept, seen = [], set()
    for row in rows:
        key = (row.get("trip_id"), row.get("stop_index"))
        target = pairs.get(key)
        if (not target or row["day"] != day or any(row.get(field) != target.get(name)
                for field, name in (("operator", "operator"), ("service", "service"), ("route_pattern", "pattern")))):
            continue
        ident = (row.get("day"), row.get("operator") or "", row.get("trip_id"), row.get("stop_index"))
        if ident in native:
            counts["native_observation_wins"] += 1
            continue
        if ident in seen:
            counts["duplicate_dropped"] += 1
            continue
        seen.add(ident)
        reports = row.get("source_reports") or []
        refs = []
        for r in reports:
            stem = Path(r.get("object", "")).stem
            name = by_epoch.get(int(stem)) if stem.isdigit() else None
            refs.append({**r, "archive_member": name})
        first = Path((reports[0] if reports else {}).get("object", "")).stem
        if not refs or any(not r["archive_member"] for r in refs):
            raise StoreError("unverified source report")
        kept.append({**row, "archive_batch": identity(plan), "data_version": version, "method_version": ps.METHOD_VERSION,
                     "source_file_sha256": spool_digest.get(first), "origin": "bods-archive",
                     "source_reports": refs})
    # Only whole, authorised adjacent pairs may enter a supplement.
    from build_delay_hotspots import build_hotspots
    permitted = {(t["expected_trip"], *t["call_pair"]): t for t in targets}
    valid = set()
    for leg in build_hotspots(kept, {})["traversals"]:
        target = permitted.get((leg["trip_id"], leg["from_sequence"], leg["to_sequence"]))
        if target and (leg["from_atco"], leg["to_atco"]) == (target["from_atco"], target["to_atco"]):
            valid.update((leg["trip_id"], i) for i in target["call_pair"])
    kept = [r for r in kept if (r["trip_id"], r["stop_index"]) in valid]
    counts["rows_kept"] = len(kept)
    counts["journeys_kept"] = len({r["trip_id"] for r in kept})
    return kept, counts


def write_supplement(out_dir, plan_id, doc):
    """Atomically: a temporary directory, then a rename. Same content, same bytes; nothing partial."""
    if not re.fullmatch("[0-9a-f]{32}", plan_id):
        raise StoreError("invalid supplement identity")
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    final = out_dir / plan_id
    body = json.dumps(doc, indent=1, sort_keys=True) + "\n"
    if final.exists():
        if (final / "supplement.json").read_text() == body:
            return final, False
        raise StoreError("existing evidence is immutable")
    reserve_storage(out_dir.parent, len(body.encode()) + 1024)
    tmp = Path(tempfile.mkdtemp(prefix=".import-", dir=out_dir))
    try:
        (tmp / "supplement.json").write_text(body)
        (tmp / "MANIFEST.json").write_text(json.dumps({
            "schema": SUPPLEMENT_SCHEMA, "plan": plan_id,
            "sha256": hashlib.sha256(body.encode()).hexdigest(), "rows": len(doc["rows"])},
            indent=1, sort_keys=True) + "\n")
        os.replace(tmp, final)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    return final, True


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--plan", required=True)
    ap.add_argument("--receipts", required=True)
    ap.add_argument("--spool", required=True)
    ap.add_argument("--timetable", required=True, help="the timetable.sqlite that date ran")
    ap.add_argument("--native", help="[[day, operator, trip_id, stop_index], ...] WBB measured itself")
    ap.add_argument("--day", help="the service date to import (default: the plan's first)")
    ap.add_argument("--work-dir")
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    from backfill_store import load_plan
    store = work_dir(a.work_dir)
    with RunLock(store):
        return run_import(a, store, load_plan(a.plan))


def run_import(a, store, plan):
    from datetime import datetime, timezone
    from fetch_delay_backfill import revalidate, verified_inventory
    catalog = verified_inventory(plan, Path(a.catalog), datetime.now(timezone.utc))
    if revalidate(plan, catalog) != plan["targets"]:
        raise StoreError("inventory changed, replan")
    for value, expected in ((a.out, store / "supplement"), (a.spool, store / "spool" / identity(plan)),
                            (a.receipts, store / "receipts" / (identity(plan) + ".json"))):
        if Path(value).resolve() != expected:
            raise StoreError("use the configured private store for all input and output paths")
    receipt = json.loads(Path(a.receipts).read_text())
    native = json.loads(Path(a.native).read_text()) if a.native else []
    rows, counts = import_day(plan, receipt, a.spool, a.timetable, native, a.day)
    plan_id = identity(plan)
    if not rows:
        print(f"nothing accepted: {dict(counts)} (no supplement written)")
        return 0
    doc = {"schema": SUPPLEMENT_SCHEMA, "plan": plan_id, "origin": "bods-archive",
           "experimental": True,
           "note": "Map-only and private until validated: archive evidence, not a day of WBB capture.",
           "timetable_sha256": _digest(a.timetable),
           "receipt": {k: receipt.get(k) for k in ("windows", "members", "ledger_24h")},
           "counts": dict(counts), "rows": rows}
    final, written = write_supplement(a.out, plan_id, doc)
    print(f"{len(rows)} rows from {counts['journeys_kept']} journeys → {final}"
          f"{'' if written else ' (unchanged)'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
