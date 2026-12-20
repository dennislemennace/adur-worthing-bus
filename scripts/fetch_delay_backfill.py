"""Fetch planned archive windows, within hard limits. Network only with --execute.

    .venv/bin/python scripts/fetch_delay_backfill.py --plan plan.json --work-dir DIR --dry-run
    .venv/bin/python scripts/fetch_delay_backfill.py --plan plan.json --work-dir DIR --execute --catalog catalog.json

--dry-run (the default) sends nothing: it says what the plan's pilot batch
would cost against the 24-hour ledger and the disk reserve, and which metadata
is missing. --execute is the only path that contacts the archive, and only
https://data.datalibrary.uk. It needs, in the work directory, a listing of the
daily objects already known (listing.json: {"<date>": {"url": ..., "length":
<bytes>, "validator": "<ETag>"}}), so it never crawls a directory or tries
names. Without it, it stops and says so.

How it reads a daily ZIP without downloading it: a bounded GET of its tail
with Range and Accept-Encoding: identity (HTTP 206, a matching Content-Range,
the expected total length and validator, the exact byte count, or it stops; a
200 to a range request is closed before its body is read, and never followed
by a whole-file download); the end record (ZIP64 too) and a bounded central
directory; then only the members whose timestamps overlap the planned UTC
windows, adjacent ones in one request. Each member is checked (local header,
compression stored or deflate, CRC, sizes, no encryption, safe name, at most
one nested ZIP) and inflated within the cumulative cap, one snapshot at a time
in memory. Only the planned journeys' reports are kept: the feed's header and
their own entities, byte for byte, a valid GTFS-RT message
(spool/<plan id>/<epoch>.pb). Everything else is dropped at once. A receipt
names every window attempted, missing, rejected, accepted or exhausted.

Limits (scripts/backfill_store.py): one request in flight, 10 s apart, 12
requests and 32 MiB of bodies per rolling 24 hours across every run, charged
before sending; 429 or 503 stops the run and keeps the cooldown (Retry-After
honoured); 403, 404 and 416 stop it; one retry of a transient failure, no
sooner than 60 s. No redirects, no automatic decompression, no retries by the
HTTP client. Credentials are never stored.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from email.utils import parsedate_to_datetime
from pathlib import Path
import re
import struct
import sys
import time
import zlib

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

from backfill_store import (ALLOWED_HOSTS, LIMITS, RECEIPT_SCHEMA, USER_AGENT, Ledger, RunLock,  # noqa: E402
                            StoreError, check_space, load_plan, retained_bytes, work_dir,
                            plan_id as identity, write_bytes, reserve_storage)

TAIL_BYTES = 64 * 1024
MAX_CENTRAL_DIRECTORY = 4 * 1024 * 1024
NAME_TIME_TOLERANCE_SECS = 120


class Stop(Exception):
    """The run stops here, for the reason given; what was done stays recorded."""


# ── HTTP: one bounded request at a time ───────────────────────────────────

class Response:
    def __init__(self, status, headers, body_iter, close=lambda: None):
        self.status, self.headers, self._iter, self.close = status, {k.lower(): v for k, v in headers.items()}, body_iter, close

    def read(self, limit):
        out = bytearray()
        for chunk in self._iter:
            out += chunk
            if len(out) > limit:
                self.close()
                raise Stop(f"the body passed its {limit}-byte bound")
        return bytes(out)


def urllib_transport(url, headers):
    """The real transport: no redirects, no decompression, short timeouts."""
    import urllib.request

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            return None

    opener = urllib.request.build_opener(NoRedirect)
    req = urllib.request.Request(url, headers=headers, method="GET")
    try:
        res = opener.open(req, timeout=LIMITS["read_timeout_secs"])
    except urllib.error.HTTPError as err:
        res = err
    return Response(res.status, dict(res.headers), iter(lambda: res.read(65536), b""), res.close)


def check_url(url):
    m = re.fullmatch(r"https://([a-z0-9.-]+)(/[A-Za-z0-9._~/%-]+)", url or "")
    if not m or m.group(1) not in ALLOWED_HOSTS or ".." in m.group(2):
        raise StoreError(f"{url!r}: not an allowed archive object (https, {ALLOWED_HOSTS}, a plain path)")
    return url


def ranged_get(transport, ledger, url, start, end, total, validator, sleep=time.sleep):
    """Bytes start..end (inclusive) of an object of `total` bytes, or Stop."""
    want = end - start + 1
    headers = {"Range": f"bytes={start}-{end}", "Accept-Encoding": "identity", "User-Agent": USER_AGENT}
    headers["If-Match"] = validator
    for attempt in (1, 2):
        entry = ledger.reserve(url, want)
        try:
            res = transport(check_url(url), headers)
        except OSError as err:          # a timeout or a dropped connection: transient
            ledger.settle(entry, "error", 0)
            if attempt == 2:
                raise Stop(f"{url}: no answer twice ({err})") from err
            sleep(LIMITS["retry_after_secs"])
            continue
        status = res.status
        if status == 200:
            res.close()                 # a range ignored: never read a whole daily file
            ledger.settle(entry, 200, 0)
            raise Stop(f"{url}: the archive ignored the range (200); nothing read")
        if status in (429, 503):
            res.close()
            ledger.settle(entry, status, 0)
            retry = res.headers.get("retry-after", "600")
            try:
                seconds = int(retry) if retry.isdigit() else (parsedate_to_datetime(retry) - ledger.now()).total_seconds() + 1
            except (TypeError, ValueError, OverflowError):
                seconds = 600
            ledger.cool_down(int(seconds))
            raise Stop(f"{url}: {status}, cooling down")
        if status in (403, 404, 416) or status != 206:
            res.close()
            ledger.settle(entry, status, 0)
            if status in (500, 502, 504) and attempt == 1:
                sleep(LIMITS["retry_after_secs"])
                continue
            raise Stop(f"{url}: HTTP {status}")
        rng = res.headers.get("content-range", "")
        m = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", rng)
        if not m or (int(m.group(1)), int(m.group(2)), int(m.group(3))) != (start, end, total):
            res.close()
            ledger.settle(entry, status, 0)
            raise Stop(f"{url}: Content-Range {rng!r} is not bytes {start}-{end}/{total}")
        got = res.headers.get("etag") or res.headers.get("last-modified")
        if validator and got != validator:
            res.close()
            ledger.settle(entry, status, 0)
            raise Stop(f"{url}: the object changed (validator {got!r}, expected {validator!r})")
        body = res.read(want)
        ledger.settle(entry, status, len(body))
        if len(body) != want:
            raise Stop(f"{url}: {len(body)} bytes arrived, {want} asked for (truncated)")
        return body
    raise Stop(f"{url}: gave up")


# ── ZIP: the end record, the central directory, one member at a time ──────

def end_record(tail, total):
    """(central directory offset, size, entries) from an object's tail; ZIP64 too."""
    i = tail.rfind(b"PK\x05\x06")
    if i < 0 or len(tail) - i < 22:
        raise Stop("no ZIP end record in the tail")
    entries, size, offset = struct.unpack_from("<HII", tail, i + 10)
    if 0xFFFFFFFF in (size, offset) or entries == 0xFFFF:
        j = tail.rfind(b"PK\x06\x07", 0, i)
        if j < 0:
            raise Stop("ZIP64 locator missing")
        (z64,) = struct.unpack_from("<Q", tail, j + 8)
        k = z64 - (total - len(tail))
        if not 0 <= k < len(tail) or tail[k:k + 4] != b"PK\x06\x06":
            raise Stop("ZIP64 end record outside the tail")
        entries, size, offset = struct.unpack_from("<QQQ", tail, k + 32)
    if offset + size > total:
        raise Stop("the central directory runs past the end of the object")
    return offset, size, entries


def central_directory(raw, entries):
    out, i = [], 0
    for _ in range(entries):
        if raw[i:i + 4] != b"PK\x01\x02":
            raise Stop("a central directory entry is malformed")
        # flags, method, (modified time and date skipped), CRC, sizes, name/extra/comment lengths
        (flags, method, crc, csize, usize, nlen, xlen, clen) = struct.unpack_from("<HH4xIIIHHH", raw, i + 8)
        (offset,) = struct.unpack_from("<I", raw, i + 42)
        name = raw[i + 46:i + 46 + nlen].decode("utf-8", "replace")
        extra = raw[i + 46 + nlen:i + 46 + nlen + xlen]
        if 0xFFFFFFFF in (csize, usize, offset):
            vals = iter([])
            j = 0
            while j + 4 <= len(extra):
                tag, n = struct.unpack_from("<HH", extra, j)
                if tag == 1:
                    vals = iter(struct.unpack_from(f"<{n // 8}Q", extra, j + 4))
                j += 4 + n
            usize = next(vals) if usize == 0xFFFFFFFF else usize
            csize = next(vals) if csize == 0xFFFFFFFF else csize
            offset = next(vals) if offset == 0xFFFFFFFF else offset
        out.append({"name": name, "flags": flags, "method": method, "crc": crc, "csize": csize,
                    "usize": usize, "offset": offset})
        i += 46 + nlen + xlen + clen
    return out


def safe_member(m):
    name = m["name"]
    if m["flags"] & 0x1:
        return "encrypted"
    if name.startswith("/") or ".." in name.split("/") or "\\" in name:
        return "unsafe_name"
    if m["method"] not in (0, 8):
        return "unsupported_compression"
    return None


def inflate(m, data, budget):
    """A member's bytes from its local record, checked; `budget` is the inflated bytes left."""
    if data[:4] != b"PK\x03\x04":
        raise Stop(f"{m['name']}: no local header")
    nlen, xlen = struct.unpack_from("<HH", data, 26)
    body = data[30 + nlen + xlen:30 + nlen + xlen + m["csize"]]
    if len(body) != m["csize"]:
        raise Stop(f"{m['name']}: truncated")
    if m["usize"] > budget:
        raise Stop(f"{m['name']}: {m['usize']} bytes would pass the inflation cap")
    if m["method"] == 0:
        out = bytes(body)
    else:
        d = zlib.decompressobj(-15)
        out = d.decompress(body, budget + 1)
        if len(out) > budget or d.unconsumed_tail:
            raise Stop(f"{m['name']}: expands past the inflation cap")
    if len(out) != m["usize"] or zlib.crc32(out) & 0xFFFFFFFF != m["crc"]:
        raise Stop(f"{m['name']}: CRC or size does not match")
    return out


def member_time(name):
    """A member's timestamp from its name (an epoch, or YYYYMMDD[T]HHMMSS), UTC; None when it has none."""
    m = re.search(r"(?<!\d)(\d{10})(?!\d)", name)
    if m:
        return int(m.group(1))
    m = re.search(r"(\d{4})-?(\d{2})-?(\d{2})[T_-]?(\d{2})[:-]?(\d{2})[:-]?(\d{2})", name)
    if m:
        return int(datetime(*map(int, m.groups()), tzinfo=timezone.utc).timestamp())
    return None


def inner_snapshot(name, raw, budget):
    """The GTFS-RT bytes inside a snapshot member: the member itself, or the one file of a nested ZIP."""
    if raw[:4] != b"PK\x03\x04":
        return raw
    total = len(raw)
    offset, size, entries = end_record(raw[-min(total, TAIL_BYTES):], total)
    members = central_directory(raw[offset:offset + size], entries)
    if len(members) != 1 or safe_member(members[0]) or members[0]["name"].lower().endswith(".zip"):
        raise Stop(f"{name}: unexpected nesting")
    m = members[0]
    return inflate(m, raw[m["offset"]:m["offset"] + 30 + 65535 * 2 + m["csize"]], budget)


# ── GTFS-RT: keep the planned journeys' entities, byte for byte ───────────

def _varint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def keep_targets(feed, trips):
    """(filtered FeedMessage, header timestamp, kept entity count): the header and the entities whose
    vehicle names one of `trips`, plus any other entity for those same vehicles."""
    from api import gtfs_rt
    header, entities, stamp = b"", [], None
    vehicles_kept = set()
    parsed = []
    for number, _wire, value in gtfs_rt.fields(memoryview(feed)):
        raw = _varint(number << 3 | 2) + _varint(len(value)) + bytes(value)
        if number == 1:
            header = raw
            stamp = gtfs_rt._header(value).get("timestamp")
        elif number == 2:
            ent = {}
            for e_number, _e_wire, e_value in gtfs_rt.fields(value):
                if e_number == 4:
                    ent.update(gtfs_rt._vehicle_position(e_value))
            parsed.append((ent, raw))
            if ent.get("trip_id") in trips and ent.get("vehicle_id"):
                vehicles_kept.add(ent["vehicle_id"])
    for ent, raw in parsed:
        if ent.get("trip_id") in trips or ent.get("vehicle_id") in vehicles_kept:
            entities.append(raw)
    return header + b"".join(entities), stamp, len(entities)


# ── The run ───────────────────────────────────────────────────────────────

def revalidate(plan, catalog):
    """Targets still missing: one WBB has since restored or measured is dropped."""
    from plan_delay_backfill import _missing
    if not plan["targets"]:
        return []
    if not catalog or catalog.get("schema") != 1 or not catalog.get("build") or catalog["build"] != plan.get("source_build"):
        raise StoreError("current verified inventory required, replan against this build")
    if catalog.get("current_timetable_digest") != plan.get("current_timetable_digest"):
        raise StoreError("forward timetable changed")
    keep = []
    for t in plan["targets"]:
        held = catalog["days"].get(t["service_date"]) or {}
        captured = (held.get("gtfs_rt") or {}).get("captured")
        if held.get("pending_repair") or not isinstance(captured, list):
            continue
        bounds = held["gtfs_rt"].get("bounds")
        if bounds and not bounds[0] <= t["utc_start"] < t["utc_end"] <= bounds[1]:
            continue
        ident = (t["expected_trip"], *t["call_pair"])
        if any(ident == tuple(x[:3]) for field in ("observed", "rejected") for x in held.get(field, [])):
            continue
        if _missing(captured, t["utc_start"], t["utc_end"]) != t.get("missing"):
            continue
        keep.append(t)
    return keep


def dry_run(plan, store, ledger):
    listing = json.loads((store / "listing.json").read_text()) if (store / "listing.json").exists() else {}
    dates = sorted({o["date"] for o in plan["objects"] if o["object"] + f"@{o['utc_start']}-{o['utc_end']}" in plan["batch"]})
    missing = [d for d in dates if d not in listing]
    used = ledger.used()
    report = {"requests_needed": plan["estimate"]["requests"], "bytes_needed": plan["estimate"]["bytes"],
              "ledger_used_24h": used, "limits": {k: LIMITS[k] for k in ("requests_per_24h", "bytes_per_24h")},
              "fits": used["requests"] + plan["estimate"]["requests"] <= LIMITS["requests_per_24h"]
              and used["bytes"] + plan["estimate"]["bytes"] <= LIMITS["bytes_per_24h"],
              "missing_metadata": [f"listing.json has no entry (url, length, validator) for {d}" for d in missing],
              "cooling_down_until": ledger.cooling(), "retained_bytes": retained_bytes(store),
              "network": "none (dry run)"}
    if not plan["batch"]:
        report["note"] = "the plan is empty: nothing to fetch"
    return report


def verified_inventory(plan, catalog, now):
    """Use the same freshness and coverage checks at transfer and import."""
    doc = json.loads(catalog.read_text())
    if not doc.get("verified_at") or not doc.get("current_timetable_digest"):
        raise StoreError("regenerate the verified local inventory")
    age = (now - datetime.fromisoformat(doc["verified_at"])).total_seconds()
    if not 0 <= age <= 86400:
        raise StoreError("inventory older than 24 hours, refresh before fetching")
    for t in plan["targets"]:
        held = doc["days"].get(t["service_date"], {})
        if not held.get("source_sha256") or not held.get("gtfs_rt", {}).get("bounds"):
            raise StoreError("unknown capture bounds")
    return doc


def execute(plan, store, ledger, transport, catalog=None, sleep=time.sleep):
    """Fetch the pilot batch. Returns the receipt; raises Stop/StoreError on refusal."""
    plan_id = identity(plan)
    def current():
        if not isinstance(catalog, Path):
            return catalog
        return verified_inventory(plan, catalog, ledger.now())

    if len(plan.get("batch", [])) > 1:
        raise StoreError("pilot accepts one time window only")
    if not plan.get("batch"):
        return {"windows": {}, "ledger_24h": ledger.used()}
    receipt_path = store / "receipts" / f"{plan_id}.json"
    receipt_path.parent.mkdir(exist_ok=True)
    receipt = json.loads(receipt_path.read_text()) if receipt_path.exists() else {
        "schema": RECEIPT_SCHEMA, "plan": plan_id, "windows": {}}
    revalidate(plan, current())
    spool = store / "spool" / plan_id
    spool.mkdir(parents=True, exist_ok=True)
    listing = json.loads((store / "listing.json").read_text()) if (store / "listing.json").exists() else {}
    batch = [o for o in plan["objects"] if o["object"] + f"@{o['utc_start']}-{o['utc_end']}" in plan["batch"]]
    budget = LIMITS["max_inflated_bytes"]
    directories = {}
    try:
        for o in batch:
            key = f"{o['object']}@{o['utc_start']}-{o['utc_end']}"
            if receipt["windows"].get(key, {}).get("state") in ("accepted", "exhausted", "missing", "rejected"):
                continue                        # never fetched twice
            def wanted_targets():
                return [t for t in revalidate(plan, current()) if t["target"] in o["targets"]
                        and any(a < o["utc_end"] and b > o["utc_start"] for a,b in t["missing"])]

            active = wanted_targets()
            wanted = {t["expected_trip"] for t in active}

            def checked_transport(url, headers):
                if active != wanted_targets():
                    raise Stop("inventory changed, replan before continuing")
                return transport(url, headers)

            if len(active) != len([t for t in plan["targets"] if t["target"] in o["targets"]
                                   and any(a < o["utc_end"] and b > o["utc_start"] for a,b in t["missing"])]):
                raise Stop("planned window changed, replan before continuing")
            if not wanted:
                receipt["windows"][key] = {"state": "exhausted", "why": "every target restored or measured since"}
                continue
            meta = listing.get(o["date"])
            if not meta:
                raise Stop(f"no listing for {o['date']}: add its url, length and validator to listing.json")
            url, total, validator = meta["url"], int(meta["length"]), meta.get("validator")
            if not url.startswith("https://data.datalibrary.uk/transport/BODS-ARCHIVE/gtfsrt/"):
                raise Stop("unexpected archive object path")
            if len({t["service_date"] for t in active}) != 1 or any(
                    t["utc_start"] < o["utc_start"] or t["utc_end"] > o["utc_end"] for t in active):
                raise Stop("window cannot establish complete target pairs")
            if not validator or not re.fullmatch(r'"[^"]+"', validator):
                raise Stop("strong object ETag required")
            check_url(url)
            # A changed build ID or unrelated targets must not repeat a completed transfer.
            for previous in receipt_path.parent.glob("*.json"):
                prior = json.loads(previous.read_text()).get("windows", {}).get(key, {})
                if prior.get("object_version") == [url, validator] and prior.get("state") in ("accepted", "missing", "rejected"):
                    raise Stop(f"window already processed in {previous.name}, use existing evidence")
            reserve_storage(store, 8192)
            check_space(store, extra=o["estimated_bytes"])
            if o["date"] not in directories:   # the tail and directory once per daily object
                tail = ranged_get(checked_transport, ledger, url, max(0, total - TAIL_BYTES), total - 1, total, validator, sleep)
                cd_offset, cd_size, entries = end_record(tail, total)
                if cd_size > MAX_CENTRAL_DIRECTORY:
                    raise Stop(f"{url}: central directory of {cd_size} bytes is over the bound")
                sleep(LIMITS["min_gap_secs"])
                directories[o["date"]] = (cd_offset, central_directory(
                    ranged_get(checked_transport, ledger, url, cd_offset, cd_offset + cd_size - 1, total, validator, sleep),
                    entries))
            cd_offset, members = directories[o["date"]]
            chosen = []
            for m in members:
                at = member_time(m["name"])
                if at is not None and o["utc_start"] <= at < o["utc_end"] and not safe_member(m):
                    chosen.append((at, m))
            if not chosen:
                receipt["windows"][key] = {"state": "missing", "object_version": [url, validator], "why": "no snapshot member in the window"}
                continue
            chosen.sort(key=lambda x: x[1]["offset"])
            first, last = chosen[0][1], chosen[-1][1]
            span_end = last["offset"] + 30 + len(last["name"].encode()) + 1024 + last["csize"] - 1
            span_end = min(span_end, cd_offset - 1)
            if span_end - first["offset"] + 1 > LIMITS["bytes_per_24h"] - ledger.used()["bytes"]:
                raise Stop(f"the window needs {span_end - first['offset'] + 1} bytes, more than is left today")
            sleep(LIMITS["min_gap_secs"])
            span = ranged_get(checked_transport, ledger, url, first["offset"], span_end, total, validator, sleep)
            kept = rejected = 0
            for at, m in chosen:
                start = m["offset"] - first["offset"]
                try:
                    raw = inflate(m, span[start:start + 30 + 65535 * 2 + m["csize"]], budget)
                    budget -= len(raw)
                    feed = inner_snapshot(m["name"], raw, budget)
                    budget -= len(feed) if feed is not raw else 0
                    filtered, stamp, n = keep_targets(feed, wanted)
                except (Stop, struct.error, zlib.error, ValueError, IndexError) as err:
                    rejected += 1
                    receipt.setdefault("rejected_members", []).append({"member": m["name"], "why": str(err)})
                    continue
                if stamp is None or abs(stamp - at) > NAME_TIME_TOLERANCE_SECS:
                    rejected += 1
                    receipt.setdefault("rejected_members", []).append({"member": m["name"], "why": "name and message time differ"})
                    continue
                if not n:
                    continue
                if not any(t["utc_start"] <= at < t["utc_end"] for t in active):
                    continue
                target_file = spool / f"{stamp}.pb"
                if target_file.exists() and target_file.read_bytes() != filtered:
                    raise Stop("conflicting reports for snapshot timestamp")
                reserve_storage(store, len(filtered) + 8192)
                write_bytes(store, target_file, filtered)
                kept += 1
                receipt.setdefault("members", {})[m["name"]] = {
                    "window": key, "url": url, "validator": validator, "member_crc": m["crc"],
                    "member_sha256": hashlib.sha256(feed).hexdigest(), "message_epoch": stamp,
                    "kept_entities": n, "kept_sha256": hashlib.sha256(filtered).hexdigest(),
                    "compressed_range": [first["offset"], span_end]}
            if active != wanted_targets():
                raise Stop("inventory changed before accepting evidence")
            receipt["windows"][key] = {"state": "accepted" if kept else "rejected", "snapshots_kept": kept,
                                       "object_version": [url, validator],
                                       "members_rejected": rejected, "targets": sorted(wanted)}
            if retained_bytes(store) > LIMITS["retained_bytes"]:
                raise Stop("the pilot store passed its 1 GiB ceiling")
    finally:
        receipt["ledger_24h"] = ledger.used()
        write_bytes(store, receipt_path, (json.dumps(receipt, indent=1, sort_keys=True) + "\n").encode())
    return receipt


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--plan", required=True)
    ap.add_argument("--work-dir")
    ap.add_argument("--catalog", help="revalidate targets against WBB's current inventory first")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", default=True)
    mode.add_argument("--execute", action="store_true", help="contact the archive (the only network path)")
    a = ap.parse_args(argv)
    store = work_dir(a.work_dir)
    plan = load_plan(a.plan)
    ledger = Ledger(store)
    if not a.execute:
        print(json.dumps(dry_run(plan, store, ledger), indent=1))
        return 0
    catalog = Path(a.catalog) if a.catalog else None
    with RunLock(store):
        try:
            receipt = execute(plan, store, Ledger(store), urllib_transport, catalog)
        except Stop as stop:
            print(f"stopped: {stop}", file=sys.stderr)
            return 3
    print(json.dumps({k: receipt[k] for k in ("windows", "ledger_24h")}, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
