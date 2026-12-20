"""The private store shared by the delay-map backfill tools, and their hard limits.

    scripts/plan_delay_backfill.py    offline: which missing evidence is worth asking for
    scripts/fetch_delay_backfill.py   the only network path, and only with --execute
    scripts/import_delay_backfill.py  offline: validated archive records into a map-only supplement

Everything lives in one work directory given by --work-dir or WBB_BACKFILL_DIR,
never inside the checkout or the served site and never on the home drive by
default: there is no default at all, so a missing setting stops the tool
rather than filling the wrong disk. The directory holds

    ledger.json        requests and bytes charged over a rolling 24 hours, the cooldown, all runs
    run.lock           one run at a time (removed when a run ends; a stale one names its pid)
    spool/<plan id>/   validated target records from the archive, one file per snapshot
    receipts/<plan id>.json   every window attempted, missing, rejected, accepted or exhausted
    supplement/        the importer's output (versioned, with a manifest)
    tmp/               this tool's temporary files only, emptied after each batch

The limits are conservative pilot defaults, not the provider's: an upper bound,
never a target, and the same ledger counts every invocation, whatever the plan,
date or directory name. Credentials are never stored.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import hashlib
import tempfile
import os
from pathlib import Path
import shutil

ROOT = Path(__file__).resolve().parent.parent

LIMITS = {
    "requests_per_24h": 12,            # metadata, failed requests, redirects and retries all count
    "bytes_per_24h": 32 * 1024 * 1024,  # response bodies
    "min_gap_secs": 10,                # at least this between requests; one in flight
    "retry_after_secs": 60,            # one retry of a transient failure, no sooner than this
    "max_inflated_bytes": 256 * 1024 * 1024,   # cumulative, nested members included
    "temp_bytes": 5 * 1024 ** 3,
    "retained_bytes": 1024 ** 3,       # the whole pilot store, across days
    "reserve_free_bytes": 20 * 1024 ** 3,
    "connect_timeout_secs": 10, "read_timeout_secs": 30,
}

ALLOWED_HOSTS = ("data.datalibrary.uk",)
PLAN_SCHEMA = 1
RECEIPT_SCHEMA = 1
SUPPLEMENT_SCHEMA = 1
USER_AGENT = "wbb-delay-backfill/1 (bounded pilot; one request at a time)"


class StoreError(SystemExit):
    """A refusal: the tool stops, saying why, with a non-zero status."""

    def __init__(self, message):
        super().__init__(f"backfill: {message}")


def work_dir(given=None, *, home=None, free=shutil.disk_usage):
    """The configured work directory, checked: present, outside the checkout and the
    home drive, and with the reserve free. Never falls back to anywhere else."""
    path = given or os.environ.get("WBB_BACKFILL_DIR")
    if not path:
        raise StoreError("no work directory: pass --work-dir or set WBB_BACKFILL_DIR (no default, by design)")
    path = Path(path).resolve()
    if not path.is_dir():
        raise StoreError(f"{path}: the work directory is not there (the drive may be unmounted); nothing was done")
    if path == ROOT or ROOT in path.parents:
        raise StoreError(f"{path}: inside the checkout; use a private directory on the large drive")
    home = Path(home or Path.home()).resolve()
    if path == home or home in path.parents or (home.exists() and home.stat().st_dev == path.stat().st_dev):
        raise StoreError(f"{path}: on the home drive; use the large drive (no home-drive fallback)")
    check_space(path, free=free)
    return path


def check_space(path, extra=0, free=shutil.disk_usage):
    left = free(path).free - extra
    if left < LIMITS["reserve_free_bytes"]:
        raise StoreError(f"{path}: {left / 1024 ** 3:.1f} GiB would be free, under the "
                         f"{LIMITS['reserve_free_bytes'] / 1024 ** 3:.0f} GiB reserve; paused")


def plan_id(plan):
    # Execution identity excludes ephemeral scheduling timestamps.
    stable = {k: v for k, v in plan.items() if k not in ("created", "expires")}
    return hashlib.sha256(json.dumps(stable, sort_keys=True).encode()).hexdigest()[:32]


def reserve_storage(store, size):
    check_space(store, size)
    if retained_bytes(store) + size > LIMITS["retained_bytes"]:
        raise StoreError("pilot retained storage limit would be exceeded")
    scratch = sum(f.stat().st_size for f in (Path(store) / "tmp").rglob("*") if f.is_file())
    if scratch + size > LIMITS["temp_bytes"]:
        raise StoreError("pilot scratch limit would be exceeded")


def write_bytes(store, path, body):
    store = Path(store).resolve()
    if not path.resolve().is_relative_to(store) or path.parent.stat().st_dev != store.stat().st_dev:
        raise StoreError("destination outside private store")
    reserve_storage(store, len(body))
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        try:
            f.write(body)
            f.flush()
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def _atomic_write(path, doc):
    write_bytes(path.parent, path, (json.dumps(doc, indent=1, sort_keys=True) + "\n").encode())


class Ledger:
    """Requests and bytes over a rolling 24 hours, and any cooldown, kept atomically.

    A request is charged before it is sent (reserve), so an interrupted run
    cannot reset the budget; what actually came back is recorded after."""

    def __init__(self, directory, now=None):
        self.path = Path(directory) / "ledger.json"
        self.now = now or (lambda: datetime.now(timezone.utc))
        self.doc = json.loads(self.path.read_text()) if self.path.exists() else {"entries": [], "cooldown_until": None}

    def _recent(self):
        since = (self.now() - timedelta(hours=24)).isoformat()
        return [e for e in self.doc["entries"] if e["at"] >= since]

    def used(self):
        recent = self._recent()
        return {"requests": len(recent), "bytes": sum(max(e["reserved"], e.get("received", 0)) for e in recent)}

    def cooling(self):
        until = self.doc.get("cooldown_until")
        return until if until and until > self.now().isoformat() else None

    def reserve(self, url, max_bytes):
        if self.cooling():
            raise StoreError(f"cooling down until {self.doc['cooldown_until']} (the archive asked us to wait)")
        used = self.used()
        if used["requests"] + 1 > LIMITS["requests_per_24h"]:
            raise StoreError(f"request limit reached: {used['requests']} in 24 hours")
        if used["bytes"] + max_bytes > LIMITS["bytes_per_24h"]:
            raise StoreError(f"byte limit: {used['bytes']} used, {max_bytes} more would pass "
                             f"{LIMITS['bytes_per_24h']}")
        last = max((e["at"] for e in self.doc["entries"]), default=None)
        if last and (self.now() - datetime.fromisoformat(last)).total_seconds() < LIMITS["min_gap_secs"]:
            raise StoreError("too soon after the last request (at least 10 seconds between requests)")
        entry = {"at": self.now().isoformat(), "url": url, "reserved": int(max_bytes), "received": 0, "status": None}
        self.doc["entries"].append(entry)
        _atomic_write(self.path, self.doc)
        return entry

    def settle(self, entry, status, received):
        entry["status"], entry["received"] = status, int(received)
        _atomic_write(self.path, self.doc)

    def cool_down(self, secs):
        self.doc["cooldown_until"] = (self.now() + timedelta(seconds=max(60, int(secs)))).isoformat()
        _atomic_write(self.path, self.doc)


class RunLock:
    """One run at a time across every invocation sharing the work directory."""

    def __init__(self, directory):
        self.path = Path(directory) / "run.lock"

    def __enter__(self):
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            raise StoreError(f"another run holds {self.path} ({self.path.read_text().strip() or 'no pid'}); "
                             "if none is running, remove it by hand") from None
        os.write(fd, str(os.getpid()).encode())
        os.close(fd)
        return self

    def __exit__(self, *exc):
        self.path.unlink(missing_ok=True)


def retained_bytes(directory):
    """What the pilot keeps: everything in the store except its temporary files."""
    directory = Path(directory)
    return sum(p.stat().st_size for p in directory.rglob("*")
               if p.is_file() and "tmp" not in p.relative_to(directory).parts)


def load_plan(path, now=None):
    """A plan, refused if it is of another schema or has expired."""
    plan = json.loads(Path(path).read_text())
    if plan.get("schema") != PLAN_SCHEMA:
        raise StoreError(f"{path}: plan schema {plan.get('schema')!r} is not {PLAN_SCHEMA}")
    now = now or datetime.now(timezone.utc)
    if not plan.get("expires") or datetime.fromisoformat(plan["expires"]) <= now:
        raise StoreError(f"{path}: the plan expired at {plan.get('expires')}; plan again")
    return plan
