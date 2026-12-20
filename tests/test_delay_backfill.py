"""The delay-map backfill: planned only where evidence is missing, fetched within
hard limits from a mock archive (never the real one), imported as a separate
supplement that native observations outrank."""
from datetime import datetime, timedelta, timezone
import io
import json
import sys
import zipfile
import zlib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT))

import backfill_store as store  # noqa: E402
import fetch_delay_backfill as fetch  # noqa: E402
import plan_delay_backfill as planner  # noqa: E402
from observation_contract import service_origin  # noqa: E402

NOW = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)


# ── The planner ─────────────────────────────────────────────────────────

def gap(**kw):
    return {"operator": "SCSO", "service": "700", "stretch": "S", "from_atco": "A", "to_atco": "B",
            "day_type": "weekday", "period": "10-16", "journeys": 29, "distinct_days": 4, **kw}


def timetable(day, trips=("T1",), start=36000, digest="d1", service="700", pair=("A", "B")):
    return {"day": day, "digest": digest, "trips": [
        {"trip_id": t, "operator": "SCSO", "service": service, "pattern": "P", "day_type": "weekday",
         "timing_points": [[0, pair[0], start + 600 * n], [10, pair[1], start + 600 * n + 600]]}
        for n, t in enumerate(trips)]}


CURRENT = {"digest": "now", "trips": [
    {"trip_id": "x", "pattern": "P", "day_type": "weekday",
     "timing_points": [[0, "A", 36000 + 600 * n], [10, "B", 36600 + 600 * n]]} for n in range(6)]}


def run_plan(gaps, days, timetables, current=CURRENT, map_day="2026-12-18", snapshot_bytes=1_500_000):
    return planner.plan(gaps, {"build": "b", "days": days}, timetables, current, map_day,
                        snapshot_bytes=snapshot_bytes, now=NOW)


@pytest.fixture(autouse=True)
def fixture_space(monkeypatch, request):
    if request.node.name != "test_low_space_pauses_the_work":
        monkeypatch.setitem(store.LIMITS, "reserve_free_bytes", 1024**2)


def test_an_empty_gap_list_plans_nothing_and_succeeds():
    doc = run_plan([], {}, {})
    assert doc["targets"] == [] and doc["estimate"]["requests"] == 0 and doc["batch"] == []


def test_a_slot_already_at_the_floor_is_never_a_target():
    doc = run_plan([gap(journeys=30, distinct_days=5)], {}, {"2026-12-17": timetable("2026-12-17")})
    assert doc["targets"] == [] and doc["excluded"] == {"already_qualifies": 1}


def test_a_complete_native_interval_is_a_matching_problem_not_an_archive_one():
    day = "2026-12-17"
    whole = [[service_origin(day), service_origin(day) + 86400 * 2]]
    doc = run_plan([gap()], {day: {"gtfs_rt": {"captured": whole}}}, {day: timetable(day)})
    assert doc["targets"] == [] and doc["excluded"].get("captured_locally_investigate_match") == 1


def test_measured_or_rejected_journeys_and_a_source_awaiting_repair_are_left_alone():
    day1, day2, day3 = "2026-12-17", "2026-12-16", "2026-12-15"
    days = {day1: {"observed": [["T1", 0, 10]]}, day2: {"rejected": [["T1", 0, 10, "flagged"]]},
            day3: {"pending_repair": True}}
    doc = run_plan([gap()], days, {d: timetable(d) for d in (day1, day2, day3)})
    assert doc["excluded"]["already_observed_natively"] == 1
    assert doc["excluded"]["captured_but_rejected_fix_locally"] == 1
    assert doc["excluded"]["source_awaiting_parser_repair"] == 1


def test_a_missing_timetable_is_a_named_blocker_and_a_changed_promise_is_not_planned():
    day = "2026-12-17"
    doc = run_plan([gap()], {}, {day: timetable(day, start=36060)})   # a minute off today's promise
    assert doc["excluded"]["no_current_promise"] == 1
    assert any(b["why"] == "no historical timetable for this date" for b in doc["blockers"])
    assert doc["targets"] == []


def test_a_deficit_that_missing_journeys_cannot_close_is_unachievable_not_planned():
    # 20 journeys need ten more: the two missing on the one date with a timetable cannot give them.
    day = "2026-12-17"
    doc = run_plan([gap(journeys=20)], {day: {"gtfs_rt": {"captured": []}}}, {day: timetable(day, trips=("T1", "T2"))})
    assert doc["targets"] == [] and doc["unachievable"][0]["missing_journeys"] == 2


def test_the_fewest_journeys_that_close_the_deficit_and_shared_windows_fetched_once():
    days = ["2026-12-17", "2026-12-16"]
    tts = {d: timetable(d) for d in days}
    # Two routes through the same window on the 17th: one transfer serves both.
    tts["2026-12-17"]["trips"].append({**tts["2026-12-17"]["trips"][0], "trip_id": "T9", "service": "701"})
    current = {"digest": "now", "trips": CURRENT["trips"]}
    gaps = [gap(journeys=28, distinct_days=4), gap(service="701", stretch="S2", journeys=29, distinct_days=4)]
    doc = run_plan(gaps, {d: {"gtfs_rt": {"captured": []}} for d in days}, tts, current, snapshot_bytes=200_000)
    assert len([t for t in doc["targets"] if t["service"] == "700"]) == 2      # one per date closes both deficits
    shared = [o for o in doc["objects"] if o["date"] == "2026-12-17"]
    assert len(shared) == 1 and len(shared[0]["targets"]) == 2
    assert doc["estimate"]["requests"] <= store.LIMITS["requests_per_24h"]
    assert len({o["date"] for o in doc["objects"] if o["object"] + f"@{o['utc_start']}-{o['utc_end']}"
                in doc["batch"]}) == 1, "a pilot batch spans one archive date"


def test_an_expired_plan_or_another_schema_is_refused(tmp_path):
    p = tmp_path / "plan.json"
    p.write_text(json.dumps({"schema": 1, "expires": (NOW - timedelta(seconds=1)).isoformat()}))
    with pytest.raises(store.StoreError):
        store.load_plan(p, now=NOW)
    p.write_text(json.dumps({"schema": 9, "expires": (NOW + timedelta(days=1)).isoformat()}))
    with pytest.raises(store.StoreError):
        store.load_plan(p, now=NOW)


# ── The store ───────────────────────────────────────────────────────────

class _Free:
    def __init__(self, free):
        self.free = free


def test_no_work_directory_means_no_run(monkeypatch):
    monkeypatch.delenv("WBB_BACKFILL_DIR", raising=False)
    with pytest.raises(store.StoreError, match="no default"):
        store.work_dir(None)


def test_an_unmounted_drive_the_home_drive_or_the_checkout_are_refused(tmp_path):
    with pytest.raises(store.StoreError, match="not there"):
        store.work_dir(str(tmp_path / "unmounted"), home="/nonexistent", free=lambda p: _Free(10 ** 12))
    with pytest.raises(store.StoreError, match="home drive"):
        store.work_dir(str(tmp_path), home=str(tmp_path.parent), free=lambda p: _Free(10 ** 12))
    with pytest.raises(store.StoreError, match="checkout"):
        store.work_dir(str(ROOT / "scripts"), home="/nonexistent", free=lambda p: _Free(10 ** 12))


def test_low_space_pauses_the_work(tmp_path):
    with pytest.raises(store.StoreError, match="reserve"):
        store.work_dir(str(tmp_path), home="/nonexistent", free=lambda p: _Free(19 * 1024 ** 3))


def test_the_ledger_counts_across_runs_and_restarts(tmp_path):
    clock = [NOW]
    ledger = store.Ledger(tmp_path, now=lambda: clock[0])
    for n in range(store.LIMITS["requests_per_24h"]):
        clock[0] = NOW + timedelta(seconds=11 * n)
        ledger.settle(ledger.reserve("https://data.datalibrary.uk/x", 1000), 206, 1000)
    again = store.Ledger(tmp_path, now=lambda: clock[0] + timedelta(seconds=11))   # a new run, same store
    with pytest.raises(store.StoreError, match="request limit"):
        again.reserve("https://data.datalibrary.uk/x", 1)
    later = store.Ledger(tmp_path, now=lambda: NOW + timedelta(hours=25))
    later.reserve("https://data.datalibrary.uk/x", 1)                              # 24 hours on, room again


def test_bytes_are_charged_before_sending_and_requests_are_spaced(tmp_path):
    ledger = store.Ledger(tmp_path, now=lambda: NOW)
    with pytest.raises(store.StoreError, match="byte limit"):
        ledger.reserve("https://data.datalibrary.uk/x", store.LIMITS["bytes_per_24h"] + 1)
    ledger.reserve("https://data.datalibrary.uk/x", 10)
    with pytest.raises(store.StoreError, match="too soon"):
        ledger.reserve("https://data.datalibrary.uk/x", 10)


def test_a_second_run_cannot_start_while_one_holds_the_lock(tmp_path):
    with store.RunLock(tmp_path):
        with pytest.raises(store.StoreError, match="another run"):
            with store.RunLock(tmp_path):
                pass
    with store.RunLock(tmp_path):      # released when the first ended
        pass


# ── The fetcher, against a mock archive ─────────────────────────────────

from test_gtfs_rt import a_feed, a_vehicle  # noqa: E402


def snapshot_zip(feed, name):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(name, feed)
    return buf.getvalue()


def daily_zip(epochs, trip="W600", other="E600"):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_STORED) as z:
        for e in epochs:
            feed = a_feed([a_vehicle(trip=trip, route="R700", stamp=e, vehicle="BUS-1"),
                           a_vehicle(trip=other, route="R700", stamp=e, vehicle="BUS-2")], stamp=e)
            z.writestr(f"gtfsrt_{e}.zip", snapshot_zip(feed, f"gtfsrt_{e}.bin"))
    return buf.getvalue()


class Archive:
    """Serves byte ranges of one object; records every request; misbehaves on demand."""

    def __init__(self, body, etag='"v1"', mode=None):
        self.body, self.etag, self.mode, self.calls, self.read_bodies = body, etag, mode, [], 0

    def __call__(self, url, headers):
        self.calls.append((url, headers))
        start, end = map(int, headers["Range"].split("=")[1].split("-"))
        total = len(self.body)
        if self.mode == "ignore-range":
            def whole():
                self.read_bodies += 1
                yield self.body
            return fetch.Response(200, {"ETag": self.etag}, whole())
        if self.mode in ("404", "416", "429", "503"):
            return fetch.Response(int(self.mode), {"Retry-After": "120"}, iter([b""]))
        etag = '"v2"' if self.mode == "mutate" and len(self.calls) > 1 else self.etag
        chunk = self.body[start:end + 1]
        if self.mode == "truncate" and len(self.calls) > 1:
            chunk = chunk[: len(chunk) // 2]
        return fetch.Response(206, {"ETag": etag, "Content-Range": f"bytes {start}-{end}/{total}"}, iter([chunk]))


def setup_store(tmp_path, body, day="2026-09-16"):
    (tmp_path / "listing.json").write_text(json.dumps({day: {
        "url": "https://data.datalibrary.uk/transport/BODS-ARCHIVE/gtfsrt/2026-09-16.zip",
        "length": len(body), "validator": '"v1"'}}))
    return tmp_path


def a_plan(day="2026-09-16", start=None, end=None, trips=("W600",)):
    start = start or service_origin(day) + 36000
    end = end or start + 1500
    obj = {"object": f"gtfsrt/{day}", "date": day, "utc_start": start, "utc_end": end,
           "estimated_snapshots": 51, "estimated_bytes": 1_000_000, "targets": ["t1"]}
    return {"schema": 1, "expires": (NOW + timedelta(days=1)).isoformat(),
            "targets": [{"target": "t1", "service_date": day, "expected_trip": t, "call_pair": [10, 20],
                         "utc_start": start, "utc_end": end, "historical_timetable_digest": None} for t in trips],
            "objects": [obj], "batch": [f"{obj['object']}@{start}-{end}"],
            "estimate": {"requests": 3, "bytes": 1_000_000}}


def run(tmp_path, archive, plan=None, clock=None):
    clock = clock or [NOW]

    def tick(secs):
        clock[0] += timedelta(seconds=secs)
    ledger = store.Ledger(tmp_path, now=lambda: clock[0])
    plan = plan or a_plan()
    day = plan["targets"][0]["service_date"]
    catalog = {"schema": 1, "build": "fixture", "days": {day: {"gtfs_rt": {"captured": []}}}}
    plan["source_build"] = "fixture"
    for t in plan["targets"]:
        t["missing"] = [[t["utc_start"], t["utc_end"]]]
    return fetch.execute(plan, tmp_path, ledger, archive, catalog, sleep=tick), ledger


EPOCHS = [service_origin("2026-09-16") + 36000 + 30 * n for n in range(50)]


def test_a_planned_window_is_fetched_in_three_ranged_requests_and_only_its_journey_kept(tmp_path):
    body = daily_zip(EPOCHS)
    archive = Archive(body)
    receipt, ledger = run(setup_store(tmp_path, body), archive)
    assert len(archive.calls) == 3, "the tail, the directory, then the members, nothing else"
    assert all(h["Accept-Encoding"] == "identity" and "Range" in h for _u, h in archive.calls)
    spooled = sorted((tmp_path / "spool").rglob("*.pb"))
    assert spooled and all(p.stem.isdigit() for p in spooled)
    from api import gtfs_rt
    _header, vehicles = gtfs_rt.parse_feed(spooled[0].read_bytes())
    assert {v["trip_id"] for v in vehicles} == {"W600"}, "another bus's report was kept"
    assert list((tmp_path / "tmp").glob("*")) == [], "temporary files were left behind"
    assert ledger.used()["requests"] == 3


def test_running_the_same_plan_again_sends_nothing(tmp_path):
    body = daily_zip(EPOCHS)
    archive = Archive(body)
    clock = [NOW]
    run(setup_store(tmp_path, body), archive, clock=clock)
    clock[0] += timedelta(seconds=60)
    run(tmp_path, archive, clock=clock)
    assert len(archive.calls) == 3


def test_a_range_answered_with_the_whole_file_is_closed_unread(tmp_path):
    body = daily_zip(EPOCHS)
    archive = Archive(body, mode="ignore-range")
    with pytest.raises(fetch.Stop, match="ignored the range"):
        run(setup_store(tmp_path, body), archive)
    assert archive.read_bodies == 0 and len(archive.calls) == 1


@pytest.mark.parametrize("mode", ["404", "416"])
def test_a_missing_object_stops_the_run(tmp_path, mode):
    body = daily_zip(EPOCHS)
    with pytest.raises(fetch.Stop, match=f"HTTP {mode}"):
        run(setup_store(tmp_path, body), Archive(body, mode=mode))


@pytest.mark.parametrize("mode", ["429", "503"])
def test_being_asked_to_wait_stops_and_the_cooldown_outlives_the_run(tmp_path, mode):
    body = daily_zip(EPOCHS)
    with pytest.raises(fetch.Stop, match="cooling down"):
        run(setup_store(tmp_path, body), Archive(body, mode=mode))
    assert store.Ledger(tmp_path, now=lambda: NOW + timedelta(seconds=20)).cooling()


def test_an_object_that_changes_between_reads_stops_the_run(tmp_path):
    body = daily_zip(EPOCHS)
    with pytest.raises(fetch.Stop, match="changed"):
        run(setup_store(tmp_path, body), Archive(body, mode="mutate"))


def test_a_truncated_stream_stops_the_run(tmp_path):
    body = daily_zip(EPOCHS)
    with pytest.raises(fetch.Stop, match="truncated"):
        run(setup_store(tmp_path, body), Archive(body, mode="truncate"))


def test_only_the_allowed_archive_host_over_https():
    for bad in ("http://data.datalibrary.uk/x.zip", "https://example.com/x.zip",
                "https://data.datalibrary.uk/../etc/passwd"):
        with pytest.raises(store.StoreError):
            fetch.check_url(bad)


def test_a_corrupt_zip_has_no_end_record():
    with pytest.raises(fetch.Stop, match="end record"):
        fetch.end_record(b"not a zip at all" * 10, 160)


def test_zip64_end_records_are_read():
    import struct
    cd_offset, cd_size, entries = 5_000_000_000, 4096, 70_000
    z64 = b"PK\x06\x06" + struct.pack("<QHHIIQQQQ", 44, 45, 45, 0, 0, entries, entries, cd_size, cd_offset)
    total = cd_offset + cd_size + len(z64) + 20 + 22
    locator = b"PK\x06\x07" + struct.pack("<IQI", 0, cd_offset + cd_size, 1)
    eocd = b"PK\x05\x06" + struct.pack("<HHHHIIH", 0, 0, 0xFFFF, 0xFFFF, 0xFFFFFFFF, 0xFFFFFFFF, 0)
    tail = z64 + locator + eocd
    assert fetch.end_record(tail, total) == (cd_offset, cd_size, entries)


def test_a_member_that_inflates_past_the_cap_is_refused():
    big = zlib.compress(b"\0" * 2_000_000)[2:-4]       # raw deflate
    member = {"name": "bomb.bin", "csize": len(big), "usize": 2_000_000, "crc": zlib.crc32(b"\0" * 2_000_000),
              "method": 8, "offset": 0, "flags": 0}
    record = b"PK\x03\x04" + b"\0" * 22 + b"\x08\x00\x00\x00" + b"bomb.bin" + big
    with pytest.raises(fetch.Stop, match="cap"):
        fetch.inflate(member, record, budget=1_000_000)


def test_encrypted_unsafe_or_oddly_compressed_members_are_skipped():
    assert fetch.safe_member({"name": "a.bin", "flags": 1, "method": 8}) == "encrypted"
    assert fetch.safe_member({"name": "../a.bin", "flags": 0, "method": 8}) == "unsafe_name"
    assert fetch.safe_member({"name": "a.bin", "flags": 0, "method": 12}) == "unsupported_compression"


def test_a_dry_run_sends_nothing_and_names_missing_metadata(tmp_path):
    report = fetch.dry_run(a_plan(), tmp_path, store.Ledger(tmp_path, now=lambda: NOW))
    assert report["network"] == "none (dry run)"
    assert report["missing_metadata"] and report["fits"]


# ── The importer, on the fixture timetable ──────────────────────────────

from test_process_snapshots import DAY, monkeypatch_module, tt  # noqa: E402,F401
from test_corridor_gaps import west_xy  # noqa: E402


def spool_of_a_bus(directory, day=DAY, trip="W600"):
    """The westbound 10:00, one report every 30 seconds along the road, as the fetcher keeps them."""
    directory.mkdir(parents=True, exist_ok=True)
    origin = service_origin(day.isoformat())
    for n in range(0, 2 * 26):
        stamp = origin + 36000 + 30 * n
        i, frac = divmod(n, 2)
        lat0, lon0 = west_xy(i)
        lat1, lon1 = west_xy(i + 1)
        f = frac * 0.5
        feed = a_feed([a_vehicle(trip=trip, route="R700", lat=lat0 + (lat1 - lat0) * f, lon=lon0 + (lon1 - lon0) * f,
                                 stamp=stamp, vehicle="BUS-1")], stamp=stamp)
        (directory / f"{stamp}.pb").write_bytes(feed)
    return directory


def import_plan(day=DAY):
    return {"targets": [{"target": "t1", "service_date": day.isoformat(), "expected_trip": "W600",
                         "call_pair": [10, 20], "historical_timetable_digest": None}]}


def verified_import(tt, spool, native=(), wrong=False):
    import import_delay_backfill as imp
    from test_delay_selection import _westbound
    pattern, route = _westbound(tt)
    plan = a_plan(DAY.isoformat(), end=service_origin(DAY) + 38000)
    plan["targets"][0].update(operator="SCSO", service="700", pattern=pattern,
                              historical_timetable_digest="0"*64 if wrong else imp._digest(tt.db_path),
                              from_atco=route["atcos"][10], to_atco=route["atcos"][20])
    key = plan["batch"][0]
    receipt = {"schema": 1, "plan": store.plan_id(plan),
               "windows": {key: {"state": "accepted", "targets": ["W600"]}},
               "members": {p.name: {"message_epoch": int(p.stem), "window": key,
                                     "kept_sha256": imp._digest(p)} for p in spool.glob("*.pb")}}
    return imp.import_day(plan, receipt, spool, tt.db_path, native=native)


def test_archive_snapshots_are_measured_by_wbbs_own_reader(tt, tmp_path):
    spool = spool_of_a_bus(tmp_path / "spool")
    rows, counts = verified_import(tt, spool)
    assert {r["stop_index"] for r in rows} == {10, 20}
    assert all(r["trip_id"] == "W600" and r["origin"] == "bods-archive" for r in rows)
    assert counts["journeys_kept"] == 1


def test_a_journey_wbb_measured_itself_is_not_imported_twice(tt, tmp_path):
    spool = spool_of_a_bus(tmp_path / "spool")
    native = [[DAY.isoformat(), "SCSO", "W600", 10], [DAY.isoformat(), "SCSO", "W600", 20]]
    rows, counts = verified_import(tt, spool, native=native)
    assert rows == [] and counts["native_observation_wins"] == 2


def test_the_wrong_timetable_is_refused(tt, tmp_path):
    plan = import_plan()
    plan["targets"][0]["historical_timetable_digest"] = "0" * 64
    with pytest.raises(store.StoreError, match="digest"):
        verified_import(tt, spool_of_a_bus(tmp_path / "spool"), wrong=True)


def test_the_supplement_is_written_whole_and_a_rerun_changes_nothing(tmp_path):
    import import_delay_backfill as imp
    doc = {"schema": 1, "rows": [{"a": 1}]}
    final, written = imp.write_supplement(tmp_path, "a"*32, doc)
    assert written and (final / "MANIFEST.json").exists()
    before = (final / "supplement.json").read_bytes()
    _final, again = imp.write_supplement(tmp_path, "a"*32, doc)
    assert not again and (final / "supplement.json").read_bytes() == before
    assert not list(tmp_path.glob(".import-*")), "a temporary directory was left"


def test_a_window_too_big_for_the_pilot_limits_stays_pending_with_its_cost():
    # At 1.5 MB a national snapshot, one 20-minute window is ~61 MB: over the 32 MiB pilot limit.
    day = "2026-12-17"
    doc = run_plan([gap(journeys=29, distinct_days=4)], {day: {"gtfs_rt": {"captured": []}}}, {day: timetable(day)})
    assert doc["batch"] == [] and doc["estimate"]["requests"] == 0
    assert doc["objects"][0]["pending"] == "over the pilot limits"
    assert doc["estimate"]["bytes_for_everything"] > store.LIMITS["bytes_per_24h"]


def test_imported_rows_pass_the_same_quality_gates_as_wbbs_own(tt, tmp_path):
    from build_delay_hotspots import build_hotspots
    rows, _counts = verified_import(tt, spool_of_a_bus(tmp_path / "spool"))
    result = build_hotspots(rows, {})
    assert len(result["traversals"]) == 1, result["excluded"]
    assert result["traversals"][0]["origin"] == "bods-archive"


def _supplement(tt, tmp_path):
    import import_delay_backfill as imp
    rows, _ = verified_import(tt, spool_of_a_bus(tmp_path / "spool"))
    final, _ = imp.write_supplement(tmp_path / "supplement", rows[0]["archive_batch"],
                                    {"schema": 1, "origin": "bods-archive", "plan": rows[0]["archive_batch"], "rows": rows})
    return final, rows


def test_a_validated_supplement_adds_only_what_wbb_does_not_hold(tt, tmp_path):
    from build_delay_hotspots import merge_supplements
    final, rows = _supplement(tt, tmp_path)
    merged, used = merge_supplements([], [final])
    assert len(merged) == len(rows) and used[0]["rows_added"] == len(rows)
    native = [dict(r, origin="wbb") for r in rows]          # WBB measured the same calls itself
    merged, used = merge_supplements(native, [final])
    assert merged == native and used[0]["rows_added"] == 0


def test_a_tampered_or_incomplete_supplement_is_refused_whole(tt, tmp_path):
    from build_delay_hotspots import merge_supplements
    final, rows = _supplement(tt, tmp_path)
    body = json.loads((final / "supplement.json").read_text())
    body["rows"][0]["observed_epoch"] += 60
    (final / "supplement.json").write_text(json.dumps(body, indent=1, sort_keys=True) + "\n")
    with pytest.raises(store.StoreError, match="manifest"):
        merge_supplements([], [final])
    import hashlib
    body["rows"][0]["source_reports"] = []
    raw = (json.dumps(body, indent=1, sort_keys=True) + "\n").encode()
    (final / "supplement.json").write_bytes(raw)
    (final / "MANIFEST.json").write_text(json.dumps({"schema": 1, "plan": rows[0]["archive_batch"],
                                                     "sha256": hashlib.sha256(raw).hexdigest()}))
    with pytest.raises(store.StoreError, match="evidence"):
        merge_supplements([], [final])
