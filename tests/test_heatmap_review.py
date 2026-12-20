"""Desired behaviour for previously untested cases. No network. Run from WBB root."""

from pathlib import Path
import sys
import datetime as dt

sys.path[:0] = [
    str(Path(__file__).resolve().parents[1] / "scripts"),
    str(Path(__file__).resolve().parents[1] / "tests"),
    str(Path(__file__).resolve().parents[1]),
]
import test_delay_backfill as t
import import_delay_backfill as imp
import build_delay_hotspots as bh
import delay_selection as sel

tt = t.tt
monkeypatch_module = t.monkeypatch_module


def test_no_inventory_is_unknown():
    d = "2026-12-17"
    try:
        p = t.run_plan([t.gap()], {}, {d: t.timetable(d)}, snapshot_bytes=200000)
    except t.store.StoreError:
        return
    assert not p["batch"], "No verified inventory, but a transfer was scheduled"


def test_recheck_pending_source():
    d = "2026-12-17"
    p = t.a_plan(day=d)
    p["source_build"] = "fixture"
    cat = {
        "schema": 1,
        "build": "fixture",
        "days": {d: {"rejected": [["W600", 10, 20, "ambiguous"]], "pending_repair": True}},
    }
    try:
        assert not t.fetch.revalidate(p, cat)
    except t.store.StoreError:
        return


def test_archive_file_uses_utc_date():
    d = "2026-12-17"
    tt = t.timetable(d, start=90000)
    p = t.run_plan(
        [t.gap(period="other")], {d: {"gtfs_rt": {"captured": []}}}, {d: tt}, current=tt, snapshot_bytes=200000
    )
    assert p["objects"]
    for o in p["objects"]:
        assert o["date"] == dt.datetime.fromtimestamp(o["utc_start"], dt.timezone.utc).date().isoformat()


def test_unrelated_receipt_is_refused(tt, tmp_path):
    spool = t.spool_of_a_bus(tmp_path / "spool")
    try:
        rows, _ = imp.import_day(t.import_plan(), {"plan": "unrelated", "members": {}}, spool, tt.db_path)
    except t.store.StoreError:
        return
    assert not rows


def test_no_silent_mixing_of_endpoints(tt, tmp_path):
    spool = t.spool_of_a_bus(tmp_path / "spool")
    rows, _ = t.verified_import(tt, spool)
    native = dict(rows[0], origin="wbb")
    legs = bh.build_hotspots([native, rows[1]], {})["traversals"]
    assert not legs, "Do not join an archive call to a native call without validation"


def test_storage_is_enforced_before_writes(tmp_path, monkeypatch):
    body = t.daily_zip(t.EPOCHS)
    t.setup_store(tmp_path, body)
    monkeypatch.setitem(t.store.LIMITS, "reserve_free_bytes", 1024**3)
    monkeypatch.setitem(t.store.LIMITS, "retained_bytes", 10000)
    try:
        t.run(tmp_path, t.Archive(body))
    except (t.fetch.Stop, t.store.StoreError):
        pass
    assert t.store.retained_bytes(tmp_path) <= 10000


def test_fresh_qualifying_sample_wins():
    def samples(p, n, start):
        return [
            dict(
                day=(dt.date(2026, 12, 18) - dt.timedelta(days=start + i % 5)).isoformat(),
                trip_id=str(i),
                route_pattern=p,
                method_family=5,
                from_sequence=0,
                to_sequence=1,
                schedule_era="e",
                gained_secs=0,
            )
            for i in range(n)
        ]

    old = samples("old", 40, 40)
    new = samples("new", 35, 1)
    out = sel.choose(old + new, dict(journeys=30, distinct_days=5), "2026-12-18")
    assert out["route_pattern"] == "new" and not out.get("historical_only")


def test_replanning_identical_window_reuses_receipt(tmp_path, monkeypatch):
    body = t.daily_zip(t.EPOCHS)
    t.setup_store(tmp_path, body)
    monkeypatch.setitem(t.store.LIMITS, "reserve_free_bytes", 1024**3)
    clock = [t.NOW]
    archive = t.Archive(body)
    p = t.a_plan()
    t.run(tmp_path, archive, plan=p, clock=clock)
    first = len(archive.calls)
    clock[0] += dt.timedelta(seconds=60)
    p["created"] = clock[0].isoformat()
    t.run(tmp_path, archive, plan=p, clock=clock)
    assert len(archive.calls) == first, "No second transfer of an already processed window"


def test_friday_registry_also_contains_weekend_only_service(tt, tmp_path, monkeypatch):
    import process_snapshots as ps
    from test_delay_selection import map_doc

    original = ps.record_schedule

    def weekends_only(tt, day):
        schedule = original(tt, t.DAY)
        if day.weekday() < 5:
            schedule["trips"] = []
        return schedule

    monkeypatch.setattr(ps, "record_schedule", weekends_only)
    assert map_doc(tt, tmp_path, [])["stretches"]


def test_removed_direct_row_remains_in_comparison():
    import audit_delay_coverage as a

    r = dict(
        operator="X",
        service="1",
        stretch="s",
        direction="eastbound",
        day_type="weekday",
        period="other",
        status="direct",
        median_gained_secs=5,
        band="green",
    )
    compared = a.compare([], [r])
    assert compared[0]["lost"] == 1
    assert a.summarise(compared, [], {}, {}, {})["compare"]["removed"] == 1


def test_older_files_only_enter_the_map_window(tmp_path, monkeypatch):
    import gzip
    import io
    import json
    import urllib.request
    from prepare_reliability_inputs import prepare

    def source(day):
        return gzip.compress(json.dumps(dict(day=day)).encode())

    monkeypatch.setenv("DELAY_MAP_DAYS", "90")
    monkeypatch.setattr(
        urllib.request, "urlopen", lambda request, timeout: io.BytesIO(source(request.full_url.split("/")[-1]))
    )
    current = tmp_path / "current.gz"
    current.write_bytes(source("2026-12-18"))
    days = ["2026-09-19", "2026-09-20", "2026-10-16"]
    index = {
        "observation_sources": [{"day": d, "url": "https://example.invalid/" + d, "immutable": True} for d in days]
    }
    prepare("2026-12-18", current, index, "unused", "unused", tmp_path, tmp_path / "summaries")
    assert len(list((tmp_path / "window-long").glob("*.gz"))) == 3
    assert len(list((tmp_path / "window").glob("*.gz"))) == 1
    assert len(list((tmp_path / "month").glob("*.gz"))) == 1


def test_inventory_excludes_partial_native_journeys_and_unverified_dates(tt):
    from delay_inventory import inventory_day
    import process_snapshots as ps
    from test_delay_selection import _westbound

    d = t.DAY.isoformat()
    stamp = t.service_origin(t.DAY) + 36000
    _, pattern = _westbound(tt)
    doc = {
        "day": d,
        "schedule": ps.record_schedule(tt, t.DAY),
        "provenance": {
            "sources": [{"object": f"rt/{d}/1000-{stamp}.pb"}],
            "config": {"corridor_only": False},
            "timetable_sha256": "a" * 64,
        },
        "coverage": {"feeds": {"gtfs_rt": {"objects_present": 1, "parse_errors": 0}}},
        "observations": [{"day": d, "trip_id": "W600", "stop_index": 10}],
    }
    table, held = inventory_day(doc, {("SCSO", "700"): {(pattern["atcos"][10], pattern["atcos"][20])}})
    assert table["trips"]
    assert ["W600", 10, 20] in held["rejected"]
    assert held["gtfs_rt"]["captured"] == [[stamp, stamp + 60]]


def test_changed_supplement_preserves_the_original(tmp_path, monkeypatch):
    import pytest

    monkeypatch.setitem(t.store.LIMITS, "reserve_free_bytes", 1024)
    out = tmp_path / "supplement"
    dest, _ = imp.write_supplement(out, "a" * 32, {"rows": []})
    original = (dest / "supplement.json").read_bytes()
    with pytest.raises(t.store.StoreError):
        imp.write_supplement(out, "a" * 32, {"rows": [1]})
    assert (dest / "supplement.json").read_bytes() == original


def test_saved_recording_area_applies_to_entire_replay(tt, tmp_path, monkeypatch):
    import process_snapshots as ps

    original = ps.record_schedule
    captured = []

    def track_area(tt, day, atcos=None):
        captured.append(atcos)
        return original(tt, day, atcos)

    monkeypatch.setattr(ps, "record_schedule", track_area)
    result = bh.build_hotspots([], {})
    box = dict(ps.recording_box(t.DAY), west=-0.435)
    result["input_manifest"] = [{"day": t.DAY.isoformat(), "recording_box": box}]
    bh.build_map(result, tt, t.DAY, tmp_path)
    assert len(captured) == bh.TIMETABLED_DAYS
    assert captured[0] and all(area == captured[0] for area in captured)


def test_import_rejects_expired_inventory_before_opening_spool(tmp_path):
    import json
    from types import SimpleNamespace
    import pytest
    from backfill_store import StoreError

    catalog = tmp_path / "catalog.json"
    catalog.write_text(json.dumps(dict(verified_at="2000-01-01T00:00:00+00:00", current_timetable_digest="abc")))
    with pytest.raises(StoreError, match="older than 24 hours"):
        imp.run_import(SimpleNamespace(catalog=catalog), tmp_path, {"targets": []})
