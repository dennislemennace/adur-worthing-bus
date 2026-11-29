"""scripts/check_freshness.py: how long hand-kept data has gone unchecked."""
import json
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import check_freshness as cf  # noqa: E402
import notify_warnings as nw  # noqa: E402

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=ZoneInfo("Europe/London"))


def _tree(tmp_path, files):
    for rel, doc in files.items():
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(doc))
    return tmp_path


def _rows(tmp_path, files):
    return {r["key"]: r for r in cf.check(NOW, _tree(tmp_path, files))}


def test_a_file_is_as_old_as_its_oldest_check(tmp_path):
    rows = _rows(tmp_path, {"data/representatives.json": {"areas": {
        "A": {"members": [{"checked_on": "2026-12-01"}]},
        "B": {"members": [{"checked_on": "2026-09-01"}]},
    }}})
    reps = rows["councillors"]
    assert reps["age"] == 105 and reps["oldest"].isoformat() == "2026-09-01"
    assert reps["stale"], "one councillor past three months makes the record stale"
    assert reps["detail"] == "1 of 2 past the limit"


def test_only_disruptions_in_force_need_a_recent_check(tmp_path):
    ended = {"id": "old", "starts": "2026-10-01T00:00+01:00", "ends": "2026-10-05T23:59+01:00",
             "checked_on": "2026-10-01"}
    rows = _rows(tmp_path, {"data/disruptions.json": {"disruptions": [ended]}})
    assert not rows["disruptions"]["stale"] and rows["disruptions"]["detail"] == "none in force"

    running = {"id": "works", "starts": "2026-12-01T00:00+00:00", "ends": None, "checked_on": "2026-12-02"}
    rows = _rows(tmp_path, {"data/disruptions.json": {"disruptions": [ended, running]}})
    assert rows["disruptions"]["stale"] and rows["disruptions"]["detail"] == "works"


def test_a_built_file_is_judged_by_its_as_of_and_a_missing_one_is_stale(tmp_path):
    rows = _rows(tmp_path, {"data/fare_tables.json": {"as_of": "2026-12-10"}})
    assert rows["fare-tables"]["age"] == 5 and not rows["fare-tables"]["stale"]
    assert rows["ticket-zones"]["stale"] and rows["ticket-zones"]["detail"] == "file missing"


def test_warning_lines_name_each_stale_kind_and_end_with_a_sweep(tmp_path):
    rows = cf.check(NOW, _tree(tmp_path, {
        "data/ticket_zones.json": {"zones": [{"checked_on": "2026-10-01"}]},
        "data/fare_tables.json": {"as_of": "2026-12-14"},
    }))
    lines = cf.notice_lines(rows, "2026-12-15")
    assert lines[-1] == "stale-data:*\tsweep"
    zones = next(line for line in lines if line.startswith("stale-data:ticket-zones\t"))
    assert "last checked 2026-10-01, 75 days ago" in zones and "limit of 31 days" in zones
    assert not any(line.startswith("stale-data:fare-tables\t") for line in lines)

    # The notifier reads them as warnings with a title of their own.
    notices = nw.read_notices("\n".join(lines))
    assert notices["stale-data:*"] is nw.SWEEP
    assert nw.title_for("stale-data:ticket-zones", notices["stale-data:ticket-zones"]) \
        == "Hand-kept data is due a check (TICKET-ZONES)"


def test_every_rule_reads_the_real_file():
    for row in cf.check():
        assert row["detail"] not in ("file missing", "no checked_on dates", "no as_of date"), row
