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


def test_stop_report_contacts_and_rules_are_rechecked_twice_a_year(tmp_path):
    """Stop Report sends a stranger's report to the addresses in these files,
    so each is re-read at its source every 180 days. Warned about weekly, never failing a run: a stale address is a
    reason to look, not a reason to stop the timetable."""
    rules = {r[0]: r for r in cf.RULES}
    for key, path in (("stop-report-contacts", "data/stop_report/contacts.json"),
                      ("stop-report-rules", "data/stop_report/responsibility.json")):
        assert key in rules, f"{path} is not checked for staleness"
        _, _, rule_path, limit, how = rules[key]
        assert (rule_path, limit, how) == (path, 180, "oldest")
    (tmp_path / "data" / "stop_report").mkdir(parents=True)
    (tmp_path / "data" / "stop_report" / "contacts.json").write_text(json.dumps(
        {"contacts": [{"id": "a", "checked_on": "2026-12-17"}, {"id": "b", "checked_on": "2026-06-19"}]}))
    rows = {r["key"]: r for r in cf.check(now=datetime(2026, 12, 17, 12, tzinfo=ZoneInfo("Europe/London")),
                                           root=tmp_path)}
    assert rows["stop-report-contacts"]["stale"] and rows["stop-report-contacts"]["age"] == 181, \
        "one address 181 days old makes the file stale"


def test_an_unreadable_or_future_check_date_is_stale_not_skipped(tmp_path):
    """A mistyped date was skipped, so the good dates beside it cleared the
    warning; an impossible one ("2026-02-30") stopped every other check."""
    rows = _rows(tmp_path, {"data/representatives.json": {"areas": {
        "A": {"members": [{"checked_on": "2026-12-01"}]},
        "B": {"members": [{"checked_on": "bad"}]},
    }}})
    assert rows["councillors"]["stale"] and "unreadable" in rows["councillors"]["detail"]
    rows = _rows(tmp_path, {"data/representatives.json": {"areas": {
        "A": {"members": [{"checked_on": "2026-12-01"}, {"checked_on": "2026-02-30"}]},
    }}})
    assert rows["councillors"]["stale"], "an impossible date is stale, and the other checks still run"
    assert len(rows) > 1
    rows = _rows(tmp_path, {"data/representatives.json": {"areas": {
        "A": {"members": [{"checked_on": "2026-12-01"}, {"checked_on": "2027-06-01"}]},
    }}})
    assert rows["councillors"]["stale"] and "future" in rows["councillors"]["detail"]
