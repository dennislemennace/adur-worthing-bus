"""Diversions detected in the buses' own positions
(scripts/build_detected_diversions.py): stops usually passed that buses have
stopped passing. Each check here is a way a one-minute record could fool it.

Run with:  pytest
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import add_disruption  # noqa: E402
import build_detected_diversions as bdd  # noqa: E402

DAYS = ["2026-10-28", "2026-10-29", "2026-10-30", "2026-10-31", "2026-11-01", "2026-11-02", "2026-11-03"]
STOPS = [("S0", "Start"), ("S1", "Brunswick Place"), ("S2", "Norfolk Square"), ("S3", "Palmeira Square"), ("S4", "End")]


def rows(seen_share_by_day, journeys=10, stop_seen=None, days=None):
    """`journeys` a day on the 700 eastbound past five stops. `seen_share_by_day`
    gives, per day, the share seen at S1 and S2; the rest are always seen
    unless `stop_seen` says otherwise."""
    out = []
    for day in days or DAYS:
        share = seen_share_by_day.get(day, 0.9)
        for j in range(journeys):
            for i, (atco, name) in enumerate(STOPS):
                base = (stop_seen or {}).get(atco)
                seen = (j < round(share * journeys)) if atco in ("S1", "S2") else (base if base is not None else True)
                out.append({"day": day, "operator": "SCSO", "service": "700", "direction": "eastbound",
                            "atco": atco, "stop_name": name, "stop_index": i, "estimated": not seen,
                            "quality_flags": [] if seen else ["interpolated"]})
    return out


def test_a_stretch_skipped_for_the_last_two_days_is_found_as_one():
    found, days = bdd.detect(rows({"2026-11-02": 0.0, "2026-11-03": 0.0}))
    assert len(found) == 1, found
    d = found[0]
    assert [s["atco"] for s in d["stops"]] == ["S1", "S2"]
    assert d["first_seen"] == "2026-11-02" and d["last_seen"] == "2026-11-03"
    assert d["confidence"] == "high" and d["recent_share"] == 0


def test_ordinary_misses_one_odd_day_and_a_stop_never_seen_are_not_diversions():
    # A stop passed quickly, seen on half the journeys every day.
    assert bdd.detect(rows({d: 0.5 for d in DAYS}))[0] == []
    # One bad day only.
    assert bdd.detect(rows({"2026-11-03": 0.0}))[0] == []
    # A stop the record never sees: nothing to compare with.
    assert bdd.detect(rows({d: 0.0 for d in DAYS}))[0] == []
    # Too few journeys to say.
    assert bdd.detect(rows({"2026-11-02": 0.0, "2026-11-03": 0.0}, journeys=3))[0] == []


def test_each_detection_is_a_notice_and_one_that_ends_is_cleared():
    found, _ = bdd.detect(rows({"2026-11-02": 0.0, "2026-11-03": 0.0}))
    lines = bdd.notice_lines(found, {"old0000000ab"})
    assert lines[0] == "detected-diversion:old0000000ab\tclear\n"
    assert "detected-diversion:*\tsweep\n" in lines
    [warn] = [line for line in lines if "\twarn\t" in line]
    assert warn.startswith(f"detected-diversion:{found[0]['id']}\twarn\tThe 700")
    assert "--from-detected" in warn


def test_a_detection_drafts_the_record_and_leaves_the_operators_words_to_a_person():
    found, _ = bdd.detect(rows({"2026-11-02": 0.0, "2026-11-03": 0.0}))
    cmd = add_disruption.draft_from_detected(found[0])
    assert "--not-served S1,S2" in cmd and "--lines SCSO:700" in cmd
    assert "--starts 2026-11-02" in cmd
    assert "FILL IN" in cmd and "FILL-IN-the-notice-link" in cmd, "a source was invented"


def test_the_nightly_build_publishes_the_detections():
    wf = (ROOT / ".github" / "workflows" / "process-snapshots.yml").read_text(encoding="utf-8")
    assert "scripts/build_detected_diversions.py --observations inputs/window" in wf
    assert '--artifact "detected-diversions.json=detected-diversions.json"' in wf


def test_a_detection_gone_after_a_catch_up_still_closes_its_issue():
    # #19 (November 2026): the 14 November catch-up published after the 15
    # November nightly. The 16th's "previous" build was the catch-up's, which
    # never had the detection, so nothing cleared it and the issue stayed open.
    import notify_warnings as nw
    found, _ = bdd.detect(rows({"2026-11-02": 0.0, "2026-11-03": 0.0}))
    key = f"detected-diversion:{found[0]['id']}"
    issues = []

    def run(day, found_now, previous):
        notices = nw.read_notices("".join(bdd.notice_lines(found_now, previous)))
        actions = nw.plan(notices, issues, day)
        for verb, number, payload in actions:
            if verb == "open":
                issues.insert(0, {"number": 19, "state": "open", "state_reason": None, "body": payload["body"]})
            elif verb == "close":
                next(i for i in issues if i["number"] == number)["state"] = "closed"
        return actions

    assert [a[0] for a in run("2026-11-15", found, set())] == ["open"]
    assert run("2026-11-14", [], {found[0]["id"]}) == [], "a catch-up closed a newer day's issue"
    assert [a[:2] for a in run("2026-11-16", [], set())] == [("close", 19)], \
        "a detection gone from the newest day left its issue open"
    assert issues[0]["state"] == "closed" and key in issues[0]["body"]


def test_the_sweep_leaves_other_warnings_and_newer_issues_alone():
    import notify_warnings as nw
    other = {"number": 7, "state": "open", "state_reason": None,
             "body": nw.body_for("backlog", "m", "2026-11-10", "", "")}
    newer = {"number": 8, "state": "open", "state_reason": None,
             "body": nw.body_for("detected-diversion:abc0000000a", "m", "2026-11-20", "", "")}
    notices = nw.read_notices("".join(bdd.notice_lines([], set())))
    assert nw.plan(notices, [other, newer], "2026-11-16") == []


def test_a_long_diversion_is_still_found_after_three_weeks():
    # 10 November review, section 5.1: the diverted days joined the baseline
    # and pulled it under 60%; after about 12 days the detection vanished and
    # its issue closed while the buses were still not passing.
    from datetime import date, timedelta
    days = [(date(2026, 10, 1) + timedelta(days=i)).isoformat() for i in range(35)]
    diverted = {d: 0.0 for d in days[-20:]}
    found, _ = bdd.detect(rows(diverted, days=days))
    assert len(found) == 1, "a 20-day diversion was forgotten"
    assert found[0]["first_seen"] == days[-20]
    assert found[0]["usual_share"] >= 0.85, "the baseline still holds the diverted days"


# ── the review, 28 November 2026 ─────────────────────────────────────────

def _issue_run(found_now, previous, rows_now, day, issues):
    import notify_warnings as nw
    out, held, sweep = bdd.reconcile(found_now, previous, rows_now)
    notices = nw.read_notices("".join(bdd.notice_lines(out, {d["id"] for d in previous}, held, sweep)))
    return nw.plan(notices, issues, day), out


def test_a_night_with_no_evidence_for_the_operator_does_not_close_its_issue():
    import notify_warnings as nw
    found, _ = bdd.detect(rows({"2026-11-02": 0.0, "2026-11-03": 0.0}))
    key = f"detected-diversion:{found[0]['id']}"
    issues = [{"number": 31, "state": "open", "state_reason": None,
               "body": nw.body_for(key, "m", "2026-11-03", "", "")}]
    # The next night's newest day has only another operator's buses.
    other = [{**r, "day": "2026-11-04", "operator": "BHBC", "service": "1"} for r in rows({}, days=["2026-11-04"])]
    window = rows({"2026-11-02": 0.0, "2026-11-03": 0.0}) + other
    actions, out = _issue_run(bdd.detect(window)[0], found, window, "2026-11-04", issues)
    assert actions == [], f"no evidence closed the issue: {actions}"
    assert [d["id"] for d in out] == [found[0]["id"]], "the site forgot the detection overnight"


def test_buses_seen_passing_again_close_it():
    import notify_warnings as nw
    found, _ = bdd.detect(rows({"2026-11-02": 0.0, "2026-11-03": 0.0}))
    key = f"detected-diversion:{found[0]['id']}"
    issues = [{"number": 31, "state": "open", "state_reason": None,
               "body": nw.body_for(key, "m", "2026-11-03", "", "")}]
    days = DAYS + ["2026-11-04"]
    window = rows({"2026-11-02": 0.0, "2026-11-03": 0.0}, days=days)      # the 4th back to 90%
    actions, out = _issue_run(bdd.detect(window)[0], found, window, "2026-11-04", issues)
    assert [a[:2] for a in actions] == [("close", 31)] and out == []


def test_a_long_diversion_outliving_the_window_is_carried_while_buses_still_miss_the_stops():
    found, _ = bdd.detect(rows({"2026-11-02": 0.0, "2026-11-03": 0.0}))
    later = [(date_(2026, 11, 4) + td(days=i)).isoformat() for i in range(5)]
    window = rows({d: 0.0 for d in later}, days=later)                    # no day before the run left
    assert bdd.detect(window)[0] == [], "the window no longer holds a baseline"
    out, held, _sweep = bdd.reconcile([], found, window)
    assert [d["id"] for d in out] == [found[0]["id"]] and out[0]["last_seen"] == later[-1]
    assert not held


def test_a_missing_day_inside_a_long_diversion_keeps_its_start_and_baseline():
    days = [(date_(2026, 10, 1) + td(days=i)).isoformat() for i in range(35)]
    window = [r for r in rows({d: 0.0 for d in days[-20:]}, days=days)
              if not (r["day"] == days[-10] and r["atco"] in ("S1", "S2"))]
    found, _ = bdd.detect(window)
    assert len(found) == 1, "one day with no rows at the stops undid a 20-day detection"
    assert found[0]["first_seen"] == days[-20] and found[0]["usual_share"] >= 0.85


from datetime import date as date_, timedelta as td  # noqa: E402


def test_last_nights_detections_unreadable_closes_nothing(tmp_path):
    """A failed read of the previous build's detections used to look like a
    night with none: nothing was held, so the sweep closed every open issue,
    even for routes with no new evidence."""
    assert bdd.previous_detections(str(tmp_path / "no-index.json"), "https://example.invalid") is None
    index = tmp_path / "index.json"
    index.write_text('{"artifacts": {}}')
    assert bdd.previous_detections(str(index), "https://example.invalid") == [], \
        "a previous build with no detections file is a real, empty baseline"


def test_a_night_with_no_observations_keeps_last_nights_detections():
    """With no days of evidence the ids were held open but the detections were
    left out of the build, so the next night had nothing to hold them by."""
    prev = [{"id": "SCSO-700-E", "service": "700", "first_seen": "2026-12-01", "last_seen": "2026-12-10"}]
    out, held, sweep = bdd.reconcile([], prev, [])
    assert [d["id"] for d in out] == ["SCSO-700-E"]
    assert held == {"SCSO-700-E"} and sweep is False
