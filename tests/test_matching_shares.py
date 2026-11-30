"""scripts/check_matching_shares.py: one operator's timings suddenly flagged.

The case it exists for: Stagecoach from 2 November 2026, 97% of its timings
flagged for three weeks while the night's total looked ordinary.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import check_matching_shares as cms  # noqa: E402
import notify_warnings as nw  # noqa: E402


def night(scso_flagged, bhbc_flagged=30, measured=1000):
    return {"SCSO": {"measured": measured, "flagged": scso_flagged, "declared": measured},
            "BHBC": {"measured": measured, "flagged": bhbc_flagged, "declared": measured}}


FORTNIGHT = [night(40 + i) for i in range(14)]   # Stagecoach 4-5% flagged, every night


def verdicts(results):
    return {op: v for op, v, _s, _m in results}


def test_an_operator_suddenly_mostly_flagged_is_warned_about_alone():
    results = cms.assess(night(970), FORTNIGHT)
    assert verdicts(results) == {"BHBC": "clear", "SCSO": "warn"}
    lines = cms.notice_lines(results, "2026-11-02")
    warn = next(line for line in lines if line.startswith("matching-flagged:scso\twarn\t"))
    assert "97% of SCSO's measured timings were flagged" in warn
    assert "matching-flagged:bhbc\tclear" in lines
    notices = nw.read_notices("\n".join(lines))
    assert nw.title_for("matching-flagged:scso", notices["matching-flagged:scso"]) \
        == "Most of SCSO's timings were flagged"


def test_both_bounds_must_be_crossed():
    # Doubling from 2% to 5% is noise, not a fault: under the 10% floor.
    low = [night(20) for _ in range(14)]
    assert verdicts(cms.assess(night(50), low))["SCSO"] == "clear"
    # Over 10%, but an operator always around 12% is not news.
    usual = [night(120) for _ in range(14)]
    assert verdicts(cms.assess(night(150), usual))["SCSO"] == "clear"


def test_too_little_to_judge_leaves_the_issue_as_it_is():
    assert verdicts(cms.assess(night(970), FORTNIGHT[:6]))["SCSO"] == "hold", "six days judged"
    thin = {"SCSO": {"measured": 150, "flagged": 140, "declared": 150}}
    assert verdicts(cms.assess(thin, FORTNIGHT))["SCSO"] == "hold", "150 timings judged"
    assert "matching-flagged:scso\thold" in cms.notice_lines(cms.assess(thin, FORTNIGHT), "d")


def test_the_history_is_the_published_fortnight_before_the_night():
    index = {"artifacts": {f"summary-2026-11-{d:02d}.json": {"file": f"builds/b/summary-2026-11-{d:02d}.json"}
                           for d in range(1, 30)}}
    asked = []

    def fetch(url):
        asked.append(url)
        day = url.rsplit("summary-", 1)[1][:10]
        if day == "2026-11-10":
            raise OSError("gone")
        if day < "2026-11-07":
            return json.dumps({"day": day, "coverage": {}})          # before the field existed
        return json.dumps({"day": day, "coverage": {"by_operator": night(40)}})

    got = cms.history(index, "2026-11-20", fetch, base="https://x")
    assert [u.rsplit("summary-", 1)[1][:10] for u in asked] == \
        [f"2026-11-{d:02d}" for d in range(19, 5, -1)], "not the 14 days before, newest first"
    assert len(got) == 12, "a missing day or one without the field was counted"
