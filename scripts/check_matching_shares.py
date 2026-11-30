"""Warn when one operator's timings are suddenly mostly flagged.

From 2 November 2026 Stagecoach's GTFS-RT sent every bus twice, each journey
looked claimed by two buses, and 97% of its timings were flagged and kept off
the delay map and the journey times. Nothing said so for three weeks: the
night's single count of flagged timings was everyone's together, and the other
operators' clean nights hid it (docs/LESSONS_2026-11.md, lesson 2).

This compares each operator's share of flagged timings tonight with its own
median over the published fortnight before:

    flagged share tonight > twice that median, and > 10%

An operator needs 200 measured timings tonight and 7 earlier days with as many
to be judged; otherwise its issue is left as it is. One issue per operator,
closed on a night it is back within bounds (scripts/notify_warnings.py).

    python scripts/check_matching_shares.py --summary data/reliability/DAY.json \\
        --index previous-index.json --notices notices.tsv
"""

import argparse
import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from published_fetch import read_published  # noqa: E402

BASE = "https://adur-worthing-submissions.dennislemennace.workers.dev/journey-times"
HISTORY_DAYS = 14
MIN_HISTORY_DAYS = 7
MIN_MEASURED = 200
SHARE_FLOOR = 0.10
RATIO = 2.0
SUMMARY = re.compile(r"^summary-(\d{4}-\d{2}-\d{2})\.json$")


def shares(by_operator):
    """{operator: flagged share} for operators measured enough to judge."""
    return {op: c["flagged"] / c["measured"] for op, c in (by_operator or {}).items()
            if op and c.get("measured", 0) >= MIN_MEASURED}


def assess(tonight, history):
    """`[(operator, verdict, share, median)]`: verdict is "warn", "clear" or
    "hold" (not enough to judge). `tonight` is a coverage `by_operator`;
    `history` a list of earlier ones, any order."""
    now = shares(tonight)
    before = [shares(h) for h in history]
    out = []
    for op in sorted(set(now) | {o for h in before for o in h}):
        past = [h[op] for h in before if op in h]
        if op not in now or len(past) < MIN_HISTORY_DAYS:
            out.append((op, "hold", now.get(op), statistics.median(past) if past else None))
            continue
        median = statistics.median(past)
        verdict = "warn" if now[op] > SHARE_FLOOR and now[op] > RATIO * median else "clear"
        out.append((op, verdict, now[op], median))
    return out


def history(index, day, fetch, base=BASE):
    """The published coverage `by_operator` of up to HISTORY_DAYS days before
    `day`, newest first. Days published before the field existed are skipped."""
    days = sorted(((m.group(1), entry) for name, entry in (index.get("artifacts") or {}).items()
                   if (m := SUMMARY.match(name)) and m.group(1) < day), reverse=True)
    out = []
    for _d, entry in days[:HISTORY_DAYS]:
        try:
            doc = json.loads(fetch(f"{base}/{entry['file']}"))
        except Exception as exc:                # noqa: BLE001 — one missing day is not a failure
            print(f"::notice::could not read {entry.get('file')}: {exc}")
            continue
        by_op = (doc.get("coverage") or {}).get("by_operator")
        if by_op:
            out.append(by_op)
    return out


def notice_lines(results, day):
    lines = []
    for op, verdict, share, median in results:
        key = f"matching-flagged:{op.lower()}"
        if verdict == "warn":
            lines.append(f"{key}\twarn\t{day}: {share:.0%} of {op}'s measured timings were flagged, against "
                         f"a median of {median:.0%} over the fortnight before.")
        elif verdict == "clear":
            lines.append(f"{key}\tclear")
        else:
            lines.append(f"{key}\thold")
    return lines


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--summary", required=True, help="tonight's data/reliability/DAY.json")
    ap.add_argument("--index", required=True, help="the published journey-times/index.json, downloaded")
    ap.add_argument("--notices", help="append warning lines for scripts/notify_warnings.py to this file")
    args = ap.parse_args(argv)
    doc = json.loads(Path(args.summary).read_text())
    day = doc.get("day", "")
    past = history(json.loads(Path(args.index).read_text()), day, read_published)
    results = assess((doc.get("coverage") or {}).get("by_operator"), past)
    for op, verdict, share, median in results:
        s = "-" if share is None else f"{share:.1%}"
        m = "-" if median is None else f"{median:.1%}"
        print(f"{verdict:5}  {op:6} flagged tonight {s:>6}  fortnight median {m:>6}")
        if verdict == "warn":
            print(f"::warning::{op}: {s} of measured timings flagged on {day} (median {m})")
    if args.notices:
        with open(args.notices, "a") as fh:
            for line in notice_lines(results, day):
                fh.write(line + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
