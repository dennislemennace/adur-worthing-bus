"""How long each hand-kept fact has gone unchecked, against how long it may.

Fares, ticket zones and councillors change, and nothing tells this site when
they do: a price checked in August is quoted in December as if it were
current. Every curated file already says when it was checked (`checked_on`,
the rule in tests/test_curated_data.py); this reads those dates and says which
are past their limit (27 November 2026).

    python scripts/check_freshness.py                  # a table, exit 0
    python scripts/check_freshness.py --notices n.tsv  # also warning lines

A file's age is its *oldest* check: one stale councillor is a stale record.
Disruptions count only while in force: an ended notice needs no re-check.
Files built by a pipeline (the fare tables) are judged by their `as_of`, so a
pipeline that stops shows up here as well.

The weekly timetable workflow runs it and passes the lines to
scripts/notify_warnings.py, one issue per stale kind, closed again when the
file is re-checked. It never fails a run: a stale fact is a reason to look,
not a reason to stop publishing the timetable.
"""

import argparse
import json
import re
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
LONDON = ZoneInfo("Europe/London")
ISO_DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# key, what it is, file, the most days it may go unchecked, how its age is read.
RULES = [
    ("councillors", "Councillors and their contact details", "data/representatives.json", 92, "oldest"),
    ("ticket-zones", "Ticket zones and day-ticket prices", "data/ticket_zones.json", 31, "oldest"),
    ("fare-tables", "Fare tables built from the operators' fares data", "data/fare_tables.json", 31, "as_of"),
    ("disruptions", "Disruptions in force", "data/disruptions.json", 7, "in_force"),
    ("destinations", "Destination guides", "data/destinations.json", 183, "oldest"),
    ("destination-names", "Destination names on the board", "data/destination_names.json", 183, "oldest"),
    ("stop-access", "Station step-free access details", "data/station_access.json", 183, "oldest"),
    # Stop Report sends a stranger's report to these addresses: each is re-read
    # at its source twice a year.
    ("stop-report-contacts", "Stop Report: who to tell about a stop, and how", "data/stop_report/contacts.json",
     180, "oldest"),
    ("stop-report-rules", "Stop Report: who looks after each part of a stop", "data/stop_report/responsibility.json",
     180, "oldest"),
]


def _day(value):
    """A `checked_on`-style value as a date, or None (including an
    impossible one such as 2026-02-30)."""
    if isinstance(value, str):
        text = value[:10]
        if ISO_DAY.match(text):
            try:
                return date.fromisoformat(text)
            except ValueError:
                return None
    return None


def checked_values(node):
    """Every raw `checked_on` value anywhere in a JSON document."""
    if isinstance(node, dict):
        return [v for k, v in node.items() if k == "checked_on"] + \
            [x for k, v in node.items() if k != "checked_on" for x in checked_values(v)]
    if isinstance(node, list):
        return [x for v in node for x in checked_values(v)]
    return []


def checked_days(node):
    """Every `checked_on` date anywhere in a JSON document."""
    found = []
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "checked_on":
                day = _day(value)
                if day:
                    found.append(day)
            else:
                found.extend(checked_days(value))
    elif isinstance(node, list):
        for value in node:
            found.extend(checked_days(value))
    return found


def _moment(text):
    try:
        moment = datetime.fromisoformat(text)
    except (TypeError, ValueError):
        return None
    return moment if moment.tzinfo else moment.replace(tzinfo=LONDON)


def in_force(doc, now):
    """The disruptions in force at `now`: started, and not yet ended."""
    out = []
    for entry in doc.get("disruptions", []):
        starts, ends = _moment(entry.get("starts")), _moment(entry.get("ends"))
        if (starts is None or starts <= now) and (ends is None or ends >= now):
            out.append(entry)
    return out


def assess(rule, doc, now):
    """`(age in days or None, oldest date or None, detail)` for one rule.

    An age of None means no date could be read, which counts as stale."""
    _key, _label, _path, limit, how = rule
    today = now.astimezone(LONDON).date()
    if how == "as_of":
        day = _day(doc.get("as_of"))
        return ((today - day).days if day else None), day, "" if day else "no as_of date"
    if how == "in_force":
        entries = in_force(doc, now)
        if not entries:
            return 0, None, "none in force"
        days = [_day(e.get("checked_on")) for e in entries]
        if any(d is None for d in days):
            return None, None, "an entry in force has no checked_on date"
        oldest = min(days)
        late = [e.get("id", "?") for e, d in zip(entries, days) if (today - d).days > limit]
        return (today - oldest).days, oldest, ", ".join(late)
    days = checked_days(doc)
    if not days:
        return None, None, "no checked_on dates"
    # A date that can't be read, or one in the future, can't vouch for its
    # entry: the file is stale until it's put right, rather than judged on
    # the readable dates beside it.
    unreadable = sum(1 for v in checked_values(doc) if _day(v) is None)
    future = sum(1 for d in days if d > today)
    if unreadable or future:
        what = [f"{n} {kind} checked_on date{'s' if n != 1 else ''}"
                for n, kind in ((unreadable, "unreadable"), (future, "future")) if n]
        return None, min(days), ", ".join(what)
    oldest = min(days)
    late = sum(1 for d in days if (today - d).days > limit)
    return (today - oldest).days, oldest, f"{late} of {len(days)} past the limit" if late else ""


def check(now=None, root=ROOT, factor=1.0):
    """One dict per rule, `stale` when older than `factor` times its limit."""
    now = now or datetime.now(LONDON)
    rows = []
    for rule in RULES:
        key, label, path, limit, _how = rule
        file = root / path
        if not file.exists():
            age, oldest, detail = None, None, "file missing"
        else:
            age, oldest, detail = assess(rule, json.loads(file.read_text()), now)
        rows.append({"key": key, "label": label, "path": path, "limit": limit, "age": age,
                     "oldest": oldest, "detail": detail,
                     "stale": age is None or age > limit * factor})
    return rows


def notice_lines(rows, day):
    """Lines for scripts/notify_warnings.py: one per stale kind, then a sweep
    that closes the issue of any kind re-checked since."""
    out = []
    for row in rows:
        if not row["stale"]:
            continue
        since = (f"last checked {row['oldest'].isoformat()}, {row['age']} days ago" if row["oldest"]
                 else "with no check date")
        more = f" ({row['detail']})" if row["detail"] else ""
        out.append(f"stale-data:{row['key']}\twarn\t{row['label']} in {row['path']}: {since}, "
                   f"past its limit of {row['limit']} days on {day}{more}.")
    out.append("stale-data:*\tsweep")
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--notices", help="append warning lines for scripts/notify_warnings.py to this file")
    args = ap.parse_args(argv)
    now = datetime.now(LONDON)
    rows = check(now)
    for row in rows:
        mark = "STALE" if row["stale"] else "ok"
        when = row["oldest"].isoformat() if row["oldest"] else "-"
        age = "?" if row["age"] is None else row["age"]
        print(f"{mark:5}  {row['key']:18} {age:>4} / {row['limit']:<3} days  oldest {when}  {row['detail']}")
        if row["stale"]:
            print(f"::warning::{row['label']} ({row['path']}) is past its {row['limit']}-day check limit")
    if args.notices:
        with open(args.notices, "a") as fh:
            for line in notice_lines(rows, now.date().isoformat()):
                fh.write(line + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
