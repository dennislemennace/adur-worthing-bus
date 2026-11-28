"""The changelist for one update: what each push to main changed, posted
where anyone can read it.

Asked for on 28 November 2026: "every new update posts a changelist". Each
push's commits become an entry: the subject and the first paragraph of each
commit message, with its short hash and a link to the whole comparison. The
bot's own data commits are left out. No author names or addresses are
written, only what changed.

`.github/workflows/changelist.yml` runs this on every push to main and
posts the result as the notes of one release, `changes-latest` ("Site
changes"), with the full history as its asset `changelog.json`.

    python scripts/build_changelist.py --before SHA --after SHA --repo owner/name \\
        [--previous changelog.json] --json changelog.json --notes notes.md

Nothing to post (only bot commits): no notes file is written, and the
workflow posts nothing.
"""

import argparse
import json
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

LONDON = ZoneInfo("Europe/London")
KEEP = 200            # pushes kept in changelog.json
EARLIER = 9           # earlier pushes listed under the newest in the notes
ZERO = re.compile(r"0{40}")
BOTS = ("github-actions[bot]", "dependabot[bot]")
FIELD, RECORD = "\x1f", "\x1e"


def _git(*args, cwd=None) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


def commits(before: str, after: str, cwd=None) -> list:
    """The push's commits, oldest first, without merges or the bots'. A first
    push (`before` all zeros, or unknown here) gives the last 20 commits."""
    fmt = FIELD.join(["%H", "%an", "%aI", "%s", "%b"]) + RECORD
    if not before or ZERO.fullmatch(before):
        span = ["-n", "20", after]
    else:
        try:
            _git("cat-file", "-e", f"{before}^{{commit}}", cwd=cwd)
            span = [f"{before}..{after}"]
        except subprocess.CalledProcessError:
            span = ["-n", "20", after]
    out = []
    for rec in _git("log", "--no-merges", "--reverse", f"--format={fmt}", *span, cwd=cwd).split(RECORD):
        parts = rec.strip("\n").split(FIELD)
        if len(parts) < 5:
            continue
        sha, author, when, subject, body = parts[:5]
        if author in BOTS:
            continue
        first = body.strip().split("\n\n")[0] if body.strip() else ""
        out.append({"sha": sha[:7], "subject": subject.strip(), "summary": " ".join(first.split()),
                    "date": when})
    return out


def entry(found: list, before: str, after: str, repo: str, now: datetime) -> dict:
    compare = (f"https://github.com/{repo}/compare/{before[:12]}...{after[:12]}"
               if before and not ZERO.fullmatch(before) else f"https://github.com/{repo}/commits/{after[:12]}")
    return {"pushed_at": now.astimezone(timezone.utc).isoformat(timespec="seconds"),
            "after": after[:12], "compare_url": compare, "commits": found}


def _day(iso: str) -> str:
    d = datetime.fromisoformat(iso).astimezone(LONDON)
    return f"{d.day} {d:%B %Y}, {d:%H:%M}"


def notes(history: list) -> str:
    """The release notes: the newest update in full, then the ones before it."""
    newest = history[0]
    lines = [f"## The latest update: {_day(newest['pushed_at'])}", ""]
    for c in newest["commits"]:
        lines.append(f"- **{c['subject']}** (`{c['sha']}`)")
        if c["summary"]:
            lines.append(f"  {c['summary']}")
    lines += ["", f"[Every change in this update]({newest['compare_url']})", ""]
    if len(history) > 1:
        lines += ["## Earlier updates", ""]
        for h in history[1:1 + EARLIER]:
            subjects = "; ".join(c["subject"] for c in h["commits"])
            lines.append(f"- {_day(h['pushed_at'])}: {subjects} ([changes]({h['compare_url']}))")
        lines.append("")
    lines.append(f"The full list is in `changelog.json` on this release, the last {KEEP} updates. "
                 "Written automatically from each update's commit messages "
                 "(scripts/build_changelist.py).")
    return "\n".join(lines) + "\n"


def main(argv=None, now=None, cwd=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--before", default="")
    ap.add_argument("--after", required=True)
    ap.add_argument("--repo", required=True)
    ap.add_argument("--previous", help="the changelog.json published so far")
    ap.add_argument("--json", required=True)
    ap.add_argument("--notes", required=True)
    args = ap.parse_args(argv)
    found = commits(args.before, args.after, cwd=cwd)
    if not found:
        print("Nothing to post: no commits but the bots'.")
        return 0
    try:
        previous = json.loads(Path(args.previous).read_text(encoding="utf-8")) if args.previous else {}
    except (OSError, ValueError):
        previous = {}
    new = entry(found, args.before, args.after, args.repo, now or datetime.now(timezone.utc))
    history = [new] + [h for h in previous.get("updates") or [] if h.get("after") != new["after"]]
    doc = {"schema_version": 1, "about": "Each update to worthingbrightonbus.co.uk, newest first, "
                                         "from its commit messages (scripts/build_changelist.py).",
           "updates": history[:KEEP]}
    Path(args.json).write_text(json.dumps(doc, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    Path(args.notes).write_text(notes(doc["updates"]), encoding="utf-8")
    print(f"{len(found)} change{'s' if len(found) != 1 else ''} in this update; {len(doc['updates'])} kept")
    return 0


if __name__ == "__main__":
    sys.exit(main())
