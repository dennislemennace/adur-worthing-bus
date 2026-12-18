"""The changelist for one update: what each push to main changed, posted
where anyone can read it.

Asked for on 28 November 2026: "every new update posts a changelist". Each
push's commits become an entry: the subject, the opening paragraph and the
bullet lists after it (up to the first later paragraph of plain prose), with
its short hash and a link to the whole comparison. Bullets stay bullets, and
a heading line over a list ("Board (batch 3):") stays its heading. The bot's
own data commits are left out. No author names or addresses are written,
only what changed: trailer lines and any line with an email address are
dropped, and an @name is put in code so the post notifies no one.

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
BULLET = re.compile(r"^[-*] +")
# Lines never posted: an email address anywhere, or a trailer such as
# Co-authored-by or Signed-off-by.
PRIVATE = re.compile(r"\S+@\S+\.\w|^[A-Za-z][\w-]*-by:|^[A-Za-z][\w-]*-Session:", re.IGNORECASE)
MENTION = re.compile(r"(?<![\w`])@([A-Za-z0-9][\w-]*)")
# An address inside a subject, which is posted whole rather than dropped.
ADDRESS = re.compile(r"\S+@\S+\.\w+")


def _defuse(text: str) -> str:
    """An @name in code, so posting it notifies no one."""
    return MENTION.sub(r"`@\1`", text)


def _paragraph(text: str) -> tuple:
    """One paragraph as (its prose, its bullets). A bullet's wrapped lines are
    joined to it; prose before the first bullet is the prose."""
    prose, points = [], []
    for line in text.split("\n"):
        s = line.strip()
        if not s or PRIVATE.search(s):
            continue
        if BULLET.match(s):
            points.append(BULLET.sub("", s))
        elif points:
            points[-1] += " " + s
        else:
            prose.append(s)
    return " ".join(prose), points


def summarise(body: str) -> tuple:
    """(summary, sections) from a commit body. The summary is the opening
    paragraph's prose. A section is a bullet list, titled by the line over it
    ("Board (batch 3):") if any. Lists are taken until the first later
    paragraph with no bullets, usually notes on tests or method."""
    summary, sections = "", []
    paras = [p for p in re.split(r"\n\s*\n", body.strip()) if p.strip()]
    for i, para in enumerate(paras):
        prose, points = _paragraph(para)
        if not points:
            if i == 0:
                summary = _defuse(prose)
                continue
            break
        sections.append({"title": _defuse(prose.rstrip(":").strip()), "points": [_defuse(p) for p in points]})
    return summary, sections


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
        summary, sections = summarise(body)
        subject = ADDRESS.sub("[address removed]", subject.strip())
        out.append({"sha": sha[:7], "subject": _defuse(subject), "summary": summary,
                    "sections": sections, "date": when})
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
        for s in c.get("sections") or []:
            if s["title"]:
                lines.append(f"  - {s['title']}:")
                lines += [f"    - {p}" for p in s["points"]]
            else:
                lines += [f"  - {p}" for p in s["points"]]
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
    # A named history that can't be read is a failed download, not a first
    # post: starting again would replace the public list with one update.
    try:
        previous = json.loads(Path(args.previous).read_text(encoding="utf-8")) if args.previous else {}
    except (OSError, ValueError) as exc:
        print(f"::error::The changelist so far could not be read ({exc!r}); nothing written.")
        return 2
    if not isinstance(previous, dict):
        print("::error::The changelist so far is not a changelist; nothing written.")
        return 2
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
