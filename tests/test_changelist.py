"""Every update posts its changelist (scripts/build_changelist.py,
.github/workflows/changelist.yml). Asked for on 28 November 2026."""

import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import build_changelist as bc                                     # noqa: E402

NOW = datetime(2026, 11, 28, 18, 30, tzinfo=timezone.utc)


def _repo(tmp_path):
    def git(*args, name="Maintainer", email="maintainer@example.org"):
        env = {"GIT_AUTHOR_NAME": name, "GIT_AUTHOR_EMAIL": email, "GIT_COMMITTER_NAME": name,
               "GIT_COMMITTER_EMAIL": email, "PATH": "/usr/bin:/bin", "HOME": str(tmp_path)}
        return subprocess.run(["git", *args], cwd=tmp_path, check=True, capture_output=True,
                              text=True, env=env).stdout.strip()

    def commit(message, **who):
        (tmp_path / "f.txt").write_text(message)
        git("add", "f.txt", **who)
        git("commit", "-q", "-m", message, **who)
        return git("rev-parse", "HEAD")
    git("init", "-q", "-b", "main")
    return git, commit


def test_a_push_lists_its_own_commits_without_the_bots_or_any_address(tmp_path):
    git, commit = _repo(tmp_path)
    before = commit("Earlier work")
    commit("Close a stop only to the routes its notice names\n\nA notice naming routes closes its stops to those "
           "routes.\nWrapped onto two lines.\n\nA second paragraph not shown.")
    commit("Publish observations for 2026-11-27", name="github-actions[bot]", email="bot@example.org")
    after = commit("Time Stagecoach's buses again")
    found = bc.commits(before, after, cwd=tmp_path)
    assert [c["subject"] for c in found] == ["Close a stop only to the routes its notice names",
                                             "Time Stagecoach's buses again"], "the bot's commit, or an old one"
    assert found[0]["summary"] == "A notice naming routes closes its stops to those routes. Wrapped onto two lines."
    out, notes = tmp_path / "changelog.json", tmp_path / "notes.md"
    assert bc.main(["--before", before, "--after", after, "--repo", "owner/site", "--json", str(out),
                    "--notes", str(notes)], now=NOW, cwd=tmp_path) == 0
    text = notes.read_text()
    assert "## The latest update: 28 November 2026, 18:30" in text
    assert f"https://github.com/owner/site/compare/{before[:12]}...{after[:12]}" in text
    assert "example.org" not in text + out.read_text() and "Maintainer" not in text + out.read_text(), \
        "an author's name or address was posted"


def test_bullet_lists_stay_lists_and_nothing_private_is_posted(tmp_path):
    # Found previewing the first post on 29 November: a body written as a list
    # came out as one run-on line with dashes in it, and a one-line lead-in
    # ("From The review of 28 November.") was all a commit said.
    git, commit = _repo(tmp_path)
    before = commit("one")
    commit("Board fixes\n\nFrom a review.\n\n- Departed needs the bus\n  well past the stop.\n"
           "- Thanks to @someone for it.\n\nBoard (batch 3):\n- A route chip asks for that route.\n\n"
           "Tests: prose about tests, not posted.\n\nCo-authored-by: A Person <a@example.org>")
    after = commit("Only a trailer\n\nSigned-off-by: A Person <a@example.org>")
    found = bc.commits(before, after, cwd=tmp_path)
    assert found[0]["summary"] == "From a review."
    assert found[0]["sections"] == [
        {"title": "", "points": ["Departed needs the bus well past the stop.", "Thanks to `@someone` for it."]},
        {"title": "Board (batch 3)", "points": ["A route chip asks for that route."]}]
    assert found[1]["summary"] == "" and found[1]["sections"] == []
    notes = tmp_path / "notes.md"
    bc.main(["--before", before, "--after", after, "--repo", "o/s", "--json", str(tmp_path / "c.json"),
             "--notes", str(notes)], now=NOW, cwd=tmp_path)
    text = notes.read_text()
    assert ("- **Board fixes** (`" in text and "  From a review.\n  - Departed needs the bus well past the stop.\n"
            in text), text
    assert "  - Board (batch 3):\n    - A route chip asks for that route.\n" in text, text
    assert "prose about tests" not in text and "example.org" not in text and "A Person" not in text


def test_the_history_keeps_the_newest_first_and_only_so_many(tmp_path):
    git, commit = _repo(tmp_path)
    before = commit("one")
    after = commit("two")
    old = {"updates": [{"pushed_at": "2026-11-01T10:00:00+00:00", "after": f"{i:012x}", "compare_url": "u",
                        "commits": [{"sha": "abc1234", "subject": f"old {i}", "summary": "", "date": ""}]}
                       for i in range(bc.KEEP + 5)]}
    prev = tmp_path / "prev.json"
    prev.write_text(json.dumps(old))
    out, notes = tmp_path / "changelog.json", tmp_path / "notes.md"
    bc.main(["--before", before, "--after", after, "--repo", "o/s", "--previous", str(prev), "--json", str(out),
             "--notes", str(notes)], now=NOW, cwd=tmp_path)
    doc = json.loads(out.read_text())
    assert len(doc["updates"]) == bc.KEEP and doc["updates"][0]["commits"][0]["subject"] == "two"
    assert "## Earlier updates" in notes.read_text() and "old 0" in notes.read_text()


def test_a_push_of_bot_commits_only_posts_nothing(tmp_path):
    git, commit = _repo(tmp_path)
    before = commit("one")
    after = commit("data", name="github-actions[bot]", email="bot@example.org")
    notes = tmp_path / "notes.md"
    assert bc.main(["--before", before, "--after", after, "--repo", "o/s", "--json", str(tmp_path / "c.json"),
                    "--notes", str(notes)], now=NOW, cwd=tmp_path) == 0
    assert not notes.exists()
    wf = (ROOT / ".github" / "workflows" / "changelist.yml").read_text()
    assert "hashFiles('notes.md')" in wf and "branches: [main]" in wf


def test_an_address_in_a_subject_is_not_posted(tmp_path):
    """Lines with an address were dropped from bodies, but the subject went out
    as written: "Change contact to a@example.org" was published."""
    git, commit = _repo(tmp_path)
    before = commit("one")
    after = commit("Change contact to someone@example.net for shelters")
    out, notes = tmp_path / "changelog.json", tmp_path / "notes.md"
    assert bc.main(["--before", before, "--after", after, "--repo", "owner/site", "--json", str(out),
                    "--notes", str(notes)], now=NOW, cwd=tmp_path) == 0
    posted = notes.read_text() + out.read_text()
    assert "someone@example.net" not in posted and "example.net" not in posted
    assert "Change contact to" in posted, "the rest of the subject is still posted"


def test_an_unreadable_history_is_a_failure_not_a_first_post(tmp_path):
    """A failed download of changelog.json used to start the list again from
    one update, and that replaced the whole public history."""
    git, commit = _repo(tmp_path)
    before = commit("one")
    after = commit("two")
    out, notes = tmp_path / "changelog.json", tmp_path / "notes.md"
    args = ["--before", before, "--after", after, "--repo", "owner/site", "--json", str(out), "--notes", str(notes)]
    assert bc.main(args + ["--previous", str(tmp_path / "never-arrived.json")], now=NOW, cwd=tmp_path) == 2
    assert not out.exists() and not notes.exists()
    workflow = (ROOT / ".github" / "workflows" / "changelist.yml").read_text()
    assert "gh release view changes-latest" in workflow.split("- name: Build this update's entry")[0]
