"""scripts/collect_notices.py: the operators' notices as facts and a link.

Their words stay on their pages, whose terms do not allow copying them; the
fixture is invented in the same layout."""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import collect_notices as cn                                     # noqa: E402

PAGE = (ROOT / "tests" / "fixtures" / "notices" / "go_ahead_service_updates.html").read_text(encoding="utf-8")
NOW = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
BH = cn.SOURCES[0]


def test_each_notice_is_read_as_facts_with_a_link_to_its_words():
    network, works, later = cn.notices_from(BH, PAGE, NOW)
    assert network["kind"] == "network" and network["routes"] == []
    assert network["title"] == "Example network notice"
    assert network["url"] == "https://www.buses.co.uk/service-updates#11111111-aaaa-bbbb-cccc-000000000001"
    assert network["more_url"] == "https://example.org/more"
    assert works["routes"] == ["7", "28"], "Regency 28 is the 28"
    assert works["stops"] == ["Example Stop, N-bound", "Other Stop, S-bound"]
    assert works["noc"] == "BHBC" and works["publisher"] == "Brighton & Hove Buses"
    text = json.dumps([network, works, later])
    assert "Invented" not in text, "the operator's words were kept"


def test_the_window_it_states_is_read_on_the_day_it_was_collected():
    network, works, later = cn.notices_from(BH, PAGE, NOW)
    assert network["from"] == "2026-12-02T18:00:00+00:00" and network["to"] == "2026-12-20T23:59:00+00:00"
    assert works["from"] == "2026-12-02T11:00:00+00:00" and works["to"] == "2026-12-02T21:00:00+00:00"
    assert later["from"].startswith("2027-01-05"), "5th Jan written in December is next year's"
    assert later["to"] is None


def test_first_seen_is_kept_and_a_source_that_fails_keeps_its_notices(tmp_path):
    first = cn.merge({}, cn.notices_from(BH, PAGE, NOW), NOW, set())
    later = datetime(2026, 12, 2, 15, 0, tzinfo=timezone.utc)
    again = cn.merge(first, cn.notices_from(BH, PAGE, later), later, set())
    assert {n["first_seen"] for n in again["notices"]} == {"2026-12-02T12:00:00+00:00"}
    assert {n["last_seen"] for n in again["notices"]} == {"2026-12-02T15:00:00+00:00"}
    down = cn.merge(again, [], later, {"buses.co.uk"})
    assert len(down["notices"]) == 3 and all(n["stale"] for n in down["notices"])
    assert [s["read"] for s in down["sources"]] == [False, True]


def test_main_writes_the_file_and_survives_one_source_down(tmp_path):
    class Response:
        def __init__(self, body): self.body = body
        def read(self): return self.body
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def opener(request, timeout):
        if "metrobus" in request.full_url:
            raise OSError("down")
        assert "notice check" in request.get_header("User-agent")
        return Response(PAGE.encode())
    out = tmp_path / "notices.json"
    assert cn.main(["--out", str(out)], opener=opener, now=NOW) == 0
    doc = json.loads(out.read_text())
    assert len(doc["notices"]) == 3 and doc["schema_version"] == 1


# ── the review, 28 November 2026 ─────────────────────────────────────────

def test_a_window_across_new_year_reads_the_same_either_side_of_it():
    on_28th = cn.window("28th Dec - 5th Jan", datetime(2026, 12, 28).date())
    on_2nd = cn.window("28th Dec - 5th Jan", datetime(2027, 1, 2).date())
    assert on_28th["from"].startswith("2026-12-28") and on_28th["to"].startswith("2027-01-05")
    assert on_2nd == on_28th, f"read on 2 January it became {on_2nd}"


def test_a_window_that_ends_before_it_starts_is_not_believed():
    assert cn.window("20th Dec 2026 - 5th Dec 2026", datetime(2026, 12, 1).date()) == {"from": None, "to": None}


def test_an_unchanged_notice_keeps_the_dates_it_was_first_read_with():
    # "Today 18:00 - 20th Dec": read again tomorrow, "Today" would move.
    first = cn.merge({}, cn.notices_from(BH, PAGE, NOW), NOW, set())
    tomorrow = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)
    again = cn.merge(first, cn.notices_from(BH, PAGE, tomorrow), tomorrow, set())
    network = next(n for n in again["notices"] if n["kind"] == "network")
    assert network["from"] == "2026-12-02T18:00:00+00:00", "an unchanged notice's start moved a day"


MAINTENANCE = "<html><body><h1>We'll be back soon</h1><p>Our website is being updated.</p></body></html>"
NONE_TODAY = '<html><body><main><h2>Service updates</h2><p>There are currently no service updates.</p></main></body></html>'


def test_a_page_that_is_not_a_notices_page_is_a_failure_not_an_empty_list():
    try:
        cn.notices_from(BH, MAINTENANCE, NOW)
    except cn.PageNotRecognised:
        pass
    else:
        raise AssertionError("a maintenance page read as 'no notices', which deletes them")
    assert cn.notices_from(BH, NONE_TODAY, NOW) == [], "the page's own 'no service updates' is an empty list"


def test_an_unrecognised_page_keeps_the_last_notices_and_warns_after_three_hours(tmp_path):
    class Response:
        def __init__(self, body): self.body = body
        def read(self): return self.body
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def opener(request, timeout):
        return Response((MAINTENANCE if "buses.co.uk" in request.full_url else PAGE).encode())
    prev = tmp_path / "prev.json"
    prev.write_text(json.dumps(cn.merge({}, cn.notices_from(BH, PAGE, NOW), NOW, set())))
    out, warn = tmp_path / "notices.json", tmp_path / "notices.tsv"
    an_hour = datetime(2026, 12, 2, 13, 0, tzinfo=timezone.utc)
    assert cn.main(["--out", str(out), "--previous", str(prev), "--warnings", str(warn)],
                   opener=opener, now=an_hour) == 0
    doc = json.loads(out.read_text())
    assert sum(1 for n in doc["notices"] if n["source"] == "buses.co.uk" and n.get("stale")) == 3
    assert "notices-collect:bhbc\twarn" not in warn.read_text(), "one bad hour opened an issue"
    later = datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc)
    assert cn.main(["--out", str(prev), "--previous", str(out), "--warnings", str(warn)],
                   opener=opener, now=later) == 0
    assert "notices-collect:bhbc\twarn\t" in warn.read_text(), "three hours unread and nobody told"
    assert "notices-collect:metr\tclear" in warn.read_text()


def test_every_source_down_still_writes_the_file_so_the_hours_add_up(tmp_path):
    def opener(request, timeout):
        raise OSError("down")
    out, warn = tmp_path / "n.json", tmp_path / "w.tsv"
    assert cn.main(["--out", str(out), "--warnings", str(warn)], opener=opener, now=NOW) == 1
    doc = json.loads(out.read_text())
    assert all(s["failing_since"] == "2026-12-02T12:00:00+00:00" for s in doc["sources"])
    workflow = (ROOT / ".github" / "workflows" / "collect-notices.yml").read_text()
    assert "hashFiles('notices.json')" in workflow, "a run with every source down would not publish"


def test_an_unreadable_previous_file_is_a_failure_not_a_first_run(tmp_path):
    """A failed download of the last published notices used to look like the
    first run: the collector started from nothing, so a source that was down
    lost its notices, and with both down an empty file was published over the
    real one."""
    def opener(request, timeout):
        raise OSError("down")
    out = tmp_path / "n.json"
    missing = tmp_path / "previous-notices.json"            # named, but never arrived
    assert cn.main(["--out", str(out), "--previous", str(missing)], opener=opener, now=NOW) == 2
    assert not out.exists(), "nothing written, so nothing is published over the last good file"
    garbled = tmp_path / "garbled.json"
    garbled.write_text("<html>rate limited</html>")
    assert cn.main(["--out", str(out), "--previous", str(garbled)], opener=opener, now=NOW) == 2
    assert not out.exists()
    workflow = (ROOT / ".github" / "workflows" / "collect-notices.yml").read_text()
    assert "gh release view notices-latest" in workflow.split("- name: Collect")[0], \
        "the download step tells a missing release from a failed download"
