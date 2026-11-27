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
