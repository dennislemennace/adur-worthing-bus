"""The operators' collected notices on boards and in Travel Updates
(api/operator_notices.py)."""

import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from api import disruptions as sx                                # noqa: E402
from api import operator_notices as on                           # noqa: E402

NOW = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
DOC = {"notices": [
    {"id": "buses.co.uk:strike", "source": "buses.co.uk", "noc": "BHBC", "publisher": "Brighton & Hove Buses",
     "title": "Travel Advice for Strike Days", "kind": "network", "routes": [], "stops": [],
     "from": "2026-11-27T18:00:00+00:00", "to": "2026-12-20T23:59:00+00:00",
     "url": "https://www.buses.co.uk/service-updates#strike", "last_seen": "2026-12-02T11:07:00+00:00"},
    {"id": "buses.co.uk:lewes", "source": "buses.co.uk", "noc": "BHBC", "publisher": "Brighton & Hove Buses",
     "title": "Lewes Road - Roadworks - Stops Not In Use", "kind": "line", "routes": ["23", "25"],
     "stops": ["Example Stop"], "from": "2026-11-27T20:00:00+00:00", "to": None,
     "url": "https://www.buses.co.uk/service-updates#lewes", "last_seen": "2026-12-02T11:07:00+00:00"},
    {"id": "metrobus.co.uk:capel", "source": "metrobus.co.uk", "noc": "METR", "publisher": "Metrobus",
     "title": "The Street, Capel - Diversions", "kind": "line", "routes": ["93"], "stops": [],
     "from": "2026-11-24T00:00:00+00:00", "to": "2026-12-01T23:59:00+00:00",
     "url": "https://www.metrobus.co.uk/service-updates#capel", "last_seen": "2026-12-02T11:07:00+00:00"},
]}


def test_only_notices_for_this_area_are_kept():
    kept = on.here(DOC, {("BHBC", "25"), ("BHBC", "7")})
    assert [n["id"] for n in kept] == ["buses.co.uk:strike", "buses.co.uk:lewes"], \
        "a Metrobus route we do not run here was kept"


def test_a_route_notice_reaches_its_routes_and_a_network_notice_every_row():
    now = sx.current(on.as_situations(on.here(DOC)), NOW)
    ids = [d["id"] for d in now]
    assert "collected:metrobus.co.uk:capel" not in ids, "a notice past the end it states"
    lewes = next(d for d in now if d["id"] == "collected:buses.co.uk:lewes")
    assert lewes["source"] == "collected" and lewes["description"] == "", "words were carried"
    assert lewes["link"].endswith("#lewes") and lewes["publisher"] == "Brighton & Hove Buses"
    assert sx.row_matches(lewes, "BHBC", "25") and not sx.row_matches(lewes, "BHBC", "7")
    strike = next(d for d in now if d["id"] == "collected:buses.co.uk:strike")
    assert sx.row_matches(strike, "BHBC", "7"), "the strike notice missed a B&H row"
    assert not sx.row_matches(strike, "SCSO", "700")
