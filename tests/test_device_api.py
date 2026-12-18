"""The device API (/api/device/v1/, api/device.py) for the bus-companion travel aid.

What it must never do matters as much as what it returns: no passenger position
is taken (the device asks for a line's buses, not "buses near me"), no upstream
is called beyond the shared vehicle cache, and a declared journey is told apart
from one WBB inferred. No call is made: the live feed is a stub.

Run with:  pytest tests/test_device_api.py
"""

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import api.main as main  # noqa: E402
from api import device  # noqa: E402

NOW = datetime(2026, 12, 7, 12, 0, 0, tzinfo=timezone.utc)


def bus(ref="10789", op="SCSO", line="700", lat=50.82812345, lon=-0.37254321, trip="T1",
        source="feed", late=95, age=12, **extra):
    v = {"vehicle_ref": ref, "operator_ref": op, "service_ref": line, "latitude": lat,
         "longitude": lon, "bearing": 87.6, "recorded_at": (NOW - timedelta(seconds=age)).isoformat(),
         "trip_id": trip, "trip_source": source, "lateness_secs": late,
         "trip_headsign": "Brighton, Old Steine", "destination": "Brighton"}
    v.update(extra)
    return v


FLEET = {"operators": {"SCSO": {"by": "fleet", "vehicles": {"10789": {"r": "YX17NPN"}}}}}


def test_only_the_asked_line_is_returned_in_short_keys():
    body = device.vehicles_payload(
        [bus(), bus(ref="2", line="N700"), bus(ref="3", op="BHBC", line="700"), bus(ref="4", line="7")],
        "SCSO", "700", NOW, FLEET)
    assert [v["ref"] for v in body["vehicles"]] == ["10789"]  # not the N700, B&H's 700 or the 7
    v = body["vehicles"][0]
    assert v == {"ref": "10789", "reg": "YX17NPN", "lat": 50.82812, "lon": -0.37254, "brg": 88,
                 "age_s": 12, "at": int(NOW.timestamp()) - 12, "trip": "T1", "src": "declared",
                 "late_s": 95, "dest": "Brighton, Old Steine"}
    assert body["v"] == 1 and body["t"] == int(NOW.timestamp())
    assert body["credit"] == "Registrations from bustimes.org"


def test_a_sister_operator_code_counts_as_the_same_buses():
    body = device.vehicles_payload([bus(op="SCSC")], "SCSO", "700", NOW, FLEET)
    assert len(body["vehicles"]) == 1 and body["vehicles"][0]["reg"] == "YX17NPN"


def test_an_inferred_journey_is_labelled_so_and_carries_no_lateness():
    body = device.vehicles_payload([bus(source="inferred"), bus(ref="9", trip=None, source=None)],
                                   "SCSO", "700", NOW, FLEET)
    inferred, none = body["vehicles"]
    assert (inferred["src"], inferred["late_s"]) == ("inferred", None)
    assert (none["src"], none["trip"], none["late_s"]) == (None, None, None)


def test_no_registration_without_the_fleet_list_and_then_no_credit():
    body = device.vehicles_payload([bus()], "SCSO", "700", NOW, None)
    assert body["vehicles"][0]["reg"] is None
    assert "credit" not in body


def test_fleet_keys_follow_the_site():
    assert device.fleet_key("SCSO-10789") == "10789"
    assert device.fleet_key("yx17 npn") == "YX17NPN"
    assert device.registration(FLEET, "SCSO", "SCSO-10789") == "YX17NPN"
    assert device.registration(FLEET, "SCSO", "99999") is None


def test_a_bus_with_no_position_is_left_out():
    assert device.vehicles_payload([bus(lat=None)], "SCSO", "700", NOW, FLEET)["vehicles"] == []


def test_disruptions_in_force_for_the_line_or_every_bus():
    entries = [
        {"id": "a", "lines": [{"operator": "SCSC", "line": "700"}], "starts": "2026-12-01T00:00:00Z",
         "ends": "2026-12-31T00:00:00Z", "summary": "Road closed", "source_url": "https://example.org/a",
         "stops_not_served": [{"atco": "7000A"}]},
        {"id": "b", "starts": "2026-12-01T00:00:00Z", "ends": None, "observed": True,
         "stops_not_served": [{"atco": "7000B"}]},                                # every bus
        {"id": "c", "lines": [{"operator": "BHBC", "line": "700"}], "starts": "2026-12-01T00:00:00Z",
         "ends": None, "stops_not_served": [{"atco": "7000C"}]},                  # someone else's 700
        {"id": "d", "lines": [{"operator": "SCSO", "line": "700"}], "starts": "2026-11-01T00:00:00Z",
         "ends": "2026-11-02T00:00:00Z", "stops_not_served": [{"atco": "7000D"}]},  # over
    ]
    body = device.disruptions_payload(entries, "SCSO", "700", NOW)
    assert [(d["id"], d["kind"], d["stops_not_served"]) for d in body["disruptions"]] == [
        ("a", "confirmed", ["7000A"]), ("b", "observed", ["7000B"])]


def test_the_limit_allows_a_few_devices_and_then_says_no():
    limit = device.RateLimit(limit=12, window_s=60)
    assert all(limit.allow("vehicles|1.2.3.4", now=float(i)) for i in range(12))
    assert not limit.allow("vehicles|1.2.3.4", now=12.0)
    assert limit.allow("vehicles|5.6.7.8", now=12.0)            # another address
    assert limit.allow("status|1.2.3.4", now=12.0)              # another endpoint
    assert limit.allow("vehicles|1.2.3.4", now=61.0)            # a minute on


@pytest.fixture
def client(monkeypatch):
    async def vehicles():
        return [bus(age=0), bus(ref="2", line="N700")], True
    monkeypatch.setattr(main, "_device_vehicles", vehicles)
    monkeypatch.setattr(main, "_device_limit", device.RateLimit())
    monkeypatch.setattr(main, "_device_fleet_list", lambda: FLEET)
    return TestClient(main.app)


def test_the_endpoint_answers_from_the_shared_cache_with_a_short_cache_life(client):
    r = client.get("/api/device/v1/vehicles", params={"noc": "SCSO", "line": "700"})
    assert r.status_code == 200
    assert [v["ref"] for v in r.json()["vehicles"]] == ["10789"]
    assert r.headers["cache-control"] == "public, max-age=10"


def test_bad_parameters_are_refused_and_a_position_is_never_asked_for(client):
    assert client.get("/api/device/v1/vehicles", params={"noc": "scso", "line": "700"}).status_code == 422
    assert client.get("/api/device/v1/vehicles", params={"noc": "SCSO", "line": "../x"}).status_code == 422
    device_routes = [r for r in main.app.routes if getattr(r, "path", "").startswith("/api/device/")]
    assert len(device_routes) == 4
    for route in device_routes:
        query = {f.alias for f in route.dependant.query_params}
        assert not query & {"lat", "lon", "latitude", "longitude", "r", "radius"}


def test_the_thirteenth_request_in_a_minute_from_one_address_is_refused(client):
    # The last X-Forwarded-For entry is the one Render's proxy adds: the caller's own address.
    # A caller can write anything before it, so writing a new first address each time must not
    # get round the limit.
    codes = [client.get("/api/device/v1/status", headers={"X-Forwarded-For": f"192.0.2.{i}, 203.0.113.9"}).status_code
             for i in range(13)]
    assert codes[:12] == [200] * 12 and codes[12] == 429
    # Another caller is not held up by that one, even with that one's address written first.
    assert client.get("/api/device/v1/status", headers={"X-Forwarded-For": "203.0.113.9, 198.51.100.7"}).status_code == 200


def test_status_opens_nothing(client, monkeypatch):
    monkeypatch.setattr(main, "_timetable", None)
    body = client.get("/api/device/v1/status").json()
    assert body["ready"] is False and body["v"] == 1


# ── Several lines in one answer (/api/device/v1/lines, 9 December 2026) ──
# A stop at a big interchange is served by many lines; asking for each in turn at 12 a minute
# would leave each one minutes old. One answer for up to 12 lines, from the same shared cache.

def test_lines_payload_gives_each_asked_line_and_names_it_on_every_bus():
    vehicles = [bus(), bus(ref="2", op="BHBC", line="1"), bus(ref="3", op="BHBC", line="1A"),
                bus(ref="4", op="SCSC", line="700"), bus(ref="5", line="N700")]
    body = device.lines_payload(vehicles, [("SCSO", "700"), ("BHBC", "1")], NOW, FLEET)
    assert body["v"] == 1 and body["t"] == int(NOW.timestamp())
    assert body["lines"] == [{"noc": "SCSO", "line": "700"}, {"noc": "BHBC", "line": "1"}]
    got = [(v["ref"], v["noc"], v["line"]) for v in body["vehicles"]]
    assert got == [("10789", "SCSO", "700"), ("2", "BHBC", "1"), ("4", "SCSO", "700")]  # SCSC is SCSO
    # Each bus otherwise exactly as the one-line answer gives it.
    one = device.vehicles_payload(vehicles, "SCSO", "700", NOW, FLEET)["vehicles"][0]
    assert {k: v for k, v in body["vehicles"][0].items() if k not in ("noc", "line")} == one
    assert body["credit"] == device.CREDIT_REGISTRATIONS


def test_parse_lines_takes_up_to_twelve_distinct_lines_and_refuses_anything_else():
    assert device.parse_lines("SCSO.700,BHBC.1,SCSO.700") == [("SCSO", "700"), ("BHBC", "1")]
    for bad in ("", "SCSO700", "scso.700", "SCSO.70/0", "SCSO.700,,BHBC.1", "SCSO.123456789"):
        assert device.parse_lines(bad) is None, bad
    assert device.parse_lines(",".join(f"BHBC.{n}" for n in range(12))) is not None
    assert device.parse_lines(",".join(f"BHBC.{n}" for n in range(13))) is None


def test_the_lines_endpoint_answers_from_the_shared_cache_and_refuses_bad_lists(client):
    r = client.get("/api/device/v1/lines", params={"want": "SCSO.700,SCSO.N700"})
    assert r.status_code == 200
    assert [(v["ref"], v["line"]) for v in r.json()["vehicles"]] == [("10789", "700"), ("2", "N700")]
    assert r.headers["cache-control"] == "public, max-age=10"
    assert client.get("/api/device/v1/lines", params={"want": "SCSO.700;rm"}).status_code == 422
    assert client.get("/api/device/v1/lines", params={"want": ",".join(f"BHBC.{n}" for n in range(13))}).status_code == 422
    assert client.get("/api/device/v1/lines").status_code == 422


def test_the_same_report_keeps_the_same_time_on_every_poll():
    """Age was rounded from a fractional clock while t was cut to a whole
    second, so t - age_s moved by a second between polls and the device read
    one report as a new one. Each bus now says when it was seen (`at`)."""
    seen = datetime(2026, 12, 7, 11, 59, 59, 100000, tzinfo=timezone.utc)
    v = bus(recorded_at=seen.isoformat())
    stamps = set()
    for later in (0.0, 15.8, 30.0, 44.9):
        now = seen + timedelta(seconds=later)
        body = device.vehicles_payload([v], "SCSO", "700", now)
        item = body["vehicles"][0]
        assert body["t"] - item["age_s"] == item["at"]
        stamps.add(item["at"])
    assert len(stamps) == 1, f"one report, several times: {stamps}"
    future = device.vehicles_payload([bus(recorded_at=(NOW + timedelta(minutes=5)).isoformat())],
                                     "SCSO", "700", NOW)["vehicles"][0]
    assert future["at"] is None and future["age_s"] is None, "a report from the future is not believed"


def test_twelve_full_length_lines_fit_the_request(client):
    want = ",".join(f"SCSO.L{i:07d}" for i in range(device.MAX_LINES))
    assert len(want) > 128
    assert client.get("/api/device/v1/lines", params={"want": want}).status_code == 200


def test_the_limiter_never_holds_more_addresses_than_its_cap():
    limit = device.RateLimit(limit=12, window_s=60, max_keys=2)
    for i in range(5):
        assert limit.allow(f"vehicles|10.0.0.{i}", now=float(i))
    assert len(limit._seen) <= 2


def test_one_line_asked_for_under_two_codes_is_one_line():
    """SCSO.700 and SCSC.700 are the same buses: both were listed, and every bus
    was labelled with whichever came last."""
    assert device.parse_lines("SCSO.700,SCSC.700") == [("SCSO", "700")]
    body = device.lines_payload([bus(op="SCSC")], device.parse_lines("SCSO.700,SCSC.700"), NOW)
    assert body["lines"] == [{"noc": "SCSO", "line": "700"}]
    assert {(v["noc"], v["line"]) for v in body["vehicles"]} == {("SCSO", "700")}


def test_a_failed_feed_says_so_instead_of_looking_like_an_empty_road(monkeypatch):
    async def down():
        raise RuntimeError("BODS unreachable")
    monkeypatch.setattr(main, "_live_vehicles", down)
    monkeypatch.setattr(main, "_device_limit", device.RateLimit())
    monkeypatch.setattr(main, "_device_fleet_list", lambda: FLEET)
    c = TestClient(main.app)
    body = c.get("/api/device/v1/vehicles", params={"noc": "SCSO", "line": "700"}).json()
    assert body["vehicles"] == [] and body["feed"] == "unavailable"
    body = c.get("/api/device/v1/lines", params={"want": "SCSO.700"}).json()
    assert body["feed"] == "unavailable"


def test_a_closure_carries_its_scope_and_hours_to_the_device():
    """The device was told only the stops: a closure for some journeys, or only
    in daytime hours, read as every bus all day."""
    entries = [{"id": "w", "parent": "works", "lines": [{"operator": "SCSO", "line": "700"}],
                "starts": "2026-12-01T00:00:00Z", "ends": "2026-12-31T00:00:00Z",
                "daily": {"from": "07:00", "to": "18:00"}, "only_journeys_via": ["7000X"],
                "stops_not_served": [{"atco": "7000A"}]}]
    body = device.disruptions_payload(entries, "SCSO", "700", NOW)
    [d] = body["disruptions"]
    assert d["daily"] == {"from": "07:00", "to": "18:00"}
    assert d["only_journeys_via"] == ["7000X"]
    assert d["lines"] == [{"noc": "SCSO", "line": "700"}]
