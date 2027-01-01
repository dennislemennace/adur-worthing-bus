"""Integrity checks for the hand-curated JSON data files.

These are the project's first tests. They don't exercise the API — they lock
down the curated content that the frontend fetches at runtime (proposals,
objectives, community ideas) so a typo in a committed JSON file fails CI rather
than silently breaking a tab in the browser.

Each file has its OWN schema:
  * proposals.json   — route proposals (id / name / summary), no `status`.
  * objectives.json  — network goals with a `status` from a fixed enum.
  * suggestions.json — published community ideas (status == "published").

Run with:  pytest
"""

import json
import re
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"

# Allowed `status` values for objectives. Kept in sync with OBJECTIVE_STATUS in
# app.js — these track delivery by councils/operators, not our own roadmap.
# Anything outside this set renders without a styled badge.
OBJECTIVE_STATUSES = {"not_considered", "discussed", "in_progress", "delivered"}

# Themes an objective can be filed under. Kept small on purpose: a long list of
# near-synonyms makes the grouped view useless.
OBJECTIVE_CATEGORIES = {
    "Network & coverage",
    "Frequency & hours",
    "Ticketing & fares",
    "Accessibility",
    "Information",
    "Planning & governance",
}

# Bodies an objective can be assigned to. Operators make commercial decisions;
# authorities own the infrastructure, the funding and the partnerships. Kept in
# sync with RESPONSIBLE_BODIES in app.js.
RESPONSIBLE_BODIES = {
    "SCSO", "BHBC", "METR", "COMT",                 # operators
    "WSCC", "ESCC", "BHCC", "ADUR_WORTHING",        # authorities
}


def _load(name):
    path = DATA_DIR / name
    assert path.exists(), f"{name} is missing from {DATA_DIR}"
    with path.open(encoding="utf-8") as fh:
        return json.load(fh)  # raises (failing the test) on invalid JSON


def _assert_unique_ids(items, name):
    ids = [it["id"] for it in items]
    dupes = {i for i in ids if ids.count(i) > 1}
    assert not dupes, f"{name}: duplicate id(s): {sorted(dupes)}"


def _nonempty_str(value):
    return isinstance(value, str) and value.strip() != ""


def test_proposals_schema():
    data = _load("proposals.json")
    proposals = data.get("proposals")
    assert isinstance(proposals, list), "proposals.json: 'proposals' must be a list"
    for p in proposals:
        assert isinstance(p, dict), "proposals.json: each entry must be an object"
        for key in ("id", "name", "summary"):
            assert _nonempty_str(p.get(key)), f"proposals.json: entry missing '{key}': {p.get('id')!r}"
    _assert_unique_ids(proposals, "proposals.json")


def test_objectives_schema():
    data = _load("objectives.json")
    objectives = data.get("objectives")
    assert isinstance(objectives, list), "objectives.json: 'objectives' must be a list"
    for o in objectives:
        assert isinstance(o, dict), "objectives.json: each entry must be an object"
        for key in ("id", "title", "summary", "status"):
            assert _nonempty_str(o.get(key)), f"objectives.json: entry missing '{key}': {o.get('id')!r}"
        assert o["status"] in OBJECTIVE_STATUSES, (
            f"objectives.json: '{o['id']}' has status {o['status']!r}; "
            f"expected one of {sorted(OBJECTIVE_STATUSES)}"
        )
        assert o["category"] in OBJECTIVE_CATEGORIES, (
            f"objectives.json: '{o['id']}' has category {o.get('category')!r}; "
            f"expected one of {sorted(OBJECTIVE_CATEGORIES)}"
        )

        # Who would have to act. `lead` is a list because some asks have no
        # single owner — fitting audio-visual announcements is every operator's
        # job, not one nominated operator's. `shared` is everyone else without
        # whom it won't happen.
        lead = o.get("lead")
        assert isinstance(lead, list) and lead, (
            f"objectives.json: '{o['id']}' needs a non-empty 'lead' list — "
            f"an objective nobody leads can't be acted on"
        )
        shared = o.get("shared", [])
        assert isinstance(shared, list), f"objectives.json: '{o['id']}' 'shared' must be a list"

        for code in lead + shared:
            assert code in RESPONSIBLE_BODIES, (
                f"objectives.json: '{o['id']}' names body {code!r}; "
                f"expected one of {sorted(RESPONSIBLE_BODIES)}"
            )
        # A body is either responsible for doing it or needed alongside whoever
        # is — being listed as both would file the same objective twice in one
        # group, once under each heading.
        overlap = set(lead) & set(shared)
        assert not overlap, (
            f"objectives.json: '{o['id']}' lists {sorted(overlap)} as both lead and shared"
        )
        assert len(set(lead)) == len(lead), f"objectives.json: '{o['id']}' repeats a lead body"

        links = o.get("links", [])
        assert isinstance(links, list), f"objectives.json: '{o['id']}' links must be a list"
        for link in links:
            assert _nonempty_str(link.get("label")) and _nonempty_str(link.get("url")), (
                f"objectives.json: '{o['id']}' has a link missing label/url"
            )
    _assert_unique_ids(objectives, "objectives.json")


def test_suggestions_schema():
    data = _load("suggestions.json")
    suggestions = data.get("suggestions")
    assert isinstance(suggestions, list), "suggestions.json: 'suggestions' must be a list"
    for s in suggestions:
        assert isinstance(s, dict), "suggestions.json: each entry must be an object"
        for key in ("id", "title", "body", "status"):
            assert _nonempty_str(s.get(key)), f"suggestions.json: entry missing '{key}': {s.get('id')!r}"
        # Optional: who would have to act on it. Assigned when the idea is
        # published, not by the submitter — they pick an "area", not a body.
        # Unassigned ideas are grouped under "Not yet assigned" rather than
        # being guessed at.
        if s.get("responsible") is not None:
            assert s["responsible"] in RESPONSIBLE_BODIES, (
                f"suggestions.json: '{s['id']}' is assigned to {s['responsible']!r}; "
                f"expected one of {sorted(RESPONSIBLE_BODIES)}"
            )
        # Only published ideas should ever be committed to the curated feed.
        assert s["status"] == "published", (
            f"suggestions.json: '{s['id']}' has status {s['status']!r}; expected 'published'"
        )
    _assert_unique_ids(suggestions, "suggestions.json")


def test_ticket_zones_schema():
    """Ticket zones drive a public claim about money, so the fare fields are
    held to a stricter standard than the rest of the curated data: every price
    must be an integer number of pence, and must say where it came from and
    when it was last checked."""
    data = _load("ticket_zones.json")
    zones = data.get("zones")
    assert isinstance(zones, list), "ticket_zones.json: 'zones' must be a list"

    for z in zones:
        zid = z.get("id")
        for key in ("id", "operator", "name", "coverage_rule"):
            assert _nonempty_str(z.get(key)), f"ticket_zones.json: {zid!r} missing '{key}'"
        assert z["coverage_rule"] in COVERAGE_RULES, (
            f"ticket_zones.json: {zid!r} has coverage_rule {z['coverage_rule']!r}; "
            f"expected one of {sorted(COVERAGE_RULES)}"
        )
        # A polygon-ruled zone with no geometry would silently cover nothing.
        if z["coverage_rule"] == "polygon":
            assert z.get("polygon") or z.get("polygons") or z.get("polygons_from"), (
                f"ticket_zones.json: {zid!r} is coverage_rule 'polygon' but has no geometry"
            )

        # Which operators accept this ticket. Geography alone doesn't decide
        # validity — a Stagecoach ticket isn't valid on a Metrobus, and
        # Metrovoyager IS valid on Brighton & Hove. Missing this field makes the
        # calculator fall back to "own operator only", which is wrong for the
        # two tickets that cross over.
        accepted = z.get("valid_on_operators")
        assert isinstance(accepted, list) and accepted, (
            f"ticket_zones.json: {zid!r} needs a non-empty valid_on_operators list"
        )
        for op in accepted:
            assert _nonempty_str(op), f"ticket_zones.json: {zid!r} has a blank operator"
        assert z["operator"] in accepted, (
            f"ticket_zones.json: {zid!r} is sold by {z['operator']} but that operator "
            f"isn't in its own valid_on_operators list"
        )

        _assert_fares(z.get("fares"), zid)

        # Another company's routes that take this ticket. Each claim is shown
        # to passengers, so each names the routes, where on them, which
        # tickets, and the page it came from.
        for a in z.get("also_accepted_on", []):
            assert _nonempty_str(a.get("operator")), f"ticket_zones.json: {zid!r} acceptance needs an operator"
            assert a["operator"] not in accepted, (
                f"ticket_zones.json: {zid!r} lists {a['operator']} as accepting it on some routes, "
                f"but it is already valid on all of that operator's buses")
            assert a.get("services") and all(_nonempty_str(s) for s in a["services"]), (
                f"ticket_zones.json: {zid!r} acceptance by {a['operator']} names no routes")
            for key in ("where", "tickets", "source_url", "checked_on"):
                assert _nonempty_str(a.get(key)), f"ticket_zones.json: {zid!r} acceptance needs '{key}'"
            assert a["source_url"].startswith("https://")
            date.fromisoformat(a["checked_on"])

    _assert_unique_ids(zones, "ticket_zones.json")


def _point_in_polygon(poly, lat, lon):
    """Even-odd ray cast, the same rule app.js draws these zones with."""
    inside = False
    for i in range(len(poly)):
        y1, x1 = poly[i]
        y2, x2 = poly[(i + 1) % len(poly)]
        if (y1 > lat) != (y2 > lat):
            if lon < (x2 - x1) * (lat - y1) / (y2 - y1) + x1:
                inside = not inside
    return inside


def _zone_polygons(zone, by_id):
    if zone.get("polygon"):
        return [zone["polygon"]]
    if zone.get("polygons"):
        return zone["polygons"]
    return [p for src in zone.get("polygons_from") or []
            for p in _zone_polygons(by_id[src], by_id)]


def _in_any(polys, stop):
    return any(_point_in_polygon(p, stop["latitude"], stop["longitude"])
               for p in polys)


# Edges still drawn through a stop rather than behind it, by zone.
#
# citySAVER is absent because it was fixed: its edge used to run down the
# middle of the A259 and split seven names through Shoreham plus North End on
# the Old Shoreham edge. It was redrawn from the operator's published zone map,
# which is the only reason it could be redrawn at all.
#
# These three have no such source to hand. Guessing where a Stagecoach or
# Metrobus edge really runs would put an invented boundary behind a claim about
# somebody's money, which is worse than recording a known defect: The Longshore
# is the *stated* seam between the two Stagecoach DayRider zones, so which of
# its four poles belongs to which is a question for Stagecoach's own map, not
# for us. Each needs checking against that map before it is moved.
#
# Brighton DayRider's Southwick edge was redrawn on 17 December 2026 (its
# boundary_source says how), which ended the Kingston Broadway split and one
# at Kingston Lane that an older version of this test could not see.
# Its central Brighton edge followed on 18 December 2026, ending the Old
# Steine split.
#
# The assertion is equality, so this list can neither grow nor quietly shrink.
KNOWN_SPLIT_EDGES = {
    "sc-worthing-dayrider": {"The Longshore"},
    "sc-brighton-dayrider": {"Bellingham Crescent",
                             "Old Shoreham Road",
                             "Southern Cross", "Springfield Road",
                             "The Longshore"},
    "mb-metrovoyager": {"Marine Parade", "Poulters Lane", "Railway Station"},
}

# Splits a newer feed brings, with the date of the first stop list built from
# it: a committed data/stops.json older than that cannot show them yet. Poulters
# Lane: NaPTAN moved the westbound pole (4400WO0119) about 70 m west, across the
# Metrovoyager edge, in the feed the weekly run read on 13 December 2026.
SPLITS_FROM_STOPS_BUILT_ON = {("mb-metrovoyager", "Poulters Lane"): "2026-12-13"}


def test_no_zone_boundary_splits_the_two_poles_of_one_stop():
    """A fare must not depend on which side of the road you are standing on.

    The citySAVER edge used to run down the middle of the A259 through
    Shoreham, so seven stop names had one pole inside the zone and the other
    outside — Lighthouse, Kingston Wharf, Footbridge, High Street, Duke of
    Wellington, Eastern Avenue, Amenity Tip — and North End did the same on the
    Old Shoreham edge. Brighton DayRider had seven of its own, Metrovoyager two
    and Worthing DayRider one.

    Nothing about that is visible on a map: the zone looks right, and the
    checker quietly answers differently for the eastbound stop than for the
    westbound one thirty metres away. The rule is that an edge follows the back
    of the stops on both sides of a road, never the road itself.

    Only poles of the same name that are genuinely close are compared. "High
    Street" is a stop in Shoreham and another in Worthing twelve kilometres
    away, and those two falling in different zones is the point of having zones.
    Close poles are compared pair by pair, so a namesake far away cannot hide
    a split: a new "Railway Station" at West Worthing once made the old
    all-or-nothing rule skip the two at Worthing station.
    """
    zones = _load("ticket_zones.json")["zones"]
    by_id = {z["id"]: z for z in zones}
    stops_doc = _load("stops.json")
    stops = stops_doc["stops"]

    grouped = {}
    for stop in stops:
        grouped.setdefault(stop["name"], []).append(stop)

    found = {}
    for zone in zones:
        polys = _zone_polygons(zone, by_id)
        if not polys:
            continue
        for name, poles in grouped.items():
            for i, a in enumerate(poles):
                # ~450 m and ~350 m: two poles of one road, not two towns.
                if any(abs(a["latitude"] - b["latitude"]) < 0.004
                       and abs(a["longitude"] - b["longitude"]) < 0.005
                       and _in_any(polys, a) != _in_any(polys, b)
                       for b in poles[i + 1:]):
                    found.setdefault(zone["id"], set()).add(name)
                    break

    built = stops_doc.get("generated_on") or ""
    for (zid, name), since in SPLITS_FROM_STOPS_BUILT_ON.items():
        if built < since and name not in found.get(zid, set()):
            found.setdefault(zid, set()).add(name)  # this stop list predates it

    for zid, names in sorted(found.items()):
        known = KNOWN_SPLIT_EDGES.get(zid, set())
        assert names == known, (
            f"ticket_zones.json: {zid!r} splits {sorted(names)} across its "
            f"edge; this file records {sorted(known)}. A new name here is an "
            "edge drawn down the middle of a road — move it behind the stops "
            "on both sides. A name that has gone is a fix: delete it from "
            "KNOWN_SPLIT_EDGES so it cannot come back.")
    for zid in KNOWN_SPLIT_EDGES:
        assert zid in found, (
            f"ticket_zones.json: {zid!r} no longer splits any stop — remove "
            "it from KNOWN_SPLIT_EDGES.")


COVERAGE_RULES = {"polygon", "operator_network", "reach_points"}
FARE_KINDS = ("adult_day", "adult_day_cash", "adult_weekly")


def _assert_fares(fares, zid):
    """`fares` may be null (unknown), but anything present must be complete."""
    if fares is None:
        return
    assert isinstance(fares, dict), f"ticket_zones.json: {zid!r} fares must be an object"

    priced = False
    for kind in FARE_KINDS:
        fare = fares.get(kind)
        if fare is None:
            continue
        assert isinstance(fare, dict), f"ticket_zones.json: {zid!r} {kind} must be an object"
        pence = fare.get("price_pence")
        assert isinstance(pence, int) and not isinstance(pence, bool), (
            f"ticket_zones.json: {zid!r} {kind}.price_pence must be an integer "
            f"number of pence, got {pence!r} — float money is a rounding bug waiting to happen"
        )
        assert 0 < pence < 100_000, f"ticket_zones.json: {zid!r} {kind}.price_pence out of range"
        assert _nonempty_str(fare.get("label")), f"ticket_zones.json: {zid!r} {kind} missing label"
        priced = True

    if priced:
        # A price with no provenance can't be defended when someone disputes it.
        assert _nonempty_str(fares.get("source_url")), (
            f"ticket_zones.json: {zid!r} has a price but no source_url"
        )
        checked = fares.get("checked_on")
        assert _nonempty_str(checked), f"ticket_zones.json: {zid!r} has a price but no checked_on"
        try:
            date.fromisoformat(checked)
        except ValueError:
            raise AssertionError(
                f"ticket_zones.json: {zid!r} checked_on {checked!r} is not an ISO date"
            )


def test_fares_meta_schema():
    data = _load("ticket_zones.json")
    meta = data.get("fares_meta")
    assert isinstance(meta, dict), "ticket_zones.json: 'fares_meta' must be an object"
    assert meta.get("currency") == "GBP"

    days = meta.get("commute_days_per_week")
    assert isinstance(days, int) and 0 < days <= 7, (
        "ticket_zones.json: commute_days_per_week must be a sane integer — "
        "it multiplies the headline weekly saving. Day tickets are bought per "
        "day, so this counts days, not journeys."
    )

    # May be null (no agreed comparator yet); if set, it must be complete.
    unified = meta.get("unified_ticket")
    if unified is not None:
        assert isinstance(unified.get("price_pence"), int), (
            "ticket_zones.json: unified_ticket.price_pence must be an integer"
        )
        assert _nonempty_str(unified.get("basis")), (
            "ticket_zones.json: the unified fare must state its basis — "
            "it is the number the whole campaign message rests on"
        )
        # A real ticket must be citable; a hypothetical one has nothing to cite.
        if unified.get("is_hypothetical") is False:
            assert _nonempty_str(unified.get("source_url")), (
                "ticket_zones.json: unified_ticket is marked real, so it needs a "
                "source_url — a claimed existing ticket must be checkable"
            )
            assert _nonempty_str(unified.get("name"))


if __name__ == "__main__":  # allow `python tests/test_curated_data.py`
    import pytest

    raise SystemExit(pytest.main([__file__, "-q"]))


# The reform block is the site's actual argument — "here is what this journey
# costs, and here is what it would cost if you changed one rule". It had no
# schema coverage at all, so a malformed entry failed silently at render time
# rather than in CI, which on the one page where a wrong number does real
# damage is the worst place to find out.
REFORM_APPLIES = {"same_operator_multi_zone", "multi_operator"}


def test_reforms_schema():
    meta = _load("ticket_zones.json")["fares_meta"]
    reforms = meta.get("reforms")
    assert isinstance(reforms, list) and reforms, (
        "ticket_zones.json: 'fares_meta.reforms' must be a non-empty list")

    _assert_unique_ids(reforms, "fares_meta.reforms")
    objective_ids = {o["id"] for o in _load("objectives.json")["objectives"]}

    for r in reforms:
        rid = r.get("id", "?")
        assert _nonempty_str(r.get("id")), "a reform needs an 'id'"
        assert _nonempty_str(r.get("headline")), f"reform '{rid}' needs a 'headline'"
        assert r.get("applies") in REFORM_APPLIES, (
            f"reform '{rid}': 'applies' must be one of {sorted(REFORM_APPLIES)}")

        # A reform points at the objective that argues for it. A dangling
        # pointer here means the campaign asks for something the objectives
        # page no longer lists.
        assert r.get("objective_id") in objective_ids, (
            f"reform '{rid}': objective_id {r.get('objective_id')!r} "
            f"does not exist in objectives.json")

        price = r.get("price_pence")
        assert price is None or (
            isinstance(price, int) and not isinstance(price, bool) and 0 < price < 100000
        ), f"reform '{rid}': 'price_pence' must be a sensible int, or null"


def test_single_fare_schema():
    meta = _load("ticket_zones.json")["fares_meta"]
    sf = meta.get("single_fare")
    if sf is None:
        return
    for key in ("price_pence", "short_hop_pence"):
        v = sf.get(key)
        assert isinstance(v, int) and not isinstance(v, bool) and 0 < v < 100000, (
            f"single_fare.{key} must be a sensible int in pence")
    assert _nonempty_str(sf.get("source_url")), (
        "single_fare needs a source_url — it is a national cap, so it is "
        "citable, and an uncited fare can't be defended")
    for key in ("checked_on", "review_by"):
        assert _nonempty_str(sf.get(key)), f"single_fare needs '{key}'"
        date.fromisoformat(sf[key])
    # The cap has an end date and a scheduled change. A site quoting an
    # expired fare cap is worse than one quoting none.
    assert date.fromisoformat(sf["review_by"]) > date.fromisoformat(sf["checked_on"])


def _dated_fares():
    """Every price block in ticket_zones.json that has a change announced."""
    data = _load("ticket_zones.json")
    meta = data["fares_meta"]
    blocks = [(z["id"], z.get("fares")) for z in data["zones"]]
    blocks += [("single_fare", meta.get("single_fare"))]
    blocks += [(f"reform {r['id']}", r) for r in meta.get("reforms", [])]
    return [(name, b, b["next"]) for name, b in blocks if b and b.get("next")]


def test_dated_fares_schema():
    """`next` is a price with a start day (app.js `ticketDataOn`). It goes live
    with nobody watching, so it has to be right in the file."""
    for name, now, nxt in _dated_fares():
        start = date.fromisoformat(nxt["from"])
        changed = set(nxt) - {"from"}
        assert changed <= set(now), (
            f"{name}: next adds {sorted(changed - set(now))}, which the price it replaces does not have")
        prices = [v for k, v in nxt.items() if k.endswith("_pence")]
        prices += [v["price_pence"] for v in nxt.values() if isinstance(v, dict) and "price_pence" in v]
        assert prices, f"{name}: next changes no price"
        assert all(p is None or (type(p) is int and 0 < p < 100_000) for p in prices), f"{name}: next has a bad price"
        if "source_url" in now:
            assert str(nxt.get("source_url", "")).startswith("https://"), f"{name}: the new price needs its own source"
            assert date.fromisoformat(nxt["checked_on"]) >= date.fromisoformat(now["checked_on"]), (
                f"{name}: the new price was checked before the old one")
            if nxt.get("review_by"):
                assert date.fromisoformat(nxt["review_by"]) > start, f"{name}: due for re-checking before it starts"


def test_services_outside_the_fare_cap_are_sourced():
    for service, rule in _load("ticket_zones.json")["fares_meta"].get("service_supplements", {}).items():
        if "single_pence" not in rule:
            continue
        assert type(rule["single_pence"]) is int and 0 < rule["single_pence"] < 100_000, service
        assert rule["source_url"].startswith("https://"), f"{service}: an uncapped single needs its source"
        date.fromisoformat(rule["checked_on"])


# Network Updates. Two files, same shape: one written here, one published from
# passenger reports after review. Both are articles people will read as fact,
# so the schema insists on a date and treats a bare claim with a link as
# better than one without.
def _assert_updates(name, *, needs_name):
    data = _load(name)
    updates = data.get("updates")
    assert isinstance(updates, list), f"{name}: 'updates' must be a list"
    _assert_unique_ids(updates, name)

    for u in updates:
        uid = u.get("id", "?")
        for field in ("id", "title", "summary", "body", "status"):
            assert _nonempty_str(u.get(field)), f"{name}: '{uid}' needs a '{field}'"
        assert u["status"] == "published", (
            f"{name}: '{uid}' has status {u['status']!r} — only published items "
            f"belong in a file the site renders")
        # A dated article can be judged stale; an undated one cannot.
        assert _nonempty_str(u.get("date")), f"{name}: '{uid}' needs a 'date'"
        date.fromisoformat(u["date"])

        for link in u.get("links", []):
            assert _nonempty_str(link.get("label")), f"{name}: '{uid}' link needs a label"
            assert _nonempty_str(link.get("url")), f"{name}: '{uid}' link needs a url"

        if needs_name and u.get("name") is not None:
            assert _nonempty_str(u["name"]), (
                f"{name}: '{uid}' has an empty 'name' — omit it rather than "
                f"crediting nobody")

        _assert_update_image(u.get("image"), name, uid)


def _assert_update_image(image, name, uid):
    """An article's picture, when it has one.

    Optional, but not optional to get right: a path that does not resolve
    leaves a grey box where the hero should be, and a picture with no
    description is invisible to anyone using a screen reader.
    """
    if image is None:
        return
    assert isinstance(image, dict), f"{name}: '{uid}' image must be an object"
    src = image.get("src")
    assert _nonempty_str(src), f"{name}: '{uid}' image needs a 'src'"
    assert not src.startswith(("/", "http://", "https://")), (
        f"{name}: '{uid}' image src {src!r} must be a relative path — the site "
        f"is served from a project subpath on GitHub Pages")
    assert (ROOT / src).exists(), f"{name}: '{uid}' image {src!r} is not in the repo"
    assert _nonempty_str(image.get("alt")), (
        f"{name}: '{uid}' image needs 'alt' — a photograph carrying the point "
        f"of the article is not decoration")
    if image.get("focus") is not None:
        assert _nonempty_str(image["focus"]), (
            f"{name}: '{uid}' image 'focus' is empty — omit it to centre")


def test_official_updates_schema():
    _assert_updates("updates.json", needs_name=False)


def test_community_updates_schema():
    _assert_updates("community_updates.json", needs_name=True)


def test_every_article_names_its_tab():
    """Travel Updates (diversions and disruptions) or News and Analysis
    (everything else the project publishes). An article without one would land
    in News by default, and a disruption notice filed there is one a passenger
    planning a journey never sees."""
    for u in _load("updates.json")["updates"]:
        assert u.get("section") in ("travel", "news"), (
            f"updates.json: '{u.get('id')}' needs section 'travel' or 'news'")
        if u.get("topic") in ("Disruption", "Diversion"):
            assert u["section"] == "travel", (
                f"updates.json: '{u['id']}' is about a disruption but is filed under news")


# ── Council boundaries ──────────────────────────────────────
#
# The dashed line between Brighton & Hove and West Sussex is the whole reason
# the network stops where it does, so it is drawn on both the Route and Live
# maps. A line with no label is just a line; these check that what is drawn
# can still say what it is.

def test_council_boundaries_schema():
    data = _load("council_boundaries.json")
    boundaries = data.get("boundaries")
    assert isinstance(boundaries, list) and boundaries, (
        "council_boundaries.json: 'boundaries' must be a non-empty list")
    _assert_unique_ids(boundaries, "council_boundaries.json")

    for b in boundaries:
        bid = b.get("id", "?")
        for field in ("id", "kind", "name", "summary", "source_url", "licence"):
            assert _nonempty_str(b.get(field)), (
                f"council_boundaries.json: '{bid}' needs a '{field}'")
        assert _nonempty_str(b.get("checked_on")), (
            f"council_boundaries.json: '{bid}' needs a 'checked_on'")
        date.fromisoformat(b["checked_on"])

        assert b["kind"] == "line", (
            f"council_boundaries.json: '{bid}' kind {b['kind']!r} — only 'line' "
            f"is drawn today, and an unrecognised kind is silently skipped")
        line = b.get("polyline")
        assert isinstance(line, list) and len(line) >= 2, (
            f"council_boundaries.json: '{bid}' needs a polyline of two points or more")
        for point in line:
            assert (isinstance(point, list) and len(point) == 2
                    and all(isinstance(c, (int, float)) for c in point)), (
                f"council_boundaries.json: '{bid}' polyline points are [lat, lon] pairs")

        bodies = b.get("bodies") or []
        assert bodies, f"council_boundaries.json: '{bid}' needs the bodies either side"
        for code in bodies:
            assert code in RESPONSIBLE_BODIES, (
                f"council_boundaries.json: '{bid}' names body {code!r}, which "
                f"app.js cannot colour or name")


def test_council_boundary_labels_name_both_sides():
    """West and east are drawn left and right on the map, so both have to be
    named — a label saying 'boundary' and nothing else explains nothing."""
    for b in _load("council_boundaries.json")["boundaries"]:
        bid = b.get("id", "?")
        anchors = b.get("label_at") or []
        sides = b.get("sides") or {}
        if not anchors:
            continue
        for key in ("west", "east"):
            entry = sides.get(key)
            assert isinstance(entry, dict), (
                f"council_boundaries.json: '{bid}' is labelled but has no "
                f"{key} side")
            assert entry.get("body") in RESPONSIBLE_BODIES, (
                f"council_boundaries.json: '{bid}' {key} side names "
                f"{entry.get('body')!r}, which app.js cannot colour")
            assert _nonempty_str(entry.get("label")), (
                f"council_boundaries.json: '{bid}' {key} side needs a short "
                f"'label' — the council's full title is unreadable on a map")
        assert sides["west"]["body"] != sides["east"]["body"], (
            f"council_boundaries.json: '{bid}' has the same body both sides")
        named = {sides[k]["body"] for k in ("west", "east")}
        assert named <= set(b.get("bodies") or []), (
            f"council_boundaries.json: '{bid}' labels a body it does not list "
            f"in 'bodies'")
        for at in anchors:
            assert (isinstance(at, list) and len(at) == 2
                    and all(isinstance(c, (int, float)) for c in at)), (
                f"council_boundaries.json: '{bid}' label_at entries are [lat, lon]")


# ── Journey presets ─────────────────────────────────────────
#
# Worked examples for the Ticket view checker. A preset pointing at a stop that
# is not in the timetable does not error — it quietly reads as "pick both stops
# from the suggestions", which looks like the checker is broken.

def test_journey_presets_schema():
    data = _load("journey_presets.json")
    presets = data.get("presets")
    assert isinstance(presets, list) and presets, (
        "journey_presets.json: 'presets' must be a non-empty list")
    _assert_unique_ids(presets, "journey_presets.json")
    assert _nonempty_str(data.get("checked_on")), (
        "journey_presets.json needs a 'checked_on' — a preset can go stale when "
        "the network changes under it")
    date.fromisoformat(data["checked_on"])

    for p in presets:
        pid = p.get("id", "?")
        for field in ("id", "label", "from", "to", "from_name", "to_name", "why"):
            assert _nonempty_str(p.get(field)), (
                f"journey_presets.json: '{pid}' needs a '{field}'")
        assert p["from"] != p["to"], (
            f"journey_presets.json: '{pid}' starts and ends at the same stop")


def _known_stop_ids():
    """The stops the timetable knows: from the database when it is here, else
    from data/stops.json, which the weekly rebuild writes from that database.
    So the check runs in CI too, instead of skipping there."""
    db = ROOT / "data" / "timetable.sqlite"
    if db.exists():
        import sqlite3
        con = sqlite3.connect(db)
        return {row[0] for row in con.execute("SELECT stop_id FROM stops")}
    return {s["atco_code"] for s in _load("stops.json")["stops"]}


def test_journey_preset_stops_exist():
    """Every preset points at a stop the timetable actually knows about."""
    known = _known_stop_ids()
    for p in _load("journey_presets.json")["presets"]:
        for end in ("from", "to"):
            assert p[end] in known, (
                f"journey_presets.json: '{p['id']}' {end}-stop {p[end]!r} is not "
                f"in the timetable — the checker would report it as unpickable")


# ── Journey-time presets ────────────────────────────────────
#
# Everyday trips for "How long it really takes", grouped by area so Brighton and
# Hove and Worthing are offered as well as the coast road. A preset whose stop
# is not in the timetable hides itself at runtime, which is quiet enough to go
# unnoticed for weeks, so the schema and the stops are checked here.

def test_journey_time_presets_schema():
    data = _load("journey_time_presets.json")
    assert _nonempty_str(data.get("checked_on")), (
        "journey_time_presets.json needs a 'checked_on': a preset goes stale when "
        "the network changes under it")
    date.fromisoformat(data["checked_on"])

    areas = data.get("areas")
    assert isinstance(areas, list) and areas, "journey_time_presets.json: 'areas' must be a non-empty list"
    _assert_unique_ids(areas, "journey_time_presets.json areas")
    for a in areas:
        assert _nonempty_str(a.get("label")), f"journey_time_presets.json: area '{a.get('id')}' needs a 'label'"
    area_ids = {a["id"] for a in areas}

    presets = data.get("presets")
    assert isinstance(presets, list) and presets, "journey_time_presets.json: 'presets' must be a non-empty list"
    _assert_unique_ids(presets, "journey_time_presets.json")
    for p in presets:
        pid = p.get("id", "?")
        for field in ("id", "area", "label", "from", "to", "from_name", "to_name", "why"):
            assert _nonempty_str(p.get(field)), f"journey_time_presets.json: '{pid}' needs a '{field}'"
        assert p["area"] in area_ids, f"journey_time_presets.json: '{pid}' is in an unknown area {p['area']!r}"
        assert p["from"] != p["to"], f"journey_time_presets.json: '{pid}' starts and ends at the same stop"

    # Every area offers something, and none is a directory: the view shows at
    # most five per area as one row of chips.
    for a in area_ids:
        n = sum(1 for p in presets if p["area"] == a)
        assert 1 <= n <= 8, f"journey_time_presets.json: area '{a}' has {n} presets"


def test_journey_time_preset_stops_exist():
    """Every journey-time preset points at a stop the timetable knows about."""
    known = _known_stop_ids()
    for p in _load("journey_time_presets.json")["presets"]:
        for end in ("from", "to"):
            assert p[end] in known, (
                f"journey_time_presets.json: '{p['id']}' {end}-stop {p[end]!r} is not in the timetable")


# ── Derived statistics ──────────────────────────────────────
#
# A cited fare carries source_url and checked_on. A number this site works out
# for itself has to carry more: the method, the data it came from, when it was
# computed, and what would make it wrong.

def test_boundary_evidence_carries_its_provenance():
    data = _load("boundary_evidence.json")

    for field in ("id", "headline", "as_of"):
        assert _nonempty_str(data.get(field)), (
            f"boundary_evidence.json needs a '{field}'")
    date.fromisoformat(data["as_of"])

    version = data.get("data_version")
    assert isinstance(version, dict), "boundary_evidence.json needs a 'data_version'"
    for field in ("source", "artefact", "sha256"):
        assert _nonempty_str(version.get(field)), (
            f"boundary_evidence.json: data_version needs '{field}' — a figure "
            f"whose data version is unknown cannot be reproduced")

    method = data.get("method")
    assert isinstance(method, dict), "boundary_evidence.json needs a 'method'"
    for field in ("summary", "denominator", "script"):
        assert _nonempty_str(method.get(field)), (
            f"boundary_evidence.json: method needs '{field}'")
    assert isinstance(method.get("steps"), list) and method["steps"], (
        "boundary_evidence.json: method needs reproducible 'steps'")
    assert (ROOT / method["script"]).exists(), (
        f"boundary_evidence.json: method.script {method['script']!r} is not in "
        f"the repo, so the figures cannot be recomputed")


def test_boundary_evidence_states_which_way_its_biases_run():
    """The caveat that weakens our own case is the one that earns the rest.

    A reader who finds an unstated bias themselves stops believing everything
    else on the page, so every known one is declared with its direction.
    """
    caveats = _load("boundary_evidence.json").get("caveats")
    assert isinstance(caveats, list) and caveats, (
        "boundary_evidence.json needs 'caveats' — a derived figure with no "
        "stated weaknesses is not being honest about being derived")
    directions = {"understates", "overstates", "unknown"}
    for c in caveats:
        assert _nonempty_str(c.get("text")), "each caveat needs 'text'"
        assert c.get("direction") in directions, (
            f"caveat direction {c.get('direction')!r} must be one of "
            f"{sorted(directions)} — 'it might be wrong' is not a caveat")
    assert any(c["direction"] == "understates" for c in caveats), (
        "boundary_evidence.json states no caveat that works against its own "
        "conclusion. The build filter under-counts the Brighton side; if that "
        "has genuinely stopped being true, say so here rather than dropping it")


def test_boundary_evidence_figures_are_present_and_sane():
    days = _load("boundary_evidence.json").get("days")
    assert isinstance(days, dict) and days, "boundary_evidence.json needs 'days'"
    for day, block in days.items():
        for side in ("west", "east"):
            s = block.get(side)
            assert isinstance(s, dict), f"{day}: missing '{side}'"
            assert s.get("stops", 0) > 0, f"{day}/{side}: no stops in the band"
            assert s.get("departures_per_stop") is not None, (
                f"{day}/{side}: no departures_per_stop — the published figure is "
                f"per stop, and a total would only restate that one side is bigger")


def test_weekend_figure_stays_per_day_and_keeps_both_days():
    """The merged panel must not become a two-day total wearing a daily label.

    Saturday and Sunday are shown as one panel, so the number behind it is
    divided by stops x 2. Get that wrong and the weekend bar is twice as long
    as the weekday one for a service that is materially thinner — the chart
    would say the opposite of the truth.
    """
    days = _load("boundary_evidence.json")["days"]
    weekend = days.get("weekend")
    assert isinstance(weekend, dict), (
        "boundary_evidence.json: 'days' needs a 'weekend' block — the UI merges "
        "Saturday and Sunday into one panel")
    assert weekend.get("combines") == ["saturday", "sunday"]
    assert _nonempty_str(weekend.get("denominator")), (
        "the weekend block needs to state what it divided by, because it is the "
        "one figure on the page that averages two different services")

    for side in ("west", "east"):
        sat, sun, wk = days["saturday"][side], days["sunday"][side], weekend[side]
        assert wk["departures"] == sat["departures"] + sun["departures"]
        lo, hi = sorted((sat["departures_per_stop"], sun["departures_per_stop"]))
        assert lo <= wk["departures_per_stop"] <= hi, (
            f"weekend/{side}: {wk['departures_per_stop']} per stop is outside "
            f"the two days it averages ({lo}-{hi}). A per-day figure cannot be "
            f"— this is a two-day total mislabelled as a daily rate")
        # Saturday and Sunday are different services, and the panel says so
        # rather than letting the average speak for both.
        assert wk.get("routes_saturday") == sat["routes"]
        assert wk.get("routes_sunday") == sun["routes"]


def test_place_comparison_is_traceable_to_published_boundaries():
    """Lancing against South Portslade, with the polygons that defined them.

    "The nearest comparable place" is the whole weight of this comparison, so
    the areas have to be named by their ONS codes: a reader who disagrees can
    then look up exactly what was measured instead of taking the pairing on
    trust.
    """
    data = _load("boundary_evidence.json")
    places = data.get("places")
    assert isinstance(places, dict), (
        "boundary_evidence.json needs 'places' — the band gives the average "
        "effect of the line, and this is what it means somewhere specific")

    areas = _load("comparison_areas.json")
    by_side = {a["side"]: a for a in areas["areas"] if not a.get("night_only")}
    assert _nonempty_str(areas.get("source", {}).get("attribution")), (
        "comparison_areas.json: ONS boundary data is OGL v3.0 and carries an "
        "attribution requirement")

    for side in ("west", "east"):
        p = places.get(side)
        assert isinstance(p, dict), f"places: missing '{side}'"
        for field in ("name", "council", "ons_code", "ons_name"):
            assert _nonempty_str(p.get(field)), f"places/{side}: needs '{field}'"
        assert p["ons_code"] == by_side[side]["ons_code"], (
            f"places/{side}: the published figure names {p['ons_code']} but the "
            f"polygon it was measured from is {by_side[side]['ons_code']}")
        assert p.get("stops", 0) > 0, f"places/{side}: no stops inside the polygon"

    for day, block in places["days"].items():
        for side in ("west", "east"):
            assert block[side].get("departures_per_stop") is not None, (
                f"places/{day}/{side}: no departures_per_stop")

    method = data["method"].get("places")
    assert isinstance(method, dict) and _nonempty_str(method.get("selection")), (
        "method needs a 'places' section saying how a stop was assigned to an "
        "area — point-in-polygon is not the only defensible choice, so it has "
        "to be the stated one")


def test_night_comparison_names_its_window_areas_and_denominator():
    """The night chart: Lancing against both Portslade wards, 23:00-05:00.

    Checked for schema, not values, like the rest of this file: every area it
    measures has to be one of the published polygons, and every figure has to
    be per stop, since a total would only say which area has more stops.
    """
    data = _load("boundary_evidence.json")
    night = data.get("night")
    assert isinstance(night, dict), (
        "boundary_evidence.json needs 'night' — the dialog's night chart reads it")
    assert night.get("window") == {"from": "23:00", "to": "05:00"}
    assert _nonempty_str(night.get("denominator"))

    polygons = {a["id"]: a for a in _load("comparison_areas.json")["areas"]}
    measured = [night["west"], *night["east"]]
    assert len(night["east"]) >= 1
    for aid in measured:
        assert aid in polygons, f"night: {aid} has no polygon in comparison_areas.json"
        assert night["areas"][aid]["ons_code"] == polygons[aid]["ons_code"]

    assert set(night.get("nights", {})) >= {"weeknight", "saturday"}
    for name, block in night["nights"].items():
        date.fromisoformat(block["evening"])
        date.fromisoformat(block["morning"])
        for aid in measured:
            area = block["by_area"][aid]
            assert area["stops"] > 0, f"night/{name}/{aid}: no stops"
            assert area["departures_per_stop"] == round(area["departures"] / area["stops"], 1)
            assert 0 <= area["departures_before_0100"] <= area["departures"]

    # An area used only at night must stay out of the daytime pairing, or the
    # "east" of Lancing against South Portslade quietly becomes two wards.
    for a in polygons.values():
        if a.get("night_only"):
            assert data["places"]["east"]["ons_code"] != a["ons_code"]

    caveats = [c for c in data["caveats"] if "night" in c.get("applies_to", ["night"])]
    assert caveats, "the night chart shows no caveat of its own"


# ── Served map icons ────────────────────────────────────────
#
# The icons were once 1536x1024 and drawn in a 56px box — a 27x oversample that
# cost about 70 MB of decoded bitmap on a phone. A browser decodes a PNG to
# width x height x 4 bytes whatever its palette holds, so shrinking the colour
# count fixed the download and none of the memory. These stop a master being
# dropped back into the served directory, where nothing would look wrong.

ICON_DIR = ROOT / "icons"
ICON_SOURCE_DIR = ICON_DIR / "source"
MAX_SERVED_ICON_PX = 200      # the build targets 168; this is headroom, not a target


def _served_icons():
    return sorted(p for p in ICON_DIR.glob("*.png"))


def test_served_icons_are_display_sized():
    from PIL import Image
    oversized = []
    for path in _served_icons():
        with Image.open(path) as im:
            if max(im.size) > MAX_SERVED_ICON_PX:
                oversized.append(f"{path.name} is {im.width}x{im.height}")
    assert not oversized, (
        "served icons far larger than the 56px box they are drawn in: "
        + ", ".join(oversized)
        + ". Run scripts/build_icons.py — masters belong in icons/source/.")


def test_every_served_icon_has_a_master():
    """A served icon with no master cannot be re-exported at another size, and
    a master with no served icon is a marker that 404s on the map."""
    served = {p.name for p in _served_icons()}
    masters = {p.name for p in ICON_SOURCE_DIR.glob("*.png")}
    assert served == masters, (
        f"served-only: {sorted(served - masters)}; "
        f"master-only: {sorted(masters - served)}")


# ── rail_replacement_stops.json ─────────────────────────────
#
# Where replacement buses stop at a station, from the operator's poster. The
# position is worked out (the posters give what3words), so it must say how,
# and it must be by the station it belongs to: a pin a mile off sends people
# to the wrong road with a train to catch.

RAIL_REPLACEMENT = ROOT / "data" / "rail_replacement_stops.json"
RAIL_REPLACEMENT_MAX_M = 800


def _rail_replacement_problems(doc):
    import math
    stations = {s["crs"]: s for s in json.loads((ROOT / "data" / "rail_stations.json").read_text())["stations"]}
    problems = []
    for st in doc.get("stations", []):
        where = st.get("crs", "?")
        home = stations.get(st.get("crs"))
        if not home:
            problems.append(f"{where}: not a station on the site")
            continue
        if not st.get("stops"):
            problems.append(f"{where}: no stops")
        for stop in st.get("stops", []):
            here = f'{where}: {stop.get("name") or "?"}'
            for key in ("name", "position_basis", "source"):
                if not (isinstance(stop.get(key), str) and stop[key].strip()):
                    problems.append(f"{here}: no {key}")
            for key in ("source_url", "station_page"):
                if not str(stop.get(key, "")).startswith("https://"):
                    problems.append(f"{here}: {key} is not a link")
            try:
                date.fromisoformat(stop.get("checked_on", ""))
            except ValueError:
                problems.append(f"{here}: checked_on is not a date")
            if not re.fullmatch(r"[0-9a-f]{64}", str(stop.get("source_sha256", ""))):
                problems.append(f"{here}: source_sha256 is not a SHA-256")
            lat, lon = stop.get("lat"), stop.get("lon")
            if not (isinstance(lat, (int, float)) and isinstance(lon, (int, float))):
                problems.append(f"{here}: no position")
                continue
            dy = (lat - home["lat"]) * 111_195
            dx = (lon - home["lon"]) * 111_195 * math.cos(math.radians(home["lat"]))
            if math.hypot(dx, dy) > RAIL_REPLACEMENT_MAX_M:
                problems.append(f"{here}: {math.hypot(dx, dy):.0f} m from the station")
    return problems


def test_rail_replacement_stops_are_sourced_and_by_their_station():
    assert not _rail_replacement_problems(json.loads(RAIL_REPLACEMENT.read_text()))


def test_the_rail_replacement_checks_catch_what_they_are_for():
    doc = json.loads(RAIL_REPLACEMENT.read_text())
    stop = doc["stations"][0]["stops"][0]
    for broken, why in ((dict(stop, lat=stop["lat"] + 0.02), "from the station"),
                        (dict(stop, source_url=""), "source_url"),
                        (dict(stop, position_basis=""), "position_basis"),
                        (dict(stop, checked_on="soon"), "checked_on")):
        bad = {"stations": [dict(doc["stations"][0], stops=[broken])]}
        assert any(why in p for p in _rail_replacement_problems(bad)), why
    assert _rail_replacement_problems({"stations": [{"crs": "ZZZ", "stops": []}]})


def test_every_vehicle_is_drawn_to_one_scale():
    """Each master used to be scaled by its own framing, so the Metrobus
    double-decker drew 18% longer than Brighton & Hove's and the 700's. Asked
    for 1 November 2026: every double-decker at the reference length, a
    single-decker a little longer, as on the road, and every coach one length,
    longer again. All on one canvas, centred, since the marker turns the
    image about its middle."""
    import sys
    sys.path.insert(0, str(ROOT / "scripts"))
    import build_icons
    from PIL import Image
    wrong = []
    for path in _served_icons():
        with Image.open(path) as im:
            im = im.convert("RGBA")
            if im.size != build_icons.CANVAS:
                wrong.append(f"{path.name}: canvas {im.width}x{im.height}")
                continue
            # The body, not its baked shadow, which is at most half opaque.
            box = im.getchannel("A").point(lambda v: 255 if v > 160 else 0).getbbox()
        kind = build_icons.vehicle_kind(path.name)
        length, want = box[2] - box[0], build_icons.LENGTH_PX[kind]
        if abs(length - want) > 2:
            wrong.append(f"{path.name}: {length}px long, a {kind} is {want}px")
        if abs((box[0] + box[2]) / 2 - build_icons.CANVAS[0] / 2) > 2:
            wrong.append(f"{path.name}: off centre ({box[0]}..{box[2]})")
    assert not wrong, "; ".join(wrong) + ". Run scripts/build_icons.py."


def test_served_icons_are_small_enough_to_ship():
    """Twelve icons load before the first bus appears; the whole set should cost
    less than a single photograph."""
    total = sum(p.stat().st_size for p in _served_icons())
    assert total < 120 * 1024, (
        f"served icons total {total/1024:.0f} KB — the build produces about 45 KB")


# ── representatives.json ────────────────────────────────────
#
# Who to write to about an objective. Schema only, not values: the people
# change at every election, and a test that pinned names would fail on a
# correct rebuild. What must never change is that every published address is
# traceable — a councillor's email shown without a source is a claim this site
# cannot stand behind, and a resident emailing a stranger is worse than a
# resident emailing nobody.


def _representatives():
    return json.loads((DATA_DIR / "representatives.json").read_text())


# Bodies the frontend's BODY_AREA table knows how to resolve a postcode for.
# An area filed under anything else is unreachable from the UI.
REPRESENTATIVE_BODIES = {"WSCC", "ESCC", "ADUR_WORTHING", "BHCC"}


def test_representatives_are_keyed_by_ons_area_code():
    """postcodes.io returns codes.ced / codes.admin_ward; these are those codes.

    Keyed on codes rather than names on purpose — council directories and ONS
    spell the same ward differently ("Buckingham Ward, Shoreham-by-Sea" against
    "Buckingham"), and the join is done once at build time where a mismatch is
    a build error rather than a resident emailing nobody.
    """
    areas = _representatives()["areas"]
    assert areas, "no areas — the file would render the feature dead"
    for code in areas:
        assert re.fullmatch(r"E(05|58)\d{6}", code), (
            f"{code!r} is not an ONS ward (E05…) or electoral division (E58…) code, "
            "so no postcode lookup can ever match it"
        )


def test_every_representative_has_a_working_address():
    areas = _representatives()["areas"]
    for code, area in areas.items():
        assert area["body"] in REPRESENTATIVE_BODIES, (
            f"{code}: body {area['body']!r} is not one the frontend can resolve"
        )
        assert area.get("name"), f"{code}: no area name to show the reader"
        assert area.get("council"), f"{code}: no council named"
        assert area.get("members"), f"{code}: listed with no councillors at all"
        for m in area["members"]:
            assert m.get("name"), f"{code}: a member with no name"
            assert re.fullmatch(r"[^@\s]+@[^@\s]+\.[a-z.]+", m.get("email", "")), (
                f"{code}: {m.get('name')!r} has no usable email address"
            )


def test_every_representative_is_traceable_and_dated():
    """Provenance, the same contract every other curated file here carries.

    `checked_on` is shown to the reader next to the address, because these go
    stale at every election and a silently outdated address looks identical to
    a current one.
    """
    doc = _representatives()
    for code, area in doc["areas"].items():
        assert area.get("source_url", "").startswith("https://"), (
            f"{code}: no source to check the addresses against"
        )
        checked = date.fromisoformat(area["checked_on"])
        assert checked <= date.today(), f"{code}: checked_on is in the future"
    assert doc.get("geography", {}).get("attribution"), (
        "the ONS geography this is keyed on is Open Government Licence data, "
        "which requires attribution"
    )


def test_representative_emails_are_official_council_addresses():
    """No personal addresses, and nothing derived from a name pattern.

    Every address here comes out of the council's own published directory. A
    domain outside the council's is either a personal address that should not
    be republished, or a sign the build script matched the wrong thing.
    """
    allowed = {
        "WSCC": {"westsussex.gov.uk"},
        "ESCC": {"eastsussex.gov.uk"},
        "ADUR_WORTHING": {"adur.gov.uk", "worthing.gov.uk"},
        "BHCC": {"brighton-hove.gov.uk"},
    }
    for code, area in _representatives()["areas"].items():
        for m in area["members"]:
            domain = m["email"].rsplit("@", 1)[-1].lower()
            assert domain in allowed[area["body"]], (
                f"{code}: {m['email']} is not an official {area['body']} address"
            )


# ── Quoted figures stay tied to the generated ones ──────────

def test_objective_prose_matches_the_evidence_it_cites():
    """Objectives hardcode numbers that a weekly job recomputes elsewhere.

    Only `boundary_evidence.json` is rebuilt by the timetable workflow;
    nothing updates or invalidates the prose that quotes it, and that prose is
    copied verbatim into letters to elected representatives. So each quoted
    figure names the generated claim it came from, and this asserts the two
    still agree — the drift is what would otherwise be invisible.
    """
    import json
    from pathlib import Path

    root = Path(__file__).resolve().parent.parent
    evidence = json.loads((root / "data" / "boundary_evidence.json").read_text())
    objectives = json.loads((root / "data" / "objectives.json").read_text())
    items = objectives if isinstance(objectives, list) else objectives["objectives"]

    checked = 0
    drifted = []
    for obj in items:
        for claim in obj.get("evidence_claims", []):
            assert claim["source"] == "boundary_evidence.json", claim
            node = evidence
            for part in claim["path"].split("."):
                assert part in node, f"{obj['id']}: no {claim['path']} in the evidence"
                node = node[part]
            # Every drifted figure, not merely the first.
            #
            # This runs inside the weekly timetable build and refuses to publish
            # while it fails, so reporting one number at a time turned a routine
            # data refresh into four separate fifteen-minute rebuilds to
            # discover four numbers. The temptation at that point is to switch
            # the check off, and then the prose drifts unwatched — which is the
            # one thing it exists to prevent. check_published.py reaches the
            # same conclusion in its own words: stopping at the first failure
            # turns a data check into a guessing game about how many more there
            # are, and the count is itself the finding.
            # The figure is bound to the words around it (`phrase`): with the
            # number alone, swapping two of them kept both in the text and
            # every check green.
            phrase = claim.get("phrase") or ""
            if str(node) != claim["quoted"]:
                drifted.append(f"{obj['id']}: {claim['path']} — prose quotes "
                               f"{claim['quoted']}, evidence now says {node}")
            elif not phrase or claim["quoted"] not in phrase:
                drifted.append(f"{obj['id']}: {claim['path']} names no phrase holding {claim['quoted']}")
            elif phrase not in obj["description"]:
                drifted.append(f"{obj['id']}: claims {claim['quoted']} for "
                               f"{claim['path']} but the description no longer "
                               f"says \"{phrase}\"")
            checked += 1

    assert not drifted, (
        f"{len(drifted)} of {checked} quoted figures have drifted from the "
        "generated evidence. Update data/objectives.json — both the `quoted` "
        "value and the sentence in `description` that repeats it:\n  "
        + "\n  ".join(drifted))
    assert checked, "no objective binds a figure to the generated evidence"


def test_every_bound_claim_carries_its_unit():
    """A number with no denominator is not evidence. 32.8 what, over what?"""
    import json
    from pathlib import Path

    root = Path(__file__).resolve().parent.parent
    objectives = json.loads((root / "data" / "objectives.json").read_text())
    items = objectives if isinstance(objectives, list) else objectives["objectives"]
    for obj in items:
        for claim in obj.get("evidence_claims", []):
            assert claim.get("unit"), f"{obj['id']}: {claim['path']} has no unit"


# ── Asset provenance is recorded, not assumed ───────────────

def test_a_published_image_has_a_credit_or_an_admitted_gap():
    """Two update photographs shipped with an empty `credit` field.

    Requiring a credit outright would have meant either removing them or
    inventing an attribution, and an invented one is worse than a missing one.
    So the rule is that provenance must be *recorded*: a real credit, or an
    explicit admission that nobody knows. An empty string is neither.
    """
    import json
    from pathlib import Path

    root = Path(__file__).resolve().parent.parent
    updates = json.loads((root / "data" / "updates.json").read_text())
    items = updates if isinstance(updates, list) else updates["updates"]

    for entry in items:
        for img in ([entry["image"]] if isinstance(entry.get("image"), dict)
                    else entry.get("images") or []):
            credited = str(img.get("credit") or "").strip()
            admitted = img.get("credit_status") == "unconfirmed"
            # The owner can vouch for a photograph whose source they never
            # noted, but only on the record: who confirmed it, and when.
            vouched = (img.get("credit_status") == "owner_confirmed"
                       and str(img.get("credit_note") or "").strip())
            assert credited or admitted or vouched, (
                f"{entry['id']}: {img.get('src')} has neither a credit, an "
                f"explicit credit_status of 'unconfirmed', nor an "
                f"'owner_confirmed' status with a credit_note")


def test_the_asset_register_and_notices_exist():
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    for name in ("docs/ASSET_RIGHTS.md", "THIRD_PARTY_NOTICES.md"):
        assert (root / name).exists(), f"{name} is missing"


# ── Sharing metadata ────────────────────────────────────────

def test_the_page_can_be_shared_without_becoming_a_bare_url():
    """The site is meant to be pasted into emails and local groups. It had no
    canonical link and no Open Graph tags at all, and its title still
    described a live tracker for a differently-named product."""
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    html = (root / "index.html").read_text()

    for needle in ('rel="canonical"', 'property="og:title"',
                   'property="og:description"', 'property="og:image"',
                   'name="twitter:card"'):
        assert needle in html, f"index.html is missing {needle}"
    assert "Worthing Brighton Bus" in html.split("</title>")[0], \
        "the title does not name the product the site actually is"


def test_the_preview_image_exists():
    """A social preview pointing at a missing file is worse than none."""
    import re
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    html = (root / "index.html").read_text()
    m = re.search(r'property="og:image" content="[^"]*?/([^"/]+)"', html)
    assert m, "no og:image tag"
    assert (root / "brand" / m.group(1)).exists(), \
        f"og:image points at brand/{m.group(1)}, which does not exist"


SHARED_PAGES = ("index.html", "figures.html", "about.html", "tour.html", "compare.html", "corrections.html")


def test_every_page_people_share_unfurls_with_a_preview():
    """The forum posts link the figures, the tour and the comparison as well
    as the map (17 December 2026). A page without Open Graph tags unfurls as
    a bare address, and a large preview card needs an image at least 1200
    pixels wide or the sites that show it fall back to a thumbnail."""
    import re
    import struct
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    for name in SHARED_PAGES:
        html = (root / name).read_text()
        for needle in ('property="og:title"', 'property="og:description"', 'property="og:url"',
                       'property="og:image"', 'name="twitter:card"'):
            assert needle in html, f"{name} is missing {needle}"
        m = re.search(r'property="og:image" content="https://worthingbrightonbus\.co\.uk/([^"]+)"', html)
        assert m, f"{name}: og:image is not an absolute address on the site"
        image = root / m.group(1)
        assert image.exists(), f"{name}: og:image points at {m.group(1)}, which does not exist"
        if 'content="summary_large_image"' in html:
            head = image.read_bytes()[:24]
            assert head[:8] == b"\x89PNG\r\n\x1a\n", f"{name}: the large preview is not a PNG"
            width, height = struct.unpack(">II", head[16:24])
            assert width >= 1200 and height >= 600, f"{name}: a large preview of {width}x{height} is too small"


def test_the_comparison_file_says_what_each_figure_divides_and_when():
    """compare.html (17 December 2026) puts derived figures side by side, so
    each carries its unit, what it counts and divides by, its method, and the
    week, and the file says which way each known bias runs. Built by scripts/build_comparisons.py
    from the Sussex ward figures in the same run as Route view's ward cards, so
    all three describe the same week."""
    import json
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    doc = json.loads((root / "data/comparisons.json").read_text())
    loc = json.loads((root / "data/localities.json").read_text())
    sussex = json.loads((root / "data/regional/ward_buses_sussex.json").read_text())
    for key in ("generated_on", "as_of", "data_version", "caveats", "measures", "areas"):
        assert doc.get(key), f"comparisons.json lacks {key}"
    assert doc["measured_week"]["monday"] == sussex["measured_week"]["monday"] == loc["measured_week"]["monday"], \
        "comparisons.json, the Sussex ward figures and the ward cards describe different weeks"
    # as_of is when the figures were worked out, never a future service day.
    assert doc["as_of"] == doc["generated_on"], "as_of is the build date; the week is measured_week"
    assert all(c.get("text") and c.get("direction") for c in doc["caveats"]), \
        "a caveat that does not say which way its bias runs"
    by_level = {}
    for m in doc["measures"]:
        for key in ("id", "label", "unit", "method", "kind", "source", "levels"):
            assert m.get(key), f"measure {m.get('id')} lacks {key}"
        assert m["kind"] in ("number", "percent", "time"), m["id"]
        if m["kind"] != "time":
            assert m.get("numerator"), f"{m['id']} does not say what it counts"
        for level in m["levels"]:
            by_level.setdefault(level, set()).add(m["id"])
    codes = set(sussex["wards"])
    for a in doc["areas"]:
        assert a["level"] in ("ward", "district", "council", "comparator"), a["id"]
        assert set(a["values"]) == by_level[a["level"]], f"{a['id']} has values for a different set of measures"
        if a["level"] in ("ward", "district"):
            assert a["wards"] >= 1, a["id"]
        if a["level"] == "ward":
            assert a["id"] in codes, f"{a['id']} is not a ward in data/regional/ward_buses_sussex.json"



def test_the_dft_bus_statistics_say_where_they_came_from():
    """data/dft_bus_by_authority.json (scripts/fetch_dft_bus_stats.py): DfT's
    published figures, with the page, the licence, each file's hash and the
    date they were read, and the like-for-like caveat stated."""
    import json
    import re
    from datetime import date
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    doc = json.loads((root / "data/dft_bus_by_authority.json").read_text())
    src = doc["source"]
    assert src["source_url"].startswith("https://www.gov.uk/") and "Open Government Licence" in src["licence"]
    for f in src["files"]:
        assert f["url"].startswith("https://assets.publishing.service.gov.uk/") and re.fullmatch(r"[0-9a-f]{64}", f["sha256"])
    date.fromisoformat(doc["checked_on"])
    assert re.fullmatch(r"year ending March \d{4}", doc["year"])
    assert any("city and a county" in c for c in doc["caveats"]), "say a city and a county are not alike"
    assert {a["level"] for a in doc["areas"]} == {"council", "comparator"}
    for a in doc["areas"]:
        assert re.fullmatch(r"E\d{8}", a["code"]) and a["name"]
        assert all(v > 0 for v in a["journeys_per_head"].values()) and "2020" in a["journeys_per_head"]
        assert a["journeys_millions"] > 0 and a["vehicle_miles_millions"] > 0 and 0 <= a["supported_share"] <= 1


def test_the_sussex_stop_lists_are_whole_placed_and_small():
    """data/stop_report/stops/*.json (scripts/regional/build_stops.py): one file
    per ATCO area, every row in the order of 'fields', nearly every stop placed
    in a Sussex district, and each file small enough for a phone."""
    import gzip
    import json
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent / "data" / "stop_report" / "stops"
    districts = {"Adur", "Arun", "Chichester", "Crawley", "Horsham", "Mid Sussex", "Worthing",
                 "Brighton and Hove", "Eastbourne", "Hastings", "Lewes", "Rother", "Wealden"}
    for prefix, area in (("440", "West Sussex"), ("149", "Brighton & Hove"), ("140", "East Sussex")):
        path = root / f"{prefix}.json"
        doc = json.loads(path.read_text())
        assert doc["area"] == area and doc["atco_prefix"] == prefix and doc["source"]["licence"]
        fields = doc["fields"]
        assert fields[:3] == ["atco", "naptan", "name"] and len(fields) == 13
        rows = doc["stops"]
        assert len(rows) > 500, f"{area}: only {len(rows)} stops"
        assert all(len(r) == len(fields) and r[0].startswith(prefix) for r in rows)
        d = fields.index("district")
        assert all(r[d] in districts | {""} for r in rows)
        assert sum(1 for r in rows if r[d]) >= 0.99 * len(rows), f"{area}: too many stops outside every district"
        ops = fields.index("operators")
        assert all(0 <= i < len(doc["operators"]) for r in rows for i in r[ops])
        assert len(gzip.compress(path.read_bytes())) < 250_000, f"{area}: over 250 KB compressed"

def test_stop_report_says_where_every_address_came_from():
    """Stop Report sends people's reports to the
    address these files name, so every address carries the page it was read
    from and the date, every rule names a part the app offers, and every
    contact a rule points at exists. Schema only: whether an address has gone
    stale is a separate monthly check, never one that can hold up the weekly
    timetable."""
    import json
    import re
    from datetime import date
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent / "data" / "stop_report"
    contacts = json.loads((root / "contacts.json").read_text())
    rules = json.loads((root / "responsibility.json").read_text())
    elements = json.loads((root / "elements.json").read_text())
    templates = json.loads((root / "templates.json").read_text())

    ids = set()
    for c in contacts["contacts"]:
        for key in ("id", "name", "type", "topic", "source_url", "checked_on", "notes"):
            assert c.get(key), f"contact {c.get('id')} lacks {key}"
        assert c["id"] not in ids, f"contact {c['id']} twice"
        ids.add(c["id"])
        assert c["source_url"].startswith("https://"), c["id"]
        date.fromisoformat(c["checked_on"])
        assert isinstance(c.get("verified"), bool), f"{c['id']}: say whether it was read on the body's own page"
        assert c.get("email") or c.get("phone") or c.get("web_form"), f"{c['id']} gives no way to reach anyone"
        if c.get("email"):
            assert re.fullmatch(r"[^@\s]+@[^@\s]+\.[a-z]{2,}", c["email"]), c["id"]

    offered = {e["id"] for e in elements["faults"]} | {r["id"] for r in elements["requests"]} | {"hard_standing"}
    for area in rules["areas"]:
        assert area["source_url"].startswith("https://") and area.get("checked_on"), area["area"]
        date.fromisoformat(area["checked_on"])
        for r in area["rules"]:
            assert r["element"] in offered, f"{area['area']}: rule for {r['element']}, a part the app does not offer"
            assert r["contact"] is None or r["contact"] in ids, f"{area['area']}: {r['element']} points at a missing contact"
            assert r["contact"] or r["fallback"] or r["party_type"] == "operator", \
                f"{area['area']}: {r['element']} reaches nobody"
            assert r.get("also_to") in (None, "operator") or r["also_to"] in ids, \
                f"{area['area']}: {r['element']} also goes to a missing contact"
            assert r.get("fallback") in (None, "district"), f"{area['area']}: {r['element']}'s fallback is unknown"
        for district, cid in (area.get("district_contacts") or {}).items():
            assert cid in ids, f"{area['area']}: {district}'s contact {cid} is missing"
        assert area.get("emergency_contact") in (None, *ids), f"{area['area']}: emergency contact is missing"

    # The reporter describes the problem in their own words; the questions
    # only decide who gets it, and the starter phrases and ticks only help.
    q = elements["questions"]
    assert q.get("danger", {}).get("ask") and q.get("parts", {}).get("ask"), "the two routing questions"
    groups = elements.get("groups") or {}
    for e in elements["faults"]:
        assert isinstance(e.get("suggestions"), list), f"{e['id']}: starter phrases, even if none"
        assert e["id"] == "other" or e["suggestions"], f"{e['id']} offers no starter phrase"
        assert all(x.endswith(".") for x in e["suggestions"]), f"{e['id']}: phrases are whole sentences"
        assert e.get("group") is None or (e["group"] in groups and groups[e["group"]].get("ask")), e["id"]
    assert elements["ticks"] and all(t.endswith(".") for t in elements["ticks"])
    body = "\n".join(templates["body"])
    for needle in ("{atco_code}", "{description}", "{parts}", "does not keep a copy"):
        assert needle in templates["subject"] + body, f"the email template lacks {needle}"
    assert "numbered" in templates["photos_line"], "photos are numbered, so the words can point at one"


def test_the_about_page_answers_the_questions_a_reader_would_ask():
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    page = root / "about.html"
    assert page.exists(), "there is no About page"
    text = page.read_text()

    assert "independent" in text.lower()
    assert "Accessibility" in text
    for page_link in ('href="privacy.html"', 'href="terms.html"'):
        assert page_link in text, f"the About page does not link to {page_link}"
    assert "privacy@worthingbrightonbus.co.uk" in text, "no private route to ask for removal"

    # What the About page used to carry now lives on the privacy notice.
    privacy = " ".join((root / "privacy.html").read_text().split())
    for topic in ("postcode", "two days", "private", "removal", "Information Commissioner"):
        assert topic in privacy, f"the privacy notice does not cover {topic}"


def test_proposal_lines_pass_through_their_stops_without_looping():
    """A proposal's drawn line and its stops have to describe the same route.

    The N2 was supplied with poles chosen by clicking a map, and at eight stops
    the click landed on the pole across the road. On a dual carriageway or a
    one-way street that sends the drawn line round the block to reach the wrong
    kerb and back, and the proposal reads as a route no bus would take. The
    stops are now picked from the poles real buses link in order, and the line
    follows real bus paths; this keeps the two in step when either is edited.
    """
    import math

    def hav(a, b):
        r = 6371000
        p1, p2 = math.radians(a[0]), math.radians(b[0])
        dp, dl = p2 - p1, math.radians(b[1] - a[1])
        return 2 * r * math.asin(math.sqrt(math.sin(dp / 2) ** 2
                                           + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2))

    for p in _load("proposals.json")["proposals"]:
        lines = p.get("polylines") or ([p["polyline"]] if p.get("polyline") else [])
        points = [pt for line in lines for pt in line]
        stops = p.get("stops") or []
        if not points or len(stops) < 2:
            continue
        for s in stops:
            gap = min(hav((s["lat"], s["lon"]), q) for q in points)
            assert gap <= 60, (
                f"proposals.json: '{p['id']}' stop {s['name']} is {gap:.0f} m from its own line")
        drawn = sum(hav(l[i], l[i + 1]) for l in lines for i in range(len(l) - 1))
        chain = sum(hav((stops[i]["lat"], stops[i]["lon"]), (stops[i + 1]["lat"], stops[i + 1]["lon"]))
                    for i in range(len(stops) - 1))
        assert drawn <= 2.0 * chain, (
            f"proposals.json: '{p['id']}' draws {drawn / 1000:.1f} km for a {chain / 1000:.1f} km "
            f"chain of stops, which is a loop round the block, not a route")


def test_stop_details_cover_the_stop_list_and_cite_naptan():
    """data/stop_details.json: where each stop is, from NaPTAN, for every stop."""
    details = json.loads((DATA_DIR / "stop_details.json").read_text())
    stops = json.loads((DATA_DIR / "stops.json").read_text())["stops"]
    assert details["source_url"].startswith("https://naptan.api.dft.gov.uk/")
    date.fromisoformat(details["checked_on"])
    assert details["fields"] == ["indicator", "street", "landmark", "bearing", "kind"]
    atcos = {s["atco_code"] for s in stops}
    assert len(set(details["stops"]) & atcos) >= 0.9 * len(atcos), \
        "most stops would open with no letter, street or landmark"
    for atco, row in details["stops"].items():
        # A fifth entry only for a stop that is not an ordinary marked pole.
        assert isinstance(row, list) and len(row) in (4, 5) and all(isinstance(v, str) for v in row), atco
        assert row[3] in {"", "N", "NE", "E", "SE", "S", "SW", "W", "NW"}, (atco, row[3])
        assert len(row) == 4 or row[4] in {"unmarked", "hail_and_ride", "flexible"}, (atco, row)


def test_stop_details_builder_reads_naptan_csv():
    import sys as _sys
    _sys.path.insert(0, str(ROOT / "scripts"))
    import build_stop_details as bsd
    csv_text = ("ATCOCode,Indicator,Street,Landmark,Bearing,BusStopType\n"
                "4400AD0204,Stop D,High Street,Boots,E,MKD\n"
                "4400WO0999,o/s,Lane,Farm,N,HAR\n")
    parsed = bsd.parse_naptan(csv_text)
    assert parsed == {"4400AD0204": ["Stop D", "High Street", "Boots", "E"],
                      "4400WO0999": ["o/s", "Lane", "Farm", "N", "hail_and_ride"]}
    out = bsd.build([{"atco_code": "4400AD0204"}, {"atco_code": "MISSING"}], parsed)
    assert out["count"] == 1 and "MISSING" not in out["stops"]


def test_cashless_services_are_cited():
    """A route that takes no cash turns someone with coins away at the door, so
    the claim carries its source and the date it was checked, like any fare."""
    entries = _load("ticket_zones.json")["fares_meta"].get("cashless_services", [])
    assert isinstance(entries, list)
    for e in entries:
        assert _nonempty_str(e.get("operator")), e
        assert isinstance(e.get("services"), list) and e["services"], e
        assert all(_nonempty_str(s) and s == s.upper() for s in e["services"]), e
        assert _nonempty_str(e.get("note")), e
        assert str(e.get("source_url", "")).startswith("https://"), e
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(e.get("checked_on", ""))), e


def test_stop_osm_carries_its_licence_and_only_known_values():
    """data/stop_osm.json is a derived OpenStreetMap database: ODbL, credited,
    and every value one the stop panel has words for."""
    path = DATA_DIR / "stop_osm.json"
    if not path.exists():
        pytest.skip("stop_osm.json not built yet")
    data = json.loads(path.read_text())
    assert data.get("licence") == "ODbL-1.0"
    assert "OpenStreetMap contributors" in data.get("source", "")
    assert str(data.get("licence_url", "")).startswith("https://")
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", data.get("generated_on", ""))
    import sys as _sys
    _sys.path.insert(0, str(ROOT / "scripts"))
    import build_stop_osm
    for atco, facts in data["stops"].items():
        assert isinstance(facts.get("id"), int), atco
        for key, value in facts.items():
            if key in ("id", "check_date"):
                continue
            # Where a fact came from, and a kerb's measured height.
            if key in ("kerb_nearby", "way"):
                assert value is True, (atco, key, value)
                continue
            if key == "kerb_height_cm":
                assert isinstance(value, int) and 0 <= value <= 60, (atco, key, value)
                continue
            assert value in build_stop_osm.KEEP.get(key, ()), (atco, key, value)


# West Sussex's reply to FOI/13765. The Network Updates article on it quotes
# figures worked out from the reply: display spending per resident, the share
# of route support crossing into Brighton & Hove, and what the reply leaves
# unaccounted for. They live in data/foi_wscc_13765.json with their inputs,
# sources, method and caveats, and are checked here against both, so the prose
# and the data cannot drift apart.
FOI_ARTICLE = "foi-west-sussex-reply-bus-funding"


def _foi():
    import sys as _sys
    _sys.path.insert(0, str(ROOT / "scripts"))
    import build_foi_figures
    return _load("foi_wscc_13765.json"), build_foi_figures


def test_foi_figures_carry_their_provenance():
    data, _ = _foi()
    for field in ("id", "headline", "as_of"):
        assert _nonempty_str(data.get(field)), f"foi_wscc_13765.json needs a '{field}'"
    date.fromisoformat(data["as_of"])

    version = data.get("data_version") or {}
    for field in ("source", "artefact", "sha256"):
        assert _nonempty_str(version.get(field)), (
            f"foi_wscc_13765.json: data_version needs '{field}'")

    method = data.get("method") or {}
    for field in ("summary", "denominator", "script"):
        assert _nonempty_str(method.get(field)), f"foi_wscc_13765.json: method needs '{field}'"
    assert isinstance(method.get("steps"), list) and method["steps"]
    assert (ROOT / method["script"]).exists(), f"{method['script']} is not in the repo"

    for name, block in data["inputs"].items():
        assert str(block.get("source_url", "")).startswith("https://"), (
            f"foi_wscc_13765.json: input '{name}' needs a source_url")
        date.fromisoformat(block.get("checked_on", ""))

    directions = {"understates", "overstates", "unknown"}
    caveats = data.get("caveats")
    assert isinstance(caveats, list) and caveats, "foi_wscc_13765.json needs 'caveats'"
    for c in caveats:
        assert _nonempty_str(c.get("text")) and c.get("direction") in directions, c
    # Direction is relative to Adur's shortfall. The caveat that could make it
    # smaller than it looks is the one that earns the rest.
    assert any(c["direction"] == "overstates" for c in caveats), (
        "foi_wscc_13765.json states no caveat that works against its own conclusion")


def test_foi_figures_are_worked_out_from_their_inputs():
    data, build = _foi()
    inputs = data["inputs"]
    pop = inputs["population"]
    assert sum(pop["values"].values()) == pop["stated_total"], (
        "the districts must add up to the county total the ONS gives")
    assert set(pop["values"]) == set(inputs["rtpi_by_district"]["values"]), (
        "every district needs both a population and a display figure")
    routes = inputs["route_support"]["routes"]
    assert len(routes) == 24, "the council's spreadsheet has 24 entries"
    assert sorted(r["service"] for r in routes if r["cross_boundary"]) == ["17", "270", "273", "N700"]
    assert data["figures"] == build.compute(inputs), (
        "stale figures: run python scripts/build_foi_figures.py")


def test_the_foi_article_quotes_the_figures_as_worked_out():
    data, _ = _foi()
    f = data["figures"]
    article = next((u for u in _load("updates.json")["updates"] if u["id"] == FOI_ARTICLE), None)
    assert article, f"updates.json has no '{FOI_ARTICLE}' article"
    text = article["summary"] + "\n" + article["body"]

    per = f["rtpi_per_resident"]
    millions = lambda v: f"£{v / 1e6:.2f} million"
    pounds = lambda v: f"£{round(v):,}"
    capital = data["inputs"]["capital"]["values"]
    population = data["inputs"]["population"]
    quoted = [
        *(f"£{per[d]:.2f}" for d in ("Adur", "Worthing", "Crawley")),
        f"£{f['rtpi_per_resident_county']:.2f}",
        pounds(data["inputs"]["rtpi_by_district"]["values"]["Adur"]),
        millions(f["rtpi_total"]),
        f"{f['adur_share_of_residents_pct']}%", f"{f['adur_share_of_rtpi_pct']}%",
        f"{f['route_support_entries']} entries", millions(f["route_support_total"]),
        pounds(f["cross_boundary_total"]), f"{f['cross_boundary_pct']}%", pounds(f["n700_total"]),
        millions(f["capital_total"]), *(millions(v) for v in capital.values()),
        millions(f["reply_total"]), millions(f["awards_total"]), millions(f["unaccounted"]),
        f"{population['values']['Adur']:,}", f"{population['values']['Worthing']:,}",
        f"{population['stated_total']:,}",
    ]
    missing = [q for q in quoted if q not in text]
    assert not missing, f"the article does not quote these as worked out: {missing}"

    # Its comparative claims, checked rather than trusted.
    assert per["Adur"] < per["Worthing"] / 2, "the summary says Adur got under half Worthing's figure"
    below = sorted(d for d in per if per[d] < per["Adur"])
    assert below == ["Crawley"], f"the article says only Crawley got less per resident, not {below}"
    assert f["cross_boundary_serving_adur"] == ["N700"], (
        "the article says the N700 is the only route into Brighton & Hove serving Adur")


def test_coach_wheelchair_terms_are_in_the_operators_own_words_with_a_date():
    """data/operator_access.json: what National Express and FlixBus say about
    travelling with a wheelchair, shown at their stops and in the Bus tab. A
    passenger plans a journey on it, so each says where it came from and when."""
    doc = _load("operator_access.json")
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", doc["checked_on"])
    assert set(doc["operators"]) <= {"NATX", "FLIX"}, "only coach operators' terms are kept here"
    for noc, op in doc["operators"].items():
        assert _nonempty_str(op.get("name")) and _nonempty_str(op.get("summary")), noc
        assert "\u2014" not in op["summary"] + op.get("contact", ""), noc
        for key in ("source_url", "contact_url"):
            assert str(op.get(key, "")).startswith("https://"), (noc, key)
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", op["checked_on"]), noc


def test_station_step_free_access_is_national_rails_category_for_every_station():
    """data/station_access.json: each station's step-free category from its
    National Rail page, shown on the station's board."""
    doc = _load("station_access.json")
    crs = {s["crs"] for s in _load("rail_stations.json")["stations"]}
    assert set(doc["stations"]) == crs, "a station on the map has no step-free category, or one not on the map has"
    assert set(doc["categories"]) == {"A", "B1", "B2", "B3", "C"}
    for code, st in doc["stations"].items():
        assert st["category"] in doc["categories"], code
        assert st["source_url"].startswith("https://www.nationalrail.co.uk/stations/"), code
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", st["checked_on"]), code
        assert _nonempty_str(st.get("platforms")), code


def test_what_the_law_requires_of_a_local_bus_is_cited_and_dated():
    b = _load("operator_access.json")["buses"]
    for key in ("wheelchair", "announcements"):
        assert _nonempty_str(b.get(key)) and "\u2014" not in b[key], key
        assert str(b.get(f"{key}_source_url", "")).startswith("https://www.gov.uk/"), key
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", b["checked_on"])


def test_timetable_corrections_carry_their_evidence():
    """Each correction to BODS's calendars (scripts/timetable_corrections.py)
    overrides a published fact, so it carries what evidence-provenance asks:
    what it says, the evidence, the caveats, a source, the feed it was checked
    against and when, and the last day it can matter. The explanation a board
    links to must be in the tree."""
    entries = _load("timetable_corrections.json")["corrections"]
    _assert_unique_ids(entries, "timetable_corrections.json")
    for e in entries:
        assert e["kind"] in ("move_exception", "restore_only_day", "drop_overlap_duplicates",
                             "run_like", "notice", "no_service", "add_journeys"), e["id"]
        for key in ("summary", "evidence", "data_version"):
            assert _nonempty_str(e.get(key)) and "\u2014" not in e[key], (e["id"], key)
        assert e["caveats"] and all(_nonempty_str(c) for c in e["caveats"]), e["id"]
        assert str(e["source_url"]).startswith("https://"), e["id"]
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", e["checked_on"]), e["id"]
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", e["expires"]), e["id"]
        if e["kind"] in ("run_like", "notice"):
            # An operator's own page says how it runs the day: the operator, the day, the
            # day it is measured against, and how empty the data must be for it to apply.
            assert re.fullmatch(r"[A-Z]{4}", e["noc"]) and 0 < e["max_share"] < 1, e["id"]
            dates = [e["date"], e["like_date"], *([e["instead_of"]] if "instead_of" in e else [])]
            for bus in e.get("last_buses", []):
                assert re.fullmatch(r"\d{2}:\d{2}", bus["time"]) and bus["route"] and bus["from"], e["id"]
                assert ("ends_at" in bus) == ("headsign" in bus), f"{e['id']}: a bus that stops short says where"
        elif e["kind"] == "no_service":
            assert re.fullmatch(r"[A-Z]{4}", e["noc"]), e["id"]
            dates = [*e["dates"], e["like_date"]]
        elif e["kind"] == "add_journeys":
            # A timetable copied from the operator's site: each sheet says where it is from,
            # and every row is a named stop with a time or a dash for every journey.
            assert re.fullmatch(r"[A-Z]{4}", e["noc"]) and e["sheets"], e["id"]
            dates = [e["date"]]
            for sheet in e["sheets"]:
                assert sheet["route"] and sheet["route_id"] and sheet["source_url"].startswith("https://"), e["id"]
                for call in sheet["calls"]:
                    assert call["stop"] and _nonempty_str(call["name"]), (e["id"], sheet["route"])
                    assert re.fullmatch(r"(\d\d:\d\d|-)( (\d\d:\d\d|-))*", call["times"]), (e["id"], call["name"])
        else:
            dates = e["dates"] if e["kind"] == "restore_only_day" else [e["from_date"], e["to_date"]]
        assert dates and all(re.fullmatch(r"20\d{6}", d) for d in dates), e["id"]
        if e["kind"] == "move_exception":
            assert {"pair_date", "min_calendars", "min_ratio"} <= set(e["signature"]), e["id"]
        prefix = "https://github.com/dennislemennace/adur-worthing-bus/blob/main/"
        assert e["url"].startswith(prefix), e["id"]
        doc = e["url"][len(prefix):]
        assert (ROOT / doc).exists(), f"{e['id']} links to {doc}, which is not in the tree"


def test_destination_names_fit_their_lengths_and_say_whether_reviewed():
    """data/destination_names.json (scripts/build_destination_names.py): each
    destination in five lengths, each within its limit, one entry per
    operator and headsign. Drafts carry reviewed: false and are not shown."""
    doc = _load("destination_names.json")
    assert str(doc["source_url"]).startswith("https://")
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", doc["checked_on"])
    limits = doc["limits"]
    assert limits == {"max20": 20, "max10": 10, "max4": 4}
    seen = set()
    for e in doc["names"]:
        key = (e["operator"], e["headsign"])
        assert key not in seen, f"two entries for {key}"
        seen.add(key)
        assert isinstance(e["reviewed"], bool), key
        for form in ("full_with_stop", "full", "max20", "max10"):
            assert _nonempty_str(e.get(form)), (key, form)
        assert isinstance(e.get("max4"), str), key
        for form, limit in limits.items():
            assert len(e[form]) <= limit, f"{key}: {form} {e[form]!r} is over {limit} characters"


def test_an_end_measured_from_the_buses_carries_its_evidence():
    """evidence-provenance: an end date we measured ourselves ships with its
    method, inputs, build and caveats (review, 28 November 2026: the
    Western Road ends cited mutable file names and no counts)."""
    doc = _load("analysis_exclusions.json")
    items = doc["exclusions"] if isinstance(doc, dict) else doc
    measured = [e for e in items if "end_measured" in e]
    assert measured, "no measured end to check: the test has nothing to hold"
    for e in measured:
        ev = e.get("end_evidence")
        assert isinstance(ev, dict), f"{e['id']}: end_measured with no end_evidence"
        for field in ("method", "results", "manifest"):
            assert (ROOT / ev[field]).is_file(), f"{e['id']}: {field} {ev[field]} is not in the tree"
        assert ev["data_version"] and all(str(v).startswith("timetable.sqlite sha256:") for v in ev["data_version"])
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", ev["as_of"])
        assert ev["caveats"] and all(_nonempty_str(c) for c in ev["caveats"])
        manifest = json.loads((ROOT / ev["manifest"]).read_text(encoding="utf-8"))
        assert all(re.fullmatch(r"[0-9a-f]{64}", i["sha256"]) for i in manifest["inputs"])
        assert sorted({i["data_version"] for i in manifest["inputs"]}) == sorted(ev["data_version"]), \
            f"{e['id']}: the builds named differ from the inputs'"


def test_the_sussex_ward_figures_say_how_and_for_which_week():
    """data/regional/ward_buses_sussex.json (scripts/regional/build_ward_buses.py)
    is where every ward's bus figures come from, for Route view's cards and
    compare.html alike: it names its week, method, caveats and network, and
    each ward lists the stops it counted."""
    import json
    import re
    from datetime import date
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    doc = json.loads((root / "data/regional/ward_buses_sussex.json").read_text())
    for key in ("generated_on", "measured_week", "method", "caveats", "wards"):
        assert doc.get(key), f"ward_buses_sussex.json lacks {key}"
    week = {d: date.fromisoformat(v) for d, v in doc["measured_week"].items()}
    assert [week[d].weekday() for d in ("monday", "saturday", "sunday")] == [0, 5, 6]
    assert "network" in (doc.get("data_version") or {}), "say which build of the Sussex network it counted"
    assert len(doc["wards"]) >= 260, "every Sussex ward"
    for code, w in doc["wards"].items():
        assert re.fullmatch(r"E05\d{6}", code) and w["name"] and w["district"], code
        assert w["stops"] == len(w["stop_list"]), f"{w['name']}: its stop count is not its list of stops"
        assert all(re.match(r"(440|149|140)", s) for s in w["stop_list"]), w["name"]
        for d in ("monday", "saturday", "sunday"):
            day = w["days"][d]
            assert day["routes"] == len(day["route_list"]), (w["name"], d)


def test_stop_report_version_file_matches_what_it_describes():
    """data/stop_report/version.json (scripts/regional/build_stop_report_version.py):
    the app fetches it at most once a day and downloads only files whose hash
    has changed, so a hash that no longer
    matches its file would leave every phone on the old addresses."""
    import hashlib
    import json
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    doc = json.loads((root / "data/stop_report/version.json").read_text())
    assert doc["schema_version"] >= 1 and doc["generated_on"]
    names = set(doc["files"])
    assert {"contacts.json", "responsibility.json", "elements.json", "templates.json",
            "stops/440.json", "stops/149.json", "stops/140.json"} <= names
    for name, meta in doc["files"].items():
        data = (root / "data/stop_report" / name).read_bytes()
        assert meta["sha256"] == hashlib.sha256(data).hexdigest() and meta["bytes"] == len(data), \
            f"version.json is stale for {name}: run scripts/regional/build_stop_report_version.py"
        # Each file's date is the newest it records: a stop list's built_on
        # counts, which used to be skipped and left every stop list undated.
        own = json.loads(data)
        if isinstance(own, dict) and own.get("built_on"):
            assert meta["as_of"] == own["built_on"][:10], f"{name}'s date is not its built_on"


def test_bus_service_watch_origins_say_how_and_add_up():
    """data/snls/origins_summary.json (scripts/snls/origins.py): which
    centroids, method, sources with licences, caveats that say which way they
    lean, and every district within 0.5% of the Census's own total."""
    import json
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    doc = json.loads((root / "data/snls/origins_summary.json").read_text())
    for key in ("generated_on", "method", "centroids", "sources", "caveats", "districts"):
        assert doc.get(key), f"origins_summary.json lacks {key}"
    assert doc["output_areas"] >= 5000 and len(doc["districts"]) == 13
    assert all(s.get("licence") and s.get("url") for s in doc["sources"])
    assert all(c.get("text") and c.get("direction") for c in doc["caveats"])
    assert all(d["within_half_a_percent"] for d in doc["districts"].values())
