"""Stop Report's shared test cases (data/stop_report/test_vectors.json, R-16)
agree with the rules, the contacts, the parts list and the email template.
A small reference router here; the Android app and the web version each
implement the same rules and must pass the same cases."""
import json
import re
from pathlib import Path

D = Path(__file__).resolve().parent.parent / "data" / "stop_report"
CONTACTS = {c["id"]: c for c in json.loads((D / "contacts.json").read_text())["contacts"]}
AREAS = {a["area"]: a for a in json.loads((D / "responsibility.json").read_text())["areas"]}
_ELEMENTS = json.loads((D / "elements.json").read_text())
# Requests (a new shelter, a new stop) are named in subjects as faults are.
ELEMENTS = {e["id"]: e for e in _ELEMENTS["faults"] + _ELEMENTS.get("requests", [])}
TEMPLATE = json.loads((D / "templates.json").read_text())
VECTORS = json.loads((D / "test_vectors.json").read_text())


ARTICLE = re.compile(r"^(The|An|A) ")


def part(element):
    return ARTICLE.sub("", ELEMENTS[element]["label"]).lower()


def parts_summary(parts):
    """The parts, not the reporter's words: 'shelter', 'shelter and seat',
    'pole, sign and timetable'; four or more are counted."""
    if len(parts) >= 4:
        return f"{len(parts)} problems"
    return parts[0] if len(parts) == 1 else ", ".join(parts[:-1]) + " and " + parts[-1]


def _channel(c, field):
    """A contact's way in, if it has one: blank is none."""
    v = c.get(field)
    return v if isinstance(v, str) and v.strip() else None


def route(area_name, stop, problems):
    """(messages, parts not covered yet). A part with no rule is listed, not a
    reason to refuse the parts that do have one."""
    area = AREAS[area_name]
    rules = {r["element"]: r for r in area["rules"]}
    groups, uncovered = {}, []

    def add(to, p, unknown):
        g = groups.setdefault(to, {"to": to, "problems": [], "owner_unknown_line": False, "_p": []})
        g["problems"].append(p["element"])
        g["_p"].append(p)
        g["owner_unknown_line"] |= unknown

    for p in problems:
        rule = rules.get(p["element"])
        if rule is None:
            uncovered.append(p["element"])
            continue
        unknown = False
        if rule["party_type"] == "operator":
            to = "operator"
        elif rule["contact"]:
            to = rule["contact"]
        else:
            to = area["district_contacts"][stop["district"]]
            unknown = rule["party_type"] == "shelter_owner"
        add(to, p, unknown)
        if rule.get("also_to"):
            add(rule["also_to"], p, False)
    out = []
    for g in groups.values():
        c = CONTACTS.get(g["to"]) or {}
        g["method"] = ("operator" if g["to"] == "operator" else "email" if _channel(c, "email")
                       else "web_form" if _channel(c, "web_form") else "phone")
        ps = g.pop("_p")
        summary = parts_summary([part(p["element"]) for p in ps])
        g["subject"] = TEMPLATE["subject"].format(problem_summary=summary, stop_name=stop["name"], atco_code=stop["atco"],
                                                  locality=stop["locality"])
        out.append(g)
    return out, uncovered


def test_every_case_follows_the_rules():
    for case in VECTORS["cases"]:
        assert route(case["area"], case["stop"], case["problems"]) == (case["expected"], case.get("uncovered", [])), \
            case["id"]


def test_every_recipient_is_a_contact_with_a_way_to_reach_it():
    for case in VECTORS["cases"]:
        for e in case["expected"]:
            if e["to"] != "operator":
                c = CONTACTS[e["to"]]
                assert c.get({"email": "email", "web_form": "web_form", "phone": "phone"}[e["method"]]), (case["id"], e["to"])


def test_the_cases_cover_each_way_of_sending():
    methods = {e["method"] for case in VECTORS["cases"] for e in case["expected"]}
    assert methods == {"email", "web_form", "phone", "operator"}


def test_every_contact_has_a_way_in_that_is_not_blank():
    """A blank email beside a web form chose the form in Python and an empty
    address in Kotlin: blank is none, and a contact must have at least one."""
    for c in CONTACTS.values():
        assert any(_channel(c, f) for f in ("email", "web_form", "phone")), c["id"]
    assert _channel({"email": " ", "web_form": "https://x"}, "email") is None


def test_the_cases_cover_mixed_reports_requests_and_a_second_recipient():
    ids = {c["id"] for c in VECTORS["cases"]}
    assert any(c.get("uncovered") for c in VECTORS["cases"]), "a report with a part not covered yet"
    assert any(e["problems"] == ["new_stop"] and e["to"] == "operator" for c in VECTORS["cases"] for e in c["expected"])
    assert any("new_shelter" in e["problems"] for c in VECTORS["cases"] for e in c["expected"]), ids
