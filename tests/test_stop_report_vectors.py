"""Stop Report's shared test cases (data/stop_report/test_vectors.json, R-16)
agree with the rules, the contacts, the parts list and the email template.
A small reference router here; the Android app and the web version each
implement the same rules and must pass the same cases."""
import json
from pathlib import Path

D = Path(__file__).resolve().parent.parent / "data" / "stop_report"
CONTACTS = {c["id"]: c for c in json.loads((D / "contacts.json").read_text())["contacts"]}
AREAS = {a["area"]: a for a in json.loads((D / "responsibility.json").read_text())["areas"]}
ELEMENTS = {e["id"]: e for e in json.loads((D / "elements.json").read_text())["faults"]}
TEMPLATE = json.loads((D / "templates.json").read_text())
VECTORS = json.loads((D / "test_vectors.json").read_text())


def part(element):
    label = ELEMENTS[element]["label"]
    return (label[4:] if label.startswith("The ") else label).lower()


def parts_summary(parts):
    """The parts, not the reporter's words: 'shelter', 'shelter and seat',
    'pole, sign and timetable'; four or more are counted."""
    if len(parts) >= 4:
        return f"{len(parts)} problems"
    return parts[0] if len(parts) == 1 else ", ".join(parts[:-1]) + " and " + parts[-1]


def route(area_name, stop, problems):
    area = AREAS[area_name]
    rules = {r["element"]: r for r in area["rules"]}
    groups = {}
    for p in problems:
        rule = rules[p["element"]]
        unknown = False
        if rule["party_type"] == "operator":
            to = "operator"
        elif rule["contact"]:
            to = rule["contact"]
        else:
            to = area["district_contacts"][stop["district"]]
            unknown = rule["party_type"] == "shelter_owner"
        g = groups.setdefault(to, {"to": to, "problems": [], "owner_unknown_line": False, "_p": []})
        g["problems"].append(p["element"])
        g["_p"].append(p)
        g["owner_unknown_line"] |= unknown
    out = []
    for g in groups.values():
        c = CONTACTS.get(g["to"])
        g["method"] = "operator" if g["to"] == "operator" else "email" if c.get("email") else "web_form" if c.get("web_form") else "phone"
        ps = g.pop("_p")
        summary = parts_summary([part(p["element"]) for p in ps])
        g["subject"] = TEMPLATE["subject"].format(problem_summary=summary, stop_name=stop["name"], atco_code=stop["atco"],
                                                  locality=stop["locality"])
        out.append(g)
    return out


def test_every_case_follows_the_rules():
    for case in VECTORS["cases"]:
        assert route(case["area"], case["stop"], case["problems"]) == case["expected"], case["id"]


def test_every_recipient_is_a_contact_with_a_way_to_reach_it():
    for case in VECTORS["cases"]:
        for e in case["expected"]:
            if e["to"] != "operator":
                c = CONTACTS[e["to"]]
                assert c.get({"email": "email", "web_form": "web_form", "phone": "phone"}[e["method"]]), (case["id"], e["to"])


def test_the_cases_cover_each_way_of_sending():
    methods = {e["method"] for case in VECTORS["cases"] for e in case["expected"]}
    assert methods == {"email", "web_form", "phone", "operator"}
