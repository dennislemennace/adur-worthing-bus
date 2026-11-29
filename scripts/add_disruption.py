#!/usr/bin/env python3
"""
scripts/add_disruption.py
=========================
Record a disruption from an operator's or council's own notice in
data/disruptions.json, so it shows on the boards, rows and Bus tab it affects.

Nobody in this area publishes to the BODS disruptions feed, so the notices that
matter (a road closed for weeks, stops not served) are copied in by hand. This
script keeps that routine and checks what it writes: every stop must exist,
every date must parse with its offset, and the source must be linked.

Find the stops a notice names (by name or street, with direction and routes):

    python scripts/add_disruption.py --find "Brunswick Place"

Add an entry:

    python scripts/add_disruption.py \\
      --id bhbc-western-road-hove-2026-09-28 \\
      --summary "Western Road closed between Holland Road and Montpelier Road" \\
      --publisher "Brighton & Hove Buses" \\
      --source-url https://www.buses.co.uk/service-updates \\
      --starts 2026-09-28T07:00+01:00 --ends 2026-11-06T23:59+00:00 \\
      --lines BHBC:1,BHBC:2,BHBC:5 \\
      --not-served 149000006101,149000007101 \\
      --diversion "Hove|All routes except 1X, 2 and 46|Montpelier Road;Davigdor Road;Holland Road|Palmeira Square" \\
      --description-file notice.txt --advice "Please allow extra time."

Draft one from a detection (scripts/build_detected_diversions.py): prints the
command to finish with the operator's notice, its link and its words:

    python scripts/add_disruption.py --from-detected 3f2a9c1b0d4e [--detected-file detected-diversions.json]

List what is recorded, or drop what has ended:

    python scripts/add_disruption.py --list
    python scripts/add_disruption.py --prune

The description should be the author's own words, pasted, not ours.
"""
import argparse
import json
import re
import sys
from datetime import date, datetime, time, timezone
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "disruptions.json"
STOPS = ROOT / "data" / "stops.json"
DETAILS = ROOT / "data" / "stop_details.json"
EXCLUSIONS = ROOT / "data" / "analysis_exclusions.json"

REQUIRED = ("id", "summary", "description", "publisher", "source_url",
            "checked_on", "starts", "ends")
ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]{3,80}$")


def _stamp(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError(f"{value!r} has no UTC offset; write +01:00 in summer, +00:00 in winter")
    return dt


def stop_index() -> dict:
    return {s["atco_code"]: s for s in json.loads(STOPS.read_text())["stops"]}


def validate(entry: dict, stops: dict, ids: Optional[set] = None) -> list:
    """Every problem with one entry, as sentences. Empty when it is sound.

    `ids`, the entries already recorded, lets a sub-entry's `parent` be
    checked; see api/local_disruptions.py for what a sub-entry means."""
    problems = []
    for field in REQUIRED:
        if not str(entry.get(field) or "").strip():
            problems.append(f"'{field}' is missing")
    if entry.get("id") and not ID_RE.match(entry["id"]):
        problems.append(f"id {entry['id']!r} should be lower-case words and dashes")
    if entry.get("source_url") and not str(entry["source_url"]).startswith("https://"):
        problems.append("source_url must be the https:// page the notice came from")
    try:
        date.fromisoformat(entry.get("checked_on") or "")
    except ValueError:
        problems.append("checked_on must be YYYY-MM-DD")
    try:
        if _stamp(entry["ends"]) <= _stamp(entry["starts"]):
            problems.append("ends is not after starts")
    except (KeyError, TypeError, ValueError) as exc:
        problems.append(f"dates: {exc}")
    for line in entry.get("lines", []):
        if not (line.get("operator") and line.get("line")):
            problems.append(f"line {line!r} needs an operator code and a line name")
    for s in entry.get("stops_not_served", []):
        if s.get("atco") not in stops:
            problems.append(f"stop {s.get('atco')!r} is not in data/stops.json")
    for atco in entry.get("diversion_stops", []):
        if atco not in stops:
            problems.append(f"diversion stop {atco!r} is not in data/stops.json")
    for d in entry.get("diversions", []):
        if not d.get("via"):
            problems.append(f"diversion {d!r} needs 'via', the streets it takes")
    # A whole network (a strike): `operators`, a list of NOC codes, reaches
    # every board of those operators and closes no stop.
    for op in entry.get("operators", []):
        if not (isinstance(op, str) and re.fullmatch(r"[A-Z]{2,6}", op)):
            problems.append(f"operator {op!r} should be an operator code such as BHBC")
    if not (entry.get("lines") or entry.get("stops_not_served") or entry.get("operators")):
        problems.append("name the lines affected, the stops not served, or both "
                        "(or, for a whole network, its operators)")
    for s in entry.get("stops_affected", []):
        if s.get("atco") not in stops:
            problems.append(f"affected stop {s.get('atco')!r} is not in data/stops.json")
    parent = entry.get("parent")
    if parent:
        if ids is not None and parent not in ids:
            problems.append(f"parent {parent!r} is not recorded; add the notice itself first")
        if parent == entry.get("id"):
            problems.append("an entry cannot be its own parent")
        if not entry.get("lines"):
            problems.append("a sub-entry needs --lines: its stops are not served by those routes")
    same = entry.get("same_event_as")
    if same:
        if ids is not None and same not in ids:
            problems.append(f"same_event_as {same!r} is not recorded")
        if same == entry.get("id"):
            problems.append("an entry cannot be the same works as itself")
    for atco in entry.get("only_journeys_via", []):
        if atco not in stops:
            problems.append(f"only-journeys-via stop {atco!r} is not in data/stops.json")
    if entry.get("only_journeys_via") and not parent:
        problems.append("only_journeys_via narrows a sub-entry; give it a parent")
    daily = entry.get("daily")
    if daily:
        try:
            if time.fromisoformat(daily["from"]) >= time.fromisoformat(daily["to"]):
                problems.append("daily 'from' must be before 'to', both HH:MM on one day")
        except (KeyError, TypeError, ValueError):
            problems.append("daily needs 'from' and 'to' as HH:MM")
    return problems


def prunable(doc: dict, exclusions: dict, now: datetime) -> tuple:
    """`(kept, removed, held)`: ended notices go, except one flagged
    `record_for_analysis` whose permanent entry in analysis_exclusions.json is
    missing. Pruning it would lose the only record of when and where the
    event distorted the data."""
    recorded = {e.get("disruption_id") for e in exclusions.get("exclusions", [])}
    kept, removed, held = [], [], []
    for e in doc["disruptions"]:
        if _stamp(e["ends"]) >= now:
            kept.append(e)
        elif e.get("record_for_analysis") and e["id"] not in recorded:
            kept.append(e)
            held.append(e["id"])
        else:
            removed.append(e["id"])
    return kept, removed, held


def exclusion_entries(entry: dict, area: list) -> list:
    """The permanent record(s) of a notice, one per operator it names."""
    by_op = {}
    for line in entry.get("lines", []):
        by_op.setdefault(line["operator"], []).append(line["line"])
    out = []
    for op, routes in by_op.items():
        out.append({
            "id": entry["id"] if len(by_op) == 1 else f"{entry['id']}-{op.lower()}",
            "kind": entry.get("reason") or "disruption",
            "summary": entry["summary"],
            "from": entry["starts"], "to": entry["ends"],
            "operator": op, "routes": routes,
            "stops_not_served": [s["atco"] for s in entry.get("stops_not_served", [])],
            "area": area,
            "note": entry.get("notes") or entry["description"][:300],
            "source_url": entry["source_url"],
            "disruption_id": entry["id"],
            "recorded_on": date.today().isoformat(),
        })
    return out


def load() -> dict:
    if DATA.exists():
        return json.loads(DATA.read_text(encoding="utf-8"))
    return {"_comment": "", "disruptions": []}


def save(doc: dict) -> None:
    DATA.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def find(query: str) -> None:
    """Stops whose name or NaPTAN street contains `query`, with enough to tell
    the two sides of the road apart."""
    q = query.lower()
    details = json.loads(DETAILS.read_text()) if DETAILS.exists() else {"fields": [], "stops": {}}
    fields = details["fields"]
    for atco, s in sorted(stop_index().items(), key=lambda kv: kv[1]["name"]):
        d = dict(zip(fields, details["stops"].get(atco, [])))
        if q in s["name"].lower() or q in (d.get("street") or "").lower():
            print(f"{atco}  {s['name']:<28} {d.get('street') or '':<22} "
                  f"{d.get('indicator') or '':<10} {d.get('bearing') or '':<3} "
                  f"towards {s.get('towards') or '?':<22} {', '.join(s.get('services', []))}")


PUBLISHED = "https://adur-worthing-submissions.dennislemennace.workers.dev/journey-times"


def load_detections(path: str = "") -> dict:
    """The detections, from a local file or the published build."""
    if path:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    from published_fetch import read_published
    index = json.loads(read_published(f"{PUBLISHED}/index.json").decode("utf-8"))
    art = (index.get("artifacts") or {}).get("detected-diversions.json")
    if not art:
        raise SystemExit("No detected-diversions.json in the published build yet.")
    return json.loads(read_published(f"{PUBLISHED}/{art['file']}").decode("utf-8"))


def draft_from_detected(d: dict) -> str:
    """The add_disruption command for a detection, with what the buses showed
    filled in and what only the operator can say left for a person."""
    stops = [s["atco"] for s in d.get("stops") or []]
    first = (d.get("stops") or [{}])[0].get("name", "")
    last = (d.get("stops") or [{}])[-1].get("name", "")
    where = first if first == last else f"{first} to {last}"
    return " \\\n  ".join([
        "python scripts/add_disruption.py",
        f"--id {d['operator'].lower()}-{d['service'].lower()}-detected-{d['first_seen']}",
        f"--summary \"The {d['service']} is not serving {where}\"",
        "--publisher \"FILL IN: who announced it\"",
        "--source-url FILL-IN-the-notice-link",
        f"--starts {d['first_seen']}T05:00+00:00",
        f"--lines {d['operator']}:{d['service']}",
        f"--not-served {','.join(stops)}",
        "--description-file FILL-IN-the-notice-text.txt",
        "--observed",
    ])


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--find")
    ap.add_argument("--from-detected", help="print the command to record a detected diversion, by its id")
    ap.add_argument("--detected-file", default="", help="read detections from this file, not the published build")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--prune", action="store_true")
    ap.add_argument("--id")
    ap.add_argument("--summary")
    ap.add_argument("--description")
    ap.add_argument("--description-file")
    ap.add_argument("--advice", default="")
    ap.add_argument("--reason", default="roadworks")
    ap.add_argument("--severity", default="normal")
    ap.add_argument("--publisher")
    ap.add_argument("--source-url")
    ap.add_argument("--checked-on", default=date.today().isoformat())
    ap.add_argument("--starts")
    ap.add_argument("--ends")
    ap.add_argument("--lines", default="", help="OPERATOR:LINE,... e.g. BHBC:1,SCSO:700")
    ap.add_argument("--not-served", default="", help="stop ATCO codes, comma-separated")
    ap.add_argument("--diversion-stops", default="", help="stop ATCO codes served on the diversion")
    ap.add_argument("--diversion", action="append", default=[],
                    help="towards|routes|street;street;...|rejoins (repeatable)")
    ap.add_argument("--notes", default="")
    ap.add_argument("--parent", default="",
                    help="the notice this is part of: --lines then names the routes "
                         "--not-served applies to, and other buses still call")
    ap.add_argument("--same-event-as", default="",
                    help="another publisher's notice of the same works: the board shows "
                         "the two as one notice")
    ap.add_argument("--daily", default="", help="in force only these hours each day, 'HH:MM-HH:MM' UK time")
    ap.add_argument("--only-journeys-via", default="",
                    help="with --parent: only journeys calling at one of these stops (one direction)")
    ap.add_argument("--affected-stops", default="",
                    help="stop ATCO codes the notice lists as affected; their boards show it")
    ap.add_argument("--diversion-stops-served", action="store_true",
                    help="the notice says every stop on the diversion is served")
    ap.add_argument("--observed", action="store_true",
                    help="seen on the road, with no notice published; the description is ours")
    ap.add_argument("--record-for-analysis", action="store_true",
                    help="also keep a permanent record in data/analysis_exclusions.json, "
                         "so journey times measured during it can be set apart later")
    ap.add_argument("--area", default="",
                    help="with --record-for-analysis: the affected streets as a polygon, "
                         "'lat,lon;lat,lon;lat,lon;...'")
    args = ap.parse_args()

    if args.from_detected:
        found = [d for d in load_detections(args.detected_file).get("detections", [])
                 if d.get("id") == args.from_detected]
        if not found:
            raise SystemExit(f"No detection {args.from_detected}.")
        print(draft_from_detected(found[0]))
        return
    if args.find:
        find(args.find)
        return

    doc = load()
    now = datetime.now(timezone.utc)
    if args.list:
        for e in doc["disruptions"]:
            state = ("ended" if _stamp(e["ends"]) < now
                     else "in force" if _stamp(e["starts"]) <= now else "upcoming")
            print(f"{e['id']}  [{state}]  {e['starts']} to {e['ends']}  {e['summary']}")
        return
    if args.prune:
        excl = json.loads(EXCLUSIONS.read_text()) if EXCLUSIONS.exists() else {"exclusions": []}
        keep, gone, held = prunable(doc, excl, now)
        doc["disruptions"] = keep
        save(doc)
        print(f"Removed {len(gone)} ended disruption(s).")
        if held:
            print("Kept, because each is flagged for analysis and has no entry in "
                  f"data/analysis_exclusions.json yet: {', '.join(held)}")
        return

    description = args.description or (
        Path(args.description_file).read_text(encoding="utf-8").strip()
        if args.description_file else "")
    stops = stop_index()
    entry = {
        "id": args.id,
        "summary": args.summary,
        "description": " ".join(description.split()),
        "advice": args.advice,
        "reason": args.reason,
        "severity": args.severity,
        "starts": args.starts,
        "ends": args.ends,
        "publisher": args.publisher,
        "source_url": args.source_url,
        "checked_on": args.checked_on,
        "lines": [{"operator": op, "line": line}
                  for op, line in (x.split(":", 1) for x in args.lines.split(",") if x)],
        "stops_not_served": [{"atco": a, "as_named": stops.get(a, {}).get("name", "")}
                             for a in args.not_served.split(",") if a],
        "diversion_stops": [a for a in args.diversion_stops.split(",") if a],
        "diversions": [dict(zip(("towards", "routes", "via", "rejoins"),
                                (p[0], p[1], p[2].split(";"), p[3] if len(p) > 3 else "")))
                       for p in (d.split("|") for d in args.diversion)],
    }
    if args.notes:
        entry["notes"] = args.notes
    if args.parent:
        entry["parent"] = args.parent
    if args.same_event_as:
        entry["same_event_as"] = args.same_event_as
    if args.daily:
        opens, _, shuts = args.daily.partition("-")
        entry["daily"] = {"from": opens.strip(), "to": shuts.strip()}
    if args.only_journeys_via:
        entry["only_journeys_via"] = [a for a in args.only_journeys_via.split(",") if a]
    if args.affected_stops:
        entry["stops_affected"] = [{"atco": a, "as_named": stops.get(a, {}).get("name", "")}
                                   for a in args.affected_stops.split(",") if a]
    if args.diversion_stops_served:
        entry["diversion_stops_served"] = True
    if args.observed:
        entry["observed"] = True
    area = []
    if args.record_for_analysis:
        entry["record_for_analysis"] = True
        try:
            area = [[float(a), float(b)] for a, b in
                    (pt.split(",") for pt in args.area.split(";") if pt.strip())]
        except ValueError:
            area = []
    problems = validate(entry, stops, {e["id"] for e in doc["disruptions"]})
    if args.record_for_analysis and len(area) < 3:
        problems.append("--record-for-analysis needs --area with at least three 'lat,lon' points")
    if args.record_for_analysis and not entry["lines"]:
        problems.append("--record-for-analysis needs --lines, to say which routes it distorts")
    if any(e["id"] == entry["id"] for e in doc["disruptions"]):
        problems.append(f"id {entry['id']!r} is already recorded")
    if problems:
        sys.exit("Not written:\n  " + "\n  ".join(problems))
    doc["disruptions"].append(entry)
    save(doc)
    if args.record_for_analysis:
        excl = json.loads(EXCLUSIONS.read_text()) if EXCLUSIONS.exists() else {"exclusions": []}
        excl["exclusions"].extend(exclusion_entries(entry, area))
        EXCLUSIONS.write_text(json.dumps(excl, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print("Recorded permanently in data/analysis_exclusions.json; commit it too.")
    print(f"Added {entry['id']}: {len(entry['stops_not_served'])} stop(s) not served, "
          f"{len(entry['lines'])} line(s). Commit data/disruptions.json and push; the "
          f"API picks it up on redeploy.")


if __name__ == "__main__":
    main()
