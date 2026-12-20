"""Audit the delay map's coverage from local map files. Offline: no fetch.

    .venv/bin/python scripts/audit_delay_coverage.py --maps DIR [--compare OLD_DIR]
        [--stops data/stops.json] [--box W,S,E,N] --out audit.csv [--summary summary.json]

Reads DIR/hotspot-map-index.json and the per-service files it names. Every
scheduled slot is one row: operator, service, stretch (a directed run of
timing points), day type and period, where the stretch's own timetabled hours
put a bus in that period. That is the denominator: opportunities to colour a
section, not buses, miles or passengers. Each row gets one primary status, so
the totals balance:

    direct                 a figure past the floor for that period
    context_only           no period figure, but a whole-day one (labelled "All weekday hours")
    outside_recording_area no figure, and an end of the stretch outside the recorder's rectangle
    insufficient           no figure: a candidate below the floor, or none at all (flag has_candidate)

Stretches whose timetabled hours are not known are listed with status
unknown_schedule and kept out of the denominator: unknown is not "no service".
A figure on a slot nothing is timetabled in is counted apart (unscheduled_measured),
as the map shows it apart. With --compare, flags say what changed against
another build of the same files: new, lost, changed_band, changed_median.
"""
from __future__ import annotations

import argparse
from collections import Counter
import csv
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from delay_selection import (DAY_TYPES, PERIODS, RECORDING_BOX, band_of, in_box, resolve,  # noqa: E402
                             stretch_runs)

FIELDS = ["operator", "service", "direction", "stretch", "from_atco", "to_atco", "from_name", "to_name",
          "day_type", "period", "status", "has_candidate", "in_box", "journeys", "distinct_days",
          "median_gained_secs", "band", "evidence_period", "window_days", "first_day", "last_day",
          "selection", "context_journeys", "context_days", "variant_conflict", "historical_only",
          "replacement_candidates", "new", "lost", "changed_band", "changed_median", "old_status", "old_median_gained_secs"]

CAVEATS = [
    "A slot is a chance to colour a stretch at a time, not a bus, a mile or a passenger.",
    "Scheduled slots come from each stretch's timetabled hours in the map file (a 14-day forward timetable).",
    "Context is one whole-day estimate shown for several periods; it is not several samples, and never period evidence.",
    "Coverage says where a figure exists, not whether the figure is right.",
]


def load_stops(path):
    path = Path(path)
    if path.suffix == ".csv":
        with path.open() as f:
            return {r["atco"]: (float(r["lat"]), float(r["lon"])) for r in csv.DictReader(f)}
    doc = json.loads(path.read_text())
    rows = doc["stops"] if isinstance(doc, dict) else doc
    return {r["atco_code"]: (r["latitude"], r["longitude"]) for r in rows
            if r.get("latitude") is not None}


def load_maps(directory):
    directory = Path(directory)
    index = json.loads((directory / "hotspot-map-index.json").read_text())
    docs = []
    for entry in index["services"]:
        path = directory / entry["file"]
        if not path.exists():
            raise SystemExit(f"{path}: named in the index but missing (an expected source missing is an error)")
        docs.append(json.loads(path.read_text()))
    return index, docs


def audit(docs, stops, box=RECORDING_BOX):
    rows, unknown, unscheduled = [], [], Counter()
    for doc in docs:
        for stretch in doc.get("stretches") or []:
            ends = [stops.get(stretch["from_atco"]), stops.get(stretch["to_atco"])]
            inside = all(ends) and all(in_box(e, box) for e in ends)
            for dtype in DAY_TYPES:
                for period in PERIODS:
                    slot = {"day_type": dtype, "resolution": "period", "period": period}
                    runs = stretch_runs(stretch, slot)
                    got = resolve(doc, stretch["id"], slot)
                    base = {"operator": doc.get("operator") or "", "service": doc["service"],
                            "direction": stretch.get("direction", ""), "stretch": stretch["id"],
                            "from_atco": stretch["from_atco"], "to_atco": stretch["to_atco"],
                            "from_name": stretch.get("from_name", ""), "to_name": stretch.get("to_name", ""),
                            "day_type": dtype, "period": period, "in_box": int(bool(inside))}
                    if runs is None:
                        unknown.append({**base, "status": "unknown_schedule"})
                        continue
                    if not runs:
                        if got["kind"] == "direct":
                            unscheduled[(doc["service"], doc.get("operator") or "")] += 1
                        continue
                    cell, ctx = got["cell"], got["context"]
                    if got["kind"] == "direct":
                        status = "direct"
                    elif got["kind"] == "context":
                        status = "context_only"
                    elif not all(ends):
                        status = "unknown_coordinates"
                    elif not inside:
                        status = "outside_recording_area"
                    else:
                        status = "insufficient"
                    shown = cell if status == "direct" else ctx if status == "context_only" else cell
                    rows.append({**base, "status": status, "has_candidate": int(cell is not None),
                                 "journeys": (cell or {}).get("journeys"),
                                 "distinct_days": (cell or {}).get("distinct_days"),
                                 "median_gained_secs": (shown or {}).get("median_gained_secs")
                                 if status in ("direct", "context_only") else None,
                                 "band": band_of((shown or {}).get("median_gained_secs"))
                                 if status in ("direct", "context_only") else "none",
                                 "evidence_period": period if status == "direct" else
                                 "all_hours" if status == "context_only" else "",
                                 "window_days": (shown or {}).get("window_days"),
                                 "first_day": (shown or {}).get("first_day"),
                                 "last_day": (shown or {}).get("last_day"),
                                 "selection": (shown or {}).get("selection") or
                                 ("legacy_latest_era" if shown and status == "direct" else ""),
                                 "context_journeys": (ctx or {}).get("journeys"),
                                 "context_days": (ctx or {}).get("distinct_days"),
                                 "variant_conflict": " ".join((cell or {}).get("variant_conflict") or []),
                                 "historical_only": int(bool((cell or {}).get("historical_only")))})
    return rows, unknown, unscheduled


def compare(rows, old_rows):
    def key(r):
        return tuple(r.get(k) for k in ("operator", "service", "direction", "stretch", "day_type", "period"))

    old = {key(r): r for r in old_rows}
    rows = list(rows)
    replacements = Counter((r["operator"], r["service"], r.get("direction"), r["from_atco"], r["to_atco"],
                            r["day_type"], r["period"]) for r in rows)
    missing = old.keys() - {key(r) for r in rows}
    for k in sorted(missing):
        rows.append({**{field: old[k][field] for field in FIELDS[:10] if field in old[k]},
                     "status": "removed", "band": "none",
                     "replacement_candidates": replacements[tuple(old[k].get(field) for field in
                         ("operator", "service", "direction", "from_atco", "to_atco", "day_type", "period"))]})
    for r in rows:
        o = old.get(key(r))
        was = bool(o and o["status"] == "direct")
        now = r["status"] == "direct"
        r["new"], r["lost"] = int(now and not was), int(was and not now)
        r["old_status"] = o["status"] if o else "not_scheduled_before"
        r["old_median_gained_secs"] = o["median_gained_secs"] if o else None
        both = now and was
        r["changed_band"] = int(both and o["band"] != r["band"])
        r["changed_median"] = int(both and o["median_gained_secs"] != r["median_gained_secs"])
    return rows


def summarise(rows, unknown, unscheduled, index, box, extra=None):
    comparison = rows
    rows = [r for r in comparison if r["status"] != "removed"]
    statuses = Counter(r["status"] for r in rows)
    services = {(r["operator"], r["service"]) for r in rows}
    direct_services = {(r["operator"], r["service"]) for r in rows if r["status"] == "direct"}
    by_service = {}
    for r in rows:
        k = f'{r["service"]} {r["operator"]}'
        by_service.setdefault(k, Counter())[r["status"]] += 1
    out = {
        "units": "scheduled slots: operator x service x directed timing-point stretch x day type x period",
        "denominator": len(rows), "statuses": dict(statuses),
        "direct_share": round(statuses["direct"] / len(rows), 4) if rows else None,
        "services": len(services), "services_with_direct": len(direct_services),
        "services_without_direct": sorted(f"{s} {o}" for o, s in services - direct_services),
        "unknown_schedule_slots": len(unknown),
        "unscheduled_measured": sum(unscheduled.values()),
        "recording_box": box,
        "build": {"as_of": index.get("as_of"), "timetable_day": index.get("timetable_day"),
                  "days_collected": [min(index.get("days_collected") or [""]), max(index.get("days_collected") or [""])]},
        "method": "Each slot resolved as the map resolves it (scripts/delay_selection.py resolve).",
        "caveats": CAVEATS,
        "by_service": {k: dict(v) for k, v in sorted(by_service.items())},
    }
    if any("new" in r for r in comparison):
        rows = comparison
        out["compare"] = {k: sum(int(r.get(k) or 0) for r in rows)
                          for k in ("new", "lost", "changed_band", "changed_median")}
        baseline = [r for r in rows if r["old_status"] != "not_scheduled_before"]
        out["compare"].update(removed=sum(r["status"] == "removed" for r in rows), newly_scheduled=len(rows)-len(baseline),
                              baseline_slots=len(baseline), current_slots=out["denominator"],
                              direct_on_baseline=sum(r["status"] == "direct" for r in baseline))
    if extra:
        out.update(extra)
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--maps", required=True, help="a local directory of hotspot-map files and their index")
    ap.add_argument("--compare", help="another local build of the same files, to compare with")
    ap.add_argument("--stops", default=str(ROOT / "data" / "stops.json"),
                    help="stop coordinates: the site's stops.json, or a CSV of atco,name,lat,lon")
    ap.add_argument("--extra-stops", nargs="*", default=[], help="more coordinate files, for stops the first lacks")
    ap.add_argument("--box", help="the recording rectangle W,S,E,N (default the recorder's own)")
    ap.add_argument("--expanded-box", help="reclassify endpoints only, rebuild maps to compare coverage")
    ap.add_argument("--out", required=True, help="the row-by-row CSV")
    ap.add_argument("--summary", help="the JSON summary (default: beside --out)")
    args = ap.parse_args(argv)

    def parse_box(text):
        w, s, e, n = (float(x) for x in text.split(","))
        return {"west": w, "south": s, "east": e, "north": n}

    box = parse_box(args.box) if args.box else RECORDING_BOX
    stops = {}
    for path in [args.stops, *args.extra_stops]:
        for k, v in load_stops(path).items():
            stops.setdefault(k, v)
    index, docs = load_maps(args.maps)
    if not args.box:
        box = index.get("recording_box", box)
    rows, unknown, unscheduled = audit(docs, stops, box)
    if args.compare:
        _old_index, old_docs = load_maps(args.compare)
        old_rows, _u, _s = audit(old_docs, stops, box if args.box else _old_index.get("recording_box", RECORDING_BOX))
        rows = compare(rows, old_rows)
    extra = {}
    if args.expanded_box:
        wide = parse_box(args.expanded_box)
        wide_rows, _u, _s = audit(docs, stops, wide)
        extra["expanded_box"] = {
            "box": wide, "denominator": len(wide_rows),
            "slots_inside_now": sum(r["in_box"] for r in rows if r["status"] != "removed"),
            "slots_inside_expanded": sum(r["in_box"] for r in wide_rows),
            "note": "Geometrically inside only: a wider box does not make a slot qualify.",
        }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows + unknown)
    summary = summarise(rows, unknown, unscheduled, index, box, extra)
    Path(args.summary or out.with_suffix(".summary.json")).write_text(json.dumps(summary, indent=1) + "\n")
    s = summary["statuses"]
    print(f'{summary["denominator"]} scheduled slots: direct {s.get("direct", 0)}, context only {s.get("context_only", 0)}, '
          f'unknown coordinates {s.get("unknown_coordinates", 0)}, '
          f'outside the recording area {s.get("outside_recording_area", 0)}, insufficient {s.get("insufficient", 0)}; '
          f'{summary["services_with_direct"]} of {summary["services"]} services with a direct figure; '
          f'{len(unknown)} unknown-schedule slots; {summary["unscheduled_measured"]} unscheduled measured')
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
