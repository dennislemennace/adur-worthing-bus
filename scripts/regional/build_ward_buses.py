#!/usr/bin/env python3
"""Write data/regional/ward_buses_sussex.json: every Sussex ward's buses, from
the Sussex network, for one dated week.

The one source of every ward's bus figures: Route view's ward cards
(scripts/build_localities.py) and the comparison page
(scripts/build_comparisons.py) both read this file, so a ward's card and its
row on compare.html can never disagree (owner's decision, 17 December 2026).
All 264 Sussex wards, from whole routes, for the week the boundary statistics
measure (data/boundary_evidence.json `measured_week`). Each stop's ward and
district come from Stop Report's stop lists (scripts/regional/build_stops.py),
and each ward lists the stops it counted.

Counting, as build_localities.py does:
- a departure is a bus leaving a stop on the dated day, by each trip's
  calendar and its exceptions (a bus arriving at the end of its trip does not
  depart);
- a ward's stops are those inside it with at least one departure that week;
- a passenger's day runs 04:00 to 04:00. "Night" is 00:30 to 04:30, and
  "after 23:00" runs to the end of the day.

    python scripts/regional/build_ward_buses.py [--week-of 2027-01-11]
        [--gtfs build/regional/sussex_bus.gtfs.zip] [--wards saved.geojson]

Without --week-of, the week is data/boundary_evidence.json's.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import zipfile
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from snls.csa import _fill_untimed, _secs_or_none, active_services, secs  # noqa: E402

DAYS = (("monday", 0), ("saturday", 5), ("sunday", 6))
# Of 264 Sussex wards, every one had buses in January 2027. Far fewer means the
# network does not cover the week (a feed starts on the day it is built).
MIN_SERVED = 250


def _rows(z, name):
    with z.open(name) as f:
        yield from csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig", newline=""))


def clock(s: int) -> str:
    s %= 86400
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}"


def stop_wards(stops_dir: Path) -> dict[str, tuple[str, str]]:
    """{atco: (ward code, district)} from the Stop Report stop lists."""
    out = {}
    for f in sorted(stops_dir.glob("*.json")):
        doc = json.loads(f.read_text())
        i = {k: n for n, k in enumerate(doc["fields"])}
        for r in doc["stops"]:
            if r[i["ward"]]:
                out[r[i["atco"]]] = (r[i["ward"]], r[i["district"]])
    return out


def week_from_monday(monday: date) -> dict[str, date]:
    return {day: monday + timedelta(days=offset) for day, offset in DAYS}


def build(gtfs: Path, wards_of: dict, names: dict, days: dict[str, date], today: str | None = None,
          network: dict | None = None) -> dict:
    """`days`: the dated Monday, Saturday and Sunday to count.

    Each departure is placed on its real date and time (service date plus its
    GTFS time) and counted on the passenger's day it falls in, 04:00 to 04:00:
    Saturday's 03:00 is Friday night's, Sunday's 03:00 (or Saturday's 27:00)
    Saturday night's. A ward's stops are those with a departure on any day of
    the whole week, not only the three counted."""
    tally: dict[str, dict] = {}
    stops_with_buses: dict[str, set] = {}
    monday = days["monday"]
    week = {monday + timedelta(days=i) for i in range(7)}
    counted = {d: day for day, d in days.items()}
    # Service days whose times can reach into the week: the day before (late
    # times past 24:00) to the day after (early hours before 04:00).
    service_days = [monday + timedelta(days=i) for i in range(-2, 9)]
    with zipfile.ZipFile(gtfs) as z:
        route_name = {r["route_id"]: r.get("route_short_name") or "" for r in _rows(z, "routes.txt")}
        on = {d: active_services(z, d) for d in service_days}
        trip_meta = {}
        for r in _rows(z, "trips.txt"):
            running = [d for d in service_days if r["service_id"] in on[d]]
            if running:
                trip_meta[r["trip_id"]] = (route_name.get(r["route_id"], ""), running)
        raw: dict[str, list] = {}
        for r in _rows(z, "stop_times.txt"):
            if r["trip_id"] in trip_meta:
                raw.setdefault(r["trip_id"], []).append(
                    (int(r["stop_sequence"]), _secs_or_none(r.get("arrival_time")), _secs_or_none(r.get("departure_time")),
                     r["stop_id"], (r.get("pickup_type") or "0").strip() == "1", False))
        # A frequency-based trip is a bus every headway, each counted.
        runs: dict[str, list] = {}
        if "frequencies.txt" in z.namelist():
            for r in _rows(z, "frequencies.txt"):
                step = int(r["headway_secs"])
                if r["trip_id"] in trip_meta and step > 0:
                    runs.setdefault(r["trip_id"], []).extend(range(secs(r["start_time"]), secs(r["end_time"]), step))
    for t, calls in raw.items():
        filled = _fill_untimed(sorted(calls))
        if not filled:
            continue
        name, running = trip_meta[t]
        shifts = [start - filled[0][2] for start in runs[t]] if t in runs else [0]
        for k, (_seq, _arr, dep, stop, no_pickup, _do) in enumerate(filled):
            # The last call is an arrival, and a set-down-only call is no departure.
            if k == len(filled) - 1 or no_pickup or stop not in wards_of:
                continue
            ward, _ = wards_of[stop]
            for shift in shifts:
                when = dep + shift
                for service_day in running:
                    offset = (when - 4 * 3600) // 86400
                    passenger_day = service_day + timedelta(days=offset)
                    if passenger_day in week:
                        stops_with_buses.setdefault(ward, set()).add(stop)
                    day = counted.get(passenger_day)
                    if day is None:
                        continue
                    passenger = when - offset * 86400       # 04:00 to 28:00 on its passenger day
                    d = tally.setdefault(ward, {}).setdefault(day, {"departures": 0, "routes": set(), "times": [],
                                                                   "after_2300": 0, "night": 0})
                    d["departures"] += 1
                    d["routes"].add(name)
                    d["times"].append(passenger)
                    if passenger >= 23 * 3600:
                        d["after_2300"] += 1
                    if 30 * 60 <= passenger % 86400 < 4 * 3600 + 30 * 60:
                        d["night"] += 1
    wards = {}
    for code in sorted(set(names) | set(tally)):
        n_stops = len(stops_with_buses.get(code, ()))
        day_out = {}
        for day, _ in DAYS:
            d = (tally.get(code) or {}).get(day)
            if not d:
                day_out[day] = {"departures": 0, "departures_per_stop": 0.0 if n_stops else None, "routes": 0,
                                "route_list": [], "first": None, "last": None, "departures_after_2300": 0, "night": 0}
                continue
            times = sorted(d["times"])
            day_out[day] = {"departures": d["departures"],
                            "departures_per_stop": round(d["departures"] / n_stops, 1) if n_stops else None,
                            "routes": len(d["routes"]), "route_list": sorted(d["routes"], key=lambda r: (len(r), r)),
                            "first": clock(times[0]), "last": clock(times[-1]),
                            "departures_after_2300": d["after_2300"], "night": d["night"]}
        name, district = names.get(code, (code, ""))
        wards[code] = {"name": name, "district": district, "stops": n_stops,
                       "stop_list": sorted(stops_with_buses.get(code, ())), "days": day_out}
    return {
        "_comment": ("Every Sussex ward's buses for one dated week, from the Sussex network (whole routes). Written by "
                     "scripts/regional/build_ward_buses.py; do not edit by hand."),
        "generated_on": today or date.today().isoformat(),
        "measured_week": {day: days[day].isoformat() for day, _ in DAYS},
        "source": "BODS South East GTFS via scripts/regional/build_network.py; wards from scripts/regional/build_stops.py",
        "data_version": ({"network": (f"Sussex network built {network.get('built_on')} from the {network.get('source')} "
                                      f"(sha256 {str(network.get('source_sha256'))[:12]})")} if network else {}),
        "method": ("A departure is a bus leaving a stop on the dated day, by each trip's calendar and exceptions; a trip's "
                   "last call, and a call where no one may board, is not a departure. A ward's stops are those inside it "
                   "with a departure on any day of that week (Monday to Sunday). A day runs 04:00 to 04:00, by the "
                   "departure's real date and time; night is 00:30 to 04:30."),
        "caveats": ["Scheduled departures for one dated week, not buses that ran.",
                    "Whole routes: every bus calling at a stop in the ward counts, wherever its route starts or ends.",
                    "Long-distance coaches outside the BODS bus feed, such as FlixBus, are not counted, so the few "
                    "stops they call at (mostly in central Brighton) read slightly lower than the site's departure "
                    "boards.",
                    "A stop on a ward boundary counts in the ward its point falls in."],
        "wards": wards,
    }


# Wards with buses on each counted day, set well below a real week (January
# 2027: 264 on the Monday, 262 on the Saturday, 252 on the Sunday). Each day
# is checked on its own: a feed ending on Monday must not pass on Monday alone.
MIN_SERVED_BY_DAY = {"monday": MIN_SERVED, "saturday": 240, "sunday": 220}


def check_coverage(doc: dict, least: int | None = None) -> int:
    """How many wards have buses on the Monday; raises if any counted day has
    too few to be a real week. `least` sets one floor for every day."""
    served = {day: sum(1 for w in doc["wards"].values() if w["days"][day]["departures"])
              for day in MIN_SERVED_BY_DAY}
    for day, n in served.items():
        floor = least if least is not None else MIN_SERVED_BY_DAY[day]
        if n < floor:
            raise SystemExit(f"only {n} of {len(doc['wards'])} wards have buses on {day} "
                             f"{doc['measured_week'][day]}: the network does not cover that week; refusing to publish")
    return served["monday"]


def ward_names(geojson: dict) -> dict:
    return {f["properties"]["WD25CD"]: (f["properties"]["WD25NM"], f["properties"]["LAD25NM"])
            for f in geojson.get("features") or []}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--week-of", help="the Monday of the week to count (default: the boundary statistics' week)")
    ap.add_argument("--evidence", default=str(ROOT / "data/boundary_evidence.json"))
    ap.add_argument("--summary", default=str(ROOT / "build/regional/sussex_bus.gtfs.summary.json"))
    ap.add_argument("--gtfs", default=str(ROOT / "build/regional/sussex_bus.gtfs.zip"))
    ap.add_argument("--stops", default=str(ROOT / "data/stop_report/stops"))
    ap.add_argument("--wards", help="saved ONS ward GeoJSON (default: fetch it)")
    ap.add_argument("--out", default=str(ROOT / "data/regional/ward_buses_sussex.json"))
    a = ap.parse_args()
    if a.week_of:
        week = date.fromisoformat(a.week_of)
        if week.weekday() != 0:
            raise SystemExit(f"{week} is not a Monday")
        days = week_from_monday(week)
    else:
        measured = json.loads(Path(a.evidence).read_text())["measured_week"]
        days = {day: date.fromisoformat(measured[day]) for day, _ in DAYS}
    out = Path(a.out)
    if a.wards:
        names = ward_names(json.loads(Path(a.wards).read_text()))
    else:
        try:
            from regional.build_stops import fetch_wards
            names = ward_names(fetch_wards())
        except Exception as err:                           # noqa: BLE001
            if not out.exists():
                raise
            # The ONS is someone else's service: a ward's name and district
            # rarely change, so last week's will do for a week it is down.
            print(f"WARNING: ward names unavailable ({err}); using last week's", file=sys.stderr)
            names = {c: (w["name"], w["district"]) for c, w in json.loads(out.read_text())["wards"].items()}
    network = json.loads(Path(a.summary).read_text()) if Path(a.summary).exists() else None
    doc = build(Path(a.gtfs), stop_wards(Path(a.stops)), names, days, network=network)
    served = check_coverage(doc)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, ensure_ascii=False, separators=(",", ":")) + "\n")
    print(f"{len(doc['wards'])} wards, {served} with buses, week of {doc['measured_week']['monday']} -> {out}")


if __name__ == "__main__":
    main()
