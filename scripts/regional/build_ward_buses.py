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
from snls.csa import active_services, secs  # noqa: E402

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
    """`days`: the dated Monday, Saturday and Sunday to count."""
    tally: dict[str, dict] = {}
    stops_with_buses: dict[str, set] = {}
    with zipfile.ZipFile(gtfs) as z:
        route_name = {r["route_id"]: r.get("route_short_name") or "" for r in _rows(z, "routes.txt")}
        trips_all = [(r["trip_id"], r["route_id"], r["service_id"]) for r in _rows(z, "trips.txt")]
        on = {day: active_services(z, d) for day, d in days.items()}
        trip_days = {}
        for trip, route, service in trips_all:
            running = [day for day in on if service in on[day]]
            if running:
                trip_days[trip] = (route_name.get(route, ""), running)
        # The last call of each trip is an arrival, not a departure.
        last_seq: dict[str, int] = {}
        calls = []
        for r in _rows(z, "stop_times.txt"):
            t = r["trip_id"]
            if t not in trip_days:
                continue
            seq = int(r["stop_sequence"])
            last_seq[t] = max(last_seq.get(t, seq), seq)
            if r["stop_id"] in wards_of and (r["departure_time"] or r["arrival_time"]):
                calls.append((t, seq, r["stop_id"], secs(r["departure_time"] or r["arrival_time"])))
    for t, seq, stop, when in calls:
        if seq == last_seq[t]:
            continue
        name, running = trip_days[t]
        ward, _ = wards_of[stop]
        stops_with_buses.setdefault(ward, set()).add(stop)
        for day in running:
            d = tally.setdefault(ward, {}).setdefault(day, {"departures": 0, "routes": set(), "times": [],
                                                           "after_2300": 0, "night": 0})
            d["departures"] += 1
            d["routes"].add(name)
            passenger = when if when >= 4 * 3600 else when + 86400  # 04:00 to 04:00
            d["times"].append(passenger)
            clock_secs = when % 86400
            if passenger >= 23 * 3600:
                d["after_2300"] += 1
            if 30 * 60 <= clock_secs < 4 * 3600 + 30 * 60:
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
                   "last call is not a departure. A ward's stops are those inside it with a departure that week. A day "
                   "runs 04:00 to 04:00; night is 00:30 to 04:30."),
        "caveats": ["Scheduled departures for one dated week, not buses that ran.",
                    "Whole routes: every bus calling at a stop in the ward counts, wherever its route starts or ends.",
                    "Long-distance coaches outside the BODS bus feed, such as FlixBus, are not counted, so the few "
                    "stops they call at (mostly in central Brighton) read slightly lower than the site's departure "
                    "boards.",
                    "A stop on a ward boundary counts in the ward its point falls in."],
        "wards": wards,
    }


def check_coverage(doc: dict, least: int = MIN_SERVED) -> int:
    """How many wards have buses; raises if too few to be a real week."""
    served = sum(1 for w in doc["wards"].values() if w["stops"])
    if served < least:
        raise SystemExit(f"only {served} of {len(doc['wards'])} wards have buses in the week of "
                         f"{doc['measured_week']['monday']}: the network does not cover that week; refusing to publish")
    return served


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
