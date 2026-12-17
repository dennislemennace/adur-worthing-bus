"""Does the boundary gap survive dividing by residents instead of stops?

The published band figure is weekday departures per stop. Per stop can flatter
a side whose stops are sparse and penalise one whose stops are dense, so the
outreach plan of 16 December 2026 named this as the test that would weaken the
boundary story: if West Sussex wards in the band got 90% or more of Brighton &
Hove's service per resident, the per-stop gap would mostly be stop spacing.

Wards are those in data/localities.json with at least half their stops inside
build_evidence.py's band (same constants, so the same strip of coast). Residents
are Census 2021, best-fit to the 2025 wards (data/ward_census.json). A ward is on
the side of its council.

Two measures, because they fail differently:
- stop departures per 1,000 residents: every call at every stop, the unit the
  per-stop figure uses. Dense stops inflate it.
- bus journeys per 1,000 residents: each journey that calls anywhere in the
  side's band wards on the measured Monday, counted once however many stops or
  wards it calls at. Stop spacing cannot inflate it.

Learning only; nothing on the site reads this. Run from the repo root:

    .venv/bin/python docs/reliability/workings-2026-12/band_per_resident.py
"""
import json
import sqlite3
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts"))
import build_evidence as be  # noqa: E402

loc = json.loads((ROOT / "data/localities.json").read_text(encoding="utf-8"))
census = json.loads((ROOT / "data/ward_census.json").read_text(encoding="utf-8"))["wards"]
monday = date.fromisoformat(loc["measured_week"]["monday"])
con = sqlite3.connect(ROOT / "data/timetable.sqlite")


def in_band(lat, lon):
    return be.LAT_MIN <= lat <= be.LAT_MAX and abs(lon - be.LINE_LON) <= be.BAND_LON


stops = list(con.execute("SELECT sid, lat, lon FROM stops"))
wards = []
for w in loc["wards"]:
    rings = [[(lon, lat) for lat, lon in ring] for ring in w["rings"]]
    xs = [x for r in rings for x, _ in r]
    ys = [y for r in rings for _, y in r]
    mine = [(sid, lat, lon) for sid, lat, lon in stops
            if min(xs) <= lon <= max(xs) and min(ys) <= lat <= max(ys)
            and be.in_rings(rings, lon, lat)]
    if not mine:
        continue
    share = sum(in_band(lat, lon) for _, lat, lon in mine) / len(mine)
    if share < 0.5:
        continue
    side = "east" if w["district"].startswith("Brighton") else "west"
    wards.append({"name": f"{w['name']}, {w['district']}", "side": side,
                  "sids": {s for s, _, _ in mine}, "band_share": round(share, 2),
                  "residents": census[w["code"]]["residents"],
                  "stop_departures": w["days"]["monday"]["departures"]})

runs = be.service_runner(con, {"monday": monday})
trip_service = dict(con.execute("SELECT tid, service_id FROM trips"))
out = {"measured_monday": monday.isoformat(),
       "timetable_sha256": be.sha256(ROOT / "data/timetable.sqlite"),
       "sides": {}}
for side in ("west", "east"):
    ws = [w for w in wards if w["side"] == side]
    sids = set().union(*(w["sids"] for w in ws))
    marks = ",".join("?" * len(sids))
    tids = {tid for (tid,) in con.execute(
        f"SELECT DISTINCT tid FROM stop_times WHERE sid IN ({marks})", list(sids))
        if runs(trip_service[tid], "monday")}
    residents = sum(w["residents"] for w in ws)
    calls = sum(w["stop_departures"] for w in ws)
    out["sides"][side] = {
        "wards": [f"{w['name']} ({w['band_share']:.0%} of stops in band)" for w in ws],
        "residents": residents,
        "stops": len(sids),
        "stop_departures": calls,
        "bus_journeys": len(tids),
        "stop_departures_per_1000_residents": round(calls / residents * 1000, 1),
        "bus_journeys_per_1000_residents": round(len(tids) / residents * 1000, 1),
        "stops_per_1000_residents": round(len(sids) / residents * 1000, 2),
    }
w, e = out["sides"]["west"], out["sides"]["east"]
out["west_as_share_of_east"] = {
    k: round(w[k] / e[k], 3) for k in ("stop_departures_per_1000_residents",
                                       "bus_journeys_per_1000_residents",
                                       "stops_per_1000_residents")}
print(json.dumps(out, indent=2))
