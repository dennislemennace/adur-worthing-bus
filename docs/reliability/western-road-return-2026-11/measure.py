"""When the buses went back to Western Road, Hove: the evidence behind the
end dates in data/disruptions.json and data/analysis_exclusions.json.

Brighton & Hove's notice gave 6 November 2026 as the end of the works. The
buses' own positions say otherwise, and this measures it from the published
observation files, the same ones anyone can download.

The measure, per operator family (Brighton & Hove; the 700 and N700), per
clock hour (London): the denominator is the journeys seen at Palmeira Square
by an actual sighting (`estimated` false), timed at that sighting; the
numerator is those journeys also seen within 40 m (`nearest_m`) of Norfolk
Square or Brunswick Place by an actual sighting. While the road was closed
the numerator is GPS noise (0 to 1% a day). Once buses are back it is the
routes' normal share, about half, because the other half are seen only
between stops (positions arrive once a minute). Also the 700's westbound
median time from Churchill Square to King Alfred, per day, from actual
sightings at both.

    python measure.py --obs DIR [--out results.json] [--manifest manifest.json]

DIR holds observations-YYYY-MM-DD.json.gz files as published. The manifest
records each file's sha256 and timetable build (`data_version`), so the
figures can be checked against exactly these inputs. Reprocessing a day
(for example Stagecoach's 2 to 26 November, after the GTFS-RT double-report
fix) changes its file, and the figures must be run again from it.
"""
import argparse
import collections
import datetime
import gzip
import hashlib
import json
import statistics
from pathlib import Path
from zoneinfo import ZoneInfo

LONDON = ZoneInfo("Europe/London")
# Norfolk Square and Brunswick Place, both directions, and Montpelier Road
# (Waitrose): the stops data/disruptions.json lists as not served.
CLOSED = {"149000006101", "149000007101", "149000006946", "149000007945", "149000007100"}
NEAR_M = 40
# An hour counts as "back" at a quarter of its journeys near the stops (the
# normal share is about half, the closed share 0 to 1%), from 5 journeys.
RETURN_SHARE = 0.25
RETURN_MIN = 5


def family(o):
    return "700" if o.get("service") in ("700", "N700") else o.get("operator")


def measure(doc):
    passed = collections.defaultdict(dict)
    seen_near = collections.defaultdict(set)
    calls = collections.defaultdict(dict)       # 700 westbound: trip -> {stop: epoch}
    for o in doc["observations"]:
        fam = family(o)
        if fam not in ("BHBC", "700") or o.get("estimated"):
            continue
        name = o.get("stop_name") or ""
        if "Palmeira" in name:
            passed[fam][o["trip_id"]] = o["observed_epoch"]
        if o.get("atco") in CLOSED and (o.get("nearest_m") if o.get("nearest_m") is not None else 999) <= NEAR_M:
            seen_near[fam].add(o["trip_id"])
        if fam == "700" and o.get("direction") == "westbound":
            for key, part in (("churchill", "Churchill Square"), ("king_alfred", "King Alfred")):
                if part in name:
                    calls[o["trip_id"]].setdefault(key, o["observed_epoch"])
    out = {"day": doc["day"], "data_version": doc.get("data_version"), "families": {}}
    for fam in ("BHBC", "700"):
        hours = collections.defaultdict(lambda: [0, 0])
        first = None
        for trip, epoch in passed[fam].items():
            h = datetime.datetime.fromtimestamp(epoch, LONDON).hour
            hours[h][1] += 1
            if trip in seen_near[fam]:
                hours[h][0] += 1
                first = epoch if first is None or epoch < first else first
        seen = sum(v[0] for v in hours.values())
        total = sum(v[1] for v in hours.values())
        # The hour the buses came back: the first with RETURN_SHARE or more of
        # at least RETURN_MIN journeys near the stops, against the 0 to 1% of
        # GPS noise while the road was closed. Then the first such journey in
        # it, timed at Palmeira Square. A noise sighting at 00:03 is not it.
        back = next((h for h, v in sorted(hours.items())
                     if v[1] >= RETURN_MIN and v[0] / v[1] >= RETURN_SHARE), None)
        first_back = min((e for t, e in passed[fam].items() if t in seen_near[fam]
                          and datetime.datetime.fromtimestamp(e, LONDON).hour == back), default=None)
        out["families"][fam] = {
            "journeys_at_palmeira": total, "also_near_closed_stops": seen,
            "share": round(seen / total, 3) if total else None,
            "by_hour": {f"{h:02d}": {"near": v[0], "of": v[1]} for h, v in sorted(hours.items())},
            "first_near_at_palmeira": (datetime.datetime.fromtimestamp(first, LONDON).strftime("%H:%M")
                                       if first else None),
            "return_hour": f"{back:02d}:00" if back is not None else None,
            "first_back_at_palmeira": (datetime.datetime.fromtimestamp(first_back, LONDON).strftime("%H:%M")
                                       if first_back else None),
        }
    mins = [(c["king_alfred"] - c["churchill"]) / 60 for c in calls.values()
            if "churchill" in c and "king_alfred" in c and c["king_alfred"] > c["churchill"]]
    out["700_westbound_churchill_to_king_alfred"] = {
        "journeys": len(mins), "median_minutes": round(statistics.median(mins), 1) if mins else None}
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--obs", required=True)
    ap.add_argument("--out", default="results.json")
    ap.add_argument("--manifest", default="manifest.json")
    args = ap.parse_args()
    files = sorted(Path(args.obs).glob("observations-*.json.gz"))
    results, manifest = [], []
    for f in files:
        raw = f.read_bytes()
        doc = json.loads(gzip.decompress(raw))
        manifest.append({"file": f.name, "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw),
                         "day": doc["day"], "data_version": doc.get("data_version"),
                         "method_version": doc.get("method_version"), "as_of": doc.get("as_of")})
        results.append(measure(doc))
        r = results[-1]["families"]
        print(doc["day"], " ".join(f"{k}: {v['also_near_closed_stops']}/{v['journeys_at_palmeira']} back "
                                   f"{v['return_hour']} first {v['first_back_at_palmeira']}" for k, v in r.items()),
              "| 700 W median", results[-1]["700_westbound_churchill_to_king_alfred"]["median_minutes"])
    meta = {"as_of": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "near_m": NEAR_M, "closed_stops": sorted(CLOSED)}
    Path(args.out).write_text(json.dumps({**meta, "days": results}, indent=1) + "\n", encoding="utf-8")
    Path(args.manifest).write_text(json.dumps({"inputs": manifest}, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
