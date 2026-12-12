"""One day's raw SIRI-VM snapshots -> per (operator, vehicle) journey runs with BlockRef.
Usage: extract.py RAW_DAY_DIR OUT.json"""
import sys, glob, json, collections, multiprocessing as mp
import xml.etree.ElementTree as ET
from datetime import datetime
from zoneinfo import ZoneInfo
NS = "{http://www.siri.org.uk/siri}"
LON = ZoneInfo("Europe/London")
OPS = {"BHBC", "METR", "SCSO", "COMT"}

def local_hm(iso):
    return datetime.fromisoformat(iso).astimezone(LON).strftime("%H:%M")

def one(path):
    out, seen = [], collections.Counter()
    try:
        root = ET.parse(path).getroot()
    except ET.ParseError:
        return [], {}
    for va in root.iter(NS + "VehicleActivity"):
        m = va.find(NS + "MonitoredVehicleJourney")
        op = m.findtext(NS + "OperatorRef")
        if op not in OPS:
            continue
        veh = m.findtext(NS + "VehicleRef") or ""
        line = m.findtext(NS + "PublishedLineName") or m.findtext(NS + "LineRef") or ""
        oad = m.findtext(NS + "OriginAimedDepartureTime")
        dvj = m.findtext(NS + "FramedVehicleJourneyRef/" + NS + "DatedVehicleJourneyRef") or ""
        start = local_hm(oad) if oad else "dvj" + dvj
        jkey = "|".join((line, m.findtext(NS + "DirectionRef") or "", m.findtext(NS + "OriginRef") or "", start))
        rec = va.findtext(NS + "RecordedAtTime") or ""
        seen[(op, veh)] += 1
        out.append((op, veh, m.findtext(NS + "BlockRef") or "", jkey, rec, line))
    dup = {f"{o}|{v}" for (o, v), n in seen.items() if n > 1}
    return out, dup

if __name__ == "__main__":
    files = sorted(glob.glob(sys.argv[1] + "/*.xml"))
    runs = {}
    dups = set()
    with mp.Pool(4) as p:
        for rows, dup in p.imap_unordered(one, files, chunksize=8):
            dups |= dup
            for op, veh, blk, jkey, rec, line in rows:
                k = (op, veh, jkey, blk)
                r = runs.get(k)
                if r is None:
                    runs[k] = [rec, rec, 1]
                else:
                    r[0] = min(r[0], rec); r[1] = max(r[1], rec); r[2] += 1
    json.dump({"placeholder_vehicles": sorted(dups),
               "runs": [[*k, *v] for k, v in runs.items()]}, open(sys.argv[2], "w"))
    print(sys.argv[1], len(files), "files", len(runs), "runs", len(dups), "placeholder vehicles")
