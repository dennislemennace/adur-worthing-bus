"""Costing the measures: what each would add, in timetabled slots covered."""
import collections, glob, json, datetime as dt, sys
from pathlib import Path
HERE = Path(__file__).parent
sys.path.insert(0, str(HERE))
import coverage as cv                       # the site's choice of cell, both floors, a calendar window
slots, collected = cv.load()
MAPS = cv.MAPS
first_day = {}
for _day, _v in sorted(json.load(open(HERE / "day_versions.json")).items()):
    if _v and _v not in first_day:
        first_day[_v] = dt.date.fromisoformat(_day)
today = collected[-1]; window_start = today - dt.timedelta(days=cv.WINDOW_DAYS - 1)
FLOOR = cv.FLOOR
def dtype(d): return "weekend" if d.weekday() >= 5 else "weekday"
N = {t: sum(1 for x in collected if dtype(x) == t) for t in ("weekday", "weekend")}
allcells = collections.defaultdict(list)   # slot -> every period cell, any era
for f in sorted(glob.glob(str(MAPS / "hotspot-map-*-*.json"))):
    d = json.load(open(f)); op, svc = d["operator"], d["service"]
    for c in d["cells"]:
        if c.get("resolution") == "period":
            allcells[(op, svc, c["stretch"], c["day_type"], c["period"])].append(c)
timetabled = {k for k, s in slots.items() if not s.get("untimetabled")}
cov = {k for k in timetabled if slots[k]["cell"] and slots[k]["cell"].get("sample_sufficient")}
def pct(n, tot): return f"{n} ({100*n/tot:.1f}%)"
tot = len(timetabled)
print("timetabled slots", tot, "covered now", pct(len(cov), tot))

# A. Slots with no latest-era cell: an era that reset, or never measured at all.
nocell = [k for k in timetabled if not slots[k]["cell"]]
reset = [k for k in nocell if allcells.get(k)]
print("\nA. no latest-era cell:", pct(len(nocell), tot), "| of which an older era had a cell:", len(reset),
      "| never measured in the window:", len(nocell) - len(reset))
never_by = collections.Counter((k[0], k[3]) for k in nocell if not allcells.get(k))
print("   never measured, by operator/day type:", dict(never_by))
per_stretch = collections.defaultdict(set)
for k in timetabled:
    per_stretch[k[:3]].add(k)
whole_stretch = [s for s, ks in per_stretch.items() if all(not allcells.get(k) for k in ks)]
print("   stretches never measured in any slot:", len(whole_stretch), "of", len(per_stretch),
      "holding", sum(len(per_stretch[s]) for s in whole_stretch), "slots")

# B. Pool weekend (or every) periods into one cell per stretch, era and day type.
def pooled(day_types):
    gained = set()
    groups = collections.defaultdict(list)
    for k in timetabled:
        c = slots[k]["cell"]
        if c and k[3] in day_types:
            groups[(k[:3], k[3], c["schedule_era"])].append((k, c))
    for g, members in groups.items():
        j = sum(c["journeys"] for _k, c in members)
        days = max(c["distinct_days"] for _k, c in members)
        if j >= FLOOR and days >= 5:
            gained |= {k for k, _c in members if k not in cov}
    return gained
for label, types in (("weekend periods pooled to a day", {"weekend"}), ("all periods pooled to a day", {"weekday", "weekend"})):
    g = pooled(types)
    print(f"\nB. {label}: +{pct(len(g), tot)} slots drawn from a coarser cell")

# C. A longer window, eras holding: ceiling = rate per eligible day x day-type days in the window.
def era_start(c):
    known = [first_day[v] for v in c["data_versions"] if v in first_day]
    return window_start if any(v not in first_day for v in c["data_versions"]) else min(known)
for weeks in (13, 18, 26):
    # Day-type days in a window of that many calendar weeks, collected at today's rate.
    days = {t: round(N[t] * weeks * 7 / cv.WINDOW_DAYS) for t in N}
    gained = 0
    for k in timetabled - cov:
        c = slots[k]["cell"]
        if not c: continue
        el = sum(1 for x in collected if x >= era_start(c) and dtype(x) == k[3])
        share = min(1.0, c["distinct_days"] / el) if el else 0.0
        if el and c["journeys"] / el * days[k[3]] >= FLOOR and share * days[k[3]] >= cv.FLOOR_DAYS:
            gained += 1
    print(f"C. a {weeks}-week window, if no timetable changed in it: +{pct(gained, tot)}")

# D. Pooling across eras (an upper bound: every era's journeys summed for the slot).
gained = 0
for k in timetabled - cov:
    cs = allcells.get(k) or []
    if sum(c["journeys"] for c in cs) >= FLOOR and max((c["distinct_days"] for c in cs), default=0) >= 5:
        gained += 1
print(f"\nD. every era of a slot pooled (upper bound): +{pct(gained, tot)}")
