import json, glob, os, collections, datetime as dt, sys
S = os.path.dirname(os.path.abspath(__file__))
NONSERVICE = {"RTL", "Retail", "NIS", "DEPOT", "PH"}
GAP = 60 * 60
def ts(s): return dt.datetime.fromisoformat(s).timestamp()

days = {}
for f in sorted(glob.glob(S + "/2026-*.json")):
    d = os.path.basename(f)[:10]
    days[d] = json.load(open(f))

def sequences(doc):
    """{op: {vehicle: [(first, last, jkey, block, line)]}} merged, ordered."""
    by = collections.defaultdict(lambda: collections.defaultdict(list))
    for op, veh, jkey, blk, first, last, n in doc["runs"]:
        line = jkey.split("|")[0]
        if n < 2 or line in NONSERVICE or not veh:
            continue
        by[op][veh].append([ts(first), ts(last), jkey, blk, line])
    for op in by:
        for v, rs in by[op].items():
            rs.sort()
            merged = []
            for r in rs:
                if merged and merged[-1][2] == r[2]:
                    merged[-1][1] = max(merged[-1][1], r[1]); continue
                merged.append(r)
            by[op][v] = merged
    return by

SEQ = {d: sequences(doc) for d, doc in days.items()}

def pairs(seq):
    for op, vs in seq.items():
        for v, rs in vs.items():
            for a, b in zip(rs, rs[1:]):
                if 0 <= b[0] - a[1] <= GAP:
                    yield op, v, a, b

def block_next(seq):
    """(op, block, jkey) -> next jkey in that block's day, ordered by first sight."""
    blocks = collections.defaultdict(list)
    for op, vs in seq.items():
        for v, rs in vs.items():
            for r in rs:
                if r[3]:
                    blocks[(op, r[3])].append((r[0], r[2]))
    nxt = {}
    for (op, b), js in blocks.items():
        js.sort(); order = []
        for _, j in js:
            if j not in order: order.append(j)
        for a, c in zip(order, order[1:]):
            nxt[(op, b, a)] = c
    return nxt

def vehicle_next(seq):
    """(op, jkey) -> what the bus that ran it ran next (exact journey)."""
    nxt = {}
    for op, v, a, b in pairs(seq):
        nxt[(op, a[2])] = b[2]
    return nxt

BN = {d: block_next(s) for d, s in SEQ.items()}
VN = {d: vehicle_next(s) for d, s in SEQ.items()}

def vote(cands):
    cands = [c for c in cands if c]
    return collections.Counter(cands).most_common(1)[0][0] if cands else None

def evaluate(test, hist):
    res = collections.defaultdict(lambda: collections.Counter())
    for op, v, a, b in pairs(SEQ[test]):
        r = res[op]; r["pairs"] += 1
        pb = vote([BN[h].get((op, a[3], a[2])) for h in hist]) if a[3] else None
        pv = vote([VN[h].get((op, a[2])) for h in hist])
        if pb: r["block_cov"] += 1; r["block_ok"] += pb == b[2]; r["block_line_ok"] += pb.split("|")[0] == b[4]
        if pv: r["veh_cov"] += 1; r["veh_ok"] += pv == b[2]; r["veh_line_ok"] += pv.split("|")[0] == b[4]
        if pb and pv: r["both"] += 1; r["both_block_ok"] += pb == b[2]; r["both_veh_ok"] += pv == b[2]
    return res

def wd(d): return dt.date.fromisoformat(d).weekday()
ALL = sorted(days)

# 1. What BlockRef looks like, per operator (all 12 days pooled)
print("## 1. BlockRef as sent, 12 weekdays pooled")
st = collections.defaultdict(collections.Counter)
for d in ALL:
    for op, vs in SEQ[d].items():
        for v, rs in vs.items():
            s = st[op]; s["vehicle_days"] += 1
            blks = {r[3] for r in rs if r[3]}
            s["journeys"] += len(rs); s["filled"] += sum(1 for r in rs if r[3])
            s["eq_vehicle"] += sum(1 for r in rs if r[3] == v)
            s["one_block_all_day"] += len(blks) == 1
        for op2, v, a, b in pairs({op: vs}):
            st[op]["pairs"] += 1; st[op]["pair_same_block"] += a[3] == b[3] and a[3] != ""
    # blocks worked by more than one vehicle in a day
    owners = collections.defaultdict(set)
    for op, vs in SEQ[d].items():
        for v, rs in vs.items():
            for r in rs:
                if r[3]: owners[(op, r[3])].add(v)
    for (op, b), vs in owners.items():
        st[op]["block_days"] += 1; st[op]["block_multi_vehicle"] += len(vs) > 1
for op, s in sorted(st.items()):
    pc = lambda a, b: f"{100*s[a]/s[b]:.0f}%" if s[b] else "-"
    print(f"{op}: journeys {s['journeys']}, BlockRef filled {pc('filled','journeys')}, equals VehicleRef {pc('eq_vehicle','journeys')}, "
          f"bus keeps one block all day {pc('one_block_all_day','vehicle_days')}, next journey in same block {pc('pair_same_block','pairs')} of {s['pairs']}, "
          f"block run by >1 bus in a day {pc('block_multi_vehicle','block_days')}")

def show(title, tests, histf):
    print("\n## " + title)
    tot = collections.defaultdict(collections.Counter)
    for t in tests:
        h = histf(t)
        if not h: continue
        for op, r in evaluate(t, h).items(): tot[op].update(r)
    for op, r in sorted(tot.items()):
        p = lambda a, b: f"{100*r[a]/r[b]:.0f}%" if r[b] else "-"
        print(f"{op}: pairs {r['pairs']}; BlockRef: covers {p('block_cov','pairs')}, right {p('block_ok','block_cov')} (line right {p('block_line_ok','block_cov')}); "
              f"same journey's bus before: covers {p('veh_cov','pairs')}, right {p('veh_ok','veh_cov')} (line {p('veh_line_ok','veh_cov')}); "
              f"where both answer ({r['both']}): BlockRef {p('both_block_ok','both')} vs history {p('both_veh_ok','both')}")

same_type = lambda t: [d for d in ALL if d < t and (wd(d) == 0) == (wd(t) == 0)][-3:]
show("2. Predicting the next journey, history = up to 3 earlier days of the same type (Mon / Tue-Fri)",
     [d for d in ALL if d >= "2026-11-30"], same_type)
last_mon = lambda t: [d for d in ALL if d < t and wd(d) == 0][-1:]
last_tf = lambda t: [d for d in ALL if d < t and wd(d) != 0][-1:]
mons = [d for d in ALL if wd(d) == 0 and d > ALL[0]]
tfs = [d for d in ALL if wd(d) != 0 and d > "2026-11-23"]
show("3a. Monday tests, trained on the last Monday", mons, last_mon)
show("3b. Monday tests, trained on the last Tue-Fri day", mons, last_tf)
show("3c. Tue-Fri tests, trained on the last Monday", tfs, last_mon)
show("3d. Tue-Fri tests, trained on the last Tue-Fri day", tfs, last_tf)
