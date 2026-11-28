"""Delay-map coverage, the full picture (batch 2.1).

Slots: every (operator, service, stretch, day type, period) the current
timetable runs (each stretch's `timetabled_hours`). A slot is *covered* when
the cell the map would colour it by meets the floor (30 journeys on 5
days), *drawn* when it has a latest-era cell at all. The cell is chosen as
the site chooses it (`delayCellFor` in app.js): of the slot's latest-era
cells, one that meets the floor, then the one with the most journeys.

Era start: the first observation day whose timetable build (the day's
data_version, read from the published observation files) is in the cell's
data_versions. Days before 22 October are no longer published, so a cell
pooling an older build has an era start between the window start and 21
October; both bounds are kept and the projection is given for each.

Projection, if timetables hold: a cell gains `rate` journeys per eligible
day (journeys / days of its day type collected since its era start) and a
distinct day on `share` of them (distinct_days / those days). The window is
the last 63 calendar days, as the pipeline's. The cell fills on the first
future day its windowed totals reach both floors: 30 journeys and 5 days.

Corrected on 28 November 2026 after Codex's review: the slot took the last
cell in the file, not the site's choice; the projection ignored the 5-day
floor; and the window counted 63 collected days, not calendar days.

    python coverage.py            # the tables, and below_floor_cells.json
"""
import collections
import datetime as dt
import glob
import json
from pathlib import Path

HERE = Path(__file__).parent
MAPS = HERE / "maps"
FLOOR = 30
FLOOR_DAYS = 5
WINDOW_DAYS = 63
PERIODS = {"08-10": range(8, 10), "10-16": range(10, 16), "16-18": range(16, 18)}


def period_of(hour):
    for p, hours in PERIODS.items():
        if hour in hours:
            return p
    return "other"


def day_type(d):
    return "weekend" if d.weekday() >= 5 else "weekday"


def choose_cell(cells):
    """The cell the map colours a slot by (app.js `delayCellFor`): latest era
    only; one that meets the floor first, then the most journeys."""
    latest = [c for c in cells if c.get("latest") is not False]
    if not latest:
        return None
    return sorted(latest, key=lambda c: (not c.get("sample_sufficient"), -(c.get("journeys") or 0)))[0]


def load(maps=MAPS):
    """(slots, collected days). slots[(op, svc, stretch, day type, period)] =
    {"cell": the chosen cell or None, "untimetabled": True if no timetable}."""
    slots, cells, collected = {}, collections.defaultdict(list), None
    for f in sorted(glob.glob(str(Path(maps) / "hotspot-map-*-*.json"))):
        d = json.load(open(f))
        op, svc = d["operator"], d["service"]
        days = [dt.date.fromisoformat(x) for x in d["days_collected"]]
        if collected is None or len(days) > len(collected):
            collected = days
        for s in d["stretches"]:
            for dtp, hours in (s.get("timetabled_hours") or {}).items():
                for p in {period_of(h) for h in hours}:
                    slots[(op, svc, s["id"], dtp, p)] = {"cell": None}
        for c in d["cells"]:
            if c.get("resolution") != "period":
                continue
            key = (op, svc, c["stretch"], c["day_type"], c["period"])
            cells[key].append({**c, "operator": op, "service": svc})
    for key, cs in cells.items():
        chosen = choose_cell(cs)
        if chosen is None:
            continue
        if key in slots:
            slots[key]["cell"] = chosen
        else:
            slots[key] = {"cell": chosen, "untimetabled": True}
    return slots, collected or []


def projected_fill(c, era_start, collected, today, horizon=365):
    """(First future date the cell meets both floors or None, journeys a day,
    journeys the window could hold)."""
    elig = [x for x in collected if x >= era_start and day_type(x) == c["day_type"]]
    if not elig:
        return None, 0.0, 0.0
    rate = c["journeys"] / len(elig)
    share = min(1.0, (c.get("distinct_days") or 0) / len(elig))
    hist = list(collected)
    day = today
    n = 0
    for _ in range(horizon):
        day += dt.timedelta(days=1)
        hist.append(day)                         # recording is daily
        start = day - dt.timedelta(days=WINDOW_DAYS - 1)
        n = sum(1 for x in hist if start <= x <= day and x >= era_start and day_type(x) == c["day_type"])
        if rate * n >= FLOOR and share * n >= FLOOR_DAYS:
            return day, rate, rate * n
    return None, rate, rate * n


def era_bounds(c, first_day, window_start, oldest_known):
    known = [first_day[v] for v in c["data_versions"] if v in first_day]
    if any(v not in first_day for v in c["data_versions"]) or not known:
        return window_start, oldest_known - dt.timedelta(days=1), True
    s = min(known)
    return s, s, False


def bucket(fill, today):
    if fill is None:
        return "never (63-day window)"
    weeks = (fill - today).days / 7
    return ("within 4 weeks" if weeks <= 4 else "5-9 weeks" if weeks <= 9 else
            "10-13 weeks" if weeks <= 13 else "14-26 weeks" if weeks <= 26 else "27-52 weeks")


ORDER = ["covered now", "within 4 weeks", "5-9 weeks", "10-13 weeks", "14-26 weeks", "27-52 weeks",
         "never (63-day window)", "no cell yet"]


def table(rows, title):
    print(f"\n## {title}\n")
    print("| Operator, day type | Slots | " + " | ".join(ORDER) + " |")
    print("|---|---:|" + "---:|" * len(ORDER))
    tot = collections.Counter()
    for group in sorted(rows):
        n = sum(rows[group].values())
        tot += rows[group]
        print(f"| {group[0]} {group[1]} | {n} | " + " | ".join(f"{100*rows[group][k]/n:.0f}%" for k in ORDER) + " |")
    n = sum(tot.values())
    print(f"| **All** | {n} | " + " | ".join(f"{100*tot[k]/n:.1f}%" for k in ORDER) + " |")
    by_dt = collections.defaultdict(collections.Counter)
    for g, r in rows.items():
        by_dt[g[1]] += r
    for dtp, r in sorted(by_dt.items()):
        n = sum(r.values())
        print(f"| all {dtp} | {n} | " + " | ".join(f"{100*r[k]/n:.1f}%" for k in ORDER) + " |")


def main():
    day_versions = json.load(open(HERE / "day_versions.json"))
    first_day = {}
    for day, v in sorted(day_versions.items()):
        if v and v not in first_day:
            first_day[v] = dt.date.fromisoformat(day)
    oldest_known = min(dt.date.fromisoformat(d) for d in day_versions)
    slots, collected = load()
    today = collected[-1]
    window_start = today - dt.timedelta(days=WINDOW_DAYS - 1)
    rows = collections.defaultdict(collections.Counter)
    rows_hi = collections.defaultdict(collections.Counter)
    young, young_tot = collections.Counter(), collections.Counter()
    detail = []
    for key, slot in slots.items():
        op, svc, stretch, dtp, p = key
        if slot.get("untimetabled"):
            continue
        c = slot["cell"]
        group = (op, dtp)
        if c is None:
            rows[group]["no cell yet"] += 1
            rows_hi[group]["no cell yet"] += 1
            continue
        lo_start, hi_start, old = era_bounds(c, first_day, window_start, oldest_known)
        young_tot[group] += 1
        if not old and lo_start >= dt.date(2026, 11, 1):
            young[group] += 1
        if c.get("sample_sufficient"):
            rows[group]["covered now"] += 1
            rows_hi[group]["covered now"] += 1
            continue
        f_lo, r_lo, ceil_lo = projected_fill(c, lo_start, collected, today)    # earliest era start: slowest
        f_hi, _r_hi, _ceil_hi = projected_fill(c, hi_start, collected, today)  # latest era start: fastest
        rows[group][bucket(f_lo, today)] += 1
        rows_hi[group][bucket(f_hi, today)] += 1
        detail.append({"operator": op, "service": svc, "stretch": stretch, "day_type": dtp, "period": p,
                       "journeys": c["journeys"], "distinct_days": c["distinct_days"],
                       "era_start": f"{lo_start}" if not old else f"{lo_start}..{hi_start}",
                       "rate_per_day": round(r_lo, 2), "fill_by": str(f_lo) if f_lo else None,
                       "ceiling_in_window": round(ceil_lo, 1)})
    print(f"Window {window_start} to {today} ({WINDOW_DAYS} calendar days, {len(collected)} collected); "
          "slots from each stretch's timetabled hours.")
    table(rows, "Slots by projected fill date, slowest case (older eras started at the window's start)")
    table(rows_hi, "Slots by projected fill date, fastest case (older eras started on 21 October)")
    print("\n## Cells in eras that began on or after 1 November\n")
    for g in sorted(young_tot):
        print(f"- {g[0]} {g[1]}: {young[g]} of {young_tot[g]} drawn slots ({100*young[g]/young_tot[g]:.0f}%)")
    json.dump(detail, open(HERE / "below_floor_cells.json", "w"), indent=0)
    print(f"\n{len(detail)} below-floor cells written to below_floor_cells.json")


if __name__ == "__main__":
    main()
