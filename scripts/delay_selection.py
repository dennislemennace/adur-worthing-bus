"""Which measured figure speaks for a stretch of the delay map, at a time.

Shared by the map builder (scripts/build_delay_hotspots.py), the offline
coverage audit (scripts/audit_delay_coverage.py) and, rule for rule, by
app.js (delayCellFor, delayResolve): tests/test_delay_selection.py holds the
two languages to the same answers on the same fixtures.

A cell is one candidate figure: one route pattern and call pair, one schedule
era (or several, pooled), one method family, one day type, one period or hour.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta
import hashlib
import json
import statistics

from observation_contract import LONDON

PERIODS = ("08-10", "10-16", "16-18", "other")
PERIOD_HOURS = {
    "08-10": (8, 9), "10-16": (10, 11, 12, 13, 14, 15), "16-18": (16, 17),
    "other": (0, 1, 2, 3, 4, 5, 6, 7, 18, 19, 20, 21, 22, 23),
}
DAY_TYPES = ("weekday", "weekend")

# The recorder's rectangle (worker/src/recorder.js BBOX, scripts/process_snapshots.py).
RECORDING_BOX = {"west": -0.42, "south": 50.78, "east": -0.10, "north": 50.87}

# How far back the map looks for evidence, shortest first: the shortest window
# that reaches the floor is used, so a well-measured stretch is never diluted
# with older journeys. 180 days stays off by default (seasonal bias, storage).
WINDOWS = (63, 90)
# A figure with no journey in this many days before the map day is older
# evidence only: kept, but never presented as current.
RECENT_DAYS = 35

SELECTION_VERSION = 2


def period_of_hour(hour):
    return next(p for p, hours in PERIOD_HOURS.items() if hour % 24 in hours)


def entry_period(epoch):
    return period_of_hour(datetime.fromtimestamp(epoch, LONDON).hour)


def day_type(day):
    day = date.fromisoformat(day) if isinstance(day, str) else day
    return "weekday" if day.weekday() < 5 else "weekend"


def in_box(point, box=RECORDING_BOX):
    lat, lon = point
    return box["south"] <= lat <= box["north"] and box["west"] <= lon <= box["east"]


def stretch_runs(stretch, slot):
    """True / False when the stretch's timetabled hours say whether a bus runs it
    in the slot; None when they cannot say (an older file, or a day type the
    timetable did not cover): unknown, never "no service"."""
    hours = (stretch.get("timetabled_hours") or {}).get(slot["day_type"]) \
        if isinstance(stretch.get("timetabled_hours"), dict) else None
    if not isinstance(hours, list):
        return None
    wanted = (slot["hour"],) if slot["resolution"] == "hour" else PERIOD_HOURS[slot["period"]]
    return any(h in hours for h in wanted)


def _slot_matches(cell, slot):
    if cell.get("day_type") != slot["day_type"]:
        return False
    if slot["resolution"] == "hour":
        return cell.get("resolution") == "hour" and cell.get("hour") == slot["hour"]
    return cell.get("resolution") == "period" and cell.get("period") == slot["period"]


def legacy_cell_for(doc, stretch_id, slot):
    """app.js delayCellFor before selection_version 2: the cells of the era marked
    latest, the one past the floor first, then the most journeys."""
    cells = [c for c in doc.get("cells") or []
             if c.get("stretch") == stretch_id and c.get("latest") is not False and _slot_matches(c, slot)]
    if not cells:
        return None
    # A stable sort, as Array.prototype.sort is: equal keys keep file order.
    return sorted(cells, key=lambda c: (-int(bool(c.get("sample_sufficient"))), -(c.get("journeys") or 0)))[0]


def sufficient(cell, floor):
    return bool(cell and cell.get("sample_sufficient") and cell.get("median_gained_secs") is not None
                and (cell.get("journeys") or 0) >= floor.get("journeys", 30)
                and (cell.get("distinct_days") or 0) >= floor.get("distinct_days", 5))


def resolve(doc, stretch_id, slot):
    """What the map shows for a stretch at a slot: {"kind": "direct"|"context"|"insufficient"|"none",
    "cell": the figure or None, "context": the whole-day figure when shown}. One answer for the line,
    its popup, the table and the CSV.

    A file from before selection_version 2 has no context and its cells are
    filtered by `latest`, as the old reader did; a newer file names one winner per
    slot, so `latest` never hides another variant's figure."""
    floor = doc.get("floor") or {"journeys": 30, "distinct_days": 5}
    if (doc.get("selection_version") or 1) < SELECTION_VERSION:
        cell = legacy_cell_for(doc, stretch_id, slot)
        return {"kind": "direct" if sufficient(cell, floor) else "insufficient" if cell else "none",
                "cell": cell, "context": None}
    direct = next((c for c in doc.get("cells") or []
                   if c.get("stretch") == stretch_id and c.get("winner") and _slot_matches(c, slot)), None)
    if sufficient(direct, floor) and not direct.get("historical_only"):
        return {"kind": "direct", "cell": direct, "context": None}
    context = None
    if slot["resolution"] == "period":   # exact-hour mode stays strict
        context = next((c for c in doc.get("context_cells") or []
                        if c.get("stretch") == stretch_id and c.get("day_type") == slot["day_type"]), None)
        if not sufficient(context, floor) or context.get("historical_only"):
            context = None
    if context is not None:
        return {"kind": "context", "cell": direct, "context": context}
    return {"kind": "insufficient" if direct else "none", "cell": direct, "context": None}


# ── Choosing a winner from traversals (the builder) ─────────────────────────

def promise_key(pattern, i, j, dtype, start_secs, duration):
    return (pattern, int(i), int(j), dtype, int(start_secs), int(duration))


def forward_promises(fortnight):
    """Every timetabled departure across each adjacent timing-point pair, in the
    forward fortnight the map is drawn from: (pattern, from index, to index, day
    type, scheduled entry seconds after the service day's midnight, kept past
    24:00, scheduled duration). `fortnight` is (day, record_schedule()) pairs."""
    out = set()
    for day, schedule in fortnight:
        dtype = day_type(day)
        for _trip, pattern_id, profile_ref, start, _headsign in schedule["trips"]:
            profile = schedule["profiles"][profile_ref]
            points = [k for k, flag in enumerate(profile["timepoints"]) if flag == 1]
            offsets = profile["offsets"]
            for a, b in zip(points, points[1:]):
                out.add(promise_key(pattern_id, a, b, dtype, start + offsets[a], offsets[b] - offsets[a]))
    return out


def eligibility(leg, promises):
    """Why a traversal cannot count towards today's map, or None. Checked one
    traversal at a time, before any grouping: a departure the current timetable
    no longer promises, or one whose scheduled entry falls in another period
    than its observed entry (a late bus is never moved to an easier period)."""
    key = promise_key(leg["route_pattern"], leg["from_sequence"], leg["to_sequence"], leg["day_type"],
                      leg["scheduled_depart_secs"], leg["scheduled_secs"])
    if key not in promises:
        return "no_current_promise"
    if period_of_hour(int(leg["scheduled_depart_secs"]) // 3600) != entry_period(leg["entry_epoch"]):
        return "scheduled_and_observed_period_differ"
    return None


def journey_key(leg):
    """One bus's one run over one call pair: counted once, whichever builds,
    feeds or archive dates carried it."""
    return (leg["day"], leg.get("operator") or "", leg.get("trip_id") or json.dumps(leg.get("journey_id")),
            leg["from_sequence"], leg["to_sequence"])


def _stats(legs, floor):
    unique = {}
    duplicates = 0
    for leg in sorted(legs, key=lambda l: (l["day"], l.get("entry_epoch") or 0, str(l.get("data_version")))):
        k = journey_key(leg)
        if k in unique:
            duplicates += 1
            continue
        unique[k] = leg
    kept = list(unique.values())
    gains = sorted(l["gained_secs"] for l in kept)
    days = sorted({l["day"] for l in kept})
    ok = len(kept) >= floor["journeys"] and len(days) >= floor["distinct_days"]
    return {
        "journeys": len(kept), "traversals": len(kept), "distinct_days": len(days),
        "duplicates_dropped": duplicates,
        "first_day": days[0] if days else None, "last_day": days[-1] if days else None,
        "median_gained_secs": statistics.median(gains) if gains else None,
        "p90_gained_secs": gains[min(len(gains) - 1, int(len(gains) * .9))] if ok else None,
        "at_least_600s": sum(g >= 600 for g in gains),
        "sample_sufficient": ok,
        "data_versions": sorted({str(l.get("data_version")) for l in kept}),
        "method_versions": sorted({l.get("method_version") for l in kept if l.get("method_version") is not None}),
        "_legs": kept,
    }


def _rank(stats, ident):
    return (stats["sample_sufficient"], stats["journeys"], stats["distinct_days"], stats["last_day"] or "",
            # a stable last resort: the smaller id wins, the same in every run and order
            tuple(-ord(ch) for ch in ident))


def choose(legs, floor, map_day, windows=WINDOWS, recent_days=RECENT_DAYS):
    """The figure for one slot from its eligible traversals, or None.

    First one pattern, call pair, era and method family; failing the floor,
    eras of the same pattern and call pair pooled (each journey keeps its own
    scheduled time; a journey carried by two builds counts once). Each tried in
    the shortest window first. Candidates meeting the floor, then more journeys,
    more days, newer evidence, a stable id. Two qualifying variants in different
    bands are flagged, never mixed."""
    if not legs:
        return None
    map_day = date.fromisoformat(map_day) if isinstance(map_day, str) else map_day
    best = historical = None
    recent = (map_day - timedelta(days=recent_days - 1)).isoformat()
    for window in windows:
        # `window` calendar days ending with the map day: 63 means the map day and the 62 before it.
        cutoff = (map_day - timedelta(days=window)).isoformat()
        in_window = [l for l in legs if cutoff < l["day"] <= map_day.isoformat()] if window else legs
        for mode in ("single_era", "pooled_eras"):
            groups = defaultdict(list)
            for leg in in_window:
                base = (leg["route_pattern"], leg["from_sequence"], leg["to_sequence"], leg["method_family"])
                groups[base + ((leg["schedule_era"],) if mode == "single_era" else ())].append(leg)
            scored = []
            for key, group in groups.items():
                ident = hashlib.sha256(json.dumps([mode, *map(str, key)]).encode()).hexdigest()[:16]
                stats = _stats(group, floor)
                scored.append(((stats["sample_sufficient"] and stats["last_day"] >= recent, *_rank(stats, ident)), ident, key, stats))
            if not scored:
                continue
            scored.sort(reverse=True)
            rank, ident, key, stats = scored[0]
            candidate = {**stats, "selection": mode, "window_days": window, "candidate_id": ident,
                         "route_pattern": key[0], "from_sequence": key[1], "to_sequence": key[2],
                         "method_family": key[3], "schedule_era": key[4] if mode == "single_era" else None,
                         "eras_pooled": len({l["schedule_era"] for l in stats["_legs"]}),
                         "candidates": len(scored)}
            qualifying = [s for r, _i, _k, s in scored if s["sample_sufficient"]]
            if len(qualifying) > 1:
                bands = {band_of(s["median_gained_secs"]) for s in qualifying}
                if len(bands) > 1:
                    candidate["variant_conflict"] = sorted(bands)
            if best is None or (candidate["sample_sufficient"] and not best["sample_sufficient"]) \
                    or (not best["sample_sufficient"] and candidate["journeys"] > best["journeys"]):
                best = candidate
            if candidate["sample_sufficient"]:
                if stats["last_day"] >= recent:
                    return candidate
                if historical is None:
                    historical = dict(candidate, historical_only=True)
    return historical or best


# The map's bands (app.js DELAY_BANDS), for flagging conflicts.
BANDS = ((60, "green"), (120, "yellow"), (150, "amber"), (float("inf"), "red"))


def band_of(median):
    if median is None:
        return "none"
    return next(name for limit, name in BANDS if median < limit)
