#!/usr/bin/env python3
"""Write detected-diversions.json: stops the buses have stopped passing.

Diversions are recorded by hand from the operators' notices
(data/disruptions.json). Some are never announced, or are announced late. This
finds them in the buses' own recorded positions, nightly, and says so plainly
as detected, not confirmed (asked for on 6 November 2026).

The measure, for each operator, route, direction and stop: the share of the
day's journeys actually seen at the stop (a position within the stop's radius),
against those only filled in between sightings (`estimated`, flagged
interpolated). A bus sampled once a minute misses some stops on an ordinary
day, so each stop is compared with its own usual share, not with 100%.

A stop is a candidate when, on each of the last RECENT_DAYS days, at most
RECENT_SHARE of at least RECENT_JOURNEYS journeys were seen there, and, over
the window's days before that low run began, at least USUAL_SHARE of at least
USUAL_JOURNEYS were. Neighbouring candidates on a route make one stretch. Nothing here is a
recorded diversion until a person confirms it: each new detection becomes a
notice for the maintainer (notify_warnings.py), and
`scripts/add_disruption.py --from-detected <id>` drafts the entry.

    python scripts/build_detected_diversions.py --observations inputs/window
        [--out detected-diversions.json] [--notices notices.tsv] [--previous-index previous-index.json]
"""

import argparse
import hashlib
import json
import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

USUAL_SHARE = 0.6
USUAL_JOURNEYS = 20
RECENT_SHARE = 0.15
RECENT_JOURNEYS = 6
RECENT_DAYS = 2
# Days a detection is held open with no evidence either way (its operator's
# buses not recorded at its stops), before it is let go.
HOLD_DAYS = 7
METHOD = ("For each operator, route, direction and stop, the share of the day's journeys seen at the stop in their "
          f"recorded positions. A stop where at least {round(USUAL_SHARE * 100)}% of {USUAL_JOURNEYS} or more journeys "
          f"were seen on the window's days before the low run began, and at most {round(RECENT_SHARE * 100)}% of "
          f"{RECENT_JOURNEYS} or more on each of the last {RECENT_DAYS} days, is a candidate; neighbouring candidates "
          "make one stretch. A detection not found again is carried while its stops are still missed, held while "
          "there is no evidence either way (up to a week), and ended only once buses are seen passing again.")
CAVEATS = [
    "Detected from the buses' own positions, not confirmed by the operator.",
    "Positions are recorded once a minute, so a stop passed quickly can be missed on an ordinary day; each stop is "
    "compared with its own usual share.",
    "A stretch at the very end of a route can be missed, since nothing is filled in after the last sighting.",
]


def _seen(row) -> bool:
    return not row.get("estimated") and "interpolated" not in (row.get("quality_flags") or [])


def detect(rows):
    """(The detected stretches, the days the window holds.)"""
    days = sorted({r["day"] for r in rows if r.get("day")})
    if len(days) <= RECENT_DAYS:
        return [], days
    recent, earlier = days[-RECENT_DAYS:], days[:-RECENT_DAYS]
    stats = {}
    for r in rows:
        if not r.get("atco") or not r.get("service") or not r.get("day"):
            continue
        key = (r.get("operator", ""), r["service"], r.get("direction") or "", r["atco"])
        d = stats.setdefault(key, {"days": {}, "name": r.get("stop_name", ""), "index": []})
        x = d["days"].setdefault(r["day"], [0, 0])
        x[0] += _seen(r)
        x[1] += 1
        d["index"].append(r.get("stop_index") or 0)
    flagged = {}
    for key, d in stats.items():
        shares = []
        for day in recent:
            seen, total = d["days"].get(day, [0, 0])
            if total < RECENT_JOURNEYS or seen / total > RECENT_SHARE:
                break
            shares.append((seen, total))
        else:
            # When it began: walking back, the first day that was already low.
            # A day with too few journeys recorded says nothing either way and
            # is stepped over: stopping at it put the diverted days before it
            # into the baseline (review, 28 November 2026).
            first = recent[0]
            for day in reversed(earlier):
                seen, total = d["days"].get(day, [0, 0])
                if total < RECENT_JOURNEYS:
                    continue
                if seen / total <= RECENT_SHARE:
                    first = day
                else:
                    break
            # The usual share from the days *before* the low run only. Taken
            # from every earlier day, a diversion's own days joined it and
            # pulled it under USUAL_SHARE after about 12 days, and the
            # detection vanished while the buses still did not pass (10
            # November 2026 review, section 5.1).
            before = [day for day in earlier if day < first]
            base_seen = sum(d["days"].get(day, [0, 0])[0] for day in before)
            base_total = sum(d["days"].get(day, [0, 0])[1] for day in before)
            if base_total < USUAL_JOURNEYS or base_seen / base_total < USUAL_SHARE:
                continue
            flagged[key] = {"usual": base_seen / base_total,
                            "recent": sum(s for s, _ in shares) / sum(t for _, t in shares),
                            "journeys": sum(t for _, t in shares), "first_seen": first}
    # Neighbouring flagged stops, in the route's own order, make one stretch.
    out = []
    routes = {}
    for key, d in stats.items():
        routes.setdefault(key[:3], []).append((statistics.median(d["index"]), key))
    for route, stops in sorted(routes.items()):
        stops.sort()
        run = []
        for _, key in stops + [(None, None)]:
            if key in flagged:
                run.append(key)
                continue
            if run:
                out.append(_stretch(route, run, stats, flagged, recent[-1]))
                run = []
    return out, days


def _stretch(route, keys, stats, flagged, last_day):
    operator, service, direction = route
    f = [flagged[k] for k in keys]
    first = min(x["first_seen"] for x in f)
    ident = hashlib.sha1(f"{operator}|{service}|{direction}|{keys[0][3]}|{first}".encode()).hexdigest()[:12]
    usual = min(x["usual"] for x in f)
    recent = max(x["recent"] for x in f)
    return {
        "id": ident,
        "operator": operator, "service": service, "direction": direction,
        "stops": [{"atco": k[3], "name": stats[k]["name"]} for k in keys],
        "first_seen": first, "last_seen": last_day,
        "journeys": min(x["journeys"] for x in f),
        "usual_share": round(usual, 2), "recent_share": round(recent, 2),
        # Two or more stops in a row, none seen at all, against a usual share
        # of four in five: as clear as this measure gets.
        "confidence": "high" if len(keys) >= 2 and recent == 0 and usual >= 0.8 else "medium",
    }


def evidence(rows, det, day) -> str:
    """What `day` says of an earlier detection: "recovered", "still" or
    "unknown". Judged at the stretch's stops, on its own operator, route and
    direction: at least half its stops with RECENT_JOURNEYS or more journeys,
    and all of those seen on more than RECENT_SHARE of them (recovered) or on
    no more (still). Anything less is unknown, and closes nothing: a night
    with only another operator's buses closed a Stagecoach issue (review,
    28 November 2026)."""
    stops = {s["atco"] for s in det.get("stops") or []}
    ident = (det.get("operator", ""), det.get("service", ""), det.get("direction") or "")
    per = {}
    for r in rows:
        if r.get("day") != day or r.get("atco") not in stops:
            continue
        if (r.get("operator", ""), r.get("service", ""), r.get("direction") or "") != ident:
            continue
        x = per.setdefault(r["atco"], [0, 0])
        x[0] += _seen(r)
        x[1] += 1
    judged = [seen / total for seen, total in per.values() if total >= RECENT_JOURNEYS]
    if not stops or len(judged) * 2 < len(stops):
        return "unknown"
    if all(v > RECENT_SHARE for v in judged):
        return "recovered"
    if all(v <= RECENT_SHARE for v in judged):
        return "still"
    return "unknown"


def reconcile(found, previous, rows):
    """(Tonight's detections, the ids held open, whether to sweep.)

    Each of the previous build's detections not found tonight is judged on
    the window's newest day. Recovered, it goes, and its issue closes. Still
    low, it is carried: a diversion longer than the window has no baseline
    left in it, but the buses still miss the stops. Unknown, it is kept as it
    was and its issue held open, for up to HOLD_DAYS past its last sighting.
    The sweep of other open issues runs only on a night with nothing unknown.
    """
    days = sorted({r["day"] for r in rows if r.get("day")})
    if not days:
        # No evidence at all: last night's detections are kept as they were,
        # so the next night still has them to judge.
        current = {d["id"] for d in found}
        return list(found) + [d for d in previous if d.get("id") not in current], \
            {d["id"] for d in previous}, False
    newest = days[-1]
    out = list(found)
    current = {d["id"] for d in found}
    held = set()
    for det in previous:
        if det.get("id") in current:
            continue
        state = evidence(rows, det, newest)
        if state == "still":
            out.append({**det, "last_seen": newest, "carried": True})
        elif state == "unknown":
            last = det.get("last_seen") or det.get("first_seen") or newest
            if (datetime.fromisoformat(newest) - datetime.fromisoformat(last)).days <= HOLD_DAYS:
                out.append({**det, "evidence": "none on the newest day"})
                held.add(det["id"])
    return out, held, not held


def notice_lines(found, previous_ids, held=frozenset(), sweep=True):
    """Lines for notify_warnings.py: a warning per detection (the same key each
    night, so its issue is kept up to date, not opened again), and a clear for
    each of last night's that has gone, so its issue closes itself. One held
    for want of evidence is neither (`hold`). The sweep line clears any other
    open one tonight did not find: "last night's" is the previous published
    build, which after a catch-up is not last night."""
    current = {d["id"] for d in found} - set(held)
    lines = [f"detected-diversion:{i}\tclear\n" for i in sorted(set(previous_ids) - current - set(held))]
    lines += [f"detected-diversion:{i}\thold\n" for i in sorted(held)]
    if sweep:
        lines.append("detected-diversion:*\tsweep\n")
    found = [d for d in found if d["id"] not in held]
    for d in found:
        names = ", ".join(s["name"] for s in d["stops"][:4]) + ("…" if len(d["stops"]) > 4 else "")
        lines.append(f"detected-diversion:{d['id']}\twarn\tThe {d['service']} ({d['operator']}, "
                     f"{d['direction'] or 'one way'}) has passed {len(d['stops'])} stop"
                     f"{'s' if len(d['stops']) != 1 else ''} it usually serves ({names}) on almost no journeys "
                     f"since {d['first_seen']}. Draft it with `scripts/add_disruption.py --from-detected {d['id']}`.\n")
    return lines


def previous_detections(index_path: str, base: str):
    """Last night's detections, from the published build the previous index
    names: [] when that build had none, None when they could not be read.
    Unreadable is not empty: it clears nothing tonight and sweeps nothing."""
    try:
        index = json.loads(Path(index_path).read_text(encoding="utf-8"))
        art = (index.get("artifacts") or {}).get("detected-diversions.json")
        if not art:
            return []
        from published_fetch import read_published
        doc = json.loads(read_published(f"{base}/{art['file']}").decode("utf-8"))
        return [d for d in doc.get("detections", []) if d.get("id")]
    except Exception as exc:                            # noqa: BLE001
        print(f"::warning::Last night's detected diversions could not be read ({exc!r}); "
              "nothing is cleared tonight.")
        return None


def previous_ids(index_path: str, base: str) -> set:
    return {d["id"] for d in previous_detections(index_path, base) or []}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--observations", nargs="+", required=True)
    ap.add_argument("--out", default="detected-diversions.json")
    ap.add_argument("--notices", help="append a line per new detection for notify_warnings.py")
    ap.add_argument("--previous-index", help="the previous published index, to clear detections that have gone")
    ap.add_argument("--published", default="https://adur-worthing-submissions.dennislemennace.workers.dev/journey-times")
    args = ap.parse_args()
    from query_reliability import load_observations
    rows, _meta = load_observations(args.observations)
    found, days = detect(rows)
    before = previous_detections(args.previous_index, args.published) if args.previous_index else []
    unreadable = before is None
    found, held, sweep = reconcile(found, before or [], rows)
    if unreadable:
        before, sweep = [], False      # nothing known to clear, so nothing is
    doc = {"as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "window": {"from": days[0] if days else None, "to": days[-1] if days else None, "days": len(days)},
           "method": METHOD, "caveats": CAVEATS, "detections": found}
    Path(args.out).write_text(json.dumps(doc, separators=(",", ":"), ensure_ascii=False), encoding="utf-8")
    if args.notices:
        with open(args.notices, "a", encoding="utf-8") as fh:
            fh.writelines(notice_lines(found, {d["id"] for d in before}, held, sweep))
    print(f"Wrote {args.out}: {len(found)} detected stretch{'es' if len(found) != 1 else ''} over {len(days)} days")
    return 0


if __name__ == "__main__":
    sys.exit(main())
