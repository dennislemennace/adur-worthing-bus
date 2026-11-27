"""Draft every destination's names, longest to shortest, for review.

25 November 2026 feedback: a fixed list of each destination in five lengths,
so every place that shows one (the board, a favourite's card, the map, the
Bus tab) can use the longest that fits, rather than cutting a name mid-word.
The forms are `full_with_stop` ("Swansea, City Bus Station"), `full`
("Swansea"), `max20`, `max10` and `max4`.

The builder drafts them from the timetable's headsigns with plain rules, and
marks each `"reviewed": false`. A person reads each one and sets `reviewed`;
the site uses an entry only once it is reviewed, so a draft never reaches a
passenger. Run weekly, it keeps reviewed entries as they are, adds new
headsigns as drafts and says which, and never fails a build over a new one.

    python scripts/build_destination_names.py            # data/destination_names.json
    python scripts/build_destination_names.py --check    # list headsigns with no entry
"""

import argparse
import json
import re
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

OUT = ROOT / "data" / "destination_names.json"
LIMITS = {"max20": 20, "max10": 10, "max4": 4}

# Shortened in this order until a form fits: the words a destination board
# abbreviates, and the way a passenger would read them.
ABBREVIATIONS = [
    (r"\bRailway Station\b", "Station"), (r"\bRail Station\b", "Station"), (r"\bBus Station\b", "Bus Stn"),
    (r"\bShopping Centre\b", "Centre"), (r"\bIndustrial Estate\b", "Ind Est"), (r"\bUniversity\b", "Uni"),
    (r"\bHospital\b", "Hosp"), (r"\bStation\b", "Stn"), (r"\bCentre\b", "Ctr"), (r"\bRoad\b", "Rd"),
    (r"\bStreet\b", "St"), (r"\bAvenue\b", "Ave"), (r"\bSquare\b", "Sq"), (r"\bPark\b", "Pk"),
    (r"\bNorth\b", "N"), (r"\bSouth\b", "S"), (r"\bEast\b", "E"), (r"\bWest\b", "W"),
]
GENERIC = {"the", "of", "and", "at", "for", "bus", "stn", "station", "centre", "ctr", "rd", "road", "st", "street"}


def _clean(text: str) -> str:
    text = re.sub(r"\s*\([^)]*\)", "", text or "")
    return " ".join(text.replace(",", " ,").split()).replace(" ,", ",")


def _fit(text: str, limit: int) -> str:
    """`text` shortened by ABBREVIATIONS, then cut at a word, to `limit`."""
    t = _clean(text)
    for pattern, short in ABBREVIATIONS:
        if len(t) <= limit:
            return t
        t = re.sub(pattern, short, t)
    if len(t) <= limit:
        return t
    words, out = t.replace(",", "").split(), ""
    for w in words:
        nxt = f"{out} {w}".strip()
        if len(nxt) > limit:
            break
        out = nxt
    return out or t[:limit]


def _code(text: str) -> str:
    """A four-letter draft: the first word that names the place, its first
    four letters. The style is yours to choose on review."""
    words = [w for w in re.findall(r"[A-Za-z]+", _clean(text)) if w.lower() not in GENERIC]
    if not words:
        return ""
    if len(words) >= 2 and len(words[0]) <= 3:
        return (words[0][:2] + words[1][:2]).upper()
    return words[0][:4].upper()


def draft(place: str, stop: str = "") -> dict:
    full = _clean(place) or place
    return {"full_with_stop": f"{full}, {_clean(stop)}" if stop else full, "full": full,
            "max20": _fit(full, 20), "max10": _fit(full, 10), "max4": _code(full), "reviewed": False}


def headsigns(tt) -> list:
    """[(operator, headsign, place, stop)] for every headsign the timetable has."""
    from api import place_names
    seen = {}
    for trip in tt.trips.values():
        rid = trip.get("route_id", "")
        op, hs = tt.noc_for_route(rid), (trip.get("headsign") or "").strip()
        if not hs or (op, hs) in seen:
            continue
        far = hs.split(" - ")[-1].strip() or hs          # a coach writes its whole journey
        place, stop = place_names.coach_destination(far, op)
        seen[(op, hs)] = (place, stop)
    return sorted((op, hs, place, stop) for (op, hs), (place, stop) in seen.items())


def build(tt, previous: dict, today: str) -> tuple:
    """(The document, the keys added as new drafts.)"""
    before = {(e["operator"], e["headsign"]): e for e in previous.get("names") or []}
    out, added = [], []
    for op, hs, place, stop in headsigns(tt):
        old = before.get((op, hs))
        if old and old.get("reviewed"):
            out.append(old)
            continue
        out.append({"operator": op, "headsign": hs, **draft(place, stop),
                    **({"note": old["note"]} if old and old.get("note") else {})})
        if not old:
            added.append((op, hs))
    doc = {
        "_comment": ("Each destination in five lengths, longest first (scripts/build_destination_names.py). "
                     "Drafts are marked reviewed: false and are not shown on the site until a person sets "
                     "reviewed: true. max4 drafts are the first four letters of the place's first word: the "
                     "style is for review."),
        "source_url": "https://data.bus-data.dft.gov.uk/timetable/download/",
        "checked_on": today,
        "limits": LIMITS,
        "names": out,
    }
    return doc, added


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--timetable", default=str(ROOT / "data" / "timetable.sqlite"))
    ap.add_argument("--out", default=str(OUT))
    ap.add_argument("--check", action="store_true", help="list headsigns with no entry; write nothing")
    args = ap.parse_args(argv)
    from api.timetable_db import Timetable
    tt = Timetable(Path(args.timetable), allow_fetch=False)
    try:
        previous = json.loads(Path(args.out).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        previous = {}
    doc, added = build(tt, previous, date.today().isoformat())
    for op, hs in added:
        print(f"::notice::New destination to review: {op} {hs!r}")
    if args.check:
        return 0
    Path(args.out).write_text(json.dumps(doc, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    reviewed = sum(1 for e in doc["names"] if e.get("reviewed"))
    print(f"{len(doc['names'])} destinations, {reviewed} reviewed, {len(added)} new drafts")
    return 0


if __name__ == "__main__":
    sys.exit(main())
