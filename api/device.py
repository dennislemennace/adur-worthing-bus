"""The device API, /api/device/v1/: what the bus-companion travel aid needs from the live feed,
and nothing more. Approved by the owner on 7 December 2026 (bus-companion's ADR-0011 and its
protocol/device-api.md).

The device asks for the buses on one line and works out for itself which one it is on, so a
passenger's position is never sent here. Every answer is built from the shared 15 s vehicle cache
and the curated disruptions file: no BODS call is added, and TransportAPI is never touched.

Pure functions, so they are tested without the app; api/main.py serves them.
"""

import re
import time
from datetime import datetime
from typing import Optional

from api import local_disruptions, trip_match

VERSION = 1

# Operator codes that publish the same buses, as app.js's FLEET_OPERATOR and local_disruptions.
_FAMILIES = {"SCSC": "SCSO", "CMPA": "COMT"}

NOC_PATTERN = r"^[A-Z]{4}$"
LINE_PATTERN = r"^[A-Za-z0-9]{1,8}$"

CREDIT_REGISTRATIONS = "Registrations from bustimes.org"


def _op(code: Optional[str]) -> str:
    return _FAMILIES.get(code or "", code or "")


def _line(name: Optional[str]) -> str:
    # Exact, as local_disruptions._line: the N700 is not the 700.
    return "".join(str(name or "").split()).upper()


def fleet_key(vehicle_ref) -> str:
    """The fleet list's key for a vehicle reference, as app.js's fleetEntry makes it:
    upper case, an "ABCD-" operator prefix dropped, then letters and digits only."""
    k = str(vehicle_ref or "").upper()
    k = re.sub(r"^[A-Z]{4}-", "", k)
    return re.sub(r"[^A-Z0-9]", "", k)


def registration(fleet: Optional[dict], operator_ref: Optional[str], vehicle_ref) -> Optional[str]:
    """The bus's registration from data/fleet.json (bustimes.org, credited), or None."""
    ops = (fleet or {}).get("operators") or {}
    op = ops.get(_op(operator_ref)) or ops.get(operator_ref or "")
    if not op or not vehicle_ref:
        return None
    row = (op.get("vehicles") or {}).get(fleet_key(vehicle_ref))
    reg = row.get("r") if isinstance(row, dict) else None
    return reg or None


# A report this far ahead of our clock is a fault, not a bus from the future.
FUTURE_TOLERANCE_S = 60


def _seen_at(recorded_at, now: datetime) -> tuple:
    """(when the bus was seen, how long ago), both whole seconds, so that the
    payload's t - age_s is exactly `at` on every poll of the same report: with
    age rounded from a fractional clock it moved by a second between polls and
    read as a new report. (None, None) when unreadable or in the future."""
    try:
        at = datetime.fromisoformat(str(recorded_at).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None, None
    if at.tzinfo is None:
        return None, None
    at_s, now_s = int(at.timestamp()), int(now.timestamp())
    if at_s > now_s + FUTURE_TOLERANCE_S:
        return None, None
    return at_s, max(0, now_s - at_s)


def _num(value, digits: int) -> Optional[float]:
    try:
        x = float(value)
    except (TypeError, ValueError):
        return None
    return round(x, digits) if x == x else None


def _bus(v: dict, now: datetime, fleet: Optional[dict]) -> Optional[dict]:
    """One bus in the device's short keys, or None without a position.

    `src` is "declared" when the bus named its journey itself (trip_match.DECLARED_SOURCES),
    "inferred" when WBB matched it, and null with no trip. `late_s` is given only for a declared
    journey, as /api/vehicle does: an inferred one's lateness is a guess about a guess.
    """
    lat, lon = _num(v.get("latitude"), 5), _num(v.get("longitude"), 5)
    if lat is None or lon is None:
        return None
    trip = v.get("trip_id") or None
    declared = bool(trip) and v.get("trip_source") in trip_match.DECLARED_SOURCES
    brg = _num(v.get("bearing"), 0)
    late = v.get("lateness_secs") if declared else None
    at, age = _seen_at(v.get("recorded_at"), now)
    return {
        "ref": v.get("vehicle_ref"),
        "reg": registration(fleet, v.get("operator_ref"), v.get("vehicle_ref")),
        "lat": lat,
        "lon": lon,
        "brg": int(brg) if brg is not None else None,
        "age_s": age,
        "at": at,
        "trip": trip,
        "src": "declared" if declared else ("inferred" if trip else None),
        "late_s": int(late) if isinstance(late, (int, float)) else None,
        "dest": v.get("trip_headsign") or v.get("destination") or None,
    }


def vehicles_payload(vehicles: list, noc: str, line: str, now: datetime,
                     fleet: Optional[dict] = None, feed_ok: bool = True) -> dict:
    """The live buses on one operator's line, in the device's short keys (see _bus)."""
    out = []
    for v in vehicles or []:
        if _op(v.get("operator_ref")) != _op(noc) or _line(v.get("service_ref")) != _line(line):
            continue
        item = _bus(v, now, fleet)
        if item is not None:
            out.append(item)
    # `feed`: whether the live feed answered. Unavailable is not an empty road:
    # the device keeps tracking on its own rather than dropping what it knew.
    body = {"v": VERSION, "t": int(now.timestamp()), "noc": noc, "line": line, "vehicles": out,
            "feed": "ok" if feed_ok else "unavailable"}
    if any(item["reg"] for item in out):
        body["credit"] = CREDIT_REGISTRATIONS
    return body


# Several lines in one answer (9 December 2026): a stop at a big interchange is served by many
# lines, and asking for each in turn at 12 a minute would leave each one minutes old.
MAX_LINES = 12
_WANT_ITEM = re.compile(r"^([A-Z]{4})\.([A-Za-z0-9]{1,8})$")


# The longest list parse_lines accepts: MAX_LINES items of a four-letter code,
# a dot and up to eight characters, with a comma between each.
MAX_WANT_LENGTH = MAX_LINES * (4 + 1 + 8) + (MAX_LINES - 1)


def parse_lines(want: str) -> Optional[list]:
    """"SCSO.700,BHBC.1" -> [("SCSO", "700"), ("BHBC", "1")], repeats dropped (SCSC.700 is the
    same buses as SCSO.700, so only the first is kept); None if any item is malformed, or more
    than MAX_LINES distinct lines are asked for."""
    out: list = []
    seen: set = set()
    for item in (want or "").split(","):
        m = _WANT_ITEM.match(item)
        if not m:
            return None
        noc, line = m.groups()
        if (_op(noc), _line(line)) not in seen:
            seen.add((_op(noc), _line(line)))
            out.append((noc, line))
    return out if 0 < len(out) <= MAX_LINES else None


def lines_payload(vehicles: list, lines: list, now: datetime, fleet: Optional[dict] = None,
                  feed_ok: bool = True) -> dict:
    """The live buses on each asked line, each bus as vehicles_payload gives it plus the line it
    was asked for as ("noc", "line")."""
    wanted = {(_op(noc), _line(line)): (noc, line) for noc, line in lines}
    out = []
    for v in vehicles or []:
        asked = wanted.get((_op(v.get("operator_ref")), _line(v.get("service_ref"))))
        if asked is None:
            continue
        item = _bus(v, now, fleet)
        if item is not None:
            item["noc"], item["line"] = asked
            out.append(item)
    body = {"v": VERSION, "t": int(now.timestamp()),
            "lines": [{"noc": noc, "line": line} for noc, line in lines], "vehicles": out,
            "feed": "ok" if feed_ok else "unavailable"}
    if any(item["reg"] for item in out):
        body["credit"] = CREDIT_REGISTRATIONS
    return body


def disruptions_payload(entries: list, noc: str, line: str, now: datetime) -> dict:
    """Notices in force now that keep this line's buses off stops: the curated ones
    (data/disruptions.json, from operators' and councils' own pages), labelled "confirmed", or
    "observed" when we saw it on the road rather than read it in a notice.

    Detected diversions (the nightly build's, unconfirmed by design) are not served yet."""
    out = []
    for e in entries or []:
        if not e.get("stops_not_served") or not local_disruptions.in_force(e, now):
            continue
        names_line = any(_op(l.get("operator")) == _op(noc) and _line(l.get("line")) == _line(line)
                         for l in e.get("lines", []))
        whole_stop = not e.get("parent") and not e.get("lines")
        if not (names_line or whole_stop):
            continue
        out.append({
            "id": e.get("id"),
            "kind": "observed" if e.get("observed") else "confirmed",
            "summary": e.get("summary"),
            "stops_not_served": [s.get("atco") for s in e.get("stops_not_served", []) if s.get("atco")],
            "starts": e.get("starts"),
            "ends": e.get("ends"),
            "source_url": e.get("source_url"),
            # Its scope, so the device can tell a closure for some journeys, or only in
            # some hours, from one for every bus all day.
            "lines": [{"noc": l.get("operator"), "line": l.get("line")} for l in e.get("lines", [])],
            **({"only_journeys_via": list(e["only_journeys_via"])} if e.get("only_journeys_via") else {}),
            **({"daily": dict(e["daily"])} if e.get("daily") else {}),
        })
    return {"v": VERSION, "t": int(now.timestamp()), "noc": noc, "line": line, "disruptions": out}


def status_payload(now: datetime, timetable) -> dict:
    ready = timetable is not None and timetable.ok()
    return {"v": VERSION, "t": int(now.timestamp()), "ready": ready,
            "trips": len(timetable.trips) if ready else 0}


class RateLimit:
    """At most `limit` requests per `window_s` seconds from one address to one endpoint, kept in
    memory (it starts again when the instance does, which is fine for a courtesy limit).

    Mobile networks put many phones behind one address, so the limit allows a few devices
    polling every 15 s rather than one."""

    def __init__(self, limit: int = 12, window_s: float = 60.0, max_keys: int = 10000):
        from collections import OrderedDict
        self.limit, self.window_s, self.max_keys = limit, window_s, max_keys
        self._seen = OrderedDict()      # least recently active first

    def allow(self, key: str, now: Optional[float] = None) -> bool:
        now = time.monotonic() if now is None else now
        recent = [t for t in self._seen.get(key, ()) if now - t < self.window_s]
        allowed = len(recent) < self.limit
        if allowed:
            recent.append(now)
        self._seen[key] = recent
        self._seen.move_to_end(key)
        # Expired addresses leave from the front, a few at a time; past the cap
        # the least recently active go first, so memory has a real bound.
        while self._seen:
            first, ts = next(iter(self._seen.items()))
            if len(self._seen) > self.max_keys or not ts or now - ts[-1] >= self.window_s:
                self._seen.popitem(last=False)
            else:
                break
        return allowed
