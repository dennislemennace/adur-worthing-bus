"""The boundary band splits stops by the council that owns them.

Until 16 December 2026 the band split stops at a longitude line, -0.216,
drawn through Portslade. The real boundary is not a meridian: it bends west
round Portslade Village and Mile Oak, so 43 Brighton & Hove stops fell on the
"West Sussex" side and the published comparison credited West Sussex with
Brighton & Hove's buses. Weekday departures per stop read 64.9 against 99.9
(65%); split by council, the same build gives 45.6 against 103.1 (44%).

A stop's NaPTAN ATCO code names its council in its first four characters:
4400 West Sussex, 1490 Brighton & Hove.

Run with:  pytest tests/test_evidence_council_split.py
"""

import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import build_evidence as be      # noqa: E402


def _inside(area_id):
    area = next(a for a in be.load_areas()["areas"] if a["id"] == area_id)
    x0, y0, x1, y1 = be.bbox(area["rings"])
    for i in range(1, 40):
        for j in range(1, 40):
            lon, lat = x0 + (x1 - x0) * i / 40, y0 + (y1 - y0) * j / 40
            if be.in_rings(area["rings"], lon, lat):
                return lat, lon
    raise AssertionError(f"no point found inside {area_id}")


def _stops(rows):
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE stops (sid INTEGER PRIMARY KEY, stop_id TEXT, name TEXT, lat REAL, lon REAL)")
    con.executemany("INSERT INTO stops VALUES (?,?,?,?,?)", rows + [
        (90, "4400AD0900", "Lancing", *_inside("lancing")),
        (91, "149000000091", "South Portslade", *_inside("south-portslade")),
    ])
    return con


def _band(members, sid):
    return [side for group, side in members.get(sid, []) if group == "band"]


BASE = [(1, "4400AD0001", "Shoreham", 50.83, -0.24),
        (2, "149000000002", "Hove", 50.83, -0.19)]


def _added(stop):
    """The stop's band sides, and how the band's stop counts move when it is added."""
    _, before = be.bucket_stops(_stops(BASE), be.load_areas())
    members, after = be.bucket_stops(_stops(BASE + [stop]), be.load_areas())
    moved = {side: after["band"][side] - before["band"][side] for side in ("west", "east")}
    return _band(members, stop[0]), moved


def test_a_brighton_and_hove_stop_west_of_the_line_counts_as_brighton_and_hove():
    # Mile Oak sits west of -0.216 and has always been in Brighton & Hove.
    sides, moved = _added((3, "149000007001", "Mile Oak", 50.845, -0.225))
    assert sides == ["east"], "a 1490 stop is Brighton & Hove wherever it sits"
    assert moved == {"west": 0, "east": 1}


def test_a_west_sussex_stop_east_of_the_line_counts_as_west_sussex():
    sides, moved = _added((3, "4400AD0003", "Fishersgate", 50.835, -0.21))
    assert sides == ["west"], "a 4400 stop is West Sussex wherever it sits"
    assert moved == {"west": 1, "east": 0}


def test_a_stop_owned_by_neither_council_is_left_out_of_the_band():
    # Nothing in the band today, but a coach stop with another area's code must
    # not be guessed onto a side.
    sides, moved = _added((3, "2400A0000003", "Elsewhere", 50.83, -0.20))
    assert sides == []
    assert moved == {"west": 0, "east": 0}
