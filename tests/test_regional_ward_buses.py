"""Every Sussex ward's buses (scripts/regional/build_ward_buses.py): counted
by date, a trip's last call not a departure, the passenger's day from 04:00."""
import csv
import io
import sys
import zipfile
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import pytest  # noqa: E402
from regional.build_ward_buses import build, check_coverage, week_from_monday  # noqa: E402

WEEK = week_from_monday(date(2027, 1, 11))


def _csv(rows, header):
    b = io.StringIO()
    w = csv.writer(b, lineterminator="\n")
    w.writerow(header)
    w.writerows(rows)
    return b.getvalue()


def network(path):
    trips = [("R1", "T1", "WK", [("S1", "07:00:00"), ("S2", "07:10:00"), ("S3", "07:20:00")]),
             ("R1", "T2", "WK", [("S1", "23:30:00"), ("S2", "24:40:00")]),       # a late bus into the night
             ("N9", "T3", "SAT", [("S2", "03:00:00"), ("S1", "03:10:00")]),      # early Saturday: Friday night's
             ("N9", "T4", "SUN", [("S2", "03:00:00"), ("S1", "03:10:00")]),      # early Sunday: Saturday night's
             ("N9", "T5", "SAT", [("S1", "26:30:00"), ("S2", "26:40:00")]),      # 02:30 Sunday on Saturday's calendar
             ("R1", "T6", "WED", [("S4", "10:00:00"), ("S1", "10:10:00")]),     # a stop with buses on Wednesdays only
             ("R1", "T7", "SUN", [("S1", "10:00:00"), ("S2", "10:10:00")])]     # Sunday daytime
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("routes.txt", _csv([("R1", "1"), ("N9", "N9")], ["route_id", "route_short_name"]))
        z.writestr("trips.txt", _csv([(r, s, t) for r, t, s, _ in trips], ["route_id", "service_id", "trip_id"]))
        z.writestr("stop_times.txt", _csv([(t, tm, tm, s, i + 1) for _, t, _, calls in trips for i, (s, tm) in enumerate(calls)],
                                          ["trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence"]))
        z.writestr("calendar.txt", _csv([("WK", 1, 1, 1, 1, 1, 0, 0, "20270101", "20270331"),
                                         ("SAT", 0, 0, 0, 0, 0, 1, 0, "20270101", "20270331"),
                                         ("SUN", 0, 0, 0, 0, 0, 0, 1, "20270101", "20270331"),
                                         ("WED", 0, 0, 1, 0, 0, 0, 0, "20270101", "20270331")],
                                        ["service_id", "monday", "tuesday", "wednesday", "thursday", "friday",
                                         "saturday", "sunday", "start_date", "end_date"]))
        z.writestr("calendar_dates.txt", _csv([], ["service_id", "date", "exception_type"]))
    return path


WARDS_OF = {"S1": ("W1", "Adur"), "S2": ("W1", "Adur"), "S3": ("W2", "Worthing"), "S4": ("W1", "Adur")}
NAMES = {"W1": ("Ward one", "Adur"), "W2": ("Ward two", "Worthing"), "W3": ("No buses", "Arun")}


def test_a_week_counted_as_a_passenger_lives_it(tmp_path):
    doc = build(network(tmp_path / "n.zip"), WARDS_OF, NAMES, WEEK, today="2027-01-01")
    assert doc["measured_week"] == {"monday": "2027-01-11", "saturday": "2027-01-16", "sunday": "2027-01-17"}
    w1 = doc["wards"]["W1"]
    mon = w1["days"]["monday"]
    # S1 07:00, S2 07:10 and S1 23:30 depart; S3 and T2's S2 are last calls.
    # The ward's stops are every stop with a departure in the week: S4 has
    # buses on Wednesdays only, and still counts in the denominator.
    assert mon["departures"] == 3 and w1["stops"] == 3 and mon["departures_per_stop"] == 1.0
    assert (mon["first"], mon["last"]) == ("07:00", "23:30")
    assert mon["departures_after_2300"] == 1 and mon["night"] == 0
    sat = w1["days"]["saturday"]
    # Saturday's passenger day runs 04:00 Saturday to 04:00 Sunday: Sunday's
    # 03:00 and Saturday's 26:30 (02:30 Sunday) are in it; Saturday's own 03:00
    # is the early hours of Saturday, Friday night's.
    assert sat["departures"] == 2 and sat["night"] == 2
    assert (sat["first"], sat["last"]) == ("02:30", "03:00"), "a night bus ends the passenger's day, not starts it"
    assert doc["wards"]["W2"]["stops"] == 0, "a ward reached only by trips' last calls has no departures"
    assert w1["stop_list"] == ["S1", "S2", "S4"] and doc["wards"]["W2"]["stop_list"] == [], \
        "each ward names the stops it counted, which the ward card's shelter figures are taken over"


def test_a_ward_with_no_buses_is_listed_with_none(tmp_path):
    doc = build(network(tmp_path / "n.zip"), WARDS_OF, NAMES, WEEK)
    w3 = doc["wards"]["W3"]
    assert w3["stops"] == 0 and w3["days"]["monday"]["departures_per_stop"] is None


def test_the_week_is_the_one_it_is_given(tmp_path):
    """The weekly run passes the boundary statistics' own dated days, so the
    ward figures and that comparison never describe different weeks."""
    days = {"monday": date(2027, 1, 11), "saturday": date(2027, 1, 16), "sunday": date(2027, 1, 17)}
    net = {"built_on": "2027-01-10", "source": "BODS South East GTFS", "source_sha256": "ab" * 32}
    doc = build(network(tmp_path / "n.zip"), WARDS_OF, NAMES, days, network=net)
    assert doc["measured_week"] == {d: v.isoformat() for d, v in days.items()}
    assert "built 2027-01-10" in doc["data_version"]["network"]


def test_a_week_the_network_does_not_cover_is_refused(tmp_path):
    """A feed starts on the day it is built: counted for a week before that,
    every ward reads zero, which must stop the build, not be published."""
    past = week_from_monday(date(2026, 12, 7))
    doc = build(network(tmp_path / "n.zip"), WARDS_OF, NAMES, past)
    with pytest.raises(SystemExit, match="does not cover"):
        check_coverage(doc, least=1)
    assert check_coverage(build(network(tmp_path / "n.zip"), WARDS_OF, NAMES, WEEK), least=1) == 1


def test_each_published_day_is_checked_for_coverage_on_its_own(tmp_path):
    """A feed ending on Monday still passed with 250 wards served on that day,
    though Saturday and Sunday were wholly outside it."""
    doc = build(network(tmp_path / "n.zip"), WARDS_OF, NAMES, WEEK)
    for day in ("saturday", "sunday"):
        for w in doc["wards"].values():
            w["days"][day]["departures"] = 0
    with pytest.raises(SystemExit, match="saturday"):
        check_coverage(doc, least=1)
