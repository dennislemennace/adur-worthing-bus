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

from regional.build_ward_buses import build  # noqa: E402


def _csv(rows, header):
    b = io.StringIO()
    w = csv.writer(b, lineterminator="\n")
    w.writerow(header)
    w.writerows(rows)
    return b.getvalue()


def network(path):
    trips = [("R1", "T1", "WK", [("S1", "07:00:00"), ("S2", "07:10:00"), ("S3", "07:20:00")]),
             ("R1", "T2", "WK", [("S1", "23:30:00"), ("S2", "24:40:00")]),       # a late bus into the night
             ("N9", "T3", "SAT", [("S2", "03:00:00"), ("S1", "03:10:00")])]      # Saturday's early hours
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("routes.txt", _csv([("R1", "1"), ("N9", "N9")], ["route_id", "route_short_name"]))
        z.writestr("trips.txt", _csv([(r, s, t) for r, t, s, _ in trips], ["route_id", "service_id", "trip_id"]))
        z.writestr("stop_times.txt", _csv([(t, tm, tm, s, i + 1) for _, t, _, calls in trips for i, (s, tm) in enumerate(calls)],
                                          ["trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence"]))
        z.writestr("calendar.txt", _csv([("WK", 1, 1, 1, 1, 1, 0, 0, "20270101", "20270331"),
                                         ("SAT", 0, 0, 0, 0, 0, 1, 0, "20270101", "20270331")],
                                        ["service_id", "monday", "tuesday", "wednesday", "thursday", "friday",
                                         "saturday", "sunday", "start_date", "end_date"]))
        z.writestr("calendar_dates.txt", _csv([], ["service_id", "date", "exception_type"]))
    return path


WARDS_OF = {"S1": ("W1", "Adur"), "S2": ("W1", "Adur"), "S3": ("W2", "Worthing")}
NAMES = {"W1": ("Ward one", "Adur"), "W2": ("Ward two", "Worthing"), "W3": ("No buses", "Arun")}


def test_a_week_counted_as_a_passenger_lives_it(tmp_path):
    doc = build(network(tmp_path / "n.zip"), WARDS_OF, NAMES, date(2027, 1, 11), today="2027-01-01")
    assert doc["measured_week"] == {"monday": "2027-01-11", "saturday": "2027-01-16", "sunday": "2027-01-17"}
    w1 = doc["wards"]["W1"]
    mon = w1["days"]["monday"]
    # S1 07:00, S2 07:10 and S1 23:30 depart; S3 and T2's S2 are last calls.
    assert mon["departures"] == 3 and w1["stops"] == 2 and mon["departures_per_stop"] == 1.5
    assert (mon["first"], mon["last"]) == ("07:00", "23:30")
    assert mon["departures_after_2300"] == 1 and mon["night"] == 0
    sat = w1["days"]["saturday"]
    assert sat["departures"] == 1 and sat["night"] == 1, "03:00 on Saturday is the night bus"
    assert sat["last"] == "03:00", "a 03:00 bus ends the passenger's day, not starts it"
    assert doc["wards"]["W2"]["stops"] == 0, "a ward reached only by trips' last calls has no departures"


def test_a_ward_with_no_buses_is_listed_with_none(tmp_path):
    doc = build(network(tmp_path / "n.zip"), WARDS_OF, NAMES, date(2027, 1, 11))
    w3 = doc["wards"]["W3"]
    assert w3["stops"] == 0 and w3["days"]["monday"]["departures_per_stop"] is None
