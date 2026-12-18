"""The Connection Scan engine (scripts/snls/csa.py) on a network small enough
to work out by hand."""
import csv
import io
import sys
import zipfile
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from snls.csa import INF, Network, secs  # noqa: E402

# A, B, C in a line about 1 km apart; D 200 m from C, so a short walk.
STOPS = [("A", 50.800, -0.300), ("B", 50.809, -0.300), ("C", 50.818, -0.300), ("D", 50.818, -0.2972), ("E", 50.900, -0.300)]
TRIPS = [  # route, trip, service, [(stop, time)]
    ("R1", "T1", "WK", [("A", "08:00:00"), ("B", "08:10:00"), ("C", "08:20:00")]),
    ("R2", "T2", "WK", [("B", "08:15:00"), ("D", "08:25:00")]),
    ("R2", "T3", "WK", [("B", "08:05:00"), ("D", "08:12:00")]),   # leaves B before R1 gets there
    ("R3", "T4", "WK", [("C", "24:30:00"), ("E", "24:50:00")]),   # half past midnight, same service day
    ("R4", "T5", "SAT", [("A", "08:00:00"), ("E", "08:30:00")]),  # Saturdays only
]


def _csv(rows, header):
    b = io.StringIO()
    w = csv.writer(b, lineterminator="\n")
    w.writerow(header)
    w.writerows(rows)
    return b.getvalue()


def network(tmp_path, day=date(2027, 1, 12)):
    p = tmp_path / "net.zip"
    with zipfile.ZipFile(p, "w") as z:
        z.writestr("stops.txt", _csv([(s, s, la, lo) for s, la, lo in STOPS], ["stop_id", "stop_name", "stop_lat", "stop_lon"]))
        z.writestr("routes.txt", _csv([(r, r, 3) for r in ("R1", "R2", "R3", "R4")], ["route_id", "route_short_name", "route_type"]))
        z.writestr("trips.txt", _csv([(r, s, t) for r, t, s, _ in TRIPS], ["route_id", "service_id", "trip_id"]))
        z.writestr("stop_times.txt", _csv([(t, tm, tm, s, i + 1) for _, t, _, calls in TRIPS for i, (s, tm) in enumerate(calls)],
                                          ["trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence"]))
        z.writestr("calendar.txt", _csv([("WK", 1, 1, 1, 1, 1, 0, 0, "20261201", "20270331"),
                                         ("SAT", 0, 0, 0, 0, 0, 1, 0, "20261201", "20270331")],
                                        ["service_id", "monday", "tuesday", "wednesday", "thursday", "friday",
                                         "saturday", "sunday", "start_date", "end_date"]))
    return Network(p, day)


def test_earliest_arrival_by_bus_and_a_short_walk(tmp_path):
    net = network(tmp_path)
    i = net.index
    best = net.earliest_arrival({i["A"]: secs("07:58:00")}, secs("07:58:00"))
    assert best[i["C"]] == secs("08:20:00")
    walk_cd = dict(net.walks[i["C"]])[i["D"]]
    assert 150 <= walk_cd <= 300, "200 m at 4.8 km/h with a 1.3 detour is about 3 minutes"
    # R2's 08:15 from B reaches D at 08:25; walking from C would be 08:20 plus about 3 minutes.
    assert best[i["D"]] == min(secs("08:25:00"), secs("08:20:00") + walk_cd)
    assert best[i["E"]] == INF, "the Saturday bus does not run on a Tuesday"


def test_a_bus_that_left_before_you_arrived_cannot_be_caught(tmp_path):
    net = network(tmp_path)
    best = net.earliest_arrival({net.index["A"]: secs("07:58:00")}, secs("07:58:00"))
    assert best[net.index["D"]] != secs("08:12:00"), "T3 left B at 08:05, before R1 reached it at 08:10"


def test_removing_a_route_is_a_scenario(tmp_path):
    net = network(tmp_path)
    i = net.index
    without = net.routes_named("R2")
    best = net.earliest_arrival({i["A"]: secs("07:58:00")}, secs("07:58:00"), without=without)
    assert best[i["D"]] == secs("08:20:00") + dict(net.walks[i["C"]])[i["D"]], "without R2, walk from C"
    assert net.earliest_arrival({i["A"]: 0}, 0, without=net.routes_named("R1"))[i["C"]] == INF


def test_after_midnight_counts_on_its_service_day_and_the_horizon_bounds_the_scan(tmp_path):
    net = network(tmp_path)
    i = net.index
    late = net.earliest_arrival({i["C"]: secs("24:00:00")}, secs("24:00:00"))
    assert late[i["E"]] == secs("24:50:00")
    short = net.earliest_arrival({i["C"]: secs("24:00:00")}, secs("24:00:00"), horizon=600)
    assert short[i["E"]] == INF, "a bus leaving after the horizon is not scanned"
    sat = network(tmp_path, day=date(2027, 1, 16))
    assert sat.earliest_arrival({sat.index["A"]: secs("07:59:00")}, secs("07:59:00"))[sat.index["E"]] == secs("08:30:00")


# ── Cases the review found, each on its own small network ──────────────────

def _net(tmp_path, stops, calls, frequencies=None, day=date(2027, 1, 12), name="n.zip"):
    """`calls`: [(trip, stop, arrival, departure, pickup, drop_off)] in order."""
    p = tmp_path / name
    trips = sorted({c[0] for c in calls} | {f[0] for f in frequencies or []})
    with zipfile.ZipFile(p, "w") as z:
        z.writestr("stops.txt", _csv([(s, s, la, lo) for s, la, lo in stops], ["stop_id", "stop_name", "stop_lat", "stop_lon"]))
        z.writestr("routes.txt", _csv([("R", "R", 3)], ["route_id", "route_short_name", "route_type"]))
        z.writestr("trips.txt", _csv([("R", "WK", t) for t in trips], ["route_id", "service_id", "trip_id"]))
        seq = {}
        rows = []
        for t, s, a, d, pu, do in calls:
            seq[t] = seq.get(t, 0) + 1
            rows.append((t, a, d, s, seq[t], pu, do))
        z.writestr("stop_times.txt", _csv(rows, ["trip_id", "arrival_time", "departure_time", "stop_id",
                                                 "stop_sequence", "pickup_type", "drop_off_type"]))
        z.writestr("calendar.txt", _csv([("WK", 1, 1, 1, 1, 1, 1, 1, "20261201", "20270331")],
                                        ["service_id", "monday", "tuesday", "wednesday", "thursday", "friday",
                                         "saturday", "sunday", "start_date", "end_date"]))
        if frequencies is not None:
            z.writestr("frequencies.txt", _csv(frequencies, ["trip_id", "start_time", "end_time", "headway_secs", "exact_times"]))
    return Network(p, day)


FAR = [("A", 50.80, -0.30), ("B", 50.82, -0.30), ("C", 50.84, -0.30)]          # 2 km apart: no walks


def test_calls_at_the_same_minute_are_scanned_in_the_order_the_bus_makes_them(tmp_path):
    calls = [("T", "A", "08:00:00", "08:00:00", 0, 0), ("T", "B", "08:00:00", "08:00:00", 0, 0),
             ("T", "C", "08:00:00", "08:00:00", 0, 0)]
    for order, stops in (("forward", FAR), ("reversed", FAR[::-1])):
        net = _net(tmp_path, stops, calls, name=f"{order}.zip")
        best = net.earliest_arrival({net.index["A"]: secs("08:00:00")}, secs("08:00:00"))
        assert best[net.index["C"]] == secs("08:00:00"), f"C unreached with stops.txt {order}"


def test_a_bus_arrival_later_than_a_walk_can_still_start_the_one_walk(tmp_path):
    """A, B, C in a line with walks A-B and B-C but none A-C. Walking reaches B
    first, but the bus to B arrives after; one walk on from B after that bus
    reaches C. The faster walk used to hide it."""
    line = [("A", 50.800, -0.300), ("B", 50.80297, -0.300), ("C", 50.80594, -0.300), ("Z", 50.90, -0.30)]
    calls = [("T", "A", "08:00:00", "08:00:00", 0, 0), ("T", "B", "08:06:00", "08:06:00", 0, 0)]
    net = _net(tmp_path, line, calls)
    i = net.index
    assert i["C"] not in dict(net.walks[i["A"]]), "A-C is beyond one walk"
    best = net.earliest_arrival({i["A"]: secs("08:00:00")}, secs("08:00:00"))
    assert best[i["C"]] < INF, "C is one walk on from the bus at B"


def test_no_boarding_where_pickup_is_not_allowed_and_no_alighting_where_drop_off_is_not(tmp_path):
    calls = [("T", "A", "08:00:00", "08:00:00", 1, 0), ("T", "B", "08:06:00", "08:06:00", 0, 1),
             ("T", "C", "08:12:00", "08:12:00", 0, 0)]
    net = _net(tmp_path, FAR, calls)
    i = net.index
    assert net.earliest_arrival({i["A"]: secs("08:00:00")}, secs("08:00:00"))[i["B"]] == INF, "boarded at a set-down-only call"
    best = net.earliest_arrival({i["B"]: secs("08:00:00")}, secs("08:00:00"))
    assert best[i["C"]] == secs("08:12:00")
    net2 = _net(tmp_path, FAR, [("T", "A", "08:00:00", "08:00:00", 0, 0), ("T", "B", "08:06:00", "08:06:00", 0, 1),
                                ("T", "C", "08:12:00", "08:12:00", 0, 0)], name="b.zip")
    best = net2.earliest_arrival({net2.index["A"]: secs("08:00:00")}, secs("08:00:00"))
    assert best[net2.index["B"]] == INF, "alighted at a pick-up-only call"
    assert best[net2.index["C"]] == secs("08:12:00"), "but rode through it"


def test_a_frequency_based_trip_runs_every_headway_not_once(tmp_path):
    calls = [("T", "A", "07:00:00", "07:00:00", 0, 0), ("T", "B", "07:06:00", "07:06:00", 0, 0)]
    net = _net(tmp_path, FAR, calls, frequencies=[("T", "07:00:00", "09:00:00", 600, 1)])
    best = net.earliest_arrival({net.index["A"]: secs("08:00:00")}, secs("08:00:00"))
    assert best[net.index["B"]] == secs("08:06:00"), "the 08:00 instance of a ten-minute service"


def test_an_untimed_call_in_the_middle_does_not_stop_the_network_loading(tmp_path):
    calls = [("T", "A", "08:00:00", "08:00:00", 0, 0), ("T", "B", "", "", 0, 0), ("T", "C", "08:15:00", "08:15:00", 0, 0)]
    net = _net(tmp_path, FAR, calls)
    best = net.earliest_arrival({net.index["A"]: secs("08:00:00")}, secs("08:00:00"))
    assert best[net.index["C"]] == secs("08:15:00")
    assert secs("08:00:00") < best[net.index["B"]] < secs("08:15:00"), "B is reached in between"
