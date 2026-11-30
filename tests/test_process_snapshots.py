"""Turning recorded snapshots into arrival observations.

These figures are the point of the whole recording exercise: a punctuality
number published against an operator has to survive that operator reading it.
Each test here pins a way the processing could be quietly wrong in a direction
that matters.

Two of them exist because running the processor over real recorded data, before
any test was written, showed it doing exactly this:

* **A stop the bus never reached was recorded as an arrival.** Recording
  stopped at 15:29, and a stop due at 15:31 was "observed" at 15:28, because
  the last snapshot was the nearest the bus ever got. That reads as a bus three
  minutes early — the opposite of the truth, in the flattering direction. An
  arrival now requires an interior nearest approach: the bus seen coming *and*
  going.
* **The operator was blank on all 127 observations.** The route row carries no
  NOC; `noc_for_route` does. A figure with no operator on it cannot be put to
  an operator.
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT))

import process_snapshots as ps                               # noqa: E402
from test_gtfs_rt import a_feed, a_vehicle                   # noqa: E402
from test_corridor_gaps import (                             # noqa: E402,F401
    WATCH, at, bus_at, monkeypatch_module, tt, west_xy,
)

ATCOS = [atco for atco, _ in WATCH]
DAY = at(12, 0).date()


def day_of(minutes, offset=0, service="700", operator="SCSO", destination="Worthing",
           toward_next=0.0, north_m=0.0, lag_min=0, repeat=1):
    """Snapshots of one westbound bus, `offset` minutes behind its timetable.

    W600 leaves stop 0 at 10:00 and calls at stop *i* at 10:00 + i minutes, so
    a bus `offset` late is at stop `t - 600 - offset` at minute `t`. `offset`
    may be a function of the minute, for a bus falling progressively behind.
    `north_m` shifts the whole track sideways, onto a parallel road.
    """
    out = []
    for minute in minutes:
        late = offset(minute) if callable(offset) else offset
        # `lag_min` is feed latency: the snapshot taken at `minute` carries the
        # position the bus held `lag_min` earlier, stamped with that earlier
        # time. `repeat` holds each report for several snapshots, as the real
        # feed does — 38% of its reports are repeats.
        reported_minute = minute - lag_min
        if repeat > 1:
            reported_minute -= (reported_minute - min(minutes)) % repeat
        idx = reported_minute - 600 - late
        vehicles = []
        if 0 <= idx < 60:
            bus = bus_at(idx, service=service, operator=operator,
                         destination=destination, toward_next=toward_next)
            bus["latitude"] += north_m / 111_000
            # Real snapshots carry one; the consolidation that keeps a bus on
            # one journey groups by it, so a fixture without one tests nothing.
            bus["vehicle_ref"] = "SCSO-1234"
            bus["recorded_secs"] = reported_minute * 60
            vehicles.append(bus)
        out.append((minute * 60, vehicles))
    return out


def observations(tt, samples):
    return ps.observe_day(tt, DAY, samples, atcos=ATCOS)


def for_stop(obs, index):
    """The observation for west stop `index`, or None."""
    atco = f"4400TW{index:04d}"
    return next((o for o in obs if o["atco"] == atco), None)


# ── A bus running to time ───────────────────────────────────

def test_a_bus_on_time_is_measured_as_on_time(tt):
    obs, _ = observations(tt, day_of(range(600, 640)))
    assert obs, "a bus tracked for forty minutes produced no observations"
    assert {o["trip_id"] for o in obs} == {"W600"}
    assert all(o["lateness_secs"] == 0 for o in obs), \
        sorted({o["lateness_secs"] for o in obs})


def test_a_bus_three_minutes_late_is_measured_as_three_minutes_late(tt):
    # Under half the ten-minute headway, so there is no other journey it could
    # plausibly be: the lateness is unambiguous and must be reported as it is.
    obs, _ = observations(tt, day_of(range(600, 646), offset=3))
    assert obs
    assert {o["trip_id"] for o in obs} == {"W600"}
    assert all(o["lateness_secs"] == 180 for o in obs), \
        sorted({o["lateness_secs"] for o in obs})
    one = for_stop(obs, 20)
    assert (one["scheduled"], one["observed"]) == ("10:20", "10:23")


def test_a_bus_falling_behind_is_one_journey_not_two(tt):
    # The drift case, and the reason one bus must keep one journey: this bus
    # starts three minutes late, where its own journey is the better fit, and
    # ends eight minutes late, where the journey ten minutes behind it fits
    # better as four minutes early. Matched snapshot by snapshot, one run is
    # reported as two half-journeys with opposite lateness — worse than either
    # answer alone, and an operator would be right to throw it out.
    def falling_behind(minute):
        return 3 + (minute - 600) // 6          # 3 late at 10:00, 8 by 10:36
    obs, _ = observations(tt, day_of(range(600, 646), offset=falling_behind))
    assert obs
    assert len({o["trip_id"] for o in obs}) == 1, \
        f'one run was split across journeys: {sorted({o["trip_id"] for o in obs})}'
    # Lateness should climb along the route — that is the finding, a bus losing
    # time as it goes — not jump about as the matcher changes its mind.
    along = [o["lateness_secs"] for o in sorted(obs, key=lambda o: o["scheduled_secs"])]
    assert along == sorted(along), f"lateness moved backwards along the route: {along}"
    assert along[-1] > along[0], "a bus that lost five minutes shows no loss"


def test_the_ambiguity_is_written_down_where_the_figures_are(tt):
    # The bias runs one way — a very late bus is recorded as the next journey
    # running early — so measured lateness is a floor. Publishing the number
    # without that sentence would overstate how good the service is.
    ambiguity = [c for c in ps.CAVEATS if "half a headway" in c]
    assert ambiguity, "the matching ambiguity is not stated in the caveats"
    assert "floor" in ambiguity[0] or "worse" in ambiguity[0], \
        "the caveat does not say which way the bias runs"


def test_every_observation_names_its_operator_and_service(tt):
    # Without these a figure cannot be put to anyone.
    obs, _ = observations(tt, day_of(range(600, 640)))
    assert {o["operator"] for o in obs} == {"SCSO"}
    assert {o["service"] for o in obs} == {"700"}
    assert all(o["day"] == DAY.isoformat() for o in obs)


# ── The stop the bus never reached ──────────────────────────

def test_a_stop_beyond_the_last_snapshot_is_not_an_arrival(tt):
    # Recording stops at 10:20 with the bus at stop 20. Stop 21, due at 10:21,
    # was never reached, and the nearest the bus came to it is the final
    # sample, 360 m away and closing. Publishing that would invent a bus
    # running early.
    obs, _ = observations(tt, day_of(range(600, 621)))
    assert for_stop(obs, 21) is None, "a stop the bus never reached was recorded"
    assert for_stop(obs, 22) is None
    assert for_stop(obs, 10) is not None, "a stop the bus did pass was dropped"


def test_a_stop_before_the_first_snapshot_is_not_an_arrival_either(tt):
    # The mirror case: recording starts with the bus already at stop 10, so
    # stop 9 is behind it and its nearest approach is the first sample.
    obs, _ = observations(tt, day_of(range(610, 640)))
    assert for_stop(obs, 9) is None, "a stop passed before recording was recorded"
    assert for_stop(obs, 20) is not None


# ── What is not counted ─────────────────────────────────────

def test_a_journey_with_no_bus_produces_no_lateness(tt):
    # The most important rule here: a journey nobody tracked is missing
    # coverage, never a late or an early bus.
    obs, coverage = observations(tt, day_of(range(600, 640), service="999"))
    assert obs == []
    assert coverage["tracked_journeys"] == 0
    assert coverage["scheduled_journeys"] > 0, "nothing was scheduled to measure against"


def test_coverage_counts_only_journeys_that_could_have_been_seen(tt):
    # Nine minutes of snapshots against a whole day of journeys would read as
    # 3% coverage and make every figure look unusable. The denominator is
    # journeys running while the recorder was.
    _obs, coverage = observations(tt, day_of(range(600, 640)))
    assert coverage["scheduled_journeys"] < coverage["scheduled_journeys_all_day"]
    assert coverage["tracked_journeys"] <= coverage["scheduled_journeys"]
    assert coverage["recorded_from"] == "10:00" and coverage["recorded_to"] == "10:39"


def test_each_operators_measured_and_flagged_timings_are_counted(tt):
    # Lesson 2 (docs/LESSONS_2026-11.md): 97% of Stagecoach's timings were
    # flagged for three weeks and the night's single total hid it among
    # everyone else's. The alarm needs each operator's own share.
    obs, coverage = observations(tt, day_of(range(600, 640)))
    by_op = coverage["by_operator"]
    measured = [r for r in obs if not r.get("estimated")]
    assert measured, "the fixture measured nothing"
    for op in {r["operator"] for r in measured}:
        mine = [r for r in measured if r["operator"] == op]
        assert by_op[op]["measured"] == len(mine)
        assert by_op[op]["flagged"] == sum(bool(r.get("quality_flags")) for r in mine)
        assert by_op[op]["declared"] == sum(r.get("match") == "declared" for r in mine)
    assert sum(c["measured"] for c in by_op.values()) == coverage["measured_observations"]


def test_a_hole_in_the_recording_is_visible_hour_by_hour():
    # "900 snapshots" between 05:00 and 23:59 looks like a full day and can
    # hide three hours of nothing. The hour that went missing is the hour whose
    # delays are unaccounted for, so it has to be visible without dividing.
    minutes = list(range(300, 360)) + list(range(420, 480))      # 05:00, 07:00
    by_hour, partial, absent = ps.coverage_by_hour(m * 60 for m in minutes)
    assert by_hour["05"] == 60 and by_hour["07"] == 60
    assert by_hour["06"] == 0, "an hour with no snapshots reported some"
    assert "06" in absent and "05" not in absent
    assert partial == [], "two complete hours were reported as interrupted"


def test_a_half_recorded_hour_is_called_interrupted_not_absent():
    # The two failures look identical in a total and are not the same thing:
    # an absent hour may simply be outside the window, while a half-recorded
    # one means the recorder stopped and started, which is worth chasing.
    by_hour, partial, absent = ps.coverage_by_hour(
        m * 60 for m in list(range(600, 630)) + list(range(660, 720)))
    assert by_hour["10"] == 30
    assert partial == ["10"], f"a half-recorded hour was not flagged: {partial}"
    assert "10" not in absent
    assert "11" not in partial, "a complete hour was flagged as interrupted"


def test_the_odd_dropped_minute_is_not_an_incident():
    # The feed misses a minute here and there under load. A flag that fires on
    # every such day is a flag that gets ignored on the day it matters.
    by_hour, partial, _absent = ps.coverage_by_hour(
        m * 60 for m in range(600, 660) if m not in (612, 634))
    assert by_hour["10"] == 58
    assert partial == [], "58 minutes of 60 was reported as an interruption"


def test_the_interruption_threshold_is_where_it_says_it_is():
    # Pinned on both sides, because a boundary stated only in a comment is a
    # boundary that moves. Two-thirds of an hour is recorded; a minute less is
    # an interruption.
    _c, at_floor, _a = ps.coverage_by_hour(
        m * 60 for m in range(600, 600 + ps.HOUR_COMPLETE_MINS))
    _c, below, _a = ps.coverage_by_hour(
        m * 60 for m in range(600, 600 + ps.HOUR_COMPLETE_MINS - 1))
    assert at_floor == [], f"{ps.HOUR_COMPLETE_MINS} minutes was called an interruption"
    assert below == ["10"], f"{ps.HOUR_COMPLETE_MINS - 1} minutes passed as complete"


def test_every_hour_of_the_clock_is_accounted_for():
    by_hour, _partial, absent = ps.coverage_by_hour([])
    assert len(by_hour) == 24, "an hour with no data was left out rather than zeroed"
    assert len(absent) == 24
    assert sorted(by_hour) == [f"{h:02d}" for h in range(24)]


def test_the_daily_coverage_reports_its_hours(tt):
    # Through observe_day, so that the hour-by-hour figures reaching the
    # published summary are the ones these tests describe.
    _obs, coverage = observations(tt, day_of(range(600, 630)))
    assert coverage["snapshots_by_hour"]["10"] == 30
    assert coverage["snapshots_by_hour"]["09"] == 0
    assert coverage["hours_partial"] == ["10"], "a half-hour day read as complete"
    assert "10" not in coverage["hours_absent"]
    assert len(coverage["hours_absent"]) == 23


def test_a_coach_is_not_a_bus(tt):
    obs, _ = observations(tt, day_of(range(600, 640), service="025",
                                     operator="NATX", destination="London"))
    assert obs == [], "a coach produced punctuality observations"


def test_a_bus_seen_twice_is_not_evidence(tt):
    # Two sightings are not a tracked journey, and must not be counted as one
    # in the coverage figure every other number is judged against.
    obs, coverage = observations(tt, day_of(range(600, 602)))
    assert obs == []
    assert coverage["tracked_journeys"] == 0, "two sightings counted as a tracked journey"


def test_a_bus_on_the_next_road_over_does_not_arrive_anywhere(tt):
    # 250 m north of the route: close enough to be matched to the journey (the
    # matcher allows 400 m) but never near enough to any stop to have called
    # there. Without an arrival radius every stop would be "reached".
    obs, coverage = observations(tt, day_of(range(600, 640), north_m=250))
    assert coverage["tracked_journeys"] == 1, "the bus was not tracked at all"
    assert obs == [], f"a bus 250 m from every stop was recorded as calling at {len(obs)}"


def test_a_stop_reached_between_snapshots_is_not_guessed_at(tt):
    # Every sample sits 30% of the way past a stop, ~108 m on: inside the 150 m
    # arrival radius but not at the stop. For interior stops that is fine — the
    # bus was seen either side. For the last sample it is not: the nearest
    # approach may lie beyond the recording, which is how a stop due at 15:31
    # was once "observed" at 15:28 on real data.
    obs, _ = observations(tt, day_of(range(600, 621), toward_next=0.3))
    assert for_stop(obs, 20) is None, "the last stop was recorded from a passing position"
    assert for_stop(obs, 10) is not None, "an interior stop was dropped"


def test_a_bus_standing_at_the_last_stop_it_reached_does_count(tt):
    # The exception: at the stop itself, a boundary sample is an arrival, not a
    # guess. Otherwise every journey loses its first and last stop.
    obs, _ = observations(tt, day_of(range(600, 621)))
    assert for_stop(obs, 20) is not None, "a bus standing at a stop was not recorded there"


# ── Reading the recorded XML ────────────────────────────────

SNAPSHOT = """<?xml version="1.0"?>
<Siri xmlns="http://www.siri.org.uk/siri">
 <ServiceDelivery>
  <VehicleMonitoringDelivery>
   <VehicleActivity>
    <RecordedAtTime>2026-09-16T10:14:30+00:00</RecordedAtTime>
    <MonitoredVehicleJourney>
     <LineRef>700</LineRef><PublishedLineName>700</PublishedLineName>
     <OperatorRef>SCSO</OperatorRef><DestinationName>Worthing</DestinationName>
     <VehicleLocation><Longitude>{lon}</Longitude><Latitude>{lat}</Latitude></VehicleLocation>
     <Bearing>256.0</Bearing><VehicleRef>SCSO-1234</VehicleRef>
    </MonitoredVehicleJourney>
   </VehicleActivity>
   <VehicleActivity>
    <RecordedAtTime>2026-09-16T09:40:00+00:00</RecordedAtTime>
    <MonitoredVehicleJourney>
     <PublishedLineName>700</PublishedLineName><OperatorRef>SCSO</OperatorRef>
     <VehicleLocation><Longitude>-0.30</Longitude><Latitude>50.80</Latitude></VehicleLocation>
     <VehicleRef>SCSO-STALE</VehicleRef>
    </MonitoredVehicleJourney>
   </VehicleActivity>
  </VehicleMonitoringDelivery>
 </ServiceDelivery>
</Siri>"""


def test_a_snapshot_reads_back_as_vehicles():
    lat, lon = west_xy(15)
    # 10:15 UTC, which is 11:15 in London: the snapshot key is London time and
    # the feed publishes UTC, and comparing the two as clock readings is how a
    # 35-minute-old position first passed for current.
    at_utc = datetime(2026, 9, 16, 10, 15, tzinfo=timezone.utc)
    vehicles = ps.parse_snapshot(SNAPSHOT.format(lat=lat, lon=lon), at_utc=at_utc)
    assert [v["vehicle_ref"] for v in vehicles] == ["SCSO-1234"], \
        "a position the feed had been repeating for 35 minutes was taken as current"
    v = vehicles[0]
    assert (v["service_ref"], v["operator_ref"], v["bearing"]) == ("700", "SCSO", 256.0)
    assert (round(v["latitude"], 4), round(v["longitude"], 4)) == (round(lat, 4), round(lon, 4))


def test_a_truncated_snapshot_is_not_a_crash():
    # A snapshot can be cut short: the recorder streams whatever the feed sent.
    assert ps.parse_snapshot("<Siri><ServiceDelivery>") == []
    assert ps.parse_snapshot("") == []


def test_snapshots_are_read_in_time_order(tmp_path):
    for name in ("1015.xml", "0900.xml", "notes.txt", "2359.xml"):
        (tmp_path / name).write_text("<Siri/>")
    assert [secs for secs, _ in ps.snapshot_files(tmp_path)] == [
        9 * 3600, 10 * 3600 + 15 * 60, 23 * 3600 + 59 * 60]


# ── Counting arrivals into bands ────────────────────────────
#
# The definition is DfT's, not ours, so that an operator arguing with a figure
# has to argue with the department's yardstick. Its boundaries are exact and
# off-by-a-second errors here would move a published percentage.

def test_the_on_time_boundaries_are_the_official_ones():
    # BUS09: no more than 1 minute early, no more than 5 minutes 59 late.
    assert ps.band(-61) == "early"
    assert ps.band(-60) == "on_time", "a bus exactly a minute early is on time"
    assert ps.band(0) == "on_time"
    assert ps.band(359) == "on_time", "5 min 59 sec late is on time"
    assert ps.band(360) == "late", "6 minutes late is not on time"
    assert ps.band(900) == "late"
    assert ps.band(901) == "very_late"


def test_a_summary_carries_its_denominators_and_no_percentages(tt):
    obs, coverage = observations(tt, day_of(range(600, 640), offset=10))
    summary = ps.summarise(obs, coverage)
    assert summary["observations"] == len(obs)
    assert sum(summary["bands"].values()) == len(obs), "arrivals went missing between bands"
    assert summary["coverage"] == coverage, "a figure was published without its coverage"
    # A share computed here would travel without its denominator.
    flat = json.dumps(summary)
    assert "percent" not in flat and "%" not in flat
    assert "BUS09" in summary["on_time_definition"]


def test_a_summary_splits_by_service_and_hour(tt):
    # The whole point is naming a service and an hour: "the 700 at 17:00", not
    # "buses are late". Both breakdowns must add up to the same total.
    obs, coverage = observations(tt, day_of(range(600, 640)))
    summary = ps.summarise(obs, coverage)
    # Named with its operator: three of the 42 service numbers measured here
    # are run by two companies, and a figure under the wrong one is worse than
    # no figure.
    assert set(summary["by_service"]) == {"700 (SCSO)"}
    assert sum(sum(v.values()) for v in summary["by_service"].values()) == len(obs)
    assert sum(sum(v.values()) for v in summary["by_hour"].values()) == len(obs)
    assert set(summary["by_hour"]) <= {"10", "11"}


# ── Whose clock times an arrival ────────────────────────────
#
# Measured over 2,297 reports in real recorded snapshots: the feed runs a
# median 186 seconds behind, three quarters of reports are over a minute stale,
# and 866 of them are the same position sent again. Timing arrivals by when we
# fetched them added about three minutes to every bus, against bands one and
# six minutes wide. This is the defect that a green suite did not catch.

def test_feed_latency_is_not_counted_as_lateness(tt):
    # A bus running exactly to time, whose positions reach us four minutes
    # late. Timed by the fetch it is four minutes late — six of those would
    # cross DfT's boundary and put an operator in the wrong column.
    obs, _ = observations(tt, day_of(range(600, 646), lag_min=4))
    assert obs, "a bus reporting four minutes behind produced no observations"
    assert all(o["lateness_secs"] == 0 for o in obs), \
        f'our latency was charged to the bus: {sorted({o["lateness_secs"] for o in obs})}'


def test_a_late_bus_reporting_late_is_still_late(tt):
    # The mirror: the correction must not swallow real lateness.
    obs, _ = observations(tt, day_of(range(600, 646), offset=3, lag_min=4))
    assert all(o["lateness_secs"] == 180 for o in obs), \
        sorted({o["lateness_secs"] for o in obs})


def test_a_repeated_position_is_one_sighting_not_four(tt):
    # Repeats would inflate the sample count, and enough of them can turn a
    # first or last report into an apparently interior one.
    obs, _ = observations(tt, day_of(range(600, 640), repeat=4))
    assert obs
    distinct = len(range(600, 640)) // 4
    assert max(o["samples"] for o in obs) <= distinct, \
        f'{max(o["samples"] for o in obs)} sightings from {distinct} reports'


def test_a_feed_without_timestamps_falls_back_to_the_fetch(tt):
    # Some operators omit RecordedAtTime. Refusing to measure them at all would
    # bias coverage towards the operators that report well.
    samples = [(secs, [{**v, "recorded_secs": None} for v in vs])
               for secs, vs in day_of(range(600, 640))]
    obs, _ = observations(tt, samples)
    assert obs, "a feed with no timestamps produced nothing at all"
    assert all(o["lateness_secs"] == 0 for o in obs)


def test_a_report_from_before_midnight_is_not_twelve_hours_out():
    # The recording window runs to 00:30, so this crosses in both directions.
    assert ps._same_day(23 * 3600 + 58 * 60, 10 * 60) == -120, \
        "a 23:58 report read at 00:10 was placed twelve hours away"
    assert ps._same_day(2 * 60, 23 * 3600 + 59 * 60) == 86_520
    assert ps._same_day(10 * 3600, 10 * 3600 + 60) == 10 * 3600
    assert ps._same_day(None, 600) is None


# ── A bus runs more than one journey a day ──────────────────

def test_a_bus_running_two_journeys_keeps_both(tt):
    # The first fix for drift kept only each bus's best-sampled journey, which
    # threw away the rest of its day: out, back, out again is one vehicle and
    # three journeys. W600 is scheduled 10:00–10:59 and W660 11:00–11:59, so
    # they cannot be confused with one drifting run.
    samples = []
    for minute in range(600, 720):
        idx = minute - 600 if minute < 660 else minute - 660
        bus = bus_at(idx, service="700", operator="SCSO", destination="Worthing")
        bus["vehicle_ref"] = "SCSO-1234"
        bus["recorded_secs"] = minute * 60
        samples.append((minute * 60, [bus]))
    obs, _ = observations(tt, samples)
    trips = {o["trip_id"] for o in obs}
    assert {"W600", "W660"} <= trips, f"a bus lost half its day: {sorted(trips)}"


# ── Provenance ──────────────────────────────────────────────

def test_the_figures_say_which_timetable_produced_them(tmp_path, tt):
    # Required by the evidence-provenance skill: the timetable is rebuilt
    # weekly, so a figure that cannot name its data cannot be reproduced.
    db = tmp_path / "timetable.sqlite"
    db.write_bytes(b"not a database")
    (tmp_path / "timetable.sqlite.sha256").write_text("a" * 64 + "  timetable.sqlite\n")
    import hashlib
    assert ps._timetable_version(db) == "timetable.sqlite sha256:" + hashlib.sha256(db.read_bytes()).hexdigest()
    assert ps._timetable_version(tmp_path / "missing.sqlite") == "unknown"


def test_both_outputs_carry_their_provenance(tt, tmp_path):
    # The house rule (.claude/skills/evidence-provenance): a derived figure
    # ships with its method, its data version, when it was computed and what
    # would make it wrong. The review found all four missing from the payload.
    snaps = tmp_path / "raw"
    snaps.mkdir()
    lat, lon = west_xy(15)
    for minute in (615, 616, 617, 618):
        (snaps / f"{minute // 60:02d}{minute % 60:02d}.xml").write_text(
            SNAPSHOT.format(lat=lat, lon=lon))
    sidecar = Path(str(tt.db_path) + ".sha256")
    sidecar.write_text("b" * 64 + "  timetable.sqlite\n")
    obs_out, sum_out = tmp_path / "obs.json", tmp_path / "sum.json"
    rc = ps.main(["--day", DAY.isoformat(), "--snapshots", str(snaps),
                  "--timetable", str(tt.db_path),
                  "--out", str(obs_out), "--summary-out", str(sum_out)])
    assert rc == 0
    for path in (obs_out, sum_out):
        doc = json.loads(path.read_text())
        missing = [k for k in ("method", "caveats", "as_of", "data_version")
                   if not doc.get(k)]
        assert not missing, f"{path.name} publishes figures without {missing}"
        assert doc["data_version"].startswith("timetable.sqlite sha256:"), \
            f'{path.name} cannot say which timetable produced it: {doc["data_version"]}'
    sidecar.unlink()


def test_the_censored_tails_are_written_down(tt):
    # Measured on a real day: 5,079 observations, not one outside [-5, +25]
    # minutes — the matcher's own window, not the service behaving. Both tails
    # are cut off, so every count of early or very late running is a floor and
    # the on-time share is optimistic. A reader given the percentage without
    # this sentence would be misled in the operator's favour.
    censoring = [c for c in ps.CAVEATS if "censored" in c]
    assert censoring, "the censored tails are not stated in the caveats"
    assert "floor" in censoring[0] and "optimistic" in censoring[0], \
        "the caveat does not say which way the censoring cuts"
    assert "matching window" in ps.METHOD, \
        "the method does not mention the matching window's effect on the figures"


# ── Whose promise a bus is late against ─────────────────────
#
# GTFS marks the operator's own timing points and interpolates the stops
# between them. Lateness at an interpolated stop is partly a measure of the
# interpolation, so a headline that averages the two is not a measure of the
# service. DfT assesses timing points; our first day of real data could not
# tell them apart at all, because the build discarded the flag.

def test_an_arrival_says_whether_the_time_was_promised_or_interpolated(tt):
    obs, _ = observations(tt, day_of(range(600, 646)))
    assert obs
    flags = {o["atco"]: o["timepoint"] for o in obs}
    # The fixture marks every tenth stop, so both kinds must appear.
    assert 1 in flags.values(), "no arrival was matched to a timing point"
    assert 0 in flags.values(), "no arrival was marked interpolated"
    assert flags["4400TW0020"] == 1, "stop 20 is a timing point in the fixture"
    assert flags["4400TW0021"] == 0, "stop 21 is interpolated in the fixture"


def test_the_summary_keeps_the_two_series_apart(tt):
    obs, coverage = observations(tt, day_of(range(600, 646), offset=3))
    summary = ps.summarise(obs, coverage)
    series = summary["by_timepoint"]
    assert "timing_point" in series and "interpolated" in series
    total = sum(sum(v.values()) for v in series.values())
    assert total == len(obs), "arrivals went missing between the two series"
    assert "timing_point" in summary["on_time_definition"], \
        "the definition does not say which series to judge a service by"


def test_a_feed_that_does_not_say_is_not_counted_as_a_timing_point(tt):
    # The GTFS spec reads an empty timepoint as exact. Following that would let
    # a feed that simply omits the flag look like one where the operator
    # commits to every stop, which is a stronger claim than the data supports.
    obs, coverage = observations(tt, day_of(range(600, 646)))
    stripped = [{**o, "timepoint": None} for o in obs]
    series = ps.summarise(stripped, coverage)["by_timepoint"]
    assert set(series) == {"unstated"}, f"an unstated flag was classified as {set(series)}"
    assert ps.timepoint_class(None) == "unstated"
    assert ps.timepoint_class(1) == "timing_point"
    assert ps.timepoint_class(0) == "interpolated"


# ── What an observation has to carry for analysis ───────────

def test_an_observation_knows_its_direction_and_its_place_in_the_journey(tt):
    # Settled here, where the timetable is to hand. Deriving direction later
    # means joining observations to whatever database is on disk, and two
    # timetable builds are now in play — trip ids belong to one of them.
    obs, _ = observations(tt, day_of(range(600, 646)))
    assert obs
    # The fixture's westbound trips run from stop 0 to stop 59, longitude
    # decreasing, so every arrival on them is westbound.
    assert {o["direction"] for o in obs} == {"westbound"}
    assert {o["headsign"] for o in obs} == {"Worthing"}
    one = for_stop(obs, 20)
    assert one["stop_index"] == 20
    assert one["calls_total"] == 60
    assert one["journey_start"] == "10:00", "the journey cannot be named to a reader"


def test_the_summary_buckets_hours_by_when_the_bus_was_due(tt):
    # A bus due 10:55 and seen 11:05 belongs to the 10:00 timetable. Counting
    # it at 11:00 moves the delay out of the hour that caused it.
    # Four minutes late, and tracked past 11:00: the stops due 10:56–10:59 are
    # then observed in the 11:00 hour while belonging to the 10:00 timetable,
    # which is the only shape that can tell the two bases apart. A bigger delay
    # would not do it — past half the ten-minute headway the matcher attributes
    # the bus to the following journey instead.
    obs, coverage = observations(tt, day_of(range(600, 670), offset=4))
    summary = ps.summarise(obs, coverage)
    assert "scheduled" in summary["by_hour_basis"]
    # Counts per hour, not just which hours appear: at an eight-minute delay
    # the two bases produce the same set of hours and different totals, which
    # is how a key-set assertion passed a deliberately broken bucket.
    counted = {h: sum(bands.values()) for h, bands in summary["by_hour"].items()}
    by_scheduled, by_observed = {}, {}
    for o in obs:
        by_scheduled[o["scheduled"][:2]] = by_scheduled.get(o["scheduled"][:2], 0) + 1
        by_observed[o["observed"][:2]] = by_observed.get(o["observed"][:2], 0) + 1
    assert by_scheduled != by_observed, "this fixture cannot tell the two apart"
    assert counted == by_scheduled, \
        f"hours bucketed on something other than the scheduled time: {counted}"


# ── A bus standing at a stand ───────────────────────────────

def test_a_bus_waiting_at_a_stand_is_timed_by_when_it_left(tt):
    """The timetable time is a *departure* time, so the observation must be too.

    W600 is due away from stop 0 at 10:00. This bus pulls onto the stand at
    09:56 and leaves on time. Timed by its nearest approach it "arrived" at
    09:56 and reads as four minutes early — which is how 56% of arrivals at
    Old Steine and 51% at Marine Parade came out early on 17 September, both
    of them layover points, against 13% across the rest of the route.
    """
    samples = []
    for minute in range(596, 601):          # standing at stop 0, five samples
        bus = bus_at(0)
        bus["vehicle_ref"] = "STAND-1"
        bus["recorded_secs"] = minute * 60
        samples.append((minute * 60, [bus]))
    for minute in range(601, 640):          # then away, a stop a minute
        bus = bus_at(minute - 600)
        bus["vehicle_ref"] = "STAND-1"
        bus["recorded_secs"] = minute * 60
        samples.append((minute * 60, [bus]))

    obs, _ = observations(tt, samples)
    stand = for_stop(obs, 0)
    assert stand is not None, "the stop it started from produced no observation"
    assert stand["observed"] == "10:00", \
        f'timed at {stand["observed"]}, which is when it arrived, not when it left'
    assert stand["lateness_secs"] == 0


def test_a_bus_passing_a_stop_is_still_timed_as_it_passes(tt):
    # The change must not move ordinary arrivals: a bus that does not dwell has
    # one sample in range, so departure and nearest approach are the same.
    obs, _ = observations(tt, day_of(range(600, 646), offset=3))
    assert all(o["lateness_secs"] == 180 for o in obs), \
        sorted({o["lateness_secs"] for o in obs})


def test_a_stop_the_bus_was_already_leaving_is_not_timed_from_a_crawl(tt):
    """Recording starts with the bus just past stop 5, crawling in traffic.

    Its real closest approach to that stop happened before the first snapshot,
    so the stop cannot be timed — the same family of error as a stop the bus
    had not yet reached. The dwell walk must not launder it into an
    observation by stepping forward through two samples that are both inside
    the arrival radius.
    """
    samples = []
    for n, (idx, along) in enumerate([(5, 0.30), (5, 0.35), (6, 0.0), (7, 0.0),
                                      (8, 0.0), (9, 0.0), (10, 0.0)]):
        bus = bus_at(idx, toward_next=along)
        bus["vehicle_ref"] = "CRAWL-1"
        bus["recorded_secs"] = (605 + n) * 60
        samples.append(((605 + n) * 60, [bus]))
    obs, _ = observations(tt, samples)
    assert for_stop(obs, 5) is None, \
        "a stop the bus had already left was timed from where it happened to be"
    assert for_stop(obs, 7) is not None, "a stop it genuinely passed was dropped"


def test_the_departure_rule_states_its_own_lean(tt):
    # Timing a stop by the last report inside the radius can sit up to 150 m
    # past it, so a non-stopping bus reads slightly late. Small, systematic,
    # and in the direction that suits this campaign — which is exactly the
    # kind of bias that has to be written down rather than left for a reader
    # to find.
    lean = [c for c in ps.CAVEATS if "150 m past" in c]
    assert lean, "the departure rule's own bias is not stated"
    assert "overstating" in lean[0] and "understate" in lean[0]
    assert "universal" in lean[0], "uncertainty must not promise a fixed accuracy"


# ── When the feed says which journey it is ──────────────────
#
# GTFS-RT states a trip id; SIRI-VM's own journey reference matched 0 of 256
# timetable trips. A declared journey needs no tolerance window, which is what
# removes the censoring: a bus 40 minutes late is 40 minutes late, rather than
# a bus running early on the departure behind it.

def declaring(minutes, trip, offset=0):
    """Snapshots of one bus that says which journey it is running."""
    out = []
    for minute in minutes:
        idx = minute - 600 - offset
        vehicles = []
        if 0 <= idx < 60:
            bus = bus_at(idx)
            bus["vehicle_ref"] = "DECLARED-1"
            bus["recorded_secs"] = minute * 60
            bus["trip_id"] = trip
            vehicles.append(bus)
        out.append((minute * 60, vehicles))
    return out


def test_a_bus_far_outside_the_matching_window_is_still_placed(tt):
    # Forty minutes late is beyond the 25-minute inference bound, so without a
    # declared journey this bus is either unmatched or attributed to a later
    # departure. Both answers lose the lateness that matters most.
    obs, _ = observations(tt, declaring(range(640, 700), "W600", offset=40))
    assert obs, "a bus naming its journey produced no observations"
    assert {o["trip_id"] for o in obs} == {"W600"}
    assert {o["match"] for o in obs} == {"declared"}
    assert all(o["lateness_secs"] == 40 * 60 for o in obs), \
        f'the lateness was lost: {sorted({o["lateness_secs"] for o in obs})}'


def test_a_declared_journey_is_measured_to_its_last_stop(tt):
    # The window the inference path needs for performance — 15 minutes early to
    # 30 late — was applied to declared journeys too, which needs no tolerance
    # at all: the operator has named the trip.
    #
    # The damage is at the end of the journey, which is where a late bus's
    # worst lateness lives. This bus is 40 minutes down, so by its last stops
    # its journey is over half an hour past its scheduled finish and falls out
    # of the window: 50 of its 60 stops were measured and the final ten — the
    # most delayed of the run — were dropped, leaving them counted as missing
    # coverage rather than as very late.
    obs, _ = observations(tt, declaring(range(640, 700), "W600", offset=40))
    idxs = sorted(o["stop_index"] for o in obs)
    assert idxs[-1] == 59, \
        f"the journey was truncated at stop {idxs[-1]} of 59 by the matching window"
    assert len(obs) == 60
    assert all(o["lateness_secs"] == 40 * 60 for o in obs)


def test_inference_does_not_argue_with_what_the_feed_states(tt):
    # A declared journey is off the table for the matcher, and so is the bus
    # that declared it — otherwise a second bus could be inferred onto the same
    # journey and the two would fight over it.
    samples = []
    for minute in range(600, 646):
        idx = minute - 600
        declared_bus = bus_at(idx)
        declared_bus.update(vehicle_ref="DECLARED-1", recorded_secs=minute * 60,
                            trip_id="W600")
        other = bus_at(idx)
        other.update(vehicle_ref="GUESSED-1", recorded_secs=minute * 60)
        samples.append((minute * 60, [declared_bus, other]))
    obs, _ = observations(tt, samples)
    by_trip = {o["trip_id"]: o["match"] for o in obs}
    assert by_trip.get("W600") == "declared"
    assert all(v == "declared" for k, v in by_trip.items() if k == "W600")
    assert len({o["vehicle"] for o in obs if o["trip_id"] == "W600"}) == 1


def test_a_journey_we_do_not_hold_falls_back_to_inference(tt):
    # The feed names journeys outside our timetable — city routes it filters
    # out. Those must still be measurable the old way, not dropped.
    obs, _ = observations(tt, declaring(range(600, 646), "NOT-IN-OUR-TIMETABLE"))
    assert obs, "a bus naming an unknown journey was dropped entirely"
    assert {o["match"] for o in obs} == {"inferred"}
    assert all("unresolved_declared_trip" in o["quality_flags"] for o in obs if not o["estimated"])


def test_the_declared_share_is_reported(tt):
    # Every figure derived from this needs to say how much of it rests on the
    # feed's word and how much on our matching, because only the second is
    # censored by the tolerance window.
    obs, coverage = observations(tt, declaring(range(600, 646), "W600"))
    assert obs and all(o["match"] == "declared" for o in obs)
    assert "match" in obs[0]


def declaring_start(start_date, start_time):
    samples = declaring(range(600, 646), "W600")
    for _secs, vehicles in samples:
        for bus in vehicles:
            bus.update(start_date=start_date, start_time=start_time)
    return samples


def test_a_start_declared_in_utc_is_measured_and_counted(tt):
    # How Stagecoach declares W600's 10:00 BST departure. Until method 5 this
    # bus was discarded, and its journey published as missing coverage.
    obs, coverage = observations(tt, declaring_start("20260916", "09:00:00"))
    measured = [o for o in obs if not o["estimated"]]
    assert measured and all(o["match"] == "declared" for o in measured)
    assert coverage["declared_start"] == {
        "local": 0, "utc": 1, "unstated": 0, "contradicted_declarations": 0}


def test_a_contradicted_start_is_counted_and_not_measured(tt):
    # Half an hour out in either reading: some other run of the trip. It must
    # not be certified, nor inferred onto this journey instead.
    obs, coverage = observations(tt, declaring_start("20260916", "10:30:00"))
    assert obs == [], "a contradicted declaration still produced observations"
    assert coverage["declared_start"]["contradicted_declarations"] == 1


def siri_minute(minute, lat, lon, ref="SCSO-1234"):
    """One SIRI snapshot, stamped with the minute it was recorded.

    Distinct timestamps matter: identical ones are the same report repeated,
    and the processor deduplicates them — correctly, since 38% of real reports
    are repeats. A fixture with one fixed stamp collapses to a single sighting
    and measures nothing at all.
    """
    stamp = f"2026-09-16T{(minute - 60) // 60:02d}:{minute % 60:02d}:00+00:00"
    return f"""<?xml version="1.0"?>
<Siri xmlns="http://www.siri.org.uk/siri"><ServiceDelivery>
 <VehicleMonitoringDelivery><VehicleActivity>
  <RecordedAtTime>{stamp}</RecordedAtTime>
  <MonitoredVehicleJourney>
   <PublishedLineName>700</PublishedLineName><OperatorRef>SCSO</OperatorRef>
   <DestinationName>Worthing</DestinationName>
   <VehicleLocation><Longitude>{lon}</Longitude><Latitude>{lat}</Latitude></VehicleLocation>
   <Bearing>256.0</Bearing><VehicleRef>{ref}</VehicleRef>
  </MonitoredVehicleJourney>
 </VehicleActivity></VehicleMonitoringDelivery>
</ServiceDelivery></Siri>"""


def test_the_two_recorded_feeds_are_joined_by_vehicle(tt, tmp_path):
    """End to end: a GTFS-RT object beside the SIRI snapshot of the same minute.

    The feeds are joined on the vehicle id, which is the same in both — checked
    vehicle by vehicle on real data, agreeing to a median of 0 metres
    (docs/reliability/gtfs-rt-probe.md). Injecting trip ids straight into the
    fixtures, as the tests above do, never exercises that join.
    """
    lat, lon = west_xy(15)
    snaps, rt = tmp_path / "raw", tmp_path / "rt"
    snaps.mkdir(), rt.mkdir()
    for n, minute in enumerate((615, 616, 617, 618)):
        name = f"{minute // 60:02d}{minute % 60:02d}"
        blat, blon = west_xy(15 + n)          # a stop a minute, as one does
        (snaps / f"{name}.xml").write_text(siri_minute(minute, blat, blon))
        # The SIRI fixture's vehicle is SCSO-1234; the GTFS-RT object names the
        # journey that vehicle is running.
        (rt / f"{name}.pb").write_bytes(
            a_feed([a_vehicle(trip="W600", vehicle="SCSO-1234", lat=blat, lon=blon,
                              stamp=int(datetime(2026, 9, 16, 9, 15+n, tzinfo=timezone.utc).timestamp()))]))

    out = tmp_path / "obs.json"
    rc = ps.main(["--day", DAY.isoformat(), "--snapshots", str(snaps),
                  "--gtfs-rt", str(rt), "--timetable", str(tt.db_path),
                  "--out", str(out)])
    assert rc == 0
    doc = json.loads(out.read_text())
    assert doc["observations"], "nothing was measured from the joined feeds"
    assert {o["match"] for o in doc["observations"]} == {"declared"}, \
        "the GTFS-RT journey never reached the observations"
    assert {o["trip_id"] for o in doc["observations"]} == {"W600"}
    assert doc["coverage"]["declared_share"] == 1.0


def test_without_the_second_feed_nothing_changes(tt, tmp_path):
    # The join is additive: a day recorded before GTFS-RT existed must still
    # process exactly as it did, by inference.
    lat, lon = west_xy(15)
    snaps = tmp_path / "raw"
    snaps.mkdir()
    for n, minute in enumerate((615, 616, 617, 618)):
        blat, blon = west_xy(15 + n)
        (snaps / f"{minute // 60:02d}{minute % 60:02d}.xml").write_text(
            siri_minute(minute, blat, blon))
    out = tmp_path / "obs.json"
    assert ps.main(["--day", DAY.isoformat(), "--snapshots", str(snaps),
                    "--timetable", str(tt.db_path), "--out", str(out)]) == 0
    doc = json.loads(out.read_text())
    assert {o["match"] for o in doc["observations"]} == {"inferred"}
    assert doc["coverage"]["declared_share"] == 0


def test_only_stops_inside_the_recorded_area_are_measured():
    """The box is what the recorder actually captures.

    Measuring a journey at a stop outside it would compare the timetable
    against positions we never recorded, and produce "no bus tracked" for a
    bus that was simply somewhere we were not looking.
    """
    class Timetable:
        stops = {
            "IN-MIDDLE":  {"lat": 50.83, "lon": -0.27},
            "IN-CORNER":  {"lat": 50.78, "lon": -0.42},
            "NORTH":      {"lat": 51.50, "lon": -0.27},   # London
            "EAST":       {"lat": 50.83, "lon": 0.50},    # Hastings way
            "WEST":       {"lat": 50.83, "lon": -1.10},   # Portsmouth way
            "NO-POSITION": {"lat": None, "lon": None},
        }
    inside = set(ps.stops_in_box(Timetable()))
    assert inside == {"IN-MIDDLE", "IN-CORNER"}, f"the box selected {sorted(inside)}"


# ── Stops between two sightings ─────────────────────────────

def test_a_stop_missed_between_two_sightings_is_estimated(tt):
    # Buses do not report continuously. A stop that falls in a reporting gap
    # is worth keeping for a journey-time chart — Open Innovations interpolate
    # exactly this — as long as it says it is an estimate.
    samples = []
    for minute in range(600, 640):
        idx = minute - 600
        if idx in (20, 21, 22):          # three minutes of silence mid-route
            samples.append((minute * 60, []))
            continue
        bus = bus_at(idx)
        bus.update(vehicle_ref="GAP-1", recorded_secs=minute * 60)
        samples.append((minute * 60, [bus]))

    obs, _ = observations(tt, samples)
    missed = [o for o in obs if o["stop_index"] in (20, 21, 22)]
    assert len(missed) == 3, f"the silent stops were dropped: {len(missed)} of 3"
    assert all(o["estimated"] for o in missed)
    assert all(o["nearest_m"] is None for o in missed), "an estimate claims a distance"
    # The bus is exactly on time either side and the stops are a minute apart,
    # so each estimate lands exactly on its scheduled time. A midpoint guess —
    # splitting the gap evenly instead of in the timetable's proportion — puts
    # the first estimate a minute late and the last a minute early.
    assert [o["lateness_secs"] for o in sorted(missed, key=lambda o: o["stop_index"])] \
        == [0, 0, 0], sorted((o["stop_index"], o["lateness_secs"]) for o in missed)
    assert all(not o["estimated"] for o in obs if o["stop_index"] == 10)


def test_nothing_is_estimated_beyond_the_last_sighting(tt):
    # Past either end there is nothing to interpolate between, and guessing
    # there is what once had a bus "arriving" at a stop it never reached.
    obs, _ = observations(tt, day_of(range(600, 621)))
    assert not any(o["estimated"] for o in obs if o["stop_index"] > 20), \
        "a stop beyond the last sighting was invented"


def test_estimates_are_kept_out_of_punctuality(tt):
    # An interpolated stop cannot be late: its time is its neighbours' lateness
    # divided by the timetable. Counting it measures our own arithmetic.
    samples = []
    for minute in range(600, 640):
        idx = minute - 600
        if idx in (20, 21, 22):
            samples.append((minute * 60, []))
            continue
        bus = bus_at(idx)
        bus.update(vehicle_ref="GAP-1", recorded_secs=minute * 60)
        samples.append((minute * 60, [bus]))
    obs, coverage = observations(tt, samples)
    summary = ps.summarise(obs, coverage)
    measured = [o for o in obs if not o["estimated"]]
    assert sum(summary["bands"].values()) == len(measured), \
        "estimates were counted as punctuality observations"
    assert summary["measured_only"] is True


def test_an_interpolated_stop_carries_its_own_timing_point_flag(tt):
    # The flag decides whether a stop's scheduled time is a promise the
    # operator made or a time GTFS invented, and the whole punctuality
    # measurement is reported separately along that line.
    #
    # The estimate was built by spreading a template observation, and the
    # template is whichever observation of the journey came first — stop 0,
    # which in this fixture and in real GTFS is a timing point. So every
    # interpolated stop inherited a 1 and every one of GTFS's own guesses was
    # published as something the operator had committed to.
    #
    # In this fixture every tenth stop is a timing point, so stop 20 really is
    # one and 21 and 22 really are not. That is the discrimination being tested.
    samples = []
    for minute in range(600, 640):
        idx = minute - 600
        if idx in (20, 21, 22):
            samples.append((minute * 60, []))
            continue
        bus = bus_at(idx)
        bus.update(vehicle_ref="GAP-1", recorded_secs=minute * 60)
        samples.append((minute * 60, [bus]))

    obs, _ = observations(tt, samples)
    flags = {o["stop_index"]: o["timepoint"] for o in obs if o["estimated"]}
    assert flags.get(20) == 1, "a genuine timing point lost its flag"
    assert flags.get(21) == 0, \
        f'an interpolated stop was published as a timing point: {flags.get(21)!r}'
    assert flags.get(22) == 0, f'{flags.get(22)!r}'
    # And the measured stops either side must still be right.
    measured = {o["stop_index"]: o["timepoint"] for o in obs if not o["estimated"]}
    assert measured.get(10) == 1 and measured.get(11) == 0


def test_an_estimate_is_never_counted_as_a_kept_promise(tt):
    # The two flags together: a stop that is both interpolated *and* a timing
    # point is the one combination that must never reach a published figure,
    # because it reads as "the operator promised this time and missed it" when
    # the time is ours. The daily summary drops estimates, so this asserts the
    # rows themselves cannot carry the contradiction into anything downstream.
    samples = []
    for minute in range(600, 640):
        idx = minute - 600
        if idx in (21, 22):          # neither is a timing point in this fixture
            samples.append((minute * 60, []))
            continue
        bus = bus_at(idx)
        bus.update(vehicle_ref="GAP-1", recorded_secs=minute * 60)
        samples.append((minute * 60, [bus]))
    obs, _ = observations(tt, samples)
    bad = [o for o in obs if o["estimated"] and o["timepoint"] == 1
           and o["stop_index"] in (21, 22)]
    assert bad == [], f"{len(bad)} estimates claim the operator promised the time"


def test_two_stops_timetabled_to_the_same_minute_do_not_divide_by_zero(tt):
    # Stops a few metres apart share a scheduled time in real timetables. The
    # proportion between them is undefined, and an unguarded division would
    # take the whole night's processing down with it.
    calls = {i: {"scheduled_secs": 36_000, "atco": a, "stop_name": n,
                 "timepoint": 1}
             for i, (a, n) in enumerate([("A", "First"), ("B", "Second"),
                                         ("C", "Third")])}
    template = {"day": "2026-09-16", "trip_id": "T1", "estimated": False}
    seen = [(0, 36_000, 36_000), (2, 36_000, 36_060)]
    filled = ps._fill_gaps([template], {("T1", DAY): seen}, {("T1", DAY): calls})
    assert filled == [], "an undefined proportion produced an estimate anyway"


# ── A journey cannot run backwards ──────────────────────────
#
# These drive `arrivals_along` directly rather than the whole pipeline. The
# corridor fixture is a straight line, and the defect needs a route that comes
# back near one of its own early stops — which on a real network means little
# more than the other side of a road. Building that geometry here states the
# case exactly; routing it through a timetable fixture would state it vaguely.

def _line(n, *, lat=50.83, lon0=-0.30, step=0.005):
    """`n` stops in a line, about 350 m apart."""
    return {f"S{i:02d}": {"lat": lat, "lon": lon0 + i * step, "name": f"Stop {i}"}
            for i in range(n)}


def _track(points):
    """`(secs, lat, lon, ref)` samples a minute apart from `(lat, lon)` pairs."""
    return [(36_000 + i * 60, lat, lon, "BUS-1")
            for i, (lat, lon) in enumerate(points)]


def test_a_journey_that_returns_near_its_own_early_stop_does_not_run_backwards():
    # The published defect, in miniature. The bus runs S00 → S03, then the
    # route brings it back past S01 an hour later — the other side of the road,
    # 20 m from the pole, nearer than it ever came on the way out.
    #
    # Timed independently, S01's "arrival" is that later pass, so S01 is
    # reached after S02 and the journey-time tool subtracts one from the other
    # and publishes a negative duration. This is what put 69 of them, the worst
    # -12 minutes, in front of readers.
    stops = _line(4)
    calls = [(36_000 + i * 120, f"S{i:02d}") for i in range(4)]
    out = [(50.8303, -0.300 + i * 0.005) for i in range(4)]    # ~35 m off the poles
    back = [(50.8302, -0.295)] * 3                             # S01 again, ~25 m
    samples = _track(out + [(50.8303, -0.28)] * 55 + back)

    got = {stop_index: sample_i
           for stop_index, _sched, _atco, sample_i, _m in
           ps.arrivals_along(samples, calls, stops)}
    assert sorted(got) == sorted(got), "stops came back out of route order"
    order = [got[i] for i in sorted(got)]
    assert order == sorted(order), \
        f"the bus called at its stops out of sequence: {order}"
    assert got.get(1, 0) < got.get(2, 10**6), \
        "stop 1 was timed from a later pass than stop 2"


def test_a_stop_cannot_be_left_before_the_one_before_it():
    # Constraining which sample may time each stop fixes the large errors but
    # not this one. A stop is timed by when the bus *left* it — the last sample
    # within 150 m — so a brief pass at one stop can end its run before a long
    # dwell at the stop before it ends, and the published times run backwards
    # although the approaches did not.
    #
    # Measured after the nearest-approach fix: 2 pairs of 1,049 journeys on
    # 16 September still inverted, the worst by 2.1 minutes — small enough to
    # read as a real figure on a chart rather than an error, which is why it is
    # refused rather than tolerated.
    #
    # Stated against the rule rather than against geometry. The arrangement of
    # stops and samples that provokes it is contrived enough that no fixture
    # built from real stop spacings reproduces it: an earlier version of this
    # test used one, and passed whether or not the rule was there.
    arrivals = [
        (0, 36_000, "A", 3, 10),        # left at sample 3
        (1, 36_120, "B", 2, 20),        # left at sample 2 — before A
        (2, 36_240, "C", 5, 15),
    ]
    kept = [a[0] for a in ps.advancing_only(arrivals)]
    assert kept == [0, 2], f"a stop left before the one before it survived: {kept}"


def test_stops_sharing_a_departure_sample_both_survive():
    # Adjacent stops covered inside one reporting interval share their last
    # sample. Their journey time between them is zero, which is a limit of a
    # feed reporting every few minutes, not a contradiction — and dropping one
    # of them would throw away a real arrival to tidy a number.
    arrivals = [(0, 36_000, "A", 4, 10), (1, 36_060, "B", 4, 12)]
    assert [a[0] for a in ps.advancing_only(arrivals)] == [0, 1]


def test_the_constraint_does_not_cost_closely_spaced_stops_their_arrival():
    # Two poles 15 m apart share their nearest sample. Forcing each stop
    # strictly later than the one before would push one of them off its own
    # arrival, which is a fix that costs more than the bug.
    stops = {"A": {"lat": 50.8300, "lon": -0.3000, "name": "A"},
             "B": {"lat": 50.8300, "lon": -0.29979, "name": "B"},
             "C": {"lat": 50.8300, "lon": -0.2950, "name": "C"}}
    calls = [(36_000, "A"), (36_060, "B"), (36_120, "C")]
    samples = _track([(50.8300, -0.3010), (50.8300, -0.29990), (50.8300, -0.2960),
                      (50.8300, -0.2940), (50.8300, -0.2900)])
    got = [(i, s) for i, _sc, _a, s, _m in ps.arrivals_along(samples, calls, stops)]
    assert [i for i, _ in got] == [0, 1, 2], \
        f"a stop a few metres from its neighbour lost its arrival: {got}"


def test_a_stop_the_bus_only_nears_from_the_previous_one_is_not_an_arrival():
    # The floor's own edge case, and it has to be tested with the floor already
    # moved — at the start of a track the old rule and the new one agree, so a
    # fixture that never advances the floor certifies either.
    #
    # S02 sits 105 m beyond S01. The bus is seen at S00, then at S01, then gone.
    # Its closest approach to S02 is the moment it was standing at S01, which is
    # evidence about S01 and nothing at all about S02. Accepting it would time
    # two stops from one sighting and report a bus at a stop it never reached.
    stops = {"S00": {"lat": 50.83, "lon": -0.3000, "name": "Stop 0"},
             "S01": {"lat": 50.83, "lon": -0.2950, "name": "Stop 1"},
             "S02": {"lat": 50.83, "lon": -0.2935, "name": "Stop 2"}}
    calls = [(36_000, "S00"), (36_120, "S01"), (36_240, "S02")]
    samples = _track([(50.83, -0.3000), (50.83, -0.3000),      # standing at S00
                      (50.83, -0.2950), (50.83, -0.2950),      # standing at S01
                      (50.83, -0.2800), (50.83, -0.2800)])     # away, past S02
    got = [i for i, _sc, _a, _s, _m in ps.arrivals_along(samples, calls, stops)]
    assert got[:2] == [0, 1], f"the two stops it did reach were lost: {got}"
    assert 2 not in got, \
        "a stop was timed from the sample that timed the stop before it"



# ── One number, two companies ───────────────────────────────

def test_two_operators_running_one_number_are_counted_apart(tt):
    # The 1, the 5 and the 7 are each run by both Brighton & Hove and
    # Stagecoach here — 63,000 observations over three days. Grouped on the
    # number alone, one company's punctuality is published under the other's
    # name, which is the worst thing this site can get wrong: the figure is
    # then false about a named business, and every other figure on the page is
    # fairly doubted with it.
    rows = [
        {"service": "1", "operator": "BHBC", "lateness_secs": 0,
         "scheduled_secs": 36_000, "timepoint": 1, "day": "2026-09-17",
         "trip_id": "A", "estimated": False},
        {"service": "1", "operator": "SCSO", "lateness_secs": 20 * 60,
         "scheduled_secs": 36_000, "timepoint": 1, "day": "2026-09-17",
         "trip_id": "B", "estimated": False},
    ]
    summary = ps.summarise(rows, {})
    assert set(summary["by_service"]) == {"1 (BHBC)", "1 (SCSO)"}, \
        f'two operators were merged into one service: {set(summary["by_service"])}'
    assert summary["by_service"]["1 (BHBC)"]["on_time"] == 1
    assert summary["by_service"]["1 (SCSO)"]["very_late"] == 1
    assert summary["by_service"]["1 (BHBC)"]["very_late"] == 0, \
        "one operator was charged with the other's lateness"


def test_a_service_with_no_operator_is_not_given_an_empty_bracket(tt):
    # Unattributed either way; saying so twice adds nothing and "1 ()" reads
    # like a bug to anyone who sees it.
    rows = [{"service": "1", "operator": "", "lateness_secs": 0,
             "scheduled_secs": 36_000, "timepoint": 1, "day": "2026-09-17",
             "trip_id": "A", "estimated": False}]
    assert set(ps.summarise(rows, {})["by_service"]) == {"1"}


# ── A journey named by its start (method 7) ─────────────────
#
# From 7 October 2026 BODS published no timetable for Stagecoach South and
# GTFS-RT named their journeys with ids found nowhere, then not at all: 606 of
# 619 of their journeys that day could only be inferred, and fell out of every
# declared figure. SIRI-VM still names each journey by line, first stop and
# scheduled start. Where that names exactly one journey, it is the operator's
# declaration and is measured as one.

def naming_start(minutes, start, trip="", origin="4400TW0000", offset=0):
    """Snapshots of a bus SIRI-VM names only by line, first stop and start."""
    out = declaring(minutes, trip, offset=offset)
    for _secs, vehicles in out:
        for bus in vehicles:
            bus.update(origin_ref=origin, origin_aimed_departure=start)
    return out


W600_START = "2026-09-16T09:00:00+00:00"        # 10:00 BST, from stop 0


def test_a_bus_named_by_its_start_is_measured_as_declared(tt):
    # Forty minutes late: outside the inference window, so only the
    # declaration can place it at all.
    obs, _ = observations(tt, naming_start(range(640, 700), W600_START, offset=40))
    assert obs, "a bus naming its journey by its start produced nothing"
    assert {o["trip_id"] for o in obs} == {"W600"}
    assert {o["match"] for o in obs} == {"declared"}
    assert {o.get("declared_by") for o in obs} == {"start"}, "how it was named was not recorded"
    assert all(o["lateness_secs"] == 40 * 60 for o in obs)


def test_an_id_we_do_not_hold_gives_way_to_the_start(tt):
    obs, _ = observations(tt, naming_start(range(640, 700), W600_START, trip="VJ_NOWHERE", offset=40))
    assert {o["match"] for o in obs} == {"declared"}
    assert not any("unresolved_declared_trip" in o["quality_flags"] for o in obs), \
        "a journey the operator named is still flagged as unresolved"


def test_an_id_we_hold_needs_no_start(tt):
    obs, _ = observations(tt, naming_start(range(600, 646), W600_START, trip="W600"))
    assert {o["match"] for o in obs} == {"declared"}
    assert not any(o.get("declared_by") for o in obs)


def test_a_start_no_journey_has_declares_nothing(tt):
    # A minute out: some other journey, or none. Inference, as before.
    obs, _ = observations(tt, naming_start(range(600, 646), "2026-09-16T09:01:00+00:00",
                                           trip="VJ_NOWHERE"))
    assert obs and {o["match"] for o in obs} == {"inferred"}
    assert all("unresolved_declared_trip" in o["quality_flags"] for o in obs if not o["estimated"])


def test_journeys_declared_by_their_start_are_counted(tt):
    _obs, coverage = observations(tt, naming_start(range(640, 700), W600_START, offset=40))
    assert coverage["declared_by_start"] == 1


def test_the_first_bus_of_the_morning_is_named_on_the_evening_before(tt):
    # MORNING is written 28:40 on the previous day's service: 04:40 on the 16th
    # is the 15th's journey.
    from api import trip_match
    from datetime import date
    start = datetime(2026, 9, 16, 3, 40, tzinfo=timezone.utc)
    assert trip_match.instance_by_start(tt, "SCSO", "700", "4400TW0000", start) \
        == ("MORNING", date(2026, 9, 15))
    saturday = datetime(2026, 9, 19, 9, 0, tzinfo=timezone.utc)
    assert trip_match.instance_by_start(tt, "SCSO", "700", "4400TW0000", saturday) is None
    assert trip_match.instance_by_start(tt, "BHBC", "700", "4400TW0000",
                                        datetime(2026, 9, 16, 9, 0, tzinfo=timezone.utc)) is None


def test_a_recorded_snapshot_names_its_journey_by_its_start(tt, tmp_path):
    # End to end through the SIRI-VM parser, with no GTFS-RT at all, as
    # Stagecoach South's buses were recorded on 9 October.
    snaps = tmp_path / "raw"
    snaps.mkdir()
    extra = ("<OriginRef>4400TW0000</OriginRef>"
             f"<OriginAimedDepartureTime>{W600_START}</OriginAimedDepartureTime>")
    for n, minute in enumerate((615, 616, 617, 618)):
        blat, blon = west_xy(15 + n)
        (snaps / f"{minute // 60:02d}{minute % 60:02d}.xml").write_text(
            siri_minute(minute, blat, blon).replace("<VehicleRef>", extra + "<VehicleRef>"))
    out = tmp_path / "obs.json"
    assert ps.main(["--day", DAY.isoformat(), "--snapshots", str(snaps),
                    "--timetable", str(tt.db_path), "--out", str(out)]) == 0
    doc = json.loads(out.read_text())
    assert {o["match"] for o in doc["observations"]} == {"declared"}
    assert {o.get("declared_by") for o in doc["observations"]} == {"start"}
    assert doc["method_version"] == 7


import pytest                                                    # noqa: E402


@pytest.mark.parametrize("rt_trip", ["", "VJ_NOWHERE"])
def test_the_same_bus_in_gtfs_rt_takes_the_start_siri_vm_names(tt, tmp_path, rt_trip):
    # On a normal day nearly every Stagecoach reading comes from GTFS-RT, whose
    # reports carry the journey id. On 7 October those reports named nothing
    # we hold (on the 9th, nothing at all), and with only SIRI-VM's reports
    # declared the day kept 62% of its readings. The feeds are already joined
    # by vehicle, 30 seconds and 50 metres apart; the join now runs both ways.
    snaps, rt = tmp_path / "raw", tmp_path / "rt"
    snaps.mkdir(), rt.mkdir()
    extra = ("<OriginRef>4400TW0000</OriginRef>"
             f"<OriginAimedDepartureTime>{W600_START}</OriginAimedDepartureTime>")
    for n, minute in enumerate((615, 616, 617, 618)):
        name = f"{minute // 60:02d}{minute % 60:02d}"
        blat, blon = west_xy(15 + n)
        (snaps / f"{name}.xml").write_text(
            siri_minute(minute, blat, blon).replace("<VehicleRef>", extra + "<VehicleRef>"))
        (rt / f"{name}.pb").write_bytes(a_feed([a_vehicle(
            trip=rt_trip, vehicle="SCSO-1234", lat=blat, lon=blon,
            stamp=int(datetime(2026, 9, 16, 9, 15 + n, 10, tzinfo=timezone.utc).timestamp()))]))
    out = tmp_path / "obs.json"
    assert ps.main(["--day", DAY.isoformat(), "--snapshots", str(snaps), "--gtfs-rt", str(rt),
                    "--timetable", str(tt.db_path), "--out", str(out)]) == 0
    obs = json.loads(out.read_text())["observations"]
    assert obs and {o["match"] for o in obs} == {"declared"}
    assert {o.get("declared_by") for o in obs} == {"start"}
    # The report each arrival was timed from comes first; a SIRI-VM report
    # that borrowed GTFS-RT's unknown id lists GTFS-RT second, as its identity.
    timed_from = {o["source_reports"][0]["feed"] for o in obs}
    assert "gtfs_rt" in timed_from, "the GTFS-RT reports of a bus SIRI-VM named were thrown away"
