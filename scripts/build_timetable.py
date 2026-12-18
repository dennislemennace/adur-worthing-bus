"""
scripts/build_timetable.py
==========================
Run by GitHub Actions weekly to download and pre-process
timetable data from BODS, saving the result to data/timetable.json

This uses the BODS regional GTFS feed for South East England, which
covers all operators serving West Sussex in a single standardised
download (rather than hunting operator-by-operator through
TransXChange files).

Run locally:
    python scripts/build_timetable.py
"""

import csv
import io
import json
import logging
import os
import sys
import shutil
import tempfile
import time
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

# Flush output immediately so GitHub Actions shows logs in real time
sys.stdout.reconfigure(line_buffering=True)
sys.stderr.reconfigure(line_buffering=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s  %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("build_timetable")

try:
    import httpx
except ImportError:
    print("FATAL: httpx is not installed. Run: pip install httpx", flush=True)
    sys.exit(1)

import flixbus_gtfs
import timetable_corrections

# ── Config ───────────────────────────────────────────────────
# BODS publishes regional GTFS bundles; South East covers West Sussex
GTFS_URL = "https://data.bus-data.dft.gov.uk/timetable/download/gtfs-file/south_east/"

# NaPTAN gives each stop the town or village it is in, which GTFS does not.
#
# Without it a direction can only be named by a stop: "towards Shooting Field"
# rather than "towards Steyning", "towards Montreal Way" rather than "towards
# Durrington". Filtered to our two ATCO areas it is about 2 MB and a second,
# against 60 MB for the national file, and it covered 5,379 of our 5,380 stops
# when this was written. Open Government Licence, like the BODS feeds.
NAPTAN_URL = ("https://naptan.api.dft.gov.uk/v1/access-nodes"
              "?dataFormat=csv&atcoAreaCodes=149,440")

# Keep stops whose ATCO code begins with this prefix (West Sussex = 4400).
# NaPTAN admin area 440 = West Sussex, giving stop IDs like "4400AD0316"
# for Adur, "4400WO..." for Worthing, etc.
WEST_SUSSEX_ATCO_PREFIX = "4400"

# Every route that calls at a stop inside the map box is kept, at all its stops
# inside it, whoever runs it and whether or not it reaches West Sussex.
#
# Until 29 September 2026 a stop outside West Sussex (ATCO 1490 Brighton & Hove,
# 9000/9100 rail-linked) kept only the routes on a hand-kept list of names. That
# left out every route running only inside Brighton & Hove (65 of 185 Brighton &
# Hove buses on the road one evening were on journeys we did not hold) and cut
# cross-boundary routes off at the county line: Stagecoach's 17, Brighton to
# Horsham, existed here only north of the line. Buses on missing routes can
# never get a live time from our own feed, and TransportAPI has none inside
# Brighton & Hove to fall back on (NextBuses marks every Old Steine departure
# "Scheduled"), so Brighton boards were mostly timetable. It also under-counted
# the Brighton side of every boundary figure, the direction the standing caveat
# always said.
#
# Measured on the 29 September feed: 193 routes, 46,692 trips and 78 MB became
# 233 routes, 65,172 trips and 101 MB (38 MB gzipped), and the API's timetable
# memory went from 34 MB to 42 MB. Matching by route_id also retires the list's
# name collisions (FlixBus numbers two of its routes "700" and "N700").

BBOX_MIN_LAT, BBOX_MAX_LAT =  50.78,  50.87
BBOX_MIN_LON, BBOX_MAX_LON = -0.42,  -0.10

# A shape is kept, whole, if any point of it is this close to the map box
# (≈11 km, far wider than the runtime clip pad). FlixBus's shapes go by the
# same rule.
SHAPE_PAD = 0.10
SHAPE_BOX = (BBOX_MIN_LAT - SHAPE_PAD, BBOX_MAX_LAT + SHAPE_PAD,
             BBOX_MIN_LON - SHAPE_PAD, BBOX_MAX_LON + SHAPE_PAD)

# Public OSRM demo. Fair-use (no more than one request a second), no SLA.
# Since 2 November 2026 every journey pattern without a line is traced,
# about 230 requests once a week, 1.2 s apart. Override with a
# self-hosted or Mapbox endpoint via env var if needed.
OSRM_BASE_URL  = os.getenv("OSRM_BASE_URL", "https://router.project-osrm.org")
OSRM_SLEEP_SEC = float(os.getenv("OSRM_SLEEP_SEC", "1.2"))
OSRM_MAX_STOPS = 80   # URL/coord-count guard for the public demo

OUTPUT_PATH = Path(__file__).parent.parent / "data" / "timetable.json"


# ── Main ─────────────────────────────────────────────────────
def main():
    log.info("Script started")
    log.info("Output path: %s", OUTPUT_PATH)

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as tmp:
        tmp_path = tmp.name

    try:
        download_gtfs(GTFS_URL, tmp_path)
        # The weekly run keeps the feed it built from, so the Sussex network
        # that follows is built from the same bytes, not a second download
        # that BODS may have replaced in between.
        keep = os.environ.get("BODS_GTFS_KEEP")
        if keep:
            Path(keep).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(tmp_path, keep)
        timetable = parse_gtfs(tmp_path)
        add_flixbus(timetable)
        add_localities(timetable)
    finally:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass

    # Convert stop_times tuples to lists for JSON serialisation
    timetable["stop_times"] = {
        stop_id: [list(entry) for entry in entries]
        for stop_id, entries in timetable["stop_times"].items()
    }

    log.info("Writing timetable to %s", OUTPUT_PATH)
    with open(OUTPUT_PATH, "w", encoding="utf-8") as f:
        json.dump(timetable, f, separators=(",", ":"))

    size_mb = OUTPUT_PATH.stat().st_size / 1_048_576
    total_stop_time_entries = sum(
        len(v) for v in timetable["stop_times"].values()
    )
    log.info("Done — %.1f MB written", size_mb)
    log.info(
        "Final counts: %d stops, %d routes, %d trips, "
        "%d stops with departures, %d total stop_time entries",
        len(timetable["stops"]),
        len(timetable["routes"]),
        len(timetable["trips"]),
        len(timetable["stop_times"]),
        total_stop_time_entries,
    )


# ── Download ─────────────────────────────────────────────────
def download_gtfs(url: str, dest_path: str) -> None:
    log.info("Downloading GTFS from %s", url)
    last_exc = None
    for attempt in range(3):
        try:
            with open(dest_path, "wb") as out, \
                 httpx.Client(timeout=600, follow_redirects=True) as client:
                with client.stream("GET", url) as resp:
                    resp.raise_for_status()
                    total = 0
                    for chunk in resp.iter_bytes(chunk_size=262144):
                        out.write(chunk)
                        total += len(chunk)
            log.info("Downloaded %.1f MB", total / 1_048_576)
            return
        except (httpx.HTTPStatusError, httpx.RequestError) as exc:
            last_exc = exc
            wait = 2 ** attempt
            log.warning(
                "  Download attempt %d/3 failed: %s — retrying in %ds",
                attempt + 1, exc, wait,
            )
            import time as _time
            _time.sleep(wait)
    raise RuntimeError(f"GTFS download failed after 3 attempts: {last_exc}")


# ── FlixBus's own timetable ──────────────────────────────────
def add_flixbus(timetable: dict, url: str = flixbus_gtfs.FLIXBUS_GTFS_URL,
                download=None) -> None:
    """Swap BODS's copy of FlixBus for FlixBus's own (scripts/flixbus_gtfs.py).

    Someone else's file, so it must never cost us the timetable: if it cannot
    be fetched or read, or has nothing here, BODS's copy stays and a notice
    says so (scripts/notify_warnings.py), as the other weekly sources do.
    """
    download = download or download_gtfs
    with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as tmp:
        path = tmp.name
    try:
        download(url, path)
        stats = flixbus_gtfs.merge(timetable, path, shape_box=SHAPE_BOX)
    except Exception as exc:                    # noqa: BLE001 — see docstring
        log.warning("FlixBus timetable unavailable (%s); keeping BODS's copy", exc)
        _notice("flixbus-timetable", "warn",
                f"FlixBus's own timetable could not be used ({exc}); this week's "
                "build kept BODS's copy, so FlixBus live times will not match.")
        return
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass
    if stats["trips"]:
        _notice("flixbus-timetable", "clear")
    else:
        _notice("flixbus-timetable", "warn",
                "FlixBus's own timetable had no journey at any of our stops; this "
                "week's build kept BODS's copy, so FlixBus live times will not match.")


def _notice(key: str, state: str, message: str = "") -> None:
    """A line for scripts/notify_warnings.py, when the workflow collects them."""
    path = os.environ.get("NOTICES")
    if not path:
        return
    with open(path, "a", encoding="utf-8") as f:
        f.write(f"{key}\t{state}\t{message}\n" if message else f"{key}\t{state}\n")


# ── GTFS parser ──────────────────────────────────────────────
def fetch_localities(url: str = NAPTAN_URL) -> dict:
    """`{ATCO code: town or village}` from NaPTAN, or `{}` if it cannot be had.

    Never raises. A timetable without localities is a timetable whose direction
    labels fall back to the destination on the bus — worse, but not wrong, and
    far better than a weekly build that fails because someone else's API is
    down. The caller logs the difference.
    """
    try:
        req = urllib.request.Request(
            url, headers={"User-Agent": "adur-worthing-bus build"})
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read().decode("utf-8-sig", errors="replace")
    except Exception as err:                       # noqa: BLE001 - see docstring
        log.warning("NaPTAN unavailable (%s); stops will have no locality", err)
        return {}

    places = {}
    for row in csv.DictReader(io.StringIO(raw)):
        atco = (row.get("ATCOCode") or "").strip()
        # LocalityName is the village or suburb — Durrington rather than
        # Worthing — which is what a passenger calls the place. Town is the
        # fallback for stops NaPTAN files without one.
        place = ((row.get("LocalityName") or "").strip()
                 or (row.get("Town") or "").strip())
        # And the place that contains it: Bristol Estate is in Brighton,
        # Shoreham Beach in Shoreham-by-Sea. Two direction labels where one
        # contains the other tell a reader nothing about which is which.
        parent = (row.get("ParentLocalityName") or "").strip()
        if atco and place:
            places[atco] = (place, parent)
    return places


def add_localities(timetable: dict, url: str = NAPTAN_URL) -> int:
    """Put a `locality` on every stop we can, and say how many we could not."""
    places = fetch_localities(url)
    named = 0
    for atco, stop in timetable["stops"].items():
        place, parent = places.get(atco, ("", ""))
        stop["locality"] = place
        stop["locality_parent"] = parent
        if place:
            named += 1
    total = len(timetable["stops"])
    if total:
        log.info("  localities: %d of %d stops (%.1f%%)",
                 named, total, named / total * 100)
    return named


def parse_gtfs(zip_path: str) -> dict:
    """
    Extract West Sussex timetable data from a GTFS zip.
    Returns a dict matching the format the backend expects.
    """
    timetable = {
        "stops":          {},
        "routes":         {},
        "trips":          {},
        "stop_times":     {},
        "calendar":       {},
        "calendar_dates": {},
        "shapes":         {},   # shape_id -> [[lat, lon], ...] in seq order
    }

    with zipfile.ZipFile(zip_path) as zf:
        names = set(zf.namelist())
        log.info("GTFS zip contains: %s", sorted(names))

        _require(names, "stops.txt")
        _require(names, "stop_times.txt")
        _require(names, "trips.txt")
        _require(names, "routes.txt")

        # ── Phase 1: stops ────────────────────────────────────────
        # Keep West Sussex stops (4400) plus any stop inside the bbox
        # (for stop name lookups in upcoming-stops lists).
        log.info("Parsing stops.txt…")
        ws_stop_ids = set()
        bbox_stop_ids = set()
        with zf.open("stops.txt") as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
            for row in reader:
                stop_id = row.get("stop_id", "")
                by_prefix = stop_id.startswith(WEST_SUSSEX_ATCO_PREFIX)
                by_bbox = False
                try:
                    slat = float(row.get("stop_lat", ""))
                    slon = float(row.get("stop_lon", ""))
                except (ValueError, TypeError):
                    slat, slon = 0.0, 0.0
                if not by_prefix:
                    by_bbox = (BBOX_MIN_LAT <= slat <= BBOX_MAX_LAT
                               and BBOX_MIN_LON <= slon <= BBOX_MAX_LON)
                if not by_prefix and not by_bbox:
                    continue
                if by_prefix:
                    ws_stop_ids.add(stop_id)
                else:
                    bbox_stop_ids.add(stop_id)
                timetable["stops"][stop_id] = {
                    "name": row.get("stop_name") or "Bus Stop",
                    "lat":  slat,
                    "lon":  slon,
                    # Filled by add_localities; GTFS carries no such field.
                    "locality": "",
                    "locality_parent": "",
                }
        all_stop_ids = ws_stop_ids | bbox_stop_ids
        log.info("  %d stops (%d West Sussex + %d bbox-only)",
                 len(all_stop_ids), len(ws_stop_ids), len(bbox_stop_ids))

        if not ws_stop_ids:
            log.error("No West Sussex stops found — aborting")
            return timetable

        # ── Phase 2a: agency.txt (agency_id → NOC)
        # BODS regional GTFS uses the National Operator Code as the
        # agency_id (e.g. "OP1234") with the human-readable code in an
        # `agency_noc` column. Older feeds use the NOC directly as
        # agency_id and omit `agency_noc`.
        agency_noc: dict = {}
        if "agency.txt" in names:
            log.info("Parsing agency.txt…")
            with zf.open("agency.txt") as f:
                reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
                for row in reader:
                    aid = row.get("agency_id") or ""
                    if not aid:
                        continue
                    noc = row.get("agency_noc") or row.get("noc") or aid
                    agency_noc[aid] = noc.strip()
            log.info("  %d agencies indexed", len(agency_noc))

        # ── Phase 2b: routes.txt
        log.info("Parsing routes.txt…")
        all_routes = {}
        with zf.open("routes.txt") as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
            for row in reader:
                route_id = row.get("route_id", "")
                short_name = row.get("route_short_name") or ""
                aid = row.get("agency_id") or ""
                all_routes[route_id] = {
                    "short_name": short_name,
                    "long_name":  row.get("route_long_name") or "",
                    "noc":        agency_noc.get(aid, aid),
                }
        log.info("  %d routes indexed", len(all_routes))

        # ── Phase 3: trips.txt
        log.info("Parsing trips.txt (first pass — index all)…")
        all_trips = {}
        with zf.open("trips.txt") as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
            for row in reader:
                trip_id = row.get("trip_id", "")
                route_id = row.get("route_id", "")
                all_trips[trip_id] = row
        log.info("  %d total trips", len(all_trips))

        # ── Phase 4: stop_times.txt ──────────────────────────────
        # Keep entries for:
        #   • any stop in ws_stop_ids (4400 prefix) — all routes
        #   • any stop in bbox_stop_ids (inside the map box) — all routes
        log.info("Parsing stop_times.txt (this is the big one)…")
        needed_trip_ids = set()
        # Every timed wait in the feed, at any stop: a wait counted twice
        # outside the map box still delays every stop after it inside.
        waits: dict = {}
        row_count = 0
        kept_count = 0
        with zf.open("stop_times.txt") as f:
            reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
            for row in reader:
                row_count += 1
                if row_count % 1_000_000 == 0:
                    log.info(
                        "  processed %s rows, kept %s entries",
                        f"{row_count:,}", f"{kept_count:,}",
                    )
                stop_id = row.get("stop_id", "")
                trip_id = row.get("trip_id", "")
                _note_wait(waits, row)
                if stop_id not in ws_stop_ids and stop_id not in bbox_stop_ids:
                    continue
                dep_time = (row.get("departure_time")
                            or row.get("arrival_time", ""))
                dep_secs = _hms_to_secs(dep_time)
                if dep_secs < 0 or not trip_id:
                    continue
                # `stop_sequence` is the feed's own statement of what order
                # this trip calls at its stops. It used to be discarded here
                # and reconstructed downstream by sorting on departure time,
                # which cannot separate two stops timed to the same minute and
                # actively reverses a trip that crosses midnight.
                try:
                    seq = int(row.get("stop_sequence", ""))
                except (TypeError, ValueError):
                    seq = -1
                # `timepoint` says whether the operator commits to this time
                # or GTFS interpolated it between two timing points. Measuring
                # punctuality at an interpolated stop partly measures the
                # interpolation, which is why DfT assesses timing points. The
                # spec treats an empty value as exact; we keep "unstated"
                # distinct from a stated 1, because "the feed does not say" is
                # weaker evidence than "the feed says this is a timing point".
                tp = (row.get("timepoint") or "").strip()
                timepoint = int(tp) if tp in ("0", "1") else None
                timetable["stop_times"].setdefault(stop_id, []).append(
                    (dep_secs, trip_id, seq, timepoint))
                needed_trip_ids.add(trip_id)
                kept_count += 1
        log.info(
            "  processed %s rows total; kept %s entries across %d trips",
            f"{row_count:,}", f"{kept_count:,}", len(needed_trip_ids),
        )
        repeats = _duplicate_waits(waits)
        del waits
        _remove_duplicate_waits(timetable["stop_times"], repeats)
        by_operator: dict = {}
        for trip_id in repeats.keys() & needed_trip_ids:
            route = all_routes.get((all_trips.get(trip_id) or {}).get("route_id", ""))
            noc = (route or {}).get("noc") or "?"
            by_operator[noc] = by_operator.get(noc, 0) + 1
        log.info("  waits counted twice, now counted once, on %d kept trips: %s",
                 sum(by_operator.values()),
                 ", ".join(f"{noc} {n}" for noc, n in sorted(by_operator.items(),
                                                             key=lambda kv: -kv[1])) or "none")

        # ── Phase 5: filter trips & routes to only what's needed ─
        log.info("Filtering trips and routes…")
        needed_route_ids = set()
        needed_service_ids = set()
        needed_shape_ids: set = set()
        for trip_id in needed_trip_ids:
            row = all_trips.get(trip_id)
            if not row:
                continue
            route_id = row.get("route_id", "")
            service_id = row.get("service_id", "")
            shape_id = (row.get("shape_id") or "").strip()
            timetable["trips"][trip_id] = {
                "route_id":   route_id,
                "service_id": service_id,
                "headsign":   row.get("trip_headsign") or "",
                "shape_id":   shape_id,
            }
            # The vehicle's day of work, where the operator publishes it
            # (Stagecoach and Compass do; Brighton & Hove do not): which
            # journey the same bus runs next. Left out when empty, which is
            # most trips, to keep the file small.
            block_id = (row.get("block_id") or "").strip()
            if block_id:
                timetable["trips"][trip_id]["block_id"] = block_id
            needed_route_ids.add(route_id)
            needed_service_ids.add(service_id)
            if shape_id:
                needed_shape_ids.add(shape_id)

        for route_id in needed_route_ids:
            if route_id in all_routes:
                timetable["routes"][route_id] = all_routes[route_id]

        del all_trips, all_routes

        log.info(
            "  %d trips, %d routes, %d services kept",
            len(timetable["trips"]),
            len(timetable["routes"]),
            len(needed_service_ids),
        )

        # ── Phase 5b: shapes.txt — road-following polylines ─────
        # GTFS shapes are optional and ~50% covered in the South-East
        # bundle; the API falls back to stop-to-stop straight lines for
        # any trip whose shape_id is empty or unknown. Storing only
        # points within bbox + a generous margin keeps the SQLite
        # blob from ballooning (raw shapes.txt is hundreds of MB).
        smin_lat = BBOX_MIN_LAT - SHAPE_PAD
        smax_lat = BBOX_MAX_LAT + SHAPE_PAD
        smin_lon = BBOX_MIN_LON - SHAPE_PAD
        smax_lon = BBOX_MAX_LON + SHAPE_PAD
        if "shapes.txt" in names and needed_shape_ids:
            log.info("Parsing shapes.txt — pass 1 (find shape_ids touching bbox+%.2f°)…",
                     SHAPE_PAD)
            # Two-pass: pass 1 identifies which needed shape_ids have at
            # least one point inside the padded bbox; pass 2 keeps every
            # point of those shapes (no per-point filter), so a shape
            # that briefly leaves the box and re-enters doesn't get
            # mid-polyline gaps. Runtime _clip_to_bbox handles the trim.
            keep_shape_ids: set = set()
            with zf.open("shapes.txt") as f:
                reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
                for row in reader:
                    shape_id = row.get("shape_id", "")
                    if (shape_id not in needed_shape_ids
                            or shape_id in keep_shape_ids):
                        continue
                    try:
                        lat = float(row.get("shape_pt_lat", ""))
                        lon = float(row.get("shape_pt_lon", ""))
                    except (ValueError, TypeError):
                        continue
                    if (smin_lat <= lat <= smax_lat
                            and smin_lon <= lon <= smax_lon):
                        keep_shape_ids.add(shape_id)
            log.info("  pass 1 kept %d / %d shape_ids (rest live entirely outside our area)",
                     len(keep_shape_ids), len(needed_shape_ids))

            log.info("Parsing shapes.txt — pass 2 (collect all points for kept shapes)…")
            collected: dict = {}
            row_count = 0
            kept_count = 0
            with zf.open("shapes.txt") as f:
                reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
                for row in reader:
                    row_count += 1
                    if row_count % 1_000_000 == 0:
                        log.info("  processed %s rows, kept %s points",
                                 f"{row_count:,}", f"{kept_count:,}")
                    shape_id = row.get("shape_id", "")
                    if shape_id not in keep_shape_ids:
                        continue
                    try:
                        lat = float(row.get("shape_pt_lat", ""))
                        lon = float(row.get("shape_pt_lon", ""))
                        seq = int(row.get("shape_pt_sequence", ""))
                    except (ValueError, TypeError):
                        continue
                    collected.setdefault(shape_id, []).append((seq, lat, lon))
                    kept_count += 1
            # Sort by seq and strip the seq once ordered; backend only
            # consumes ordered [lat, lon] pairs.
            for shape_id, pts in collected.items():
                pts.sort(key=lambda p: p[0])
                if len(pts) >= 2:
                    timetable["shapes"][shape_id] = [
                        [lat, lon] for (_seq, lat, lon) in pts
                    ]
            log.info("  processed %s rows; kept %s points across %d shapes",
                     f"{row_count:,}", f"{kept_count:,}", len(timetable["shapes"]))
        else:
            log.info("Skipping shapes.txt (file missing or no shape_ids needed)")

        # ── Phase 5d: OSRM road-following gap-fill ──────────────
        # For each route in our bbox whose representative trip lacks a
        # GTFS shape, ask OSRM /route for a road-following polyline
        # through that trip's stop sequence. Stored as a synthetic
        # shape (id "osrm:{tid}") so the runtime's shape-preferring
        # selection picks it up naturally with no special-casing.
        # OSRM is a public demo server: a test round-tripping a synthetic
        # archive has no business calling it, and no shapes to gain from it.
        if os.getenv("SKIP_OSRM") == "1":
            log.info("OSRM phase: skipped (SKIP_OSRM=1)")
        else:
            _osrm_fill(timetable, ws_stop_ids, bbox_stop_ids)

        # 5. calendar.txt
        if "calendar.txt" in names:
            log.info("Parsing calendar.txt…")
            with zf.open("calendar.txt") as f:
                reader = csv.DictReader(
                    io.TextIOWrapper(f, encoding="utf-8-sig")
                )
                for row in reader:
                    service_id = row.get("service_id", "")
                    if service_id not in needed_service_ids:
                        continue
                    timetable["calendar"][service_id] = {
                        "monday":     row.get("monday",    "0"),
                        "tuesday":    row.get("tuesday",   "0"),
                        "wednesday":  row.get("wednesday", "0"),
                        "thursday":   row.get("thursday",  "0"),
                        "friday":     row.get("friday",    "0"),
                        "saturday":   row.get("saturday",  "0"),
                        "sunday":     row.get("sunday",    "0"),
                        "start_date": row.get("start_date") or "20240101",
                        "end_date":   row.get("end_date")   or "20991231",
                    }
            log.info("  %d calendar entries kept", len(timetable["calendar"]))

        # 6. calendar_dates.txt — exception days (added/removed services)
        if "calendar_dates.txt" in names:
            log.info("Parsing calendar_dates.txt…")
            entry_count = 0
            with zf.open("calendar_dates.txt") as f:
                reader = csv.DictReader(
                    io.TextIOWrapper(f, encoding="utf-8-sig")
                )
                for row in reader:
                    service_id = row.get("service_id", "")
                    if service_id not in needed_service_ids:
                        continue
                    date = row.get("date", "")
                    # GTFS exception_type: 1 = service added, 2 = removed
                    value = "1" if row.get("exception_type") == "1" else "0"
                    if service_id not in timetable["calendar_dates"]:
                        timetable["calendar_dates"][service_id] = {}
                    timetable["calendar_dates"][service_id][date] = value
                    entry_count += 1
            log.info(
                "  %d calendar_dates entries across %d services",
                entry_count, len(timetable["calendar_dates"]),
            )

    # BODS's conversion errors, where shown and still present in this feed:
    # New Year's Eve 2026 delivered as 1 December, and Christmas Day and New
    # Year's Day services that never run (scripts/timetable_corrections.py,
    # data/timetable_corrections.json). Logged and kept for the boards.
    timetable["corrections"] = timetable_corrections.apply(timetable)

    # Sort stop_times per stop so the backend can slice them in order
    for stop_id, times in timetable["stop_times"].items():
        times.sort(key=lambda t: t[0])

    return timetable


# ── Waits counted twice ───────────────────────────────────────
# From the 18 October 2026 feed, every Stagecoach journey with a timed wait
# carried it twice: at the timing point, and again at the stop before. The
# 12:06 700 from Durrington stood five minutes at The Lido (12:29-12:34) and
# five more at Worthing Marine Parade (12:36-12:41), so everything east of
# Worthing was timetabled five minutes after the buses run it, and the board
# called every eastbound 700 five minutes early. The operator's TransXChange
# as bustimes.org reads it has the one wait (Marine Parade 12:31-12:36), as do
# TransportAPI and the buses' own positions; the 4 October feed had it once.
# Compass's journeys carry the same repeat, sometimes on a timing point a
# minute before the real one (South Street, then Marine Parade).
#
# The repeat is the same length as the wait after it and sits on the call
# before. Two waits of one length at consecutive calls are one wait when the
# first is not a timing point (a driver has no time to wait for there) or the
# two are at most this far apart. Coaches genuinely stand at consecutive
# timing points: the 025 at Heathrow and again at Gatwick, fifty minutes on.
# Measured on the 21 October feed, every repeat in our area was 0-4 minutes
# from the wait it copied, bar 18 on non-timing points, and every genuine
# coach pair was 5 or more.
DUPLICATE_WAIT_MAX_GAP_SECS = 180


def _note_wait(waits: dict, row: dict) -> None:
    """Record a stop_times row whose departure is after its arrival."""
    arr, dep = row.get("arrival_time") or "", row.get("departure_time") or ""
    if not arr or not dep or arr == dep:
        return
    a, d = _hms_to_secs(arr), _hms_to_secs(dep)
    try:
        seq = int(row.get("stop_sequence", ""))
    except (TypeError, ValueError):
        return
    trip_id = row.get("trip_id", "")
    if a < 0 or d <= a or not trip_id:
        return
    tp = (row.get("timepoint") or "").strip()
    waits.setdefault(trip_id, {})[seq] = (a, d, int(tp) if tp in ("0", "1") else None)


def _duplicate_waits(waits: dict) -> dict:
    """{trip_id: [(stop_sequence, seconds)]} for each wait that repeats the next call's."""
    out: dict = {}
    for trip_id, calls in waits.items():
        for seq, (arr, dep, timepoint) in calls.items():
            following = calls.get(seq + 1)
            if following is None or following[1] - following[0] != dep - arr:
                continue
            if timepoint != 0 and following[0] - dep > DUPLICATE_WAIT_MAX_GAP_SECS:
                continue
            out.setdefault(trip_id, []).append((seq, dep - arr))
    return out


def _remove_duplicate_waits(stop_times: dict, repeats: dict) -> None:
    """Take each repeated wait out of the call it sits on and every call after."""
    if not repeats:
        return
    for entries in stop_times.values():
        for i, entry in enumerate(entries):
            dep_secs, trip_id, seq, timepoint = read_stop_time(entry)
            if seq < 0 or trip_id not in repeats:
                continue
            back = sum(secs for at, secs in repeats[trip_id] if at <= seq)
            if back:
                entries[i] = (dep_secs - back, trip_id, seq, timepoint)


# ── Helpers ───────────────────────────────────────────────────
def _require(names: set, filename: str) -> None:
    if filename not in names:
        raise RuntimeError(f"GTFS zip missing required file: {filename}")


def _hms_to_secs(t: str) -> int:
    """
    Convert a GTFS HH:MM:SS time to seconds since the start of its service day.

    GTFS hours run past 24 for a service that crosses midnight, and 24:05 means
    "five past midnight, still part of the day this trip belongs to" — not
    00:05. This used to `% 86400`, which filed the tail of every overnight
    trip under the wrong day and, because stop order was then re-derived by
    sorting on this number, reordered the trip: A 23:55 → B 24:05 → C 24:10
    came back out of the database as B, C, A.

    Values above 86400 are expected and meaningful. Callers turn one into a
    real time by adding it to the start of the service date.
    """
    if not t:
        return -1
    try:
        parts = t.strip().split(":")
        return int(parts[0]) * 3600 + int(parts[1]) * 60 + int(parts[2])
    except (ValueError, IndexError):
        return -1


# ── OSRM road-following gap-fill ──────────────────────────────
def read_stop_time(entry):
    """`(dep_secs, trip_id, seq, timepoint)` from a stop_times entry.

    Entries have grown twice — first the feed's own `stop_sequence`, then the
    timing-point flag — and each time the shorter form stayed valid in an
    already-built timetable.json. Reading them in one place is not tidiness:
    adding the flag broke `_osrm_fill`, which unpacked three values, and no
    test caught it because every test sets SKIP_OSRM=1. A rebuild failed in
    CI instead.
    """
    dep_secs, trip_id = entry[0], entry[1]
    seq = entry[2] if len(entry) > 2 else -1
    timepoint = entry[3] if len(entry) > 3 else None
    return dep_secs, trip_id, seq, timepoint


def _osrm_fill(timetable: dict, ws_stop_ids: set, bbox_stop_ids: set) -> None:
    """For each route in our bbox whose representative trip(s) lack a
    GTFS shape, call OSRM /route on the trip's stop sequence and store
    the result as a synthetic shape ("osrm:{tid}"). Mirrors the runtime
    representative-trip selection (tight coordinate bbox, not the
    looser West-Sussex-prefix-or-bbox set used during ingest) so the
    right trips get synthesised — not 4× too many Bognor-area trips.
    """
    stops = timetable["stops"]

    # Tight bbox stop set: stops physically inside the visible map area,
    # regardless of ATCO prefix. This matches runtime's bbox_trip_ids
    # filter and excludes ws_stop_ids that live outside the map (Bognor,
    # Chichester, Crawley, …).
    tight_in_bbox_sids = {
        sid for sid, s in stops.items()
        if BBOX_MIN_LAT <= s["lat"] <= BBOX_MAX_LAT
        and BBOX_MIN_LON <= s["lon"] <= BBOX_MAX_LON
    }

    # Invert stop_times into per-trip ordered stop sequences.
    per_trip: dict = {}   # tid -> [(seq, dep_secs, stop_id)]
    for stop_id, entries in timetable["stop_times"].items():
        for entry in entries:
            dep_secs, trip_id, seq, _tp = read_stop_time(entry)
            per_trip.setdefault(trip_id, []).append((seq, dep_secs, stop_id))
    # Ordered by the feed's own stop_sequence, with departure time only as a
    # tiebreak for a feed that omitted it (seq == -1 for all of them).
    for tid, calls in per_trip.items():
        calls.sort(key=lambda p: (p[0], p[1]))

    # Every journey pattern (route, operator and the stops in order) that
    # touches the map and has no line yet, longest first (2 November 2026;
    # before, one or two journeys per route were traced, and only on a route
    # with no line at all, which left 43% of journeys drawn stop to stop).
    # A pattern is skipped where the runtime can already take its piece of a
    # line: every stop within the cut tolerance of a shaped line of the same
    # route (api/timetable_db.py, cut_line_through), or its stops a stretch
    # of a longer pattern traced here. Each traced line is given to every
    # journey with the same stops.
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from api.timetable_db import Timetable, cut_line_through

    patterns: dict = {}   # (short, noc) -> {stop tuple: [tid, ...]}
    lines: dict = {}      # (short, noc) -> [shape points, ...]
    for tid, t in timetable["trips"].items():
        if tid not in per_trip:
            continue
        if not any(sid in tight_in_bbox_sids for _sq, _ds, sid in per_trip[tid]):
            continue
        route = timetable["routes"].get(t.get("route_id", ""))
        if not route or not route.get("short_name"):
            continue
        rk = (route["short_name"], route.get("noc") or "")
        if t.get("shape_id") and t["shape_id"] in timetable["shapes"]:
            lines.setdefault(rk, []).append(timetable["shapes"][t["shape_id"]])
        patterns.setdefault(rk, {}).setdefault(tuple(sid for _sq, _ds, sid in per_trip[tid]), []).append(tid)

    targets: list = []    # one tid per pattern needing a line
    same_stops: dict = {} # that tid -> every tid with its stops
    for rk, pats in patterns.items():
        shaped = lines.get(rk, [])
        chosen: list = []
        for pat in sorted(pats, key=len, reverse=True):
            tids = pats[pat]
            if any(timetable["trips"][t].get("shape_id") for t in tids):
                continue
            coords = [(stops[s]["lat"], stops[s]["lon"]) for s in pat if s in stops]
            if len(coords) < 3:
                continue
            if any(len(q) > len(pat) and any(q[i:i + len(pat)] == pat for i in range(len(q) - len(pat) + 1))
                   for q in chosen):
                continue
            if any(cut_line_through(line, coords, Timetable.CUT_TOLERANCE_M) for line in shaped):
                continue
            chosen.append(pat)
            targets.append(tids[0])
            same_stops[tids[0]] = tids

    if not targets:
        log.info("OSRM phase: no shapeless routes need filling — skipping")
        return

    log.info("OSRM phase: routing %d representative trips via %s (sleep %.1fs between)…",
             len(targets), OSRM_BASE_URL, OSRM_SLEEP_SEC)
    ok = err = skipped = 0
    for i, tid in enumerate(targets):
        seq = per_trip[tid]
        # Trim to in-bbox / near-bbox segments to keep URL bounded and
        # avoid asking OSRM to route through chunks we'll just clip
        # at runtime anyway.
        coords = []
        for _sq, _ds, sid in seq:
            s = stops.get(sid)
            if not s:
                continue
            coords.append((s["lat"], s["lon"]))
        # URL length / public-demo coord cap — sample down if too long.
        if len(coords) > OSRM_MAX_STOPS:
            step = max(1, len(coords) // OSRM_MAX_STOPS)
            coords = coords[::step][:OSRM_MAX_STOPS]
        if len(coords) < 3:
            skipped += 1
            continue
        url = (f"{OSRM_BASE_URL}/route/v1/driving/"
               + ";".join(f"{lon},{lat}" for lat, lon in coords)
               + "?overview=full&geometries=geojson")
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "adur-worthing-bus build"})
            with urllib.request.urlopen(req, timeout=25) as resp:
                data = json.loads(resp.read())
            if data.get("code") != "Ok" or not data.get("routes"):
                log.warning("  OSRM %s: code=%s msg=%s",
                            tid, data.get("code"), data.get("message", ""))
                err += 1
            else:
                geo = data["routes"][0]["geometry"]["coordinates"]
                # OSRM returns [lon, lat]; we store [lat, lon].
                shape_id = f"osrm:{tid}"
                timetable["shapes"][shape_id] = [[lat, lon] for lon, lat in geo]
                for same in same_stops.get(tid, [tid]):
                    timetable["trips"][same]["shape_id"] = shape_id
                ok += 1
        except Exception as exc:
            log.warning("  OSRM %s: %s", tid, exc)
            err += 1
        time.sleep(OSRM_SLEEP_SEC)
        if (i + 1) % 10 == 0:
            log.info("  OSRM progress: %d/%d (ok=%d err=%d skipped=%d)",
                     i + 1, len(targets), ok, err, skipped)
    log.info("OSRM phase done: %d ok, %d errors, %d skipped (<3 stops)",
             ok, err, skipped)


# ── Entry point ───────────────────────────────────────────────
if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        import traceback
        print("FATAL ERROR:", exc, flush=True)
        traceback.print_exc()
        sys.exit(1)
