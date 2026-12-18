"""
api/main.py — Adur & Worthing Bus Tracker Backend v2.0
=======================================================

Timetable data is loaded from data/timetable.sqlite which is built
weekly by GitHub Actions and fetched at Render build time.

Only live vehicle positions are fetched from BODS at runtime —
no large downloads, no timeouts.

Environment variables:
  BODS_API_KEY        — https://data.bus-data.dft.gov.uk/
  ALLOWED_ORIGIN      — your GitHub Pages URL
  NEXTBUSES_APP_ID    — transportapi.com app id (legacy var name)
  NEXTBUSES_APP_KEY   — transportapi.com app key (legacy var name)
  RTT_BEARER_TOKEN    — Realtime Trains (data.rtt.io) bearer token
  DEBUG_ENABLED       — exposes /api/debug/* and the OpenAPI docs. Off by
                        default; set it only while diagnosing something.
"""

import json
import re
import math
import asyncio
import contextvars
import functools
import hashlib
import os
import threading
import time
import logging
import xml.etree.ElementTree as ET
# `time` is aliased: this module also imports the stdlib `time` module, and
# an unqualified `datetime.time` would shadow it — as it briefly did.
from contextlib import asynccontextmanager
from datetime import datetime, date, timedelta, timezone
from pathlib import Path
from typing import Optional
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx
from starlette.concurrency import run_in_threadpool
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response

from api import corridor_gaps
from api import device
from api import disruptions as sx
from api import local_disruptions, operator_notices, overtaken
from api import journey_planner as planner
from api import flixbus, gtfs_rt, live_eta, place_names, prediction_log, trip_match
from api import rail_replacement as rrb
from api.timetable_db import (NIGHT_ENDS_SECS, Timetable,
                              path_has_time_gap, service_runs_on)

# ── Logging ──────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO,
                    format="%(levelname)s  %(name)s  %(message)s")
log = logging.getLogger("bus_api")
# HTTPX's INFO request lines include query strings (locations and API keys).
logging.getLogger('httpx').setLevel(logging.WARNING)

# ── Config ───────────────────────────────────────────────────
BODS_API_KEY   = os.environ.get("BODS_API_KEY", "")
BODS_BASE = "https://data.bus-data.dft.gov.uk/api/v1"
SIRI_NS   = "http://www.siri.org.uk/siri"

BBOX_MIN_LAT, BBOX_MAX_LAT =  50.78,  50.87
BBOX_MIN_LON, BBOX_MAX_LON = -0.42,  -0.10
BBOX_STR = f"{BBOX_MIN_LON},{BBOX_MIN_LAT},{BBOX_MAX_LON},{BBOX_MAX_LAT}"

WEST_SUSSEX_ATCO_PREFIX = "4400"
TIMETABLE_CACHE_TTL     = 3600   # Check hourly, in the background, for a newer published timetable
TIMETABLE_PATH = Path(__file__).parent.parent / "data" / "timetable.sqlite"

# GTFS stop_times are in local UK time; Render runs in UTC. Using an
# explicit zone makes the departure filter correct across BST/GMT.
UK_TZ = ZoneInfo("Europe/London")

# What a stop id may be, on every route that takes one. Every id in the
# timetable and the site's stop list is letters and digits, twelve at most, and
# an OpenStreetMap node id is digits. Until 10 November 2026 the only check was
# a length of 30, and the id went on into TransportAPI's URL as it came:
# "../../train/station/BTN" asked a different product with our credentials
# (tests/test_upstream_abuse.py).
STOP_ID_PATTERN = r"^[0-9A-Za-z]{1,20}$"
# A train's identity, as Realtime Trains gives it on a station's board. Those
# seen are a letter and five digits ("X19791"); the few marks allowed beside
# letters and digits are so that an id of another shape is not refused, since
# that cannot be checked without the live service.
RAIL_UID_PATTERN = r"^[A-Za-z0-9_.:\-]{1,16}$"


def _upstream_failure(exc: Exception) -> str:
    """What went wrong with an upstream call, safe to write to the log.

    Never the exception's own text. For an HTTP error httpx puts the whole URL
    in it, query string included, and BODS and TransportAPI both take their
    key there: every 503 from either wrote the key into Render's log (found
    10 November 2026). The status, or the kind of failure, is what a reader
    of the log needs.
    """
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {exc.response.status_code}"
    return type(exc).__name__

# Drop vehicles whose last RecordedAtTime is older than this. Clears out
# depot-parked buses that stop reporting (and BODS "zombie" vehicles).
VEHICLE_STALE_SECONDS = 300
# An operator is called quiet (`quiet_operators`) when at least this many of
# its buses reported in the last QUIET_RECENT_SECS, none is fresh, and its
# timetable has at least this many journeys under way.
QUIET_RECENT_SECS = 3600
QUIET_MIN_BUSES = 2
# Test data in the live feed, never a bus ("DummyOperator", 29 Nov 2026).
TEST_OPERATOR = re.compile(r"^(dummy|test)", re.IGNORECASE)
# Each operator's last-seen reports from the latest SIRI-VM fetch.
_FEED_STATUS: dict = {"operators": {}}

# ── Live predictions: TransportAPI (formerly Traveline NextBuses) ──
# The variables keep their NEXTBUSES_ names so the Render settings need no
# change; the service behind them is TransportAPI.
# Transport API (transportapi.com) — REST JSON live bus departures.
# Set NEXTBUSES_APP_ID and NEXTBUSES_APP_KEY in Render env vars.
# Endpoint: GET {NEXTBUSES_BASE_URL}/{atcocode}/live.json?app_id=...&app_key=...
NEXTBUSES_APP_ID             = os.environ.get("NEXTBUSES_APP_ID", "")
NEXTBUSES_APP_KEY            = os.environ.get("NEXTBUSES_APP_KEY", "")
NEXTBUSES_BASE_URL           = os.environ.get("NEXTBUSES_BASE_URL",
                               "https://transportapi.com/v3/uk/bus/stop")
# Which of TransportAPI's two routes to NextBuses data to call:
#   "rest" — GET {NEXTBUSES_BASE_URL}/{atco}/live.json?nextbuses=yes, on the
#            bundled plan (the bus/stop_timetables endpoint);
#   "siri" — POST {NEXTBUSES_SIRI_URL}, the "NextBuses - powered by
#            TransportAPI" SIRI Stop Monitoring service, which the NextBuses-
#            only, pay-per-hit plan covers. It also says which operator runs
#            each departure, which vehicle, and whether it is cancelled.
# A Render setting, so changing plan is changing this and nothing else.
NEXTBUSES_MODE               = os.environ.get("NEXTBUSES_MODE", "rest").strip().lower()
NEXTBUSES_SIRI_URL           = os.environ.get("NEXTBUSES_SIRI_URL",
                               "https://transportapi.com/nextbuses")
NEXTBUSES_CACHE_TTL          = 90   # seconds to cache per-stop predictions
NEXTBUSES_SKIP_THRESHOLD_SEC = (
    int(os.getenv("NEXTBUSES_SKIP_THRESHOLD_MINUTES", "30")) * 60
)
NEXTBUSES_DAILY_LIMIT        = int(os.getenv("NEXTBUSES_DAILY_LIMIT", "300"))

# ── Realtime Trains (RTT) — new-gen API at data.rtt.io ────────
# Set RTT_BEARER_TOKEN in Render env vars. Tokens MUST stay server-side
# (the API's terms ban tokens in distributable client apps), so the
# browser only ever talks to /api/rail-*; we proxy upstream.
#
# Entitlement (per user's account): GB (Network Rail) namespace,
# 14-day history, 30/min · 750/hr · 9 000/day · 30 000/wk.
# Per-minute is the binding constraint — design around it, not the day.
RTT_BEARER_TOKEN    = os.environ.get("RTT_BEARER_TOKEN", "")   # the LONG-LIVED token ID (UUID)
RTT_BASE_URL        = os.environ.get("RTT_BASE_URL", "https://data.rtt.io")
RTT_NAMESPACE       = os.environ.get("RTT_NAMESPACE", "gb-nr")
RTT_CACHE_TTL       = int(os.environ.get("RTT_CACHE_TTL", "30"))  # matches RTT cadence
RTT_ISSUE_PATH      = os.environ.get("RTT_ISSUE_PATH", "/api/get_access_token")
RTT_DEBUG_ENABLED   = os.environ.get("RTT_DEBUG_ENABLED", "").lower() in ("1","true","yes")
# Short-lived access token cache. The portal hands us a token-ID (UUID); we
# swap it for an access token (~24-min lifetime) at /api/get_access_token,
# then reuse it until close to expiry. Re-issuing every ~20 min costs ~70
# calls/day, well inside the 9 000-call budget.
_rtt_access: dict = {"token": "", "valid_until": 0.0}
RTT_ACCESS_GRACE_S  = 60   # refresh this many seconds before validUntil
RAIL_STATIONS_PATH  = Path(__file__).parent.parent / "data" / "rail_stations.json"

def _load_rail_stations() -> list[dict]:
    """Load + bbox-filter the rail-station list. Filtered at build time too,
    but re-filter here so an out-of-bbox row added by mistake can't leak out."""
    if not RAIL_STATIONS_PATH.exists():
        log.warning("rail_stations.json not found at %s", RAIL_STATIONS_PATH)
        return []
    try:
        raw = json.loads(RAIL_STATIONS_PATH.read_text())
    except Exception as e:
        log.error("rail_stations.json parse failed: %s", e)
        return []
    out = []
    for s in raw.get("stations", []):
        lat, lon, crs = s.get("lat"), s.get("lon"), s.get("crs")
        if lat is None or lon is None or not crs:
            continue
        if not (BBOX_MIN_LAT <= lat <= BBOX_MAX_LAT
                and BBOX_MIN_LON <= lon <= BBOX_MAX_LON):
            continue
        out.append({"crs": crs, "name": s.get("name") or crs,
                    "lat": float(lat), "lon": float(lon)})
    out.sort(key=lambda s: s["lon"])  # west → east
    return out

RAIL_STATIONS = _load_rail_stations()
RAIL_CRS_SET  = {s["crs"] for s in RAIL_STATIONS}
log.info("Loaded %d rail stations in bbox", len(RAIL_STATIONS))

# ── In-memory cache ───────────────────────────────────────────
_cache: dict = {}

# ── NextBuses daily quota counter ─────────────────────────────
# Single-process (Render free tier); persisted to disk so warm
# restarts (mid-day deploys, hook fires) don't silently reset the
# counter and risk over-running the 300/day TransportAPI cap.
# Cold spin-up still resets — Render free tier wipes ephemeral disk
# on full spin-down; that's acceptable.
_NB_QUOTA_PATH = TIMETABLE_PATH.parent / ".nb_quota.json"

def _nb_quota_load() -> dict:
    today = date.today().isoformat()
    try:
        data = json.loads(_NB_QUOTA_PATH.read_text(encoding="utf-8"))
        if data.get("date") == today:
            return {"date": today, "count": int(data.get("count", 0))}
    except Exception:
        pass
    return {"date": today, "count": 0}

def _nb_quota_save() -> None:
    try:
        _NB_QUOTA_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp = _NB_QUOTA_PATH.with_suffix(_NB_QUOTA_PATH.suffix + ".tmp")
        tmp.write_text(json.dumps(_nb_quota), encoding="utf-8")
        os.replace(tmp, _NB_QUOTA_PATH)
    except Exception as exc:
        log.warning("Failed to persist NextBuses quota: %s", exc)

def _nb_quota_rollover() -> None:
    today = date.today().isoformat()
    if _nb_quota["date"] != today:
        _nb_quota["date"] = today
        _nb_quota["count"] = 0

def _nb_quota_bump(delta: int = 1) -> None:
    _nb_quota_rollover()
    _nb_quota["count"] = max(0, _nb_quota["count"] + delta)
    _nb_quota_save()

_nb_quota: dict = _nb_quota_load()

# A ceiling on the response cache.
#
# Expiry used to happen only in `cache_get`, and only for the key being read.
# Journey combinations and per-service rail keys are mostly asked for once, so
# nothing ever removed them: the store grew for the life of the process with
# no bound. The number is generous — this is a small site — and its purpose is
# to make "unbounded" impossible rather than to be tuned.
CACHE_MAX_ENTRIES = 512

# In-flight work, keyed the same way as `_cache`. Twelve concurrent requests
# for the same uncached key used to make twelve upstream calls; on a metered
# free tier that is the difference between working and out of quota.
_inflight: dict = {}
_inflight_lock = threading.Lock()


def _cache_evict(now: Optional[float] = None) -> None:
    """Drop what has expired, then the oldest entries if still over the cap."""
    now = now if now is not None else time.time()
    for key in [k for k, (_d, exp) in _cache.items() if now > exp]:
        _cache.pop(key, None)
    while len(_cache) > CACHE_MAX_ENTRIES:
        # dicts preserve insertion order and cache_get re-inserts on a hit,
        # so the first key is the least recently used.
        _cache.pop(next(iter(_cache)), None)


def cache_get(key: str):
    entry = _cache.get(key)
    if not entry:
        return None
    data, expires_at = entry
    if time.time() > expires_at:
        del _cache[key]
        return None
    # Move to the end: this is what makes the eviction above least-recently-used
    # rather than first-inserted.
    _cache[key] = _cache.pop(key)
    return data

def cache_set(key: str, data, ttl: int) -> None:
    _cache.pop(key, None)
    _cache[key] = (data, time.time() + ttl)
    _cache_evict()


def cache_single_flight(key: str, produce, ttl: int):
    """Return the cached value for `key`, computing it at most once.

    Concurrent callers that miss the cache wait on the first one's work
    instead of repeating it. A failure is not cached and does not leave the
    key wedged — the next caller is free to try again.

    `produce` is synchronous; this is used from threads, not from the event
    loop's own coroutine.
    """
    hit = cache_get(key)
    if hit is not None:
        return hit

    with _inflight_lock:
        event = _inflight.get(key)
        leader = event is None
        if leader:
            event = threading.Event()
            _inflight[key] = event

    if not leader:
        event.wait(timeout=30)
        hit = cache_get(key)
        if hit is not None:
            return hit
        # The leader failed, or took longer than we waited. Do it ourselves
        # rather than returning nothing.
        return produce()

    try:
        value = produce()
        cache_set(key, value, ttl)
        return value
    finally:
        with _inflight_lock:
            _inflight.pop(key, None)
        event.set()

_inflight_async: dict = {}


async def cache_single_flight_async(key: str, produce, ttl: int):
    """The coroutine version of `cache_single_flight`.

    The vehicle feed and the rail boards are awaited, not threaded, so they
    need a coalescer that lives on the event loop. Twelve simultaneous
    requests for the same uncached key used to make twelve upstream calls;
    every one of those spends metered quota.
    """
    hit = cache_get(key)
    if hit is not None:
        return hit

    existing = _inflight_async.get(key)
    if existing is not None:
        # Shielded: a client disconnecting and cancelling its own await must
        # not cancel the work every other waiter is depending on.
        return await asyncio.shield(existing)

    async def run():
        try:
            value = await produce()
            cache_set(key, value, ttl)
            return value
        finally:
            # The producer owns cleanup. A disconnected first waiter must not
            # remove the in-flight entry while upstream is still working.
            _inflight_async.pop(key, None)
    task = asyncio.ensure_future(run())
    _inflight_async[key] = task
    return await asyncio.shield(task)


# ── Timetable store ───────────────────────────────────────────
_timetable: Optional[Timetable] = None

# ── App ───────────────────────────────────────────────────────
# Diagnostics switch. Off unless explicitly set, so the default posture of a
# fresh deploy is closed — the /api/debug/* routes below re-expose upstream
# feeds and can spend metered quota, and they were reachable in production
# for months because each one had to remember to check a flag.
DEBUG_ENABLED = os.environ.get("DEBUG_ENABLED", "").lower() in ("1", "true", "yes")

# Where the site is served from. render.yaml has always documented this var;
# until now nothing read it and CORS was an unconditional wildcard.
#
# Two entries, not one. The custom domain is the canonical home, but GitHub
# keeps serving the Pages URL — it 301s to the custom domain — and leaving it
# allowed means a DNS or certificate problem can be rolled back by deleting the
# CNAME file without also having to remember to redeploy the API. Neither is a
# wildcard, so the cost of keeping both is nil.
DEFAULT_ALLOWED_ORIGINS = (
    "https://worthingbrightonbus.co.uk",
    "https://dennislemennace.github.io",
)

@asynccontextmanager
async def _lifespan(_app):
    """Start-up work, in place of the deprecated `@app.on_event("startup")`."""
    await _warm_timetable()
    yield


app = FastAPI(
    title="Adur & Worthing Bus API",
    version="2.0.0",
    lifespan=_lifespan,
    # The OpenAPI schema enumerates every route with its parameters, which
    # is a map of the diagnostics surface. Gate it with the same flag.
    docs_url="/docs" if DEBUG_ENABLED else None,
    redoc_url="/redoc" if DEBUG_ENABLED else None,
    openapi_url="/openapi.json" if DEBUG_ENABLED else None,
)

# Comma-separated, so a preview deployment can be added without a code change.
#
# ALLOWED_ORIGIN *adds to* the canonical site origin rather than replacing it.
# Replacing it is what shipped first, and it took the live site off its own API
# within a minute: the var had been set in the Render dashboard long before
# anything read it, to a value that no longer matched, and the moment the code
# started honouring it the real origin fell out of the allowlist. A stale
# dashboard value should not be able to do that.
_allowed_origins = [
    o.strip() for o in os.environ.get("ALLOWED_ORIGIN", "").split(",") if o.strip()
]
for _origin in DEFAULT_ALLOWED_ORIGINS:
    if _origin not in _allowed_origins:
        _allowed_origins.append(_origin)

# Loopback is always allowed so the documented preview flow works with no env
# vars. Private LAN origins are opt-in via ALLOW_LAN_ORIGINS, because that is
# only wanted while previewing on a phone against a laptop — production has no
# business accepting an Origin it could never legitimately see.
_LOOPBACK_ORIGIN = r"^http://(localhost|127\.0\.0\.1)(:\d+)?$"
_LAN_ORIGIN = (
    r"^http://("
    r"localhost|127\.0\.0\.1"
    r"|10\.\d+\.\d+\.\d+"
    r"|192\.168\.\d+\.\d+"
    r"|172\.(1[6-9]|2\d|3[01])\.\d+\.\d+"
    r")(:\d+)?$"
)
_ALLOW_LAN = os.environ.get("ALLOW_LAN_ORIGINS", "").lower() in ("1", "true", "yes")
_ALLOWED_ORIGIN_REGEX = _LAN_ORIGIN if _ALLOW_LAN else _LOOPBACK_ORIGIN

app.add_middleware(
    CORSMiddleware,
    allow_origins=_allowed_origins,
    # Any localhost port stays allowed so the README's local preview flow
    # (python -m http.server 8765 + ?api=http://localhost:8000) keeps working
    # without setting env vars. This is not a hole: a browser sets Origin
    # itself, so a page on evil.example cannot claim to be localhost.
    allow_origin_regex=_ALLOWED_ORIGIN_REGEX,
    allow_methods=["GET"],
    allow_headers=["*"],
    # The page reads the server's clock from Date to correct a device clock
    # that is minutes out, and a cross-origin page cannot see it unless told.
    expose_headers=["Date"],
)

# How long each part of a request took, sent as Server-Timing so a slow board
# can be read from the browser's developer tools rather than guessed at. A
# handler adds a phase with `_timed`; the list is per request.
_server_timing: contextvars.ContextVar = contextvars.ContextVar("server_timing", default=None)


def _timed(name: str, since: float) -> float:
    """Record the phase `name` as ending now; returns now, the next one's start."""
    now = time.perf_counter()
    phases = _server_timing.get()
    if phases is not None:
        phases.append(f"{name};dur={(now - since) * 1000:.0f}")
    return now


@app.middleware("http")
async def _send_server_timing(request, call_next):
    phases: list = []
    _server_timing.set(phases)
    response = await call_next(request)
    if phases:
        response.headers["Server-Timing"] = ", ".join(phases)
    return response


def require_debug() -> None:
    """Gate for every /api/debug/* route.

    Applied once at router level rather than per-endpoint, so a diagnostic
    added later is gated by construction. That is the actual fix: the
    previous arrangement needed each of nine endpoints to remember, and
    seven of them did not.

    Raises 404 rather than 403 — a 403 confirms the route exists, which is
    precisely the reconnaissance these endpoints should not hand out.
    """
    if not DEBUG_ENABLED:
        raise HTTPException(status_code=404, detail="Not Found")


debug_router = APIRouter(
    prefix="/api/debug",
    dependencies=[Depends(require_debug)],
    include_in_schema=False,
)
# ── Health ────────────────────────────────────────────────────
@app.api_route("/", methods=["GET", "HEAD"])
async def root():
    t = _timetable
    # This returned "ok" unconditionally, and Render uses it as the health
    # check — so a deployment with no timetable at all reported healthy.
    # Liveness and readiness are separated: the process being up is not the
    # same as it being able to answer anything.
    ready = t is not None and t.ok()
    return {
        "status":              "ok" if ready else "degraded",
        "ready":               ready,
        "bods_key_configured": bool(BODS_API_KEY),
        "timetable_loaded":    t is not None and t.ok(),
        # Whether the file is there, not where: the path is the server's
        # business, and this answers anyone who asks.
        "timetable_exists":    TIMETABLE_PATH.exists(),
        "stops_in_timetable":  len(t.stops)  if t else 0,
        "routes_loaded":       len(t.routes) if t else 0,
        "trips_loaded":        len(t.trips)  if t else 0,
    }

# ── Diagnostics ───────────────────────────────────────────────
# Everything below hangs off debug_router, so it is unreachable unless
# DEBUG_ENABLED is set. Add new diagnostics here, never on `app`.
@debug_router.get("/stop")
async def debug_stop(stopId: str = Query(..., pattern=STOP_ID_PATTERN)):
    _check_api_key()
    tt        = await _get_timetable()
    variants  = _normalise_atco(stopId)
    now_local = datetime.now(UK_TZ)
    today     = now_local.date()
    dow       = today.weekday()
    today_str = today.strftime("%Y%m%d")
    now_secs  = (now_local.hour * 3600
                 + now_local.minute * 60
                 + now_local.second)

    result = {
        "stop_id_received":          stopId,
        "variants_tried":            variants,
        "now_local":                 now_local.isoformat(),
        "now_secs":                  now_secs,
        "today_str":                 today_str,
        "day_of_week":               dow,
        "sample_timetable_stop_ids": tt.sample_stop_ids_with_times(10),
        "variants_detail":           [],
    }

    for variant in variants:
        raw_times = tt.stop_times_for(variant)
        samples   = []
        for (dep_secs, trip_id) in raw_times[:50]:
            trip      = tt.trips.get(trip_id, {})
            route     = tt.routes.get(trip.get("route_id", ""), {})
            sid       = trip.get("service_id", "")
            cal       = tt.calendar.get(sid, {})
            runs      = _runs_today(sid, today, today_str, dow,
                                    tt.calendar, tt.calendar_dates)
            in_window = now_secs <= dep_secs <= now_secs + 7200
            reason    = None
            if not in_window:
                reason = f"outside window (dep={dep_secs}, now={now_secs})"
            elif not runs:
                reason = f"not running today (cal={cal})"
            if len(samples) < 5:
                samples.append({
                    "dep_secs":    dep_secs,
                    "dep_time":    f"{dep_secs//3600:02d}:{(dep_secs%3600)//60:02d}",
                    "trip_id":     trip_id,
                    "service":     route.get("short_name", "?"),
                    "headsign":    trip.get("headsign", "?"),
                    "runs_today":  runs,
                    "in_window":   in_window,
                    "skip_reason": reason,
                    "calendar":    cal,
                })
        result["variants_detail"].append({
            "variant":         variant,
            "raw_times_count": len(raw_times),
            "samples":         samples,
        })

    return result

# ── /api/stops ────────────────────────────────────────────────
@app.get("/api/stops")
async def get_stops():
    """Bus stops with timetable data, filtered to the Adur & Worthing bbox.

    Sourced from the local GTFS SQLite — no external dependency. Only
    stops with at least one scheduled departure are returned, since
    those are the ones the app can serve /api/departures for.

    Each entry includes `night_serving`: true iff at least one route
    matching `N[0-9]*` (Brighton & Hove night services and equivalents)
    stops there. Used by the frontend to hide non-night stops when the
    Improvements view is set to Night mode.
    """
    cached = cache_get("stops")
    if cached:
        return cached
    tt = await _get_timetable()
    # Built by the Timetable so this and scripts/build_stops_json.py cannot
    # disagree about what a stop list is.
    stops = await off_loop(
        tt.stop_list, (BBOX_MIN_LAT, BBOX_MAX_LAT, BBOX_MIN_LON, BBOX_MAX_LON))

    result = {"stops": stops, "count": len(stops)}
    if stops:
        cache_set("stops", result, 86_400)
    log.info("Serving %d stops from local timetable", len(stops))
    return result

# ── Realtime Trains (RTT) proxy endpoints ─────────────────────
# The browser only talks to /api/rail-* — tokens stay server-side.
# Cache TTL matches RTT's ~30 s upstream cadence so polling faster
# than that just hits our cache (the user's per-minute budget is 30).

async def _rtt_access_token() -> str:
    """Return a valid access token, issuing a new one from the token-ID if the
    cached one is missing or about to expire. Raises HTTPException on failure
    so the caller can return a clean envelope to the frontend."""
    now = time.time()
    cached = _rtt_access["token"]
    if cached and _rtt_access["valid_until"] - RTT_ACCESS_GRACE_S > now:
        return cached
    if not RTT_BEARER_TOKEN:
        raise HTTPException(status_code=503, detail="Rail data not configured (RTT_BEARER_TOKEN missing).")
    url = f"{RTT_BASE_URL}{RTT_ISSUE_PATH}"
    headers = {
        "Authorization": f"Bearer {RTT_BEARER_TOKEN}",
        "Accept": "application/json",
        "Accept-Encoding": "gzip",
        "User-Agent": "adur-worthing-bus/1.0 (+rail)",
    }
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            # The endpoint accepts both GET and POST in practice; POST is the
            # documented verb. Retry once on 405 with the other verb.
            r = await client.post(url, headers=headers)
            if r.status_code == 405:
                r = await client.get(url, headers=headers)
    except Exception as e:
        log.warning("RTT access-token swap exception: %s", e)
        raise HTTPException(status_code=502, detail=f"Could not issue RTT access token: {e}")
    if r.status_code != 200:
        log.warning("RTT access-token swap → HTTP %s: %s", r.status_code, r.text[:200])
        raise HTTPException(status_code=502,
            detail=f"Could not issue RTT access token (upstream {r.status_code}).")
    try:
        body = r.json()
    except Exception:
        raise HTTPException(status_code=502, detail="RTT issuance response was not JSON.")
    # Field name varies across implementations — handle the common spellings.
    token = (body.get("token") or body.get("accessToken")
             or body.get("access_token") or body.get("bearer"))
    if not token:
        log.warning("RTT issuance response missing token field. Keys: %s",
                    list(body.keys())[:20])
        raise HTTPException(status_code=502, detail="RTT issuance response missing token field.")
    valid_until_iso = body.get("validUntil") or body.get("expiresAt") or body.get("valid_until")
    valid_until_ts = now + 600  # conservative fallback
    if valid_until_iso:
        try:
            vu = datetime.fromisoformat(str(valid_until_iso).replace("Z", "+00:00"))
            valid_until_ts = vu.timestamp()
        except Exception:
            pass
    _rtt_access["token"] = token
    _rtt_access["valid_until"] = valid_until_ts
    log.info("Issued RTT access token (valid until %s)", valid_until_iso or "?")
    return token

async def _rtt_headers() -> dict:
    tok = await _rtt_access_token()
    return {
        "Authorization": f"Bearer {tok}",
        "Accept": "application/json",
        "Accept-Encoding": "gzip",
        "User-Agent": "adur-worthing-bus/1.0 (+rail)",
    }

def _log_rtt_quota(resp: httpx.Response) -> None:
    """Surface RTT rate-limit headers so we can see the budget burn down."""
    try:
        rem_min = resp.headers.get("X-RateLimit-Remaining-Minute")
        rem_day = resp.headers.get("X-RateLimit-Remaining-Day")
        if rem_min is not None or rem_day is not None:
            log.info("RTT quota: %s/min · %s/day remaining", rem_min, rem_day)
    except Exception:
        pass

def _temporal(td: dict, key: str) -> dict:
    """Project an IndividualTemporalData block (arrival/departure/pass) to
    just the fields the frontend cares about. Times are ISO 8601 strings
    straight through — JS Date.parse() handles them."""
    if not isinstance(td, dict): return {}
    sub = td.get(key) or {}
    if not isinstance(sub, dict): return {}
    return {
        "scheduled":  sub.get("scheduleAdvertised") or sub.get("scheduleInternal"),
        "forecast":   sub.get("realtimeForecast") or sub.get("realtimeEstimate"),
        "actual":     sub.get("realtimeActual"),
        "noReport":   bool(sub.get("realtimeNoReport")),
        "cancelled":  bool(sub.get("isCancelled")),
    }

def _normalise_date(s: str | None) -> str | None:
    """RTT's departureDate is documented as YYYY-MM-DD, but be defensive about
    upstream variations (YYYYMMDD or YYYY/MM/DD) so the frontend can pass it
    straight back to /api/rail-service without worrying about format."""
    if not s: return None
    s = str(s).strip()
    if not s: return None
    digits = s.replace("-", "").replace("/", "")
    if len(digits) == 8 and digits.isdigit():
        return f"{digits[0:4]}-{digits[4:6]}-{digits[6:8]}"
    return s

_NAME_KEYS = ("description", "name", "stationName", "longName", "shortName",
              "displayName", "locationName")
_CRS_KEYS  = ("crs", "crsCode", "code", "shortCode")

def _find_name(o):
    """Depth-first scan for a string-valued station-name field. Looks at the
    top level then recurses into nested objects (RTT wraps station identities
    differently across endpoints — sometimes flat, sometimes inside a
    `location` / `locationDetail` / `geographicLocation` block)."""
    if not isinstance(o, dict): return None
    for k in _NAME_KEYS:
        v = o.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip()
    for v in o.values():
        if isinstance(v, dict):
            r = _find_name(v)
            if r: return r
    return None

def _find_crs(o):
    """Depth-first scan for a 3-letter CRS-like code."""
    if not isinstance(o, dict): return None
    # Preferred: shortCodes array (matches GeographicLocation schema).
    sc = o.get("shortCodes")
    if isinstance(sc, list):
        for s in sc:
            if isinstance(s, str) and len(s) == 3 and s.isalpha():
                return s.upper()
    for k in _CRS_KEYS:
        v = o.get(k)
        if isinstance(v, str) and len(v) == 3 and v.isalpha():
            return v.upper()
    for v in o.values():
        if isinstance(v, dict):
            r = _find_crs(v)
            if r: return r
    return None

def _location_pair(o):
    """Project an RTT LocationPair-ish object to {description, crs}. Tolerates
    flat shapes (description at top level) and nested shapes (inside
    `location` / `locationDetail` / `geographicLocation`). Returns None only
    if neither a name nor a CRS code could be found anywhere in the object."""
    if not isinstance(o, dict): return None
    name = _find_name(o)
    crs  = _find_crs(o)
    if not name and not crs: return None
    return {"description": name, "crs": crs}

def _ends(arr):
    return [p for p in (_location_pair(o) for o in (arr or [])) if p]

def _project_board_service(svc: dict, board_crs: str | None = None,
                                       board_name: str | None = None) -> dict:
    sm = svc.get("scheduleMetadata") or {}
    lm = svc.get("locationMetadata") or {}
    td = svc.get("temporalData") or {}
    op = sm.get("operator") or {}
    plat = (lm.get("platform") or {}) if isinstance(lm.get("platform"), dict) else {}
    # Project origin/destination through `_ends`. If the projected list is
    # empty (either the upstream array was empty, or every entry lacked a
    # parseable description), AND the temporalData.displayAs marks this row
    # as the train's origin/destination, synthesise a single entry from the
    # board's queried station so the UI can render *something* meaningful
    # ("Brighton" instead of "Headcode 9R00"). Keying on projected-empty,
    # not raw-empty, rescues both cases at once.
    origin_proj      = _ends(svc.get("origin"))
    destination_proj = _ends(svc.get("destination"))
    display_as = (td.get("displayAs") or "").upper()
    if not destination_proj and ("TERMINATES" in display_as or "DESTINATION" in display_as) \
       and board_crs:
        destination_proj = [{"description": board_name or board_crs, "crs": board_crs}]
    if not origin_proj and ("ORIGIN" in display_as or "STARTS" in display_as) \
       and board_crs:
        origin_proj = [{"description": board_name or board_crs, "crs": board_crs}]

    headcode = sm.get("trainReportingIdentity") or ""
    return {
        "uid":            sm.get("identity"),
        "headcode":       sm.get("trainReportingIdentity"),
        # A replacement bus runs under a 0B headcode. Realtime Trains lists it
        # on the board beside the trains: Southern's to Lewes on 1 November
        # 2026 were 0B00, with no platform. Said, so the page can say where
        # the buses leave from instead.
        "mode":           "bus" if re.fullmatch(r"0B\d\d", headcode) else "train",
        "departureDate":  _normalise_date(sm.get("departureDate")),
        "atocCode":       op.get("code"),
        "atocName":       op.get("name"),
        "origin":         origin_proj,
        "destination":    destination_proj,
        "platform":       plat.get("actual") or plat.get("planned"),
        "platformConfirmed": bool(plat.get("actual")),
        "displayAs":      td.get("displayAs"),
        "callType":       td.get("realtimeCallType") or td.get("scheduledCallType"),
        "arrival":        _temporal(td, "arrival"),
        "departure":      _temporal(td, "departure"),
        "pass":           _temporal(td, "pass"),
    }

def _project_service_location(loc: dict) -> dict:
    lm   = loc.get("locationMetadata") or {}
    td   = loc.get("temporalData") or {}
    geo  = loc.get("location") or {}
    plat = (lm.get("platform") or {}) if isinstance(lm.get("platform"), dict) else {}
    short_codes = geo.get("shortCodes") if isinstance(geo.get("shortCodes"), list) else []
    return {
        "crs":         (short_codes[0] if short_codes else None),
        "description": geo.get("description"),
        "displayAs":   td.get("displayAs"),
        "callType":    td.get("realtimeCallType") or td.get("scheduledCallType"),
        "platform":    plat.get("actual") or plat.get("planned"),
        "platformConfirmed": bool(plat.get("actual")),
        "arrival":     _temporal(td, "arrival"),
        "departure":   _temporal(td, "departure"),
        "pass":        _temporal(td, "pass"),
    }

@debug_router.get("/rail-raw")
async def debug_rail_raw(crs: str = Query(..., min_length=3, max_length=3)):
    """Raw RTT location response — for projection field-name debugging. Gated
    behind RTT_DEBUG_ENABLED so the upstream feed isn't trivially re-exposed
    in production."""
    if not RTT_DEBUG_ENABLED:
        raise HTTPException(status_code=404, detail="Not Found")
    crs = crs.upper()
    if crs not in RAIL_CRS_SET:
        raise HTTPException(status_code=404, detail=f"Station {crs} not in scope.")
    url = f"{RTT_BASE_URL}/{RTT_NAMESPACE}/location"
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get(url, headers=await _rtt_headers(), params={"code": crs})
        _log_rtt_quota(r)
        if r.status_code != 200:
            return {"ok": False, "status": r.status_code, "body": r.text[:1000]}
        return r.json()
    except HTTPException:
        raise
    except Exception as e:
        return {"ok": False, "error": str(e)}

@debug_router.get("/rail-raw-service")
async def debug_rail_raw_service(
    uid:  str = Query(..., pattern=RAIL_UID_PATTERN),
    date: str = Query(..., pattern=r"^\d{4}-\d{2}-\d{2}$"),
):
    """Raw RTT service response — for projection field-name debugging."""
    if not RTT_DEBUG_ENABLED:
        raise HTTPException(status_code=404, detail="Not Found")
    url = f"{RTT_BASE_URL}/{RTT_NAMESPACE}/service"
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get(url, headers=await _rtt_headers(),
                                 params={"identity": uid, "departureDate": date})
        _log_rtt_quota(r)
        if r.status_code != 200:
            return {"ok": False, "status": r.status_code, "body": r.text[:1000]}
        return r.json()
    except HTTPException:
        raise
    except Exception as e:
        return {"ok": False, "error": str(e)}

@debug_router.get("/rail-token")
async def debug_rail_token():
    """Returns just the access-token validity window so we can confirm the
    UUID → access-token swap is working. Never returns the token itself."""
    try:
        await _rtt_access_token()
    except HTTPException as e:
        return {"ok": False, "status": e.status_code, "detail": e.detail}
    return {
        "ok": True,
        "valid_until":      datetime.fromtimestamp(_rtt_access["valid_until"], tz=timezone.utc).isoformat(),
        "seconds_remaining": int(_rtt_access["valid_until"] - time.time()),
        "token_length":      len(_rtt_access["token"]),
    }

@app.get("/api/rail-stations")
async def get_rail_stations():
    """Static list of rail stations inside the bus bbox. ~15 entries.
    Generated at build time from a public station CSV; see scripts/."""
    return {"stations": RAIL_STATIONS, "count": len(RAIL_STATIONS)}

@app.get("/api/rail-departures")
async def get_rail_departures(crs: str = Query(..., min_length=3, max_length=3)):
    """Live departure board at a station (RTT `/gb-nr/location?code=…`).
    Cached for RTT_CACHE_TTL seconds; rejects CRS codes not in our bbox."""
    crs = crs.upper()
    if crs not in RAIL_CRS_SET:
        raise HTTPException(status_code=404, detail=f"Station {crs} is outside the in-scope area.")
    cache_key = f"rail:dep:{crs}"
    cached = cache_get(cache_key)
    if cached:
        return cached
    url = f"{RTT_BASE_URL}/{RTT_NAMESPACE}/location"
    params = {"code": crs}
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get(url, headers=await _rtt_headers(), params=params)
        _log_rtt_quota(r)
        if r.status_code == 429:
            retry = r.headers.get("Retry-After", "?")
            raise HTTPException(status_code=429,
                detail=f"Rail upstream rate-limited (retry after {retry}s).")
        if r.status_code != 200:
            log.warning("RTT location %s → HTTP %s: %s", crs, r.status_code, r.text[:200])
            raise HTTPException(status_code=502,
                detail=f"Rail upstream returned {r.status_code}.")
        body = r.json()
    except HTTPException:
        raise
    except Exception as e:
        log.warning("RTT location %s failed: %s", crs, e)
        # The reason is in the log above. The caller gets none of it: an
        # exception's text can carry an address or a token.
        raise HTTPException(status_code=502, detail="Rail upstream error.")
    board_name = next((s["name"] for s in RAIL_STATIONS if s["crs"] == crs), crs)
    services = [_project_board_service(s, board_crs=crs, board_name=board_name)
                for s in (body.get("services") or [])]
    result = {
        "crs":      crs,
        "name":     board_name,
        "services": services,
        "count":    len(services),
        "fetched":  datetime.now(timezone.utc).isoformat(),
    }
    cache_set(cache_key, result, RTT_CACHE_TTL)
    return result

@app.get("/api/rail-service")
async def get_rail_service(
    uid:  str = Query(..., pattern=RAIL_UID_PATTERN),
    date: str = Query(..., pattern=r"^\d{4}-\d{2}-\d{2}$"),
):
    """Single-service calling pattern (RTT `/gb-nr/service?identity=…&departureDate=…`).
    Cached per (uid, date) for RTT_CACHE_TTL seconds."""
    cache_key = f"rail:svc:{uid}:{date}"
    cached = cache_get(cache_key)
    if cached:
        return cached
    url = f"{RTT_BASE_URL}/{RTT_NAMESPACE}/service"
    params = {"identity": uid, "departureDate": date}
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get(url, headers=await _rtt_headers(), params=params)
        _log_rtt_quota(r)
        if r.status_code == 429:
            retry = r.headers.get("Retry-After", "?")
            raise HTTPException(status_code=429,
                detail=f"Rail upstream rate-limited (retry after {retry}s).")
        if r.status_code != 200:
            log.warning("RTT service %s/%s → HTTP %s: %s", uid, date, r.status_code, r.text[:200])
            raise HTTPException(status_code=502,
                detail=f"Rail upstream returned {r.status_code}.")
        body = r.json()
    except HTTPException:
        raise
    except Exception as e:
        log.warning("RTT service %s/%s failed: %s", uid, date, e)
        # The reason is in the log above. The caller gets none of it: an
        # exception's text can carry an address or a token.
        raise HTTPException(status_code=502, detail="Rail upstream error.")
    svc = body.get("service") or {}
    sm  = svc.get("scheduleMetadata") or {}
    op  = sm.get("operator") or {}
    locations = [_project_service_location(loc) for loc in (svc.get("locations") or [])]
    # Pre-annotate which locations are in our bbox set so the frontend
    # doesn't need to know the station list to decide what to render.
    for loc in locations:
        loc["inBbox"] = bool(loc.get("crs") and loc["crs"] in RAIL_CRS_SET)
    result = {
        "uid":          sm.get("identity") or uid,
        "headcode":     sm.get("trainReportingIdentity"),
        "departureDate": _normalise_date(sm.get("departureDate")) or date,
        "atocCode":     op.get("code"),
        "atocName":     op.get("name"),
        "origin":       _ends(svc.get("origin")),
        "destination":  _ends(svc.get("destination")),
        "locations":    locations,
        "fetched":      datetime.now(timezone.utc).isoformat(),
    }
    cache_set(cache_key, result, RTT_CACHE_TTL)
    return result

# ── /api/route-lines ──────────────────────────────────────────
@app.get("/api/route-lines")
async def get_route_lines():
    """Indicative route polylines for the Improvements view.

    For each route short_name, returns the longest trip variant per
    direction as an ordered list of [lat, lon] coordinates. Lines
    follow the road via GTFS shapes when the feed provides them
    (~half the trips in the South-East bundle); otherwise they fall
    back to straight stop-to-stop chords. Filtered to routes that
    touch the Adur & Worthing bbox.

    The site reads data/route_lines.json, built weekly with the timetable
    (scripts/build_route_lines.py); this answers where that file is missing.
    Built once at a time and kept as the encoded bytes for six hours: the
    timetable changes weekly, building took 14 seconds on the free instance,
    and encoding 2.7 MB of dictionaries again took 3 to 4 seconds a request.
    """
    tt = await _get_timetable()
    body = await off_loop(cache_single_flight, ROUTE_LINES_KEY,
                          functools.partial(_route_lines_body, tt), ROUTE_LINES_TTL)
    return Response(content=body, media_type="application/json")


ROUTE_LINES_KEY = "route_lines"
ROUTE_LINES_TTL = 6 * 3600


def _route_lines_body(tt: Timetable) -> bytes:
    bbox = (BBOX_MIN_LAT, BBOX_MAX_LAT, BBOX_MIN_LON, BBOX_MAX_LON)
    routes = tt.representative_polylines(bbox=bbox)
    log.info("Built %d route polylines from timetable", len(routes))
    return json.dumps({"routes": routes, "count": len(routes)}, separators=(",", ":")).encode()

# ── Debug: raw SIRI-VM dump with no stale filter
@debug_router.get("/vehicles-raw")
async def debug_vehicles_raw(q: str = Query("")):
    """
    Fetches raw BODS SIRI-VM and returns every VehicleActivity — including
    stale ones — with all the fields we care about for diagnostics.
    Use ?q=N700 to filter down to matches containing that substring.
    """
    _check_api_key()
    params = {"api_key": BODS_API_KEY, "boundingBox": BBOX_STR}
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.get(f"{BODS_BASE}/datafeed/", params=params)
        resp.raise_for_status()

    try:
        root = ET.fromstring(resp.text)
    except ET.ParseError as exc:
        return {"error": f"parse_error: {exc}"}

    ns      = {"s": SIRI_NS}
    now_utc = datetime.now(timezone.utc)
    q_lower = q.lower()
    out     = []

    for activity in root.findall(".//s:VehicleActivity", ns):
        journey = activity.find("s:MonitoredVehicleJourney", ns)
        if journey is None:
            continue

        def jtext(tag):
            el = journey.find(f"s:{tag}", ns)
            return el.text.strip() if el is not None and el.text else ""

        rec_el = activity.find("s:RecordedAtTime", ns)
        recorded_at = rec_el.text.strip() if rec_el is not None and rec_el.text else None
        recorded_dt = _parse_iso_datetime(recorded_at)
        age = int((now_utc - recorded_dt).total_seconds()) if recorded_dt else None

        info = {
            "vehicle_ref":         jtext("VehicleRef"),
            "line_ref":            jtext("LineRef"),
            "published_line_name": jtext("PublishedLineName"),
            "operator_ref":        jtext("OperatorRef"),
            "origin_ref":          jtext("OriginRef"),
            "destination_ref":     jtext("DestinationRef"),
            "destination_name":    jtext("DestinationName"),
            "direction_ref":       jtext("DirectionRef"),
            "recorded_at":         recorded_at,
            "age_seconds":         age,
            "is_stale":            age is not None and age > VEHICLE_STALE_SECONDS,
        }

        if q_lower:
            blob = " ".join(str(v) for v in info.values() if v is not None).lower()
            if q_lower not in blob:
                continue

        out.append(info)

    return {
        "count":           len(out),
        "stale_threshold": VEHICLE_STALE_SECONDS,
        "vehicles":        out,
    }

# ── /api/vehicles ─────────────────────────────────────────────
@app.get("/api/vehicles")
async def get_vehicles():
    """Live bus positions from BODS SIRI-VM. Cached 15 s."""
    _check_api_key()
    vehicles = await _live_vehicles()
    # 'calls' and 'trip_id' are internal; strip from the public payload
    # to keep responses small. 'trip_headsign' is what the client needs.
    hidden = {"calls", "trip_id", "origin_ref", "destination_ref", "identity_flags", "service_origin_epoch",
              "origin_aimed_departure"}
    public = [{k: val for k, val in v.items() if k not in hidden}
              for v in vehicles]
    return {"vehicles": public, "count": len(public),
            "quiet_operators": _FEED_STATUS.get("quiet", [])}


# ── /api/device/v1 ────────────────────────────────────────────
# The bus-companion travel aid (api/device.py).
# Built only from what every other caller already shares: the 15 s vehicle
# cache and the curated disruptions file. No BODS call is added, TransportAPI
# is never touched, and no passenger position is ever sent here: the device
# asks for a line's buses and works out its own.
FLEET_PATH = Path(__file__).parent.parent / "data" / "fleet.json"
_device_fleet: dict = {"mtime": None, "fleet": None}
_device_limit = device.RateLimit()


def _device_fleet_list() -> Optional[dict]:
    """data/fleet.json (bustimes.org, credited), re-read only when it changes."""
    try:
        mtime = FLEET_PATH.stat().st_mtime
        if _device_fleet["mtime"] != mtime:
            _device_fleet.update(mtime=mtime, fleet=json.loads(FLEET_PATH.read_text(encoding="utf-8")))
    except (OSError, ValueError) as exc:
        log.info("Fleet list unreadable for the device API: %s", type(exc).__name__)
        return None
    return _device_fleet["fleet"]


def _device_gate(request: Request, endpoint: str, response: Response) -> None:
    """A courtesy limit per address (the last X-Forwarded-For entry is the one
    Render's proxy added; anything before it the caller could have written),
    and a short cache life, since the answer is at most 15 s old anyway."""
    forwarded = request.headers.get("x-forwarded-for", "")
    address = forwarded.split(",")[-1].strip() if forwarded else (request.client.host if request.client else "")
    if not _device_limit.allow(f"{endpoint}|{address}"):
        raise HTTPException(status_code=429, detail="Too many requests: the device API allows 12 a minute.")
    response.headers["Cache-Control"] = "public, max-age=10"


@app.get("/api/device/v1/vehicles")
async def device_vehicles(request: Request, response: Response,
                          noc: str = Query(..., pattern=device.NOC_PATTERN),
                          line: str = Query(..., pattern=device.LINE_PATTERN)):
    """The live buses on one operator's line, in the device's short keys."""
    _device_gate(request, "vehicles", response)
    vehicles, ok = await _device_vehicles()
    return device.vehicles_payload(vehicles, noc, line, datetime.now(timezone.utc), _device_fleet_list(), ok)


@app.get("/api/device/v1/lines")
async def device_lines(request: Request, response: Response,
                       want: str = Query(..., max_length=device.MAX_WANT_LENGTH)):
    """The live buses on up to 12 lines at once ("SCSO.700,BHBC.1"), for a stop many lines serve."""
    lines = device.parse_lines(want)
    if lines is None:
        raise HTTPException(status_code=422, detail=f"want: up to {device.MAX_LINES} lines as NOC.LINE, comma-separated")
    _device_gate(request, "lines", response)
    vehicles, ok = await _device_vehicles()
    return device.lines_payload(vehicles, lines, datetime.now(timezone.utc), _device_fleet_list(), ok)


@app.get("/api/device/v1/disruptions")
async def device_disruptions(request: Request, response: Response,
                             noc: str = Query(..., pattern=device.NOC_PATTERN),
                             line: str = Query(..., pattern=device.LINE_PATTERN)):
    """Curated notices in force now that keep this line's buses off stops."""
    _device_gate(request, "disruptions", response)
    return device.disruptions_payload(local_disruptions.load(), noc, line, datetime.now(timezone.utc))


@app.get("/api/device/v1/status")
async def device_status(request: Request, response: Response):
    """Whether the API can answer, and its clock. Opens no timetable and fetches nothing."""
    _device_gate(request, "status", response)
    return device.status_payload(datetime.now(timezone.utc), _timetable)


@debug_router.get("/siri-sample")
async def debug_siri_sample():
    """Dump raw XML structure of first 2 VehicleActivity elements."""
    _check_api_key()
    params = {"api_key": BODS_API_KEY, "boundingBox": BBOX_STR}
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.get(f"{BODS_BASE}/datafeed/", params=params)
        resp.raise_for_status()
    ns = {"s": SIRI_NS}
    root = ET.fromstring(resp.text)
    samples = []
    for act in root.findall(".//s:VehicleActivity", ns):
        j = act.find("s:MonitoredVehicleJourney", ns)
        if j is None:
            continue
        vref_el = j.find("s:VehicleRef", ns)
        vref = vref_el.text.strip() if vref_el is not None and vref_el.text else ""
        has_mc = j.find("s:MonitoredCall", ns) is not None
        has_oc = j.find("s:OnwardCalls", ns) is not None
        op_el = j.find("s:OperatorRef", ns)
        op = op_el.text.strip() if op_el is not None and op_el.text else ""
        if has_mc or has_oc or len(samples) < 4:
            samples.append({
                "vehicle_ref": vref,
                "operator": op,
                "has_monitored_call": has_mc,
                "has_onward_calls": has_oc,
                "xml": ET.tostring(act, encoding="unicode")[:800],
            })
        if len(samples) >= 10:
            break
    all_acts = root.findall(".//s:VehicleActivity", ns)
    mc_count = sum(1 for a in all_acts
                   if a.find("s:MonitoredVehicleJourney", ns) is not None
                   and a.find("s:MonitoredVehicleJourney/s:MonitoredCall", ns) is not None)

    tt = await _get_timetable()
    trip_ids = set(tt.trips.keys())
    journey_refs = []
    for a in all_acts:
        j = a.find("s:MonitoredVehicleJourney", ns)
        if j is None:
            continue
        fvjr = j.find("s:FramedVehicleJourneyRef", ns)
        dvjr = fvjr.find("s:DatedVehicleJourneyRef", ns) if fvjr is not None else None
        ref = dvjr.text.strip() if dvjr is not None and dvjr.text else ""
        vref_el = j.find("s:VehicleRef", ns)
        vref = vref_el.text.strip() if vref_el is not None and vref_el.text else ""
        op_el = j.find("s:OperatorRef", ns)
        op = op_el.text.strip() if op_el is not None and op_el.text else ""
        svc_el = j.find("s:PublishedLineName", ns)
        svc = svc_el.text.strip() if svc_el is not None and svc_el.text else ""
        matched = ref in trip_ids if ref else False
        journey_refs.append({
            "vehicle_ref": vref, "operator": op, "service": svc,
            "dated_vehicle_journey_ref": ref, "matches_gtfs_trip": matched,
        })

    matched_count = sum(1 for j in journey_refs if j["matches_gtfs_trip"])
    return {"total_activities": len(all_acts),
            "with_monitored_call": mc_count,
            "journey_ref_matched": matched_count,
            "journey_ref_total": len(journey_refs),
            "samples": journey_refs[:15]}

@debug_router.get("/match-stats")
async def debug_match_stats():
    """Diagnostics: how many vehicles have calls, trip matches, etc."""
    _check_api_key()
    cached = cache_get("vehicles")
    if cached is None:
        vehicles = await _fetch_siri_vm()
        tt = await _get_timetable()
        _enrich_vehicles_with_trip_match(vehicles, tt)
        cached = {"vehicles": vehicles, "count": len(vehicles)}
        cache_set("vehicles", cached, 15)
    vehicles = cached.get("vehicles", [])
    with_calls = sum(1 for v in vehicles if v.get("calls"))
    with_trip = sum(1 for v in vehicles if v.get("trip_id"))
    with_headsign = sum(1 for v in vehicles if v.get("trip_headsign"))
    unmatched = []
    matched_samples = []
    for v in vehicles:
        info = {
            "ref": v["vehicle_ref"],
            "svc": v.get("service_ref"),
            "op": v.get("operator_ref"),
            "origin_ref": v.get("origin_ref"),
            "dest_ref": v.get("destination_ref"),
            "trip_id": v.get("trip_id"),
            "headsign": v.get("trip_headsign"),
        }
        if v.get("trip_id"):
            if len(matched_samples) < 5:
                matched_samples.append(info)
        else:
            if len(unmatched) < 5:
                unmatched.append(info)
    return {
        "total": len(vehicles),
        "with_calls": with_calls,
        "with_trip_id": with_trip,
        "with_headsign": with_headsign,
        "matched_samples": matched_samples,
        "unmatched_samples": unmatched,
    }

@debug_router.get("/nb-quota")
async def debug_nb_quota():
    """Diagnostics: current NextBuses daily quota usage."""
    _check_api_key()
    _nb_quota_rollover()
    return {
        "date":            _nb_quota.get("date"),
        "count":           _nb_quota.get("count", 0),
        "limit":           NEXTBUSES_DAILY_LIMIT,
        "remaining":       max(0, NEXTBUSES_DAILY_LIMIT - _nb_quota.get("count", 0)),
        "app_id_configured":  bool(NEXTBUSES_APP_ID),
        "app_key_configured": bool(NEXTBUSES_APP_KEY),
    }


@debug_router.get("/live-raw")
async def debug_live_raw(stopId: str = Query(..., pattern=STOP_ID_PATTERN)):
    """Diagnostics: raw Transport API response + parsed predictions for a stop.

    Shares the cache and quota gate with /api/departures. This route used to
    call upstream on every request with neither, so it both bypassed
    NEXTBUSES_DAILY_LIMIT and spent the real TransportAPI allowance. The
    router gate now hides it, but a diagnostic should not be the one path
    that can drain the quota even when deliberately switched on.
    """
    _check_api_key()
    if not NEXTBUSES_APP_ID or not NEXTBUSES_APP_KEY:
        return {"error": "Transport API credentials not configured"}

    if NEXTBUSES_MODE == "siri":
        result = await _nextbuses_predictions(stopId)
        if "reason" in result:
            return {"error": result["reason"], "count": _nb_quota["count"],
                    "limit": NEXTBUSES_DAILY_LIMIT}
        return {"mode": "siri", "parsed_predictions": result["predictions"][:10]}

    cache_key = f"nb-raw:{stopId}"
    raw = cache_get(cache_key)
    if raw is None:
        _nb_quota_rollover()
        if _nb_quota["count"] >= NEXTBUSES_DAILY_LIMIT:
            return {"error": "quota exhausted",
                    "count": _nb_quota["count"],
                    "limit": NEXTBUSES_DAILY_LIMIT}
        _nb_quota_bump(1)
        url = f"{NEXTBUSES_BASE_URL}/{quote(stopId, safe='')}/live.json"
        try:
            async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
                resp = await client.get(url, params={
                    "app_id": NEXTBUSES_APP_ID, "app_key": NEXTBUSES_APP_KEY,
                    "group": "no", "nextbuses": "yes",
                })
            resp.raise_for_status()
            raw = resp.json()
        except Exception as exc:
            return {"error": type(exc).__name__}
        cache_set(cache_key, raw, NEXTBUSES_CACHE_TTL)
    predictions = _parse_transportapi_json(raw)
    return {
        "raw_keys":   list(raw.keys()),
        "departures_keys": list(raw.get("departures", {}).keys()),
        "raw_all_sample": raw.get("departures", {}).get("all", [])[:3],
        "parsed_predictions": predictions[:10],
    }


def _next_journey(tt, trip_id: str) -> Optional[dict]:
    """The timetable's next journey for the same bus, as the Bus tab shows it."""
    if not hasattr(tt, "next_in_block"):
        return None
    today = datetime.now(UK_TZ).date()
    trip = tt.trips.get(trip_id) or {}
    # A journey past midnight belongs to yesterday's service day.
    day = today if tt.runs_on(trip.get("service_id", ""), today) else today - timedelta(days=1)
    nxt = tt.next_in_block(trip_id, day)
    if not nxt:
        return None
    return {"service": nxt["service"], "headsign": nxt["headsign"],
            "depart": _secs_to_hhmm(nxt["depart_secs"]), "from_name": nxt["from_name"]}


# ── /api/vehicle ──────────────────────────────────────────────
@app.get("/api/vehicle")
async def get_vehicle(vehicleRef: str = Query(...)):
    """
    Detailed info for a single live vehicle: its matched GTFS trip (so
    we can show the friendly headsign) and an upcoming-stops list.

    Preferred source for upcoming stops is the matched trip's full
    scheduled remainder; SIRI-VM OnwardCalls are used as a fallback
    when no trip match is found.
    """
    _check_api_key()
    if not vehicleRef or len(vehicleRef) > 80:
        raise HTTPException(status_code=400, detail="Invalid vehicleRef.")

    vehicles = await _get_vehicles_or_empty()
    vehicle  = next((v for v in vehicles
                     if v.get("vehicle_ref") == vehicleRef), None)
    if vehicle is None:
        raise HTTPException(status_code=404,
                            detail="Vehicle not currently tracked.")

    tt = await _get_timetable()

    # The journey the feed names, where it names one we hold; inference only
    # where it doesn't. Inference used to run first and win, so a bus that
    # told us it was the 14:22 could be shown the 14:32's stops and times,
    # under a Journey row that still said the 14:22.
    declared = vehicle.get("trip_source") in trip_match.DECLARED_SOURCES and vehicle.get("trip_id")
    # A rail replacement bus names no journey and runs none in the bus
    # timetable: its journey is a train's, matched by where it is (below).
    rail_bus = rrb.is_rail_replacement(vehicle)
    if declared:
        trip_id = vehicle["trip_id"]
    elif rail_bus:
        trip_id = None
    else:
        # Position and time, so a mid-route bus doesn't take a fresher trip's
        # later times; the bulk start-time match if that can't lock on.
        trip_id = _best_trip_for_vehicle(vehicle, tt) or vehicle.get("trip_id")
    headsign = tt.trips.get(trip_id, {}).get("headsign") or vehicle.get("trip_headsign")
    upcoming = await off_loop(live_eta.project_trip, tt, trip_id, vehicle,
                              datetime.now(UK_TZ), await _diversions_doc(),
                              await _recovery_doc()) if trip_id else []
    source   = "trip"
    rail_match = await _rail_replacement_for(vehicle) if rail_bus else None
    if rail_match:
        upcoming = rail_match["upcoming_stops"]
        source   = "rail_replacement"
        headsign = f"Rail replacement to {rail_match['destination']}"
    if not upcoming:
        upcoming = _upcoming_stops_from_calls(vehicle, tt)
        source   = "siri_onward_calls" if upcoming else "none"
    # Stops the bus will go round, not call at: kept in the list so the route
    # still reads as the route, marked, and with no time promised.
    # Stops closed to every bus, and those a sub-entry closes to this route
    # (or to this journey, "towards Imperial Arcade").
    closed = local_disruptions.closed_for(
        datetime.now(timezone.utc), vehicle.get("operator_ref") or "", vehicle.get("service_ref") or "",
        lambda: ([a for _s, a in tt.trip_stops_for(trip_id)] if trip_id
                 else [r.get("stop_id") for r in upcoming]))
    if closed:
        upcoming = [{**row, "not_served": True, "expected": None, "lateness_secs": None,
                     "is_next": False}
                    if row.get("stop_id") in closed else row for row in upcoming]
        if upcoming and not any(r.get("is_next") for r in upcoming):
            nxt = next((r for r in upcoming if not r.get("passed") and not r.get("not_served")), None)
            if nxt is not None:
                nxt["is_next"] = True

    return {
        "vehicle": {
            "vehicle_ref":   vehicle.get("vehicle_ref"),
            "service_ref":   vehicle.get("service_ref"),
            "operator_ref":  vehicle.get("operator_ref"),
            "destination":   vehicle.get("destination"),
            "trip_headsign": headsign,
            "latitude":      vehicle.get("latitude"),
            "longitude":     vehicle.get("longitude"),
            "recorded_at":   vehicle.get("recorded_at"),
            "report_age_secs": vehicle.get("report_age_secs"),
            "trip_source":   vehicle["trip_source"] if declared else ("inferred" if trip_id else None),
            # The journey the upcoming stops come from, which the map draws as
            # the bus's route line (/api/trip-shape); trip_source says whether
            # the bus named it or it was inferred.
            "trip_id":       trip_id or None,
            "journey_start": vehicle.get("journey_start") if declared else None,
            "lateness_secs": (vehicle.get("lateness_secs") if declared
                              else rail_match["lateness_secs"] if rail_match else None),
            "on_diversion":  bool(vehicle.get("on_diversion")),
            # False where the ref names a journey, not a bus (FlixBus sends no
            # vehicle id), so the page does not call it a fleet number.
            "fleet_known":   vehicle.get("fleet_known", True),
        },
        "upcoming_stops": upcoming,
        "source":         source,
        # The replacement journey a "Rail" bus was matched to: which train it
        # stands in for, and how sure (metres off that journey's line).
        "rail_replacement": ({k: v for k, v in rail_match.items() if k != "upcoming_stops"}
                             if rail_match else None),
        "trail":          _trail_for(vehicleRef, trip_id if declared else None),
        # What this bus does next, where the operator publishes its working.
        # Only for a journey the bus names: an inferred one is a guess, and
        # the next journey would be a guess on a guess.
        "next_journey":   _next_journey(tt, trip_id) if declared else None,
        "disruptions":    [d for d in sx.affecting(
            _disruptions_now(await _disruptions_state(wait=False)),
            services={(vehicle.get("operator_ref") or "", vehicle.get("service_ref") or "")})
            if local_disruptions.sub_entry_applies(
                d, vehicle.get("operator_ref") or "", vehicle.get("service_ref") or "",
                (lambda: [a for _s, a in tt.trip_stops_for(trip_id)]) if trip_id else None)],
    }


# A replacement journey's calls are fixed for the day, so they are kept for
# ten minutes; the match itself for as long as the boards it reads (RTT_CACHE_TTL).
RAIL_PLAN_TTL = 600


async def _rail_replacement_for(vehicle: dict):
    """The replacement journey a "Rail" bus is running (api/rail_replacement.py),
    from the replacement buses on the two nearest stations' boards. None when
    nothing matches or Realtime Trains cannot be reached: the page then says it
    cannot tell which journey the bus is on."""
    ref = vehicle.get("vehicle_ref") or ""
    key = f"rail:rrb:{ref}:{vehicle.get('recorded_at')}"
    cached = cache_get(key)
    if cached is not None:
        return cached or None
    lat, lon = vehicle.get("latitude"), vehicle.get("longitude")
    if lat is None or lon is None or not RAIL_STATIONS:
        return None
    near = sorted(RAIL_STATIONS, key=lambda s: math.hypot(s["lat"] - lat, (s["lon"] - lon) * 0.63))[:2]
    at = None
    try:
        at = datetime.fromisoformat(str(vehicle.get("recorded_at")).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        pass
    now = at.astimezone(UK_TZ) if at else datetime.now(UK_TZ)
    boards = []
    for st in near:
        try:
            boards.append(await get_rail_departures(crs=st["crs"]))
        except HTTPException:
            continue
    services = []
    for uid, run_date in rrb.candidates(boards, now):
        plan_key = f"rail:plan:{uid}:{run_date}"
        plan = cache_get(plan_key)
        if plan is None:
            try:
                plan = await get_rail_service(uid=uid, date=run_date)
            except HTTPException:
                continue
            cache_set(plan_key, plan, RAIL_PLAN_TTL)
        services.append(plan)
    # Where it was a little while ago, for which way it is going: the latest
    # point far enough back to say, not the oldest, which may be from before
    # it turned round at the end of its last journey.
    trail = _trail_for(ref, None)
    previous = next(((p[0], p[1]) for p in reversed(trail)
                     if math.hypot(p[0] - lat, (p[1] - lon) * 0.63) * 111_000 > 150), None)
    found = rrb.match(vehicle, services, {s["crs"]: s for s in RAIL_STATIONS}, now, previous)
    cache_set(key, found or {}, RTT_CACHE_TTL)
    return found


async def _fetch_siri_vm() -> list:
    params = {"api_key": BODS_API_KEY, "boundingBox": BBOX_STR}
    async with httpx.AsyncClient(timeout=30) as client:
        try:
            resp = await client.get(f"{BODS_BASE}/datafeed/", params=params)
            resp.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise HTTPException(status_code=502,
                detail=f"BODS error: {exc.response.status_code}")
        except httpx.RequestError:
            raise HTTPException(status_code=502,
                detail="Could not reach BODS API.")
    status = {}
    vehicles = _parse_siri_vm(resp.text, status=status)
    # Read once by the vehicle fetch that asked for this (one at a time:
    # cache_single_flight_async), to name operators whose feed has stopped.
    _FEED_STATUS["operators"] = status
    return vehicles


async def _fetch_declared_journeys() -> dict:
    """`{vehicle ref: trip id}` from GTFS-RT, or `{}` if it cannot be had.

    The same service's other feed, carrying the one thing SIRI-VM does not:
    which scheduled journey each bus is running. Measured over this box, 256 of
    259 vehicles state a trip id and 184 name a journey we hold, against 0 of
    256 for SIRI-VM's own journey reference. Both feeds carry identical vehicle
    ids, positions and timestamps, so joining them on the vehicle ref is safe.

    Never raises: the live map worked without this yesterday and must keep
    working if the feed is down. Failure means falling back to inference, not
    an error page.
    """
    params = {"api_key": BODS_API_KEY, "boundingBox": BBOX_STR}
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            resp = await client.get(f"{BODS_BASE}/gtfsrtdatafeed/", params=params)
            resp.raise_for_status()
        _header, vehicles = gtfs_rt.parse_feed(resp.content)
    except Exception as exc:                    # noqa: BLE001 — see docstring
        log.info("GTFS-RT unavailable, falling back to inference: %s", _upstream_failure(exc))
        return {}
    return {v["vehicle_id"]: v["trip_id"]
            for v in vehicles if v.get("vehicle_id") and v.get("trip_id")}


def _parse_siri_vm(xml_text: str, now: Optional[datetime] = None,
                   status: Optional[dict] = None) -> list:
    """Vehicles from a SIRI-VM delivery. `now` is for replaying a recorded
    minute (scripts/score_served_estimates.py); live, it is the clock.

    `status`, if given, is filled with each operator's newest report and how
    many reports came in the last hour and the last five minutes, stale ones
    included: what `quiet_operators` needs to see a feed that has stopped.
    """
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return []

    ns       = {"s": SIRI_NS}
    vehicles = []
    now_utc  = now or datetime.now(timezone.utc)
    dropped_stale = 0

    for activity in root.findall(".//s:VehicleActivity", ns):
        journey = activity.find("s:MonitoredVehicleJourney", ns)
        if journey is None:
            continue

        def jtext(tag):
            el = journey.find(f"s:{tag}", ns)
            return el.text.strip() if el is not None and el.text else ""

        # Somebody's test data, published to the live feed: on 29 November
        # 2026 a "DummyOperator" bus 123456 sat on the map in Brighton.
        if TEST_OPERATOR.match(jtext("OperatorRef")):
            continue

        loc = journey.find("s:VehicleLocation", ns)
        if loc is None:
            continue
        try:
            lat = float(loc.find("s:Latitude",  ns).text)
            lon = float(loc.find("s:Longitude", ns).text)
        except (TypeError, ValueError, AttributeError):
            continue

        delay_el = activity.find(".//s:Delay", ns)
        delay_s  = _parse_iso_duration(delay_el.text) if delay_el is not None else None
        rec_el   = activity.find("s:RecordedAtTime", ns)
        recorded_at = rec_el.text.strip() if rec_el is not None and rec_el.text else None

        # Drop vehicles whose last report is older than VEHICLE_STALE_SECONDS.
        # If we can't parse the timestamp, keep the vehicle (safer default).
        recorded_dt = _parse_iso_datetime(recorded_at)
        if recorded_dt is not None:
            age = (now_utc - recorded_dt).total_seconds()
            if status is not None and jtext("OperatorRef"):
                seen = status.setdefault(jtext("OperatorRef"), {"newest": None, "recent": 0, "fresh": 0})
                if seen["newest"] is None or recorded_dt > seen["newest"]:
                    seen["newest"] = recorded_dt
                if age <= QUIET_RECENT_SECS:
                    seen["recent"] += 1
                if age <= VEHICLE_STALE_SECONDS:
                    seen["fresh"] += 1
            if age > VEHICLE_STALE_SECONDS:
                dropped_stale += 1
                continue

        calls = _extract_calls(journey, ns)

        vehicles.append({
            "vehicle_ref":   jtext("VehicleRef"),
            "service_ref":   jtext("PublishedLineName") or jtext("LineRef"),
            "operator_ref":  jtext("OperatorRef"),
            # DestinationName only. `DirectionRef` used to stand in for it,
            # and it is not a place — it is a SIRI direction code, whose
            # values in this feed include the literal string "Destination".
            # Brighton & Hove publish that on their non-timetabled workings,
            # so the map showed buses "going to Destination".
            # A coach's as a passenger says it (data/place_names.json); a
            # bus's is left as published, having no entry.
            "destination":   place_names.coach_destination(jtext("DestinationName"),
                                                           jtext("OperatorRef"))[0],
            "origin_ref":    jtext("OriginRef"),
            # With the line and first stop, the operator's own name for the
            # journey, used where GTFS-RT gives no id we hold.
            "origin_aimed_departure": jtext("OriginAimedDepartureTime"),
            "destination_ref": jtext("DestinationRef"),
            "latitude":      lat,
            "longitude":     lon,
            "bearing":       _safe_float(jtext("Bearing")),
            "delay_seconds": delay_s,
            "recorded_at":   recorded_at,
            "calls":         calls,
        })

    if dropped_stale:
        log.info("Dropped %d stale vehicle(s) (>%ds old)",
                 dropped_stale, VEHICLE_STALE_SECONDS)
    vehicles = trip_match.merge_double_reports(vehicles)
    with_calls = sum(1 for v in vehicles if v.get("calls"))
    log.info("SIRI-VM parsed: %d vehicles (%d with onward calls)",
             len(vehicles), with_calls)
    return vehicles


def quiet_operators(status: dict, scheduled, now: datetime) -> list:
    """Operators whose positions have stopped while their buses should be out.

    `status` is what `_parse_siri_vm` recorded; `scheduled(noc)` is how many
    of that operator's journeys started in the last hour by the timetable.
    Quiet means: at least two of its buses reported in the last hour, none in
    the last five minutes, and the timetable has at least two journeys under
    way. Every report going stale at once is a feed that has stopped (B&H and
    Compass at 23:00 on 29 November 2026); buses finishing for the night are
    not, which the timetable tells apart. A failing timetable names nobody.
    """
    out = []
    for operator, seen in sorted(status.items()):
        if seen["fresh"] or seen["recent"] < QUIET_MIN_BUSES or seen["newest"] is None:
            continue
        try:
            due = scheduled(operator)
        except Exception as exc:                # noqa: BLE001 — a hint, never a failure
            log.info("Could not tell whether %s should be running: %s", operator, exc)
            continue
        if due >= QUIET_MIN_BUSES:
            out.append({"operator": operator, "last_report": seen["newest"].isoformat(),
                        "buses_last_hour": seen["recent"]})
    return out


def _extract_calls(journey, ns) -> list:
    """
    Extract MonitoredCall + OnwardCall blocks from a MonitoredVehicleJourney.

    Each entry is the vehicle's prediction for a specific downstream stop.
    MonitoredCall is the *next* stop; OnwardCall entries are the stops after.
    Returns a list of {stop_id, aimed_arrival, expected_arrival,
    aimed_departure, expected_departure} dicts (fields may be None).
    """
    def parse_call(el):
        if el is None:
            return None
        def txt(tag):
            e = el.find(f"s:{tag}", ns)
            return e.text.strip() if e is not None and e.text else None
        stop_id = txt("StopPointRef")
        if not stop_id:
            return None
        return {
            "stop_id":            stop_id,
            "aimed_arrival":      txt("AimedArrivalTime"),
            "expected_arrival":   txt("ExpectedArrivalTime"),
            "aimed_departure":    txt("AimedDepartureTime"),
            "expected_departure": txt("ExpectedDepartureTime"),
        }

    calls = []
    mon = parse_call(journey.find("s:MonitoredCall", ns))
    if mon:
        calls.append(mon)
    onward_container = journey.find("s:OnwardCalls", ns)
    if onward_container is not None:
        for oc in onward_container.findall("s:OnwardCall", ns):
            c = parse_call(oc)
            if c:
                calls.append(c)
    return calls

# ── /api/departures ───────────────────────────────────────────
@app.get("/api/departures")
async def get_departures(
    stopId: str = Query(..., pattern=STOP_ID_PATTERN),
    lat: Optional[float] = Query(None),
    lon: Optional[float] = Query(None),
    # 0 for a board that must not spend the TransportAPI allowance (the home
    # sheet's saved stops, up to eight a visit): our own estimates from the
    # buses' feeds still apply, at no cost.
    predictions: int = Query(1, ge=0, le=1),
    # One route only, looking six hours ahead (`_departures_for_stop`). The
    # predictions it overlays are the stop's, from the same per-stop cache
    # as the whole board, so a filtered board costs no extra call.
    service: Optional[str] = Query(None, pattern=r"^[A-Za-z0-9]{1,8}$"),
    operator: Optional[str] = Query(None, pattern=r"^[A-Z]{2,6}$"),
):
    """
    Scheduled departures for a stop from the pre-built timetable, with
    a real-time overlay from Traveline NextBuses SIRI-SM when configured.

    The schedule itself is cached for 60 s. NextBuses predictions are
    cached separately per stop for 90 s and subject to a daily quota cap.
    Adds `live` (bool) and `live_reason` (str) fields to the response so
    the frontend can show a notice when live data is unavailable.

    Optional lat/lon parameters enable geographic proximity fallback: if
    the stopId has no timetable entry (e.g. OSM node IDs that don't match
    NaPTAN ATCO codes), the nearest timetable stop within 100 m is used.
    """
    # No BODS gate. That key is for the live vehicle map; this route reads the
    # local SQLite timetable and, if predictions are configured, overlays them.
    # Refusing with 503 when it was absent withheld a perfectly good schedule —
    # and a schedule is what somebody wants most when live data is down.
    at = time.perf_counter()
    tt       = await _get_timetable()
    resolved = _resolve_stop_id(tt, stopId, lat, lon)
    at = _timed("timetable", at)

    # Called as a plain function (the tests do), an unset Query is its default object.
    service = service.upper() if isinstance(service, str) and service else None
    operator = operator if isinstance(operator, str) and operator else None
    cache_key = f"dep:{resolved}" + (f":{service}:{operator or ''}" if service else "")
    base = cache_get(cache_key)
    if base is None:
        base = await (off_loop(_departures_for_stop, tt, resolved, service, operator) if service
                      else off_loop(_departures_for_stop, tt, resolved))
        cache_set(cache_key, base, 60)
    at = _timed("schedule", at)

    # Predictions are metered, so only for a stop the timetable holds. A stop
    # with no times of its own still asks (TransportAPI is then the only
    # source); an id that is no stop at all never does. Each made-up id used
    # to spend one call of the day's allowance, and a loop of them all of it.
    metered = predictions and resolved in tt.stops
    # A filtered board with nothing of its route in six hours asks for no
    # predictions: they would be every other route's (PATH A takes them all).
    if service and not base.get("departures"):
        metered = False
    result = await _apply_live_overlay(base, resolved) if metered else dict(base)
    result = _only_route(result, service, operator)
    # FlixBus's own delays, asked for only where a FlixBus coach is on the board.
    if any(d.get("operator") == flixbus.NOC for d in result.get("departures") or []):
        result = _apply_flixbus_delays(result, tt, resolved, await _flixbus_updates(tt))
    at = _timed("live", at)
    result = await off_loop(_apply_own_feed_estimates, result, tt, resolved,
                            datetime.now(UK_TZ), await _diversions_doc(), await _recovery_doc(),
                            await _turnarounds_doc())
    at = _timed("estimates", at)
    if "live" not in result and not (NEXTBUSES_APP_ID and NEXTBUSES_APP_KEY):
        # Say so rather than letting scheduled times pass as live ones.
        result = {**result, "live": False, "live_reason": "not_configured"}
    result = await off_loop(_apply_stop_closure, result, tt, resolved)
    result = _attach_disruptions(result, resolved,
                                 _disruptions_now(await _disruptions_state(wait=False)), tt,
                                 route=(service, operator) if service else None)
    # Cached `base` can be up to a minute old, and the grace window deliberately
    # keeps recently-scheduled rows, so the final cut happens per request.
    board = _public_departures(_drop_departed(result, keep_departed=True))
    if any(not d.get("departed") for d in board["departures"]) or service:
        return board
    return await off_loop(_with_nearby_active, board, tt, resolved)


def _mark_previous_journey(row: dict, tt, bus: Optional[dict]) -> None:
    """Say so when the bus a row names is still running an earlier journey.

    A later departure opened its bus's current journey, at the other end of
    the loop, not the one the reader chose (25 November 2026 feedback). An
    operator may publish one journey under two ids, so a different id alone
    does not make it another journey: the bus's journey must start earlier.
    """
    row_trip = row.get("_trip_id")
    if not bus or not row_trip or bus.get("trip_id") in (None, row_trip):
        return
    starts = []
    for trip in (bus["trip_id"], row_trip):
        calls = tt.trip_stops_for(trip) if hasattr(tt, "trip_stops_for") else []
        starts.append(calls[0][0] if calls and calls[0][0] is not None else None)
    if None not in starts and starts[0] < starts[1]:
        row["bus_on_previous_journey"] = True
        row["bus_current_trip"] = bus["trip_id"]


def _apply_own_feed_estimates(payload: dict, tt, stop_id: str, now: datetime,
                              diversions_doc: Optional[dict] = None,
                              recovery_doc: Optional[dict] = None,
                              turnarounds_doc: Optional[dict] = None) -> dict:
    """Estimates from the buses themselves, for rows no prediction reached.

    TransportAPI's predictions are capped at 300 calls a day, which a busy day
    spends by lunchtime. A bus that names its journey already says how late it
    is running, so any row whose journey is on the road can be estimated for
    nothing, by the same method as the Bus tab's upcoming stops
    (`live_eta`), so the two never disagree.

    Reads the vehicles a recent poll left behind and never fetches them: the
    board must not wait on BODS, or add calls to it. A prediction, where there
    is one, is kept; it comes from the operator's own system.
    """
    cached = cache_get(RECENT_VEHICLES_KEY) or {}
    # The bus running each journey, where the feed names it. Every row whose
    # journey is on the road names that bus, estimate or not, so a click opens
    # it: without one the board opened whichever bus with the same number was
    # nearest the stop, often the one before.
    running = {v["trip_id"]: v for v in cached.get("vehicles") or []
               if v.get("trip_source") in trip_match.DECLARED_SOURCES and v.get("trip_id")}
    by_trip = {trip: v for trip, v in running.items() if v.get("lateness_secs") is not None}
    # A journey no bus is on yet, estimated from the bus that works it next
    # (live_eta.from_previous_journey), for operators where that was shown to
    # beat the timetable (PREVIOUS_JOURNEY_OPERATORS).
    upcoming = {}
    if PREVIOUS_JOURNEY_OPERATORS:
        day = now.astimezone(UK_TZ).date()
        for v in by_trip.values():
            op = v.get("operator_ref") or ""
            if _NOC_FAMILIES.get(op, op) not in PREVIOUS_JOURNEY_OPERATORS:
                continue
            trip = tt.trips.get(v["trip_id"]) or {}
            on = day if tt.runs_on(trip.get("service_id", ""), day) else day - timedelta(days=1)
            nxt = live_eta.from_previous_journey(tt, v, now, on, diversions_doc, recovery_doc,
                                                 turnarounds_doc)
            if nxt and nxt["trip_id"] not in running:
                upcoming[nxt["trip_id"]] = (nxt, v)
    departures = payload.get("departures") or []
    if not running or not departures:
        return payload
    by_ref = {v["vehicle_ref"]: v for v in running.values() if v.get("vehicle_ref")}
    out, estimated = [], 0
    for dep in departures:
        new = dict(dep)
        on_trip = running.get(dep.get("_trip_id"))
        if on_trip and on_trip.get("vehicle_ref") and not new.get("vehicle_ref"):
            new["vehicle_ref"] = on_trip["vehicle_ref"]
        # Its bus is already past this stop: when it left, for "Departed 14:33".
        # A live prediction still to come is overruled only by a bus past the
        # next stop as well, not by one position just beyond this one.
        seen = by_trip.get(dep.get("_trip_id"))
        aimed_at = _parse_iso_datetime(dep.get("aimed_departure"))
        if seen and aimed_at and tt is not None and aimed_at <= now + timedelta(minutes=30):
            predicted = _parse_iso_datetime(new.get("expected_departure"))
            left = live_eta.departed_at(tt, dep["_trip_id"], seen, stop_id, aimed_at, now,
                                        beyond_next=bool(predicted and predicted > now))
            if left:
                new["departed_at"] = left
                out.append(new)
                continue
        if new.get("expected_departure"):
            new.setdefault("live_source", "prediction")
        elif (new.get("status") or "").lower() == "cancelled":
            pass    # the operator says it is not running; no estimate argues
        else:
            bus = by_trip.get(dep.get("_trip_id"))
            aimed = _parse_iso_datetime(dep.get("aimed_departure"))
            est = (live_eta.estimate_at(tt, dep["_trip_id"], bus, stop_id, aimed, now,
                                        diversions_doc, recovery_doc)
                   if bus and aimed else None)
            if est:
                delay = int(est["lateness_secs"])
                new["expected_departure"] = est["expected"]
                new["delay_seconds"] = delay
                new["status"] = _delay_to_status(delay)
                new["live_source"] = "feed"
                if est.get("allowance_secs"):
                    new["allowance_secs"] = est["allowance_secs"]
                    new["allowance_reason"] = est.get("allowance_reason", "")
                estimated += 1
            elif aimed and dep.get("_trip_id") in upcoming:
                nxt, before = upcoming[dep["_trip_id"]]
                delay = int(nxt["lateness_secs"])
                new["expected_departure"] = (aimed + timedelta(seconds=delay)).isoformat()
                new["delay_seconds"] = delay
                new["status"] = _delay_to_status(delay)
                new["live_source"] = "previous_journey"
                if before.get("vehicle_ref") and not new.get("vehicle_ref"):
                    new["vehicle_ref"] = before["vehicle_ref"]
                    new["bus_on_previous_journey"] = True
                    new["bus_current_trip"] = before["trip_id"]
                estimated += 1
        if new.get("vehicle_ref") and not new.get("bus_on_previous_journey"):
            _mark_previous_journey(new, tt, by_ref.get(new["vehicle_ref"]))
        out.append(new)
    result = {**payload, "departures": out}
    if estimated:
        result["live"] = True
        result.pop("live_reason", None)
    return result


def _public_departures(payload: dict) -> dict:
    """The board as readers get it: the next `BOARD_ROWS` departures, soonest
    first, without the service list used to build it. Each row names its
    journey (`trip_id`, the same id the vehicle list gives as
    `declared_trip_id`), so a click can open that journey and no other."""
    rows = sorted(payload.get("departures") or [], key=_soonest_key)[:BOARD_ROWS]
    return {**{k: v for k, v in payload.items() if not k.startswith("_")},
            "departures": [{**{k: v for k, v in dep.items() if not k.startswith("_")},
                            **({"trip_id": dep["_trip_id"]} if dep.get("_trip_id") else {})}
                           for dep in rows]}


# ── An empty board: the nearest stops with a bus coming ───────
NEARBY_ACTIVE_COUNT = 3
# A walk, not a journey: further than this, a reader would take a bus there.
NEARBY_ACTIVE_RADIUS = 1000
# Stops tried, nearest first. Each costs one board build, cached a minute in
# the boards' own cache, so at three in the morning, with nothing near
# running, the search stays bounded.
NEARBY_ACTIVE_TRIES = 30


def _nearby_active_stops(tt, stop_id: str) -> list:
    """The nearest stops whose own board has a bus on it, for a board with none.

    Each is asked as its board is (the timetable's next two hours, the stop's
    closures, then whatever has already gone), so a button never opens another
    empty board. Nearest first, at most `NEARBY_ACTIVE_COUNT`, none further
    than `NEARBY_ACTIVE_RADIUS`; each with the routes due there and the next
    time from the timetable.
    """
    here = tt.stops.get(stop_id)
    if not here or here.get("lat") is None:
        return []
    now = datetime.now(UK_TZ)
    near = sorted((local_disruptions._metres(here, s), atco)
                  for atco, s in tt.stops.items()
                  if atco != stop_id and s.get("lat") is not None)
    out = []
    for metres, atco in near[:NEARBY_ACTIVE_TRIES]:
        if metres > NEARBY_ACTIVE_RADIUS or len(out) == NEARBY_ACTIVE_COUNT:
            break
        base = cache_get(f"dep:{atco}")
        if base is None:
            base = _departures_for_stop(tt, atco)
            cache_set(f"dep:{atco}", base, 60)
        rows = [d for d in _drop_departed(_apply_stop_closure(base, tt, atco), now)["departures"]
                if not d.get("not_served")]
        if not rows:
            continue
        s = tt.stops[atco]
        first = min(rows, key=_aimed_key)
        out.append({
            "atco": atco,
            "name": s.get("name", ""),
            "metres": round(metres / 10) * 10,
            "direction": local_disruptions._direction(here, s),
            "routes": sorted({d["service"] for d in rows}, key=local_disruptions._route_order),
            "next": first["aimed_departure"],
            # Where it goes: what tells two poles of one name apart, either
            # side of the road, when the stop is not in the site's stop list.
            "destination": first.get("destination", ""),
        })
    return out


def _with_nearby_active(payload: dict, tt, stop_id: str) -> dict:
    """A board with nothing still to come, with the nearest stops that have a
    bus coming (`nearby_active`). Rows for buses already gone ("Departed
    14:33") stay and do not count as coming. A board with a bus to come is
    returned as it is."""
    if any(not d.get("departed") for d in payload.get("departures") or []):
        return payload
    key = f"nearby:{stop_id}"
    nearby = cache_get(key)
    if nearby is None:
        nearby = _nearby_active_stops(tt, stop_id)
        cache_set(key, nearby, 60)
    return {**payload, "nearby_active": nearby}


# ── /api/stop-span ────────────────────────────────────────────
@app.get("/api/overtaken")
async def get_overtaken(
    tripId: str = Query(..., min_length=1, max_length=120),
    stopId: str = Query(..., pattern=STOP_ID_PATTERN),
    walk: str = Query("0", pattern=r"^(0|200|5min)$"),
    aimed: Optional[str] = Query(None, max_length=40),
):
    """A later bus that beats this departure to where the two routes part
    (api/overtaken.py): "This 6 will be overtaken by the 14:20 1X". From the
    timetable, and said so; a preview (?preview=1 on the site).

    `aimed`, the departure's own time at this stop, says which service day
    it is; without it, the running day whose call is nearest now. A 24:10
    seen at five past midnight is yesterday's (review, 28 November)."""
    tt = await _get_timetable()
    when = _parse_iso_datetime(aimed) if isinstance(aimed, str) else None
    day, call = overtaken.service_day_and_call(tt, tripId, stopId, datetime.now(UK_TZ), when)
    out = {"overtaken": None, "walk": walk}
    if day is None:
        return out
    key = f"overtaken:{tripId}:{stopId}:{call}:{walk}:{day.isoformat()}"
    hit = cache_get(key)
    if hit is not None:
        return hit
    found = await off_loop(overtaken.overtaken_by, tt, tripId, stopId, day, walk, call)
    if found:
        start = _service_day_start(day)
        at = lambda secs: (start + timedelta(seconds=secs)).astimezone(UK_TZ).isoformat()   # noqa: E731
        out["overtaken"] = {**{k: v for k, v in found.items() if not k.endswith("_secs")},
                            "gain_secs": found["gain_secs"], "departs": at(found["departs_secs"]),
                            "slow_arrives": at(found["slow_arrives_secs"]),
                            "fast_arrives": at(found["fast_arrives_secs"])}
    cache_set(key, out, 120)
    return out


@app.get("/api/operator-notices")
async def get_operator_notices():
    """The operators' own notices for this area, collected hourly as facts and
    a link (api/operator_notices.py): for Travel Updates, which lists them
    under the notices we record by hand."""
    doc = await cache_single_flight_async(NOTICES_KEY, _fetch_operator_notices, NOTICES_TTL)
    tt = await _get_timetable()
    notices = operator_notices.here(doc, _timetable_routes(tt))
    return {"as_of": (doc or {}).get("as_of"), "sources": (doc or {}).get("sources") or [],
            "method": (doc or {}).get("method") or "",
            "notices": sorted(notices, key=lambda n: (n.get("kind") != "network", n.get("from") or ""))}


@app.get("/api/disruptions")
async def get_disruptions():
    """Published disruptions touching this area, as their authors wrote them."""
    state = await _disruptions_state(wait=True)
    return {
        "available": bool(state and state.get("available")),
        "reason": (state or {}).get("reason"),
        "fetched_at": (state or {}).get("fetched_at"),
        "national_count": (state or {}).get("national_count"),
        "local_operator_mentions": (state or {}).get("local_operator_mentions"),
        # Published notices from our operators that the area filter did not
        # keep, so a match that has stopped fitting the feed can be seen.
        "local_unmatched_sample": (state or {}).get("local_unmatched_sample"),
        # Situations per publisher across the whole national feed.
        "publishers": (state or {}).get("publishers"),
        "source": "Bus Open Data Service (SIRI-SX), as published by operators and councils",
        "disruptions": _disruptions_now(state),
    }


# ── /api/fares-coverage ─────────────────────────────────────
# What this area's operators publish to the BODS fares API, as metadata only
# (dataset names, dates, counts of products and zones). Added to answer "can
# the site use BODS fares?" with evidence, and kept as the check to repeat:
# the fares on this site are copied by hand from operators' own pages, and
# this says whether a machine-readable source has caught up with them.
FARES_NOCS = ("BHBC", "SCSO", "SCSC", "CMPA", "COMT", "METR")
FARES_COVERAGE_TTL = 24 * 3600
FARES_FIELDS = ("id", "name", "description", "operatorName", "noc", "status",
                "created", "modified", "startDate", "endDate", "extension",
                "numOfLines", "numOfFareZones", "numOfSalesOfferPackages",
                "numOfFareProducts", "numOfUserTypes", "url")


async def _fetch_fares_coverage() -> dict:
    fetched_at = datetime.now(timezone.utc).isoformat()
    try:
        async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
            resp = await client.get(f"{BODS_BASE}/fares/dataset/", params={
                "api_key": BODS_API_KEY, "noc": ",".join(FARES_NOCS),
                "status": "published", "limit": 100})
        resp.raise_for_status()
        body = resp.json()
    except Exception as exc:                       # noqa: BLE001
        # The type only: an httpx error's text includes the request URL, and
        # the URL carries the key.
        log.warning("BODS fares unavailable: %s", type(exc).__name__)
        return {"available": False, "reason": "upstream", "fetched_at": fetched_at}
    results = body.get("results") if isinstance(body, dict) else None
    datasets = [{k: d.get(k) for k in FARES_FIELDS if k in d}
                for d in (results or []) if isinstance(d, dict)]
    return {"available": True, "fetched_at": fetched_at, "nocs": list(FARES_NOCS),
            "count": body.get("count", len(datasets)) if isinstance(body, dict) else len(datasets),
            "datasets": datasets,
            "source": "Bus Open Data Service fares API, dataset metadata only"}


@app.get("/api/fares-coverage")
async def get_fares_coverage():
    """Which fares datasets this area's operators publish to BODS (metadata)."""
    if not BODS_API_KEY:
        return {"available": False, "reason": "not_configured"}
    return await cache_single_flight_async("fares-coverage", _fetch_fares_coverage,
                                           FARES_COVERAGE_TTL)


_plan_quota = planner.DailyQuota(TIMETABLE_PATH.parent / ".bat_quota.json",
                                 planner.BAT_DAILY_LIMIT)


# How much live data Buses & Trains has at one stop: counts only. Added to
# find out whether it has live Brighton times, which TransportAPI and
# NextBuses do not (29 Sep 2026: every Old Steine departure is "Scheduled"
# on Traveline's own page). Capped hard so it cannot eat the planner's
# allowance; the upstream rows themselves are never passed on.
_bat_check = planner.DailyQuota(TIMETABLE_PATH.parent / ".bat_check.json", 10)


@app.get("/api/live-coverage-check")
async def live_coverage_check(stopId: str = Query(..., pattern=r"^[0-9A-Za-z]{6,14}$")):
    if not planner.BAT_API_KEY:
        return {"available": False, "reason": "not_configured"}
    key = f"batcheck:{stopId}"
    hit = cache_get(key)
    if hit is not None:
        return hit
    if _bat_check.remaining() <= 0 or _plan_quota.remaining() <= 0:
        return {"available": False, "reason": "quota"}
    _bat_check.bump(1)
    _plan_quota.bump(1)
    try:
        async with httpx.AsyncClient(timeout=25) as client:
            resp = await client.get(f"{planner.BAT_BASE_URL}/v1/stops/{stopId}/departures",
                                    headers={"Authorization": f"Bearer {planner.BAT_API_KEY}"})
        resp.raise_for_status()
        rows = (resp.json() or {}).get("departures") or []
    except Exception as exc:                       # noqa: BLE001
        log.warning("Buses & Trains departures unavailable: %s", type(exc).__name__)
        return {"available": False, "reason": "upstream"}
    live = [r for r in rows if r.get("expected")]
    result = {"available": True, "stop": stopId, "departures": len(rows),
              "with_expected": len(live),
              "expected_differs": sum(1 for r in live if r.get("expected") != r.get("scheduled")),
              "operators": sorted({str(r.get("operator_code") or r.get("operator") or "") for r in rows})}
    cache_set(key, result, 600)
    return result


@app.get("/api/plan")
async def get_plan(
    from_lat: float = Query(...), from_lon: float = Query(...),
    to_lat: float = Query(...), to_lon: float = Query(...),
    when: Optional[str] = Query(None, pattern=r"^\d{2}:\d{2}$"),
    day: Optional[str] = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
):
    """Door-to-door plans from the Buses & Trains API (preview; see
    api/journey_planner.py). Never raises for an upstream failure: the reason
    comes back so the page can say it, rather than an error it cannot."""
    pad = 0.15   # a journey may start or end just outside the live-map box
    for lat, lon in ((from_lat, from_lon), (to_lat, to_lon)):
        if not (BBOX_MIN_LAT - pad <= lat <= BBOX_MAX_LAT + pad
                and BBOX_MIN_LON - pad <= lon <= BBOX_MAX_LON + pad):
            raise HTTPException(status_code=400, detail="Outside the area this site covers.")
    if not planner.BAT_API_KEY:
        return {"available": False, "reason": "not_configured", "options": []}

    now = datetime.now(UK_TZ)
    immediate = not when and not day
    if not when:
        # The provider accepts minutes. Round UP, including the date at midnight.
        rounded = datetime.fromtimestamp(((int(now.timestamp()) + 59) // 60) * 60, UK_TZ)
        when = rounded.strftime('%H:%M')
        day = day or rounded.date().isoformat()
    day = day or now.date().isoformat()
    try:
        date.fromisoformat(day)
        datetime.strptime(when, '%H:%M')
    except ValueError:
        raise HTTPException(status_code=400, detail='Choose a valid date and time.')
    # Match cache precision to what actually leaves this server.
    from_lat, from_lon, to_lat, to_lon = (round(x, 4) for x in (from_lat, from_lon, to_lat, to_lon))
    key = "plan:" + ":".join(f"{x:.4f}" for x in (from_lat, from_lon, to_lat, to_lon)) + f":{day}:{when}"
    async def produce():
        hit = cache_get(key)
        if hit is not None:
            return hit
        if _plan_quota.remaining() <= 0:
            return {"available": False, "reason": "quota", "options": []}
        _plan_quota.bump(1)
        params = {"from_lat": from_lat, "from_lon": from_lon, "to_lat": to_lat, "to_lon": to_lon,
                  "date": day, "time": when, "mode": "TRANSIT,WALK"}
        try:
            async with httpx.AsyncClient(timeout=25) as client:
                resp = await client.get(f"{planner.BAT_BASE_URL}/v1/journey/plan", params=params,
                                        headers={"Authorization": f"Bearer {planner.BAT_API_KEY}"})
            if resp.status_code == 429:
                result = {"available": False, "reason": "quota", "options": []}
            else:
                resp.raise_for_status()
                result = {"available": True, "source": "Buses & Trains API (OpenTripPlanner)",
                          "day": day, "time": when, **planner.normalise(resp.json())}
        except Exception as exc:
            # A response or timeout may have spent quota. Never refund guesses;
            # never log URLs containing coordinates or credentials.
            log.warning('Journey planner unavailable: %s', type(exc).__name__)
            result = {"available": False, "reason": "upstream", "options": []}
        cache_set(key, result, planner.PLAN_CACHE_TTL if result['available'] else 30)
        return result

    result = await cache_single_flight_async('flight:' + key, produce, 0)
    if immediate and result.get('available'):
        cutoff = datetime.now(UK_TZ).timestamp()
        options = []
        for option in result.get('options', []):
            legs = option.get('legs') or []
            starts = (legs[0].get('departure_time') if legs else None) or option.get('departure_time')
            at = _parse_iso_datetime(starts)
            if at and at.timestamp() >= cutoff:
                options.append(option)
        return {**result, 'options': options}
    return result


@app.get("/api/stop-span")
async def get_stop_span(
    stopId: str = Query(..., pattern=STOP_ID_PATTERN),
    lat: Optional[float] = Query(None),
    lon: Optional[float] = Query(None),
):
    """
    When buses actually run from a stop, by day of week.

    Separate from /api/departures on purpose. That route is gated behind the
    live-prediction quota and the BODS key; this one is a local SQLite read with
    no upstream call and no metered cost, so a stop's span still answers when
    live data is unavailable — which is exactly when somebody is most likely to
    be wondering whether a bus is coming at all.

    Cached for an hour: the schedule only changes when a new timetable is
    published.
    """
    tt       = await _get_timetable()
    resolved = _resolve_stop_id(tt, stopId, lat, lon)
    if resolved not in tt.stops:
        raise HTTPException(status_code=404, detail=f"Unknown stop id: {resolved}")

    cache_key = f"span:{resolved}"
    cached = cache_get(cache_key)
    if cached is not None:
        return cached

    span = await off_loop(tt.service_span, resolved)
    # Carried on this response rather than its own endpoint: opening a stop
    # already makes this call, and a second request is a second chance to hit
    # a free-tier container that has just gone back to sleep.
    last_home = await off_loop(tt.last_bus_from_hub, resolved)
    last_worthing = await off_loop(tt.last_bus_from_hub, resolved, None, "worthing")
    stop_name = _published_name(tt, resolved)
    services = await off_loop(tt.stop_services, resolved)
    for svc in services:
        # The far end, as the board names it: a coach's "Belgravia, Victoria -
        # Worthing" read at Shoreham means Worthing.
        towards = []
        for headsign in svc.get("towards") or []:
            name = _destination_of(headsign, stop_name, operator=svc.get("operator", ""))
            if name and name not in towards:
                towards.append(name)
        svc["towards"] = towards
    result = {
        "atco": resolved,
        "name": (tt.stops.get(resolved) or {}).get("name", ""),
        "span": span,
        # Named so the caller can label what it is showing without hardcoding
        # the rule, and so a change to it is visible in the response.
        "night_before": _secs_to_hhmm(NIGHT_ENDS_SECS),
        "last_from_brighton": {
            **last_home,
            "method": ("Scheduled times, direct buses only: the last trip each day, "
                       "before the night's break in service, that leaves Brighton "
                       "(Old Steine, Churchill Square or North Street) and later "
                       "calls here. Coaches, and a journey home needing a change, "
                       "are not counted."),
        },
        "last_from_worthing": {
            **last_worthing,
            "method": ("Scheduled times, direct buses only: the last trip each day, "
                       "before the night's break in service, that leaves Worthing "
                       "by the pier and later calls here. Coaches, and a journey "
                       "home needing a change, are not counted."),
        },
        # Every service at this pole: where it goes, and when and how often
        # it calls on a weekday, a Saturday and a Sunday (Route view's stop).
        "services": services,
    }
    cache_set(cache_key, result, 3600)
    return result


# ── /api/last-bus-home ────────────────────────────────────────
@app.get("/api/last-bus-home")
async def get_last_bus_home(stopId: str = Query(..., min_length=1, max_length=40),
                            from_: str = Query("brighton", alias="from", max_length=48)):
    """
    The last direct bus to this stop from a place the reader chooses: one of
    the coast's centres (Timetable.HUB_LABELS), or "stop:<atco>" for the
    stops around the one nearest them. The page works out that nearest stop
    itself, so no position is sent (29 November 2026 feedback: "last bus home
    to (this stop) from (changeable location)").

    /api/stop-span already carries Brighton and Worthing; this answers the
    rest. A local SQLite read, no upstream call and no metered cost, cached
    for an hour like the span.
    """
    tt = await _get_timetable()
    resolved = _resolve_stop_id(tt, stopId, None, None)
    if resolved not in tt.stops:
        raise HTTPException(status_code=404, detail=f"Unknown stop id: {stopId}")
    if not tt.hub_known(from_):
        raise HTTPException(status_code=400, detail="Unknown place to come home from")
    cache_key = f"lastbus:{resolved}:{from_}"
    cached = cache_get(cache_key)
    if cached is not None:
        return cached
    info = await off_loop(tt.last_bus_from_hub, resolved, None, from_)
    if from_.startswith("stop:"):
        label = (tt.stops.get(from_[5:]) or {}).get("name") or from_[5:]
        where = f"a stop within {tt.NEAR_STOP_M} m of {label}"
    else:
        label, where = tt.HUB_LABELS[from_], tt.HUB_WHERE[from_]
    result = {
        **info,
        "atco": resolved,
        "from": {"key": from_, "label": label},
        "method": (f"Scheduled times, direct buses only: the last trip each day, before the night's "
                   f"break in service, that leaves {where} and later calls here. Coaches, and a "
                   f"journey home needing a change, are not counted."),
    }
    cache_set(cache_key, result, 3600)
    return result


# ── /api/next-departures ──────────────────────────────────────
NEXT_DEPARTURES_LIMIT = 8
NEXT_DEPARTURES_DAYS = 8


def _next_departures(tt: Timetable, stop_id: str, now: datetime,
                     service: Optional[str] = None, operator: Optional[str] = None,
                     limit: int = NEXT_DEPARTURES_LIMIT,
                     days: int = NEXT_DEPARTURES_DAYS) -> dict:
    """The next timetabled departures from a stop, for one service or all.

    The board covers two hours. A route whose next bus is tomorrow, or on
    Monday because it does not run at weekends, had a button that opened
    nothing. This walks forward a service day at a time, each checked against
    its own calendar (`runs_on`), so a weekday-only route asked about on a
    Saturday answers with Monday's times, dated Monday.

    Service days start the day before today, for the same reason the board's
    do: a 24:30 on yesterday's calendar is half past midnight tonight.
    """
    raw = tt.stop_times_for(stop_id)
    stop_name = _published_name(tt, stop_id, stop_id)
    today = now.date()
    out, seen, runs = [], set(), {}
    filled_on = None
    for offset in range(-1, days):
        service_day = today + timedelta(days=offset)
        day_start = _service_day_start(service_day)
        for dep_secs, trip_id in raw:
            trip = tt.trips.get(trip_id, {})
            route = tt.routes.get(trip.get("route_id", ""), {})
            short_name = route.get("short_name", "?")
            if service and short_name != service:
                continue
            noc = tt.noc_for_route(trip.get("route_id", ""))
            if operator and noc != operator:
                continue
            dep_dt = (day_start + timedelta(seconds=dep_secs)).astimezone(UK_TZ)
            if dep_dt <= now:
                continue
            sid = trip.get("service_id", "")
            if (sid, service_day) not in runs:
                runs[(sid, service_day)] = tt.runs_on(sid, service_day)
            if not runs[(sid, service_day)]:
                continue
            headsign = trip.get("headsign", "")
            key = (noc, short_name, headsign, dep_dt)
            if key in seen:
                continue
            seen.add(key)
            out.append({"service": short_name, "operator": noc,
                        "destination": _destination_of(headsign, stop_name, operator=noc),
                        "aimed_departure": dep_dt.isoformat(), "trip_id": trip_id})
        # One more service day after the list fills: its small-hours times
        # can come before the last of the day that filled it.
        if filled_on is None and len(out) >= limit:
            filled_on = offset
        elif filled_on is not None:
            break
    out.sort(key=lambda d: d["aimed_departure"])
    return {"atco": stop_id, "stop_name": stop_name, "service": service, "operator": operator,
            "departures": out[:limit], "days_searched": days,
            "searched_until": (today + timedelta(days=days - 1)).isoformat(),
            "source": "timetable"}


@app.get("/api/next-departures")
async def get_next_departures(
    stopId: str = Query(..., pattern=STOP_ID_PATTERN),
    service: Optional[str] = Query(None),
    operator: Optional[str] = Query(None),
    lat: Optional[float] = Query(None),
    lon: Optional[float] = Query(None),
):
    """
    The next timetabled departures from a stop, beyond the board's two hours:
    for one service (`service`, and `operator` where two companies share a
    number) or for all. Timetable only: a local SQLite read with no upstream
    call, cached for a minute.
    """
    if service is not None and not re.fullmatch(r"[A-Za-z0-9 ]{1,12}", service):
        raise HTTPException(status_code=400, detail="Invalid service.")
    if operator is not None and not re.fullmatch(r"[A-Z0-9]{2,6}", operator):
        raise HTTPException(status_code=400, detail="Invalid operator.")
    tt = await _get_timetable()
    resolved = _resolve_stop_id(tt, stopId, lat, lon)
    if resolved not in tt.stops:
        raise HTTPException(status_code=404, detail=f"Unknown stop id: {resolved}")
    now = datetime.now(UK_TZ)
    cache_key = f"next:{resolved}:{service or ''}:{operator or ''}:{now:%Y%m%d%H%M}"
    cached = cache_get(cache_key)
    if cached is not None:
        return cached
    result = await off_loop(_next_departures, tt, resolved, now, service, operator)
    cache_set(cache_key, result, 60)
    return result


# ── /api/direct-from ──────────────────────────────────────────
DIRECT_FROM_TTL = 300
DIRECT_FROM_MAX_STOPS = 6


@app.get("/api/direct-from")
async def get_direct_from(stops: str = Query(..., description="Up to six stop ids, comma-separated")):
    """Every stop a bus reaches without changing from these stops, for the
    rest of today: the soonest journey, the ride, and how many journeys. For
    the Discover view (discover.js), which crosses it with its places.

    Timetable only: a local SQLite read with no upstream call, cached for five
    minutes per set of stops.
    """
    ids = [s.strip() for s in stops.split(",") if s.strip()]
    if not ids or len(ids) > DIRECT_FROM_MAX_STOPS or any(len(s) > 30 or not re.fullmatch(r"[A-Za-z0-9]+", s) for s in ids):
        raise HTTPException(status_code=400, detail="Give one to six stop ids.")
    tt = await _get_timetable()
    known = [s for s in ids if s in tt.stops]
    if not known:
        raise HTTPException(status_code=404, detail="None of those stops is in the timetable.")
    now = datetime.now(UK_TZ)
    key = f"direct:{','.join(sorted(known))}:{now:%Y%m%d%H}{now.minute // 5}"
    cached = cache_get(key)
    if cached is not None:
        return cached
    secs = now.hour * 3600 + now.minute * 60 + now.second
    reach = await off_loop(tt.direct_from, known, now.date(), secs)
    day_start = _service_day_start(now.date())
    result = {
        "from": known,
        "as_of": now.isoformat(timespec="seconds"),
        "reach": {atco: {"next": (day_start + timedelta(seconds=e["next_secs"])).astimezone(UK_TZ).isoformat(),
                         "ride_mins": max(1, round(e["ride_secs"] / 60)), "from": e["from"],
                         "service": e["service"], "operator": e["operator"],
                         "routes": e["routes"], "trips": e["trips"]}
                  for atco, e in reach.items()},
    }
    cache_set(key, result, DIRECT_FROM_TTL)
    return result


# ── /api/corridor-gaps ────────────────────────────────────────
@app.get("/api/corridor-gaps")
async def get_corridor_gaps():
    """
    Long gaps between buses on the A259 through Shoreham, both directions, now.

    Built from the same shared vehicle cache as /api/vehicles, so it makes no
    upstream call of its own when the map is open, and never touches the
    TransportAPI prediction quota. See api/corridor_gaps.py for the method and
    which way its errors lean.

    Quiet hours (23:30 to 04:30) answer before anything is fetched: the monitor
    is not shown then, and a request at 2am should not wake BODS to say so.
    Cached 30 s, and computed once however many ask at the same moment: an
    alert is only confirmed on a second computation, so two running side by
    side would each count as the first look.
    """
    now = datetime.now(UK_TZ)
    if corridor_gaps.is_quiet(now):
        return corridor_gaps.corridor_report(None, [], now, _GAP_MEMORY)

    async def produce():
        tt = await _get_timetable()
        # No key means no live positions, which is "unknown", not an error: the
        # monitor hides itself rather than the page reporting a fault.
        vehicles = await _get_vehicles_or_empty() if BODS_API_KEY else []
        return await off_loop(corridor_gaps.corridor_report, tt, vehicles, now, _GAP_MEMORY)

    return await cache_single_flight_async("corridor-gaps", produce, 30)


# First sightings of each gap alert, kept between computations so an alert has
# to be seen twice before it is reported. Lost on a restart, which costs one
# extra minute of confirmation and nothing else.
_GAP_MEMORY: dict = {}


# The time of day a costed journey is priced at.
#
# Trips used to be taken earliest-first, which on a coastal pair meant the
# 00:45 N700 — a night service carrying a £2 supplement, and one the
# all-operator Discovery ticket is not valid on. So the answer to "what does
# this journey cost?" was a night fare, whatever time you asked. Anchoring to
# an ordinary midday departure makes the quote reproducible and representative
# of the journey most people are actually making.
JOURNEY_TIME_ANCHOR = "12:00"


@app.get("/api/trip")
async def get_trip(
    tripId: str = Query(..., max_length=120, pattern=r"^[A-Za-z0-9_:.\-]+$"),
    # Empty when a journey is opened with no stop chosen: it then starts at
    # the journey's first stop.
    fromStop: str = Query(..., alias="from", pattern=r"^[0-9A-Za-z]{0,20}$"),
):
    """One journey's timetabled stops from a stop onwards.

    For a departure whose bus is not on the road yet: clicking it on a board
    shows that journey, from the timetable, rather than another bus with the
    same number. Reads the local timetable only; no live call.
    """
    tt = await _get_timetable()
    trip = tt.trips.get(tripId)
    calls = [(secs, atco) for secs, atco in (tt.trip_stops_for(tripId) or []) if secs is not None]
    if not trip or not calls:
        raise HTTPException(status_code=404, detail="Journey not in the timetable.")
    start = next((i for i, (_secs, atco) in enumerate(calls) if atco == fromStop), 0)
    route = tt.routes.get(trip.get("route_id", "")) or {}
    return {
        "trip_id": tripId,
        "service": route.get("short_name", ""),
        "operator": route.get("noc", ""),
        "headsign": trip.get("headsign", ""),
        "journey_start": _secs_to_hhmm(calls[0][0]),
        "calls": [{"atco": atco, "name": (tt.stops.get(atco) or {}).get("name", ""),
                   "time": _secs_to_hhmm(secs)} for secs, atco in calls[start:]],
    }


@app.get("/api/routes")
async def get_routes():
    """Every route in the area, operator and number together, for Route
    view's picker (asked for 1 November 2026). Cached an hour: the
    timetable changes weekly."""
    cached = cache_get("route_catalogue")
    if cached:
        return cached
    tt = await _get_timetable()
    bbox = (BBOX_MIN_LAT, BBOX_MAX_LAT, BBOX_MIN_LON, BBOX_MAX_LON)
    result = {"routes": await off_loop(tt.route_catalogue, bbox)}
    cache_set("route_catalogue", result, 3600)
    return result


@app.get("/api/route")
async def get_route(
    operator: str = Query(..., max_length=8, pattern=r"^[A-Z0-9]+$"),
    service: str = Query(..., max_length=12, pattern=r"^[A-Za-z0-9]+$"),
):
    """One operator's route, as Route view's picker shows it: its stops each
    way with the timing points, the line it follows, and when it runs today.
    A number alone is not a route; three companies run a 1 here."""
    day = datetime.now(UK_TZ).date()
    key = f"route:{operator}:{service}:{day.isoformat()}"
    detail = cache_get(key)
    if detail is None:
        tt = await _get_timetable()
        detail = await off_loop(tt.route_detail, service, operator, day)
        if not detail:
            raise HTTPException(status_code=404, detail="That operator runs no such route here.")
        cache_set(key, detail, 600)
    # The route's own notices, as its buses' Bus tab has them; asked for each
    # time, since they change more often than the timetable.
    stops = [s["atco"] for d in detail["directions"] for s in d["stops"]]
    notices = [d for d in sx.affecting(_disruptions_now(await _disruptions_state(wait=False)),
                                       services={(operator, service)})
               if local_disruptions.sub_entry_applies(d, operator, service, lambda: stops)]
    return {**detail, "disruptions": notices}


@app.get("/api/trip-shape")
async def get_trip_shape(
    tripId: str = Query(..., max_length=120, pattern=r"^[A-Za-z0-9_:.\-]+$"),
):
    """The line one journey follows, start to end, for a bus opened on the map:
    where it has come from and where it is going (asked for 1 November 2026).
    The timetable's own shape, the one Route view draws, or the journey's stops
    joined up. Reads the local timetable only; cached, since a journey's line
    changes only with the timetable."""
    key = f"tripshape:{tripId}"
    cached = cache_get(key)
    if cached is not None:
        return cached
    tt = await _get_timetable()
    points = await off_loop(tt.shape_for_trip, tripId)
    if not points:
        raise HTTPException(status_code=404, detail="Journey not in the timetable.")
    trip = tt.trips.get(tripId) or {}
    route = tt.routes.get(trip.get("route_id", "")) or {}
    result = {"trip_id": tripId, "service": route.get("short_name", ""),
              "operator": route.get("noc", ""),
              "points": [[round(lat, 5), round(lon, 5)] for lat, lon in points]}
    cache_set(key, result, 3600)
    return result


@app.get("/api/journey")
async def get_journey(
    fromStop: str = Query(..., alias="from", pattern=STOP_ID_PATTERN),
    toStop:   str = Query(..., alias="to", pattern=STOP_ID_PATTERN),
    limit:    int = Query(3, ge=1, le=10),
    at:       str = Query(JOURNEY_TIME_ANCHOR,
                          pattern=r"^([01]\d|2[0-3]):[0-5]\d$",
                          description="Time of day to price the journey at (HH:MM)."),
):
    """
    The ordered stops a passenger passes through travelling from one stop to
    another on a direct bus.

    This exists for the Ticket view's boundary calculator: to know whether a
    journey crosses a ticket boundary you need the path, not just the two
    endpoints — a bus can dip through a third zone on the way, and a journey
    that looks intra-zone at its ends can still need two tickets.

    Direct trips only. Interchange journeys return `direct: false` with no
    options, and the caller degrades to comparing the endpoints alone — which
    is exactly when knowing *who serves each end* matters most, so `from` and
    `to` always carry an `operators` list whether or not a direct bus exists.

    Purely local SQLite reads — no upstream calls, so no quota implications.
    Cached 1 h per (from, to, date): the schedule only changes when a new
    timetable is published.
    """
    if not fromStop or not toStop or len(fromStop) > 30 or len(toStop) > 30:
        raise HTTPException(status_code=400, detail="Invalid stop id.")

    tt = await _get_timetable()
    a = _resolve_stop_id(tt, fromStop, None, None)
    b = _resolve_stop_id(tt, toStop, None, None)

    if a == b:
        raise HTTPException(status_code=400, detail="Start and end stops are the same.")

    # Distinguish "we don't know this stop" from "no direct bus runs" — the
    # caller shows very different copy for the two, and conflating them makes
    # a typo look like a gap in the network.
    missing = [s for s in (a, b) if s not in tt.stops]
    if missing:
        raise HTTPException(
            status_code=404,
            detail=f"Unknown stop id(s): {', '.join(missing)}")

    today     = date.today()
    today_str = today.strftime("%Y%m%d")
    anchor    = _hhmm_to_secs(at)
    cache_key = f"journey:{a}:{b}:{today_str}:{limit}:{anchor}"
    cached = cache_get(cache_key)
    if cached is not None:
        return cached

    dow = today.weekday()

    # Widen to the other poles of the same stop. A passenger picks a place, not
    # a side of the road, and only one pole carries the bus going their way.
    candidates = []
    seen_trips = set()
    for a2 in tt.sibling_stops(a):
        for b2 in tt.sibling_stops(b):
            if a2 == b2:
                continue
            for trip in tt.trips_connecting(a2, b2, from_secs=anchor):
                if trip["trip_id"] in seen_trips:
                    continue
                seen_trips.add(trip["trip_id"])
                candidates.append(trip)
    candidates.sort(key=lambda t: t["depart_secs"])

    running = _from_time_of_day([
        t for t in candidates
        if _runs_today(t["service_id"], today, today_str, dow,
                       tt.calendar, tt.calendar_dates)
    ], anchor)

    options = []
    seen_shapes = set()
    for trip in running:
        # One option per (route, stop-path). Dozens of trips a day run the
        # same road; the zones they cross are identical, so the extra rows
        # would just be noise to the classifier.
        stops = tt.stops_between(trip["trip_id"], trip["from_seq"], trip["to_seq"])
        if len(stops) < 2:
            continue
        # Second line of defence against stitched trips, for breaks that fall
        # inside the requested span rather than across its ends.
        if path_has_time_gap(stops):
            continue
        path_key = (trip["short_name"], tuple(s["atco"] for s in stops))
        if path_key in seen_shapes:
            continue
        seen_shapes.add(path_key)

        options.append({
            "service":     trip["short_name"],
            "headsign":    trip["headsign"],
            "trip_id":     trip["trip_id"],
            # By route, not by number: 23 short names in this feed are used
            # by more than one operator, and this value decides which
            # tickets the frontend says are valid for the journey.
            "operator":    tt.noc_for_route(trip.get("route_id", "")),
            "depart":      _secs_to_hhmm(trip["depart_secs"]),
            "arrive":      _secs_to_hhmm(trip["arrive_secs"]),
            "stop_count":  len(stops),
            "stops":       stops,
        })
        if len(options) >= limit:
            break

    def best_itinerary(day):
        """One change if there is one, three buses otherwise. Fewer changes
        always wins, so a two-change search only runs when one change fails."""
        return (tt.interchange_legs(a, b, day, anchor)
                or tt.interchange_legs_two(a, b, day, anchor))

    interchange    = None if options else best_itinerary(today)
    interchange_on = ""

    # Several routes, so the caller can say "cheapest" and "quickest" and mean
    # two different journeys.
    #
    # The fare side lives in the browser and has only ever been handed one
    # itinerary, so it could only ever price one — and the cheapest way across
    # a boundary is routinely a slower bus on a single operator's ticket while
    # the quickest is two operators and two fares. Shoreham to the universities
    # is 54 minutes on a 700 and a 3X, two tickets, or 86 minutes on a 2 and a
    # 25, one citySAVER. Sending one of those and calling it the answer hides
    # the thirty-two minutes, which is the whole subject of this site.
    #
    # Searched only when it could change the answer. Where every operator
    # serving both ends already runs the direct bus, no change can be cheaper,
    # and the search costs 116-143 ms on a shared tenth of a CPU.
    # `operators_at_stop` settles that without searching.
    itineraries = [interchange] if interchange else []
    alternatives_note = ""
    if options:
        itineraries = tt.interchange_options(a, b, today, anchor, limit=4)
        alternatives_note = ("Comparison covers the options found at the selected departure time, "
                             "including up to four one-change alternatives; it is not an exhaustive fare search.")
    elif interchange:
        # No direct bus at all, so the alternatives *are* the answer and there
        # is nothing to skip the search for. This is where the comparison
        # matters most and where the first version of this skipped it: Shoreham
        # to the universities has no through bus and five distinct routes, and
        # gating the search on `options` meant it only ever saw one of them.
        #
        # Empty means the one-change search found nothing and `interchange` is
        # a three-bus itinerary, which has no alternatives to offer.
        itineraries = (tt.interchange_options(a, b, today, anchor, limit=4)
                       or itineraries)

    # When nothing works today, the reader's actual question is whether it works
    # at all. Shoreham to the universities is the 700 and then the 5B Monday to
    # Friday; a preset that went blank at weekends read as a broken tool.
    if not options and interchange is None:
        probe = _next_weekday(today)
        # On a weekday the probe is today, and both searches have already come
        # back empty. Repeating them would cost two full passes for a known answer.
        alt = best_itinerary(probe) if probe != today else None
        if alt:
            interchange    = alt
            interchange_on = probe.strftime("%A")

    buses = len(interchange["legs"]) if interchange else 0
    if options:
        note = ""
    elif interchange and buses >= 3:
        when = f" This itinerary is a {interchange_on}." if interchange_on else ""
        note = ("No direct bus, and no single change connects these stops, so this "
                f"journey takes {buses} buses.{when} Only the start and end zones are compared.")
    elif interchange_on:
        note = (f"No direct bus, and no single change today. This itinerary is "
                f"a {interchange_on}. Only the start and end zones are compared.")
    elif interchange:
        note = ("No direct bus found between these stops today, so this journey "
                "needs a change and only the start and end zones are compared.")
    else:
        # Not "we could not find one": both searches cover every trip in the
        # timetable within an hour's wait at each change, so this is a statement
        # about the network.
        note = ("No direct bus, and no journey with up to two changes connects these "
                "stops on a weekday either. Only the start and end zones are compared.")

    result = {
        # `operators` is what lets the caller tell a ticket that is valid here
        # from a ticket you could actually use here. A zone polygon covering a
        # stop means nothing if no operator accepting that ticket calls at it.
        "from":    {"atco": a, "name": (tt.stops.get(a) or {}).get("name", ""),
                    "operators": tt.operators_at_stop(a)},
        "to":      {"atco": b, "name": (tt.stops.get(b) or {}).get("name", ""),
                    "operators": tt.operators_at_stop(b)},
        "direct":  bool(options),
        "priced_at": at,
        "options": options,
        # What the journey actually is when no bus runs the whole way. The fare
        # side could say "this needs two tickets"; it could never say which
        # buses, changing where, taking how long — which is the half a passenger
        # cares about and the half that makes an hour-long two-bus trip legible.
        "interchange": interchange,
        # Every distinct route worth costing, best first — the same shape as
        # `interchange`, which is always the first entry when there is one.
        # Deduplicated on the services ridden rather than the trip, because the
        # 700 and the 49 meeting at four different stops is one journey to
        # anybody making it.
        "itineraries": itineraries,
        # Why there are no alternatives, when the reason is the network rather
        # than a search that gave up.
        "alternatives_note": alternatives_note,
        # The day that itinerary belongs to, when it is not today. Empty for a
        # journey that runs today, which is the ordinary case.
        "interchange_on": interchange_on,
        "note": note,
    }
    cache_set(cache_key, result, 3600)
    return result


def _next_weekday(day):
    """The next Monday-to-Friday date on or after `day`.

    Used to answer "does this journey work at all?" when it does not work
    today. A weekday is the fairest probe: it is when the network is at its
    fullest, so a journey impossible then is impossible, full stop.
    """
    while day.weekday() >= 5:            # 5 = Saturday, 6 = Sunday
        day += timedelta(days=1)
    return day


def _hhmm_to_secs(hhmm: str) -> int:
    """HH:MM to seconds past midnight. The pattern on the query param has
    already rejected anything else, so this only has to parse."""
    hh, mm = hhmm.split(":")
    return int(hh) * 3600 + int(mm) * 60


def _from_time_of_day(trips: list, anchor_secs: int) -> list:
    """Trips ordered outward from a time of day, wrapping at midnight.

    The first trip is the one departing at or soonest after `anchor_secs`; the
    small-hours services that used to lead the list come last, where they
    belong — still returned, so a pair of stops served only overnight is not
    reported as unreachable.

    GTFS encodes a trip continuing past midnight as 24:xx and beyond, so
    departures are taken modulo a day before being placed on the clock.
    """
    def key(t):
        dep = (t.get("depart_secs") or 0) % 86400
        return ((dep - anchor_secs) % 86400, dep)
    return sorted(trips, key=key)


def _secs_to_hhmm(secs: Optional[int]) -> str:
    """GTFS seconds-past-midnight to HH:MM, wrapping past-midnight times."""
    if secs is None:
        return ""
    return f"{(secs // 3600) % 24:02d}:{(secs % 3600) // 60:02d}"


async def _fetch_and_match_vehicles() -> dict:
    # The feeds at once: the second is 34 KB against the first's 285 KB, and
    # waiting for them in turn would add its latency to every cache miss.
    vehicles, declared, coaches = await asyncio.gather(
        _fetch_siri_vm(), _fetch_declared_journeys(),
        _flixbus_feed(flixbus.VEHICLES_URL, FLIXBUS_VEHICLES_TTL))
    for v in vehicles:
        trip = declared.get(v.get("vehicle_ref", ""))
        if trip:
            v["declared_trip_id"] = trip
    tt       = await _get_timetable()
    # FlixBus's coaches, which BODS does not carry (api/flixbus.py). Each names
    # its journey, so they are matched like any bus that declares one.
    if coaches:
        try:
            vehicles.extend(flixbus.parse_vehicles(
                coaches, tt, datetime.now(timezone.utc),
                (BBOX_MIN_LAT, BBOX_MAX_LAT, BBOX_MIN_LON, BBOX_MAX_LON),
                VEHICLE_STALE_SECONDS))
        except Exception as exc:                # noqa: BLE001 — someone else's feed
            log.info("FlixBus positions unreadable: %s", exc)
    # Matching every vehicle against the timetable is a synchronous walk over
    # SQLite results: 0.65 s for 233 buses on a desktop, several seconds on the
    # free instance. On the event loop it holds up every other request.
    await off_loop(_enrich_vehicles_with_trip_match, vehicles, tt)
    if any(v.get("operator_ref") == flixbus.NOC and v.get("trip_id") for v in vehicles):
        flixbus.apply_operator_lateness(vehicles, tt, await _flixbus_updates(tt))
    # A longer-lived copy for the stop board, which reads vehicles but must
    # never fetch them (see _apply_own_feed_estimates). Each lateness is
    # measured at its own report time, so a copy a minute or two old still
    # says how late each bus was, and the estimate handles the staleness.
    cache_set(RECENT_VEHICLES_KEY, {"vehicles": vehicles}, RECENT_VEHICLES_TTL)
    now = datetime.now(timezone.utc)
    _record_trails(vehicles, now)
    # An operator whose buses have all gone quiet while its timetable has them
    # out: its feed has stopped, and the map says so rather than show nothing.
    quiet = []
    if tt is not None and _FEED_STATUS["operators"]:
        quiet = await off_loop(quiet_operators, _FEED_STATUS["operators"],
                               lambda noc: tt.trips_started(noc, now, QUIET_RECENT_SECS), now)
    # Beside the positions it describes: /api/vehicles reads both from the
    # same fetch, whichever cached copy it is served.
    _FEED_STATUS["quiet"] = quiet
    return {"vehicles": vehicles, "count": len(vehicles)}


# ── FlixBus's own feeds (api/flixbus.py) ──────────────────────
# Keyless, and someone else's: fetched only when wanted, cached, and never
# allowed to fail a request. Positions ride on the map's poll, at most twice a
# minute (160 KB). Delays (800 KB) are fetched at most once a minute, and only
# while a board shows a FlixBus departure or a coach is in the box.
FLIXBUS_VEHICLES_TTL = 30
FLIXBUS_UPDATES_TTL = 60
FLIXBUS_USER_AGENT = "worthingbrightonbus.co.uk (bus times for Adur, Worthing and Brighton)"


async def _fetch_flixbus_feed(url: str) -> Optional[bytes]:
    """One of FlixBus's GTFS-RT feeds, or None. Never raises: FlixBus being
    down costs the site its coaches, never its buses."""
    try:
        async with httpx.AsyncClient(timeout=15,
                                     headers={"User-Agent": FLIXBUS_USER_AGENT}) as client:
            resp = await client.get(url)
            resp.raise_for_status()
        return resp.content
    except Exception as exc:                    # noqa: BLE001 — see docstring
        log.info("FlixBus feed unavailable (%s): %s", url.rsplit("/", 1)[-1], exc)
        return None


async def _flixbus_feed(url: str, ttl: int) -> Optional[bytes]:
    async def produce():
        return {"data": await _fetch_flixbus_feed(url)}
    return (await cache_single_flight_async(f"flixbus:{url}", produce, ttl))["data"]


async def _flixbus_updates(tt) -> dict:
    """FlixBus's delays at our stops for the journeys we hold, by FlixBus trip
    id (`flixbus.parse_trip_updates`), or {} if they cannot be had."""
    async def produce():
        data = await _fetch_flixbus_feed(flixbus.TRIP_UPDATES_URL)
        if not data:
            return {}

        def read():
            return flixbus.parse_trip_updates(data, flixbus.held_trip_ids(tt), tt.stop_aliases)
        try:
            return await off_loop(read)
        except Exception as exc:                # noqa: BLE001 — someone else's feed
            log.info("FlixBus delays unreadable: %s", exc)
            return {}
    return await cache_single_flight_async("flixbus:updates", produce, FLIXBUS_UPDATES_TTL)


def _apply_flixbus_delays(payload: dict, tt, stop_id: str, updates: dict) -> dict:
    """FlixBus's own delay at this stop, on its coaches' rows.

    The operator's statement, as a TransportAPI prediction is, so it is a
    `prediction`, and a row that already has one keeps it. Only for the day
    FlixBus says the journey started: a delay to today's 07:00 says nothing
    about tomorrow's.
    """
    departures = payload.get("departures") or []
    if not updates or not departures:
        return payload
    out, applied = [], 0
    for dep in departures:
        new = dep
        trip = dep.get("_trip_id") or ""
        update = updates.get(flixbus.raw_trip_id(trip)) if dep.get("operator") == flixbus.NOC else None
        delay = (update or {}).get("delays", {}).get(stop_id)
        aimed = _parse_iso_datetime(dep.get("aimed_departure"))
        if (delay is not None and aimed is not None and not dep.get("expected_departure")
                and (dep.get("status") or "").lower() != "cancelled"
                and _service_day_of(tt, trip, stop_id, aimed) in ("", update.get("start_date"))):
            new = {**dep, "expected_departure": (aimed + timedelta(seconds=delay)).isoformat(),
                   "delay_seconds": delay, "status": _delay_to_status(delay),
                   "live_source": "prediction"}
            applied += 1
        out.append(new)
    if not applied:
        return payload
    result = {**payload, "departures": out, "live": True}
    result.pop("live_reason", None)
    return result


def _service_day_of(tt, trip_id: str, stop_id: str, aimed: datetime) -> str:
    """The service day, as `YYYYMMDD`, of a board row: its time less the
    trip's timetabled seconds at this stop, or "" if the trip does not call
    here. Three hours on from that local midnight, so a clock change that
    night cannot tip it into the day before."""
    secs = next((s for s, stop in tt.trip_stops_for(trip_id) if stop == stop_id and s is not None),
                None)
    if secs is None:
        return ""
    start = aimed.astimezone(UK_TZ) - timedelta(seconds=secs) + timedelta(hours=3)
    return start.strftime("%Y%m%d")


RECENT_VEHICLES_KEY = "vehicles:recent"
# Operators whose next journeys are estimated from the bus that works them
# (live_eta.from_previous_journey) before it sets off. Only those where the
# night's scoring showed those estimates beat the timetable
# (scripts/score_served_estimates.py, `previous_journey`).
# 8–24 October 2026, ordinary days, RTIG acceptable against the timetable's own
# time for the same departures: Compass 78.7% against 68.2%, Stagecoach 84.4%
# against 72.4% (docs/reliability/live-eta-served-2026-10-25.md). With the next
# journey learned for every operator (api/turnarounds.py) and half the late start
# passed on, 29 October to 1 November: Brighton & Hove 68.7% against 64.8%,
# Compass 69.9% against 65.9%, Stagecoach 77.1% against 72.8%. Metrobus is left
# off: 63.0% against 62.5% then, but 48.5% against 49.4% on 22 and 23 October
#. The nightly scoring keeps
# measuring it.
PREVIOUS_JOURNEY_OPERATORS: frozenset = frozenset({"BHBC", "COMT", "SCSO"})
RECENT_VEHICLES_TTL = 120

# ── Where each bus has been ───────────────────────────────────
# Every poll's reported position, per bus, for the last 45 minutes, so the Bus
# tab can draw the road a bus has come along on this journey (bustimes.org
# replays whole journeys from a database; this is the in-memory, recent-only
# version the free instance can afford). Only while someone is watching: the
# feed is polled on demand, and the instance sleeps, so a trail can have gaps
# and starts afresh after a restart. About 230 buses x 180 points is well under
# a megabyte.
TRAIL_WINDOW_SECS = 45 * 60
TRAIL_MAX_POINTS = 180
_trails: dict = {}


def _record_trails(vehicles: list, now: datetime) -> None:
    for v in vehicles:
        ref, lat, lon = v.get("vehicle_ref"), v.get("latitude"), v.get("longitude")
        at = _parse_iso_datetime(v.get("recorded_at"))
        if not ref or lat is None or lon is None or at is None:
            continue
        trail = _trails.setdefault(ref, [])
        if trail and trail[-1][0] >= at:
            continue                       # the same report, read again
        trail.append((at, round(lat, 5), round(lon, 5), v.get("trip_id")))
        if len(trail) > TRAIL_MAX_POINTS:
            del trail[: len(trail) - TRAIL_MAX_POINTS]
    cutoff = now - timedelta(seconds=TRAIL_WINDOW_SECS)
    for ref in list(_trails):
        trail = [pt for pt in _trails[ref] if pt[0] >= cutoff]
        if trail:
            _trails[ref] = trail
        else:
            del _trails[ref]


def _trail_for(vehicle_ref: str, trip_id: Optional[str]) -> list:
    """`[[lat, lon, recorded_at], ...]`, oldest first, on this journey only.

    Where the bus names its journey, positions from an earlier one are left
    out: the line should show how it got here on this run, not the road back
    from its last terminus.
    """
    trail = _trails.get(vehicle_ref) or []
    if trip_id:
        start = len(trail)
        while start > 0 and trail[start - 1][3] == trip_id:
            start -= 1
        trail = trail[start:]
    return [[lat, lon, at.isoformat()] for at, lat, lon, _trip in trail]


# ── Published disruptions (BODS SIRI-SX) ──────────────────────
# The national feed, filtered to our stops and routes (api/disruptions.py).
# Ten minutes is plenty for notices that are written by hand, and it keeps a
# national download off every request: the board reads the cache and never
# waits on the fetch.
DISRUPTIONS_KEY = "disruptions"
DISRUPTIONS_TTL = 600


def _route_index(tt: Timetable) -> set:
    """`(operator NOC, line name)` for every route we hold, worked out once."""
    cached = getattr(tt, "_sx_routes", None)
    if cached is None:
        cached = {(tt.noc_for_route(rid), (r or {}).get("short_name", ""))
                  for rid, r in tt.routes.items()}
        cached = {(noc, name) for noc, name in cached if noc and name}
        try:
            tt._sx_routes = cached
        except AttributeError:
            pass
    return cached


def _area_towns(tt: Timetable) -> set:
    """The towns our stops are in (NaPTAN locality parents), worked out once."""
    cached = getattr(tt, "_sx_towns", None)
    if cached is None:
        cached = {(s or {}).get("locality_parent") or "" for s in tt.stops.values()} - {""}
        try:
            tt._sx_towns = cached
        except AttributeError:
            pass
    return cached


async def _fetch_disruptions() -> dict:
    """The area's situations from BODS, or an explanation of why there are none.

    Never raises: a board with no notices is still a board. What went wrong is
    returned so /api/disruptions can say so rather than look like good news.
    """
    fetched_at = datetime.now(timezone.utc).isoformat()
    if not BODS_API_KEY:
        return {"available": False, "reason": "not_configured", "situations": [],
                "fetched_at": fetched_at}
    try:
        async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
            resp = await client.get(f"{BODS_BASE}/siri-sx/", params={"api_key": BODS_API_KEY})
            resp.raise_for_status()
        tt = await _get_timetable()
        area = sx.area_filter(tt.stops.keys(), _route_index(tt), _area_towns(tt))
        seen = [0]
        # Who publishes at all, nationally. Whether our councils or local
        # operators ever appear here is what decides if this feed is worth
        # having for this area.
        publishers: dict = {}
        local_nocs = {noc for noc, _ in _route_index(tt)} - sx.COACH_NOCS
        mentions: dict = {}
        unmatched: list = []

        def keep(sit):
            seen[0] += 1
            who = sit.get("publisher") or "(unstated)"
            publishers[who] = publishers.get(who, 0) + 1
            # Any mention of a local operator, matched or not: if these are
            # non-zero while the area's list is empty, the match is wrong.
            touched = ({l["operator"] for l in sit["lines"]}
                       | {o["operator"] for o in sit["operators"]}) & local_nocs
            for noc in touched:
                mentions[noc] = mentions.get(noc, 0) + 1
            kept = area(sit)
            if touched and not kept and len(unmatched) < 10:
                unmatched.append({
                    "summary": sit["summary"][:120],
                    "lines": [{"operator": l["operator"], "line": l["line"],
                               "line_ref": l["line_ref"]} for l in sit["lines"]][:8],
                    "stops": sit["stops"][:5],
                    "operators": [o["operator"] for o in sit["operators"]],
                })
            return kept
        situations = await off_loop(sx.parse_feed, resp.content, keep)
    except Exception as exc:                       # noqa: BLE001 — see docstring
        log.warning("SIRI-SX unavailable: %s", _upstream_failure(exc))
        return {"available": False, "reason": "upstream", "situations": [],
                "fetched_at": fetched_at}
    log.info("SIRI-SX: %d situations for this area of %d", len(situations), seen[0])
    # How many the national feed held, so "none here" can be told apart from
    # "read nothing": a parser that stopped matching the feed returns zero of
    # zero, and an honest quiet day returns zero of several hundred.
    return {"available": True, "situations": situations, "fetched_at": fetched_at,
            "national_count": seen[0], "local_operator_mentions": mentions,
            "local_unmatched_sample": unmatched,
            "publishers": dict(sorted(publishers.items(), key=lambda kv: -kv[1])[:25])}


async def _disruptions_state(wait: bool) -> Optional[dict]:
    """The cached feed. Without `wait`, a miss starts a fetch and returns None."""
    if wait:
        return await cache_single_flight_async(DISRUPTIONS_KEY, _fetch_disruptions, DISRUPTIONS_TTL)
    hit = cache_get(DISRUPTIONS_KEY)
    if hit is None and DISRUPTIONS_KEY not in _inflight_async:
        task = asyncio.create_task(
            cache_single_flight_async(DISRUPTIONS_KEY, _fetch_disruptions, DISRUPTIONS_TTL))
        _background_tasks.add(task)
        task.add_done_callback(_background_tasks.discard)
    return hit


_background_tasks: set = set()


# ── Diversion allowances (scripts/build_diversion_adjustments.py) ──────
# Measured each night from the buses that went round a recorded diversion and
# published with the reliability build; api/diversions.py applies them. Read
# from the published index, not this repository, because the nightly build
# does not commit. An hour is plenty for a figure made once a night, and the
# board never waits on it: without it, estimates are what they always were.
DIVERSIONS_KEY = "diversion_adjustments"
DIVERSIONS_TTL = 3600
DIVERSIONS_ARTIFACT = "diversion-adjustments.json"
PUBLISHED_INDEX_URL = os.environ.get(
    "PUBLISHED_INDEX_URL",
    "https://adur-worthing-submissions.dennislemennace.workers.dev/journey-times/index.json")


async def _fetch_published(name: str, empty: dict) -> dict:
    """Last night's `name`, checked against the index's hash, or `empty`.
    Never raises."""
    if not PUBLISHED_INDEX_URL:
        return empty
    try:
        async with httpx.AsyncClient(timeout=30, follow_redirects=True) as client:
            resp = await client.get(PUBLISHED_INDEX_URL)
            resp.raise_for_status()
            entry = (resp.json().get("artifacts") or {}).get(name)
            if not entry or not entry.get("file"):
                return empty
            resp = await client.get(f"{PUBLISHED_INDEX_URL.rsplit('/', 1)[0]}/{entry['file']}")
            resp.raise_for_status()
            if entry.get("sha256") and hashlib.sha256(resp.content).hexdigest() != entry["sha256"]:
                raise ValueError("does not match the index's hash")
            return resp.json()
    except Exception as exc:                       # noqa: BLE001 — see docstring
        log.warning("%s unavailable: %s", name, exc)
        return empty


async def _fetch_diversions() -> dict:
    """Last night's allowances, checked against the index's hash. Never raises."""
    return await _fetch_published(DIVERSIONS_ARTIFACT, {"adjustments": []})


def _published_doc(key: str, fetch, ttl: int) -> Optional[dict]:
    """The cached document; a miss starts a fetch and returns None meanwhile."""
    hit = cache_get(key)
    if hit is None and key not in _inflight_async:
        task = asyncio.create_task(cache_single_flight_async(key, fetch, ttl))
        _background_tasks.add(task)
        task.add_done_callback(_background_tasks.discard)
    return hit


async def _diversions_doc() -> Optional[dict]:
    """The cached allowances; a miss starts a fetch and returns None meanwhile."""
    return _published_doc(DIVERSIONS_KEY, _fetch_diversions, DIVERSIONS_TTL)


# How lateness changes between timing points (api/recovery.py), built nightly
# by scripts/build_running_recovery.py at the percentile that passed its test
# on held-out days.
RECOVERY_KEY = "running_recovery"
RECOVERY_ARTIFACT = "running-recovery.json"


async def _recovery_doc() -> Optional[dict]:
    return _published_doc(RECOVERY_KEY, lambda: _fetch_published(RECOVERY_ARTIFACT, {"cells": {}}),
                          DIVERSIONS_TTL)


# Which journey each bus goes on to run (api/turnarounds.py), built nightly by
# scripts/build_turnarounds.py from the recorded days, so a journey can be
# estimated before its bus sets off (live_eta.from_previous_journey).
TURNAROUNDS_KEY = "turnarounds"
TURNAROUNDS_ARTIFACT = "turnarounds.json"


async def _turnarounds_doc() -> Optional[dict]:
    return _published_doc(TURNAROUNDS_KEY, lambda: _fetch_published(TURNAROUNDS_ARTIFACT, {"cells": {}}),
                          DIVERSIONS_TTL)


# The operators' own notices, collected hourly as facts and a link
# (api/operator_notices.py, scripts/collect_notices.py).
NOTICES_KEY = "operator_notices"
NOTICES_TTL = 3600
NOTICES_URL = os.environ.get("OPERATOR_NOTICES_URL", operator_notices.RELEASE_URL)


async def _fetch_operator_notices() -> dict:
    """The last hour's collected notices. Never raises: none is no notice."""
    try:
        async with httpx.AsyncClient(timeout=30, follow_redirects=True) as client:
            resp = await client.get(NOTICES_URL)
            resp.raise_for_status()
            doc = resp.json()
            return doc if isinstance(doc, dict) else {"notices": []}
    except Exception as exc:                       # noqa: BLE001 — a missing file is no notices
        log.warning("operator notices unavailable: %s", exc)
        return {"notices": []}


def _operator_notices_doc() -> Optional[dict]:
    """The cached collected notices; a miss starts a fetch where there is an
    event loop to run it, and returns None meanwhile."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return cache_get(NOTICES_KEY)
    return _published_doc(NOTICES_KEY, _fetch_operator_notices, NOTICES_TTL)


def _timetable_routes(tt) -> set:
    """{(operator, route)} the timetable holds, for keeping notices to this area."""
    key = id(tt)
    if _ROUTES_HERE.get("tt") != key:
        _ROUTES_HERE.update(tt=key, routes={(tt.noc_for_route(rid), (r.get("short_name") or "").upper())
                                             for rid, r in (getattr(tt, "routes", {}) or {}).items()})
    return _ROUTES_HERE["routes"]


_ROUTES_HERE: dict = {}


def _disruptions_now(state: Optional[dict]) -> list:
    """Notices in force or starting soon: ours first, then the operators'
    collected ones, then the feed's.

    Ours (data/disruptions.json) do not wait on the feed, so a closure still
    shows when BODS is down or has not been fetched yet.
    """
    now = datetime.now(timezone.utc)
    ours = sx.current(local_disruptions.as_situations(local_disruptions.load()), now)
    collected = sx.current(operator_notices.as_situations(
        operator_notices.here(_operator_notices_doc())), now)
    feed = sx.current(state.get("situations") or [], now) if state else []
    return ours + collected + feed


def _row_time(dep: dict, fallback: datetime) -> datetime:
    """When a row's bus reaches the stop: its estimate, else its timetable time,
    else (a row with no readable time) the moment of asking."""
    for key in ("expected_departure", "aimed_departure"):
        try:
            t = datetime.fromisoformat(dep.get(key) or "")
        except (TypeError, ValueError):
            continue
        return t if t.tzinfo else t.replace(tzinfo=UK_TZ)
    return fallback


def _not_calling(dep: dict) -> dict:
    row = {k: v for k, v in dep.items() if k not in ("expected_departure", "delay_seconds", "live_source")}
    return {**row, "status": "Not calling", "not_served": True}


def _apply_stop_closure(payload: dict, tt, stop_id: str) -> dict:
    """A stop no bus calls at says so, and stops promising departures.

    The timetable still lists them, and a live estimate would be worked out
    for a bus that is on a diversion two streets away. Rows stay, marked, so
    a reader sees which services normally stop here; the board carries where
    to go instead. Each row is judged at its own bus's time: a closure in
    force from 07:00 takes the 07:10 off a board read at 06:55.
    """
    now = datetime.now(timezone.utc)
    deps = payload.get("departures") or []
    times = [_row_time(d, now) for d in deps]
    closed = [bool(local_disruptions.stop_closed_to_all(tt, stop_id, t)) for t in times]
    if not any(closed) and not local_disruptions.stop_closed_to_all(tt, stop_id, now):
        return _apply_line_closures(payload, tt, stop_id, now)
    first = next((t for t, c in zip(times, closed) if c), now)
    key = f"closure:{stop_id}:{first.astimezone(UK_TZ):%Y%m%d%H}"
    closure = cache_get(key)
    if closure is None:
        closure = local_disruptions.closure_for(tt, stop_id, first)
        cache_set(key, closure, 600)
    if not closure:
        return payload
    rows = [_not_calling(d) if c else d for d, c in zip(deps, closed)]
    out = {**payload, "departures": rows, "stop_closure": closure}
    # Rows outside the stop's closed hours may still be off for their route.
    return _apply_line_closures(out, tt, stop_id, now) if not all(closed) else out


def _apply_line_closures(payload: dict, tt, stop_id: str, now: datetime) -> dict:
    """Some routes skip this stop, others still call: only their rows change.

    An entry naming lines (api/local_disruptions.py) keeps those routes off
    the stop, or a sub-entry only their journeys one way, or only in its hours. Those rows say Not
    served and lose any live estimate; every other row is left as it was, and
    the board says which routes, until when, and where they call instead.
    Each row is judged at its own bus's time, not the moment of asking.
    """
    deps = payload.get("departures") or []
    times = [_row_time(d, now) for d in deps]
    if not any(local_disruptions.line_closures_at(t, stop_id) for t in [now, *times]):
        return payload
    rows, first = [], None
    for dep, t in zip(deps, times):
        if dep.get("not_served"):
            rows.append(dep)
            continue
        trip_id = dep.get("_trip_id")
        closed = local_disruptions.closed_for(
            t, dep.get("operator") or "", dep.get("service") or "",
            (lambda tid=trip_id: [a for _s, a in tt.trip_stops_for(tid)]) if trip_id and tt is not None else None)
        if closed.get(stop_id) is None:
            rows.append(dep)
            continue
        first = first or t
        rows.append(_not_calling(dep))
    when = first or now
    key = f"line-closures:{stop_id}:{when.astimezone(UK_TZ):%Y%m%d%H}"
    notes = cache_get(key)
    if notes is None:
        notes = local_disruptions.line_closures_for(tt, stop_id, when) if tt is not None else []
        cache_set(key, notes, 600)
    # `line_closures_for` keeps only the sub-entries whose journeys call here.
    return {**payload, "departures": rows, **({"line_closures": notes} if notes else {})}


def _attach_disruptions(payload: dict, stop_id: str, disruptions: list, tt=None, route=None) -> dict:
    """Notices for this stop and its services, on the board and on each row.

    A notice cancelling single journeys marks just those rows Cancelled: the
    row whose journey starts when the notice says, on the same operator's
    line. The row stays, as a prediction's cancellation does, because a
    departure silently vanishing reads as "already gone".
    """
    if not disruptions:
        return payload
    rows = payload.get("departures") or []
    services = {(d.get("operator") or "", d.get("service") or "") for d in rows}
    # The stop's usual services too: an operator-wide notice (a strike) used
    # to vanish exactly when none of that operator's buses were left on the
    # board. A board filtered to one route keeps to that route.
    for h in payload.get("services_here") or []:
        if route is None or (h.get("service") == route[0] and (not route[1] or h.get("operator") == route[1])):
            services.add((h.get("operator") or "", h.get("service") or ""))
    here = sx.affecting(disruptions, stop_id=stop_id, services=services)
    if not here:
        return payload
    cancelled = {}
    for d in here:
        for op, line, origin in sx.cancelled_journeys([d]):
            cancelled.setdefault((_NOC_FAMILIES.get(op, op), line), []).append(
                (_parse_iso_datetime(origin), d["id"]))
    out = []
    for dep in rows:
        trip_id = dep.get("_trip_id")
        calls = ((lambda t=trip_id: [a for _s, a in tt.trip_stops_for(t)])
                 if trip_id and tt is not None else None)
        ids = [d["id"] for d in here
               if sx.row_matches(d, dep.get("operator") or "", dep.get("service") or "")
               and local_disruptions.sub_entry_applies(
                   d, dep.get("operator") or "", dep.get("service") or "", calls)]
        op = dep.get("operator") or ""
        called_off = cancelled.get((_NOC_FAMILIES.get(op, op), sx.service_key(dep.get("service") or "")))
        if called_off and tt is not None and dep.get("_trip_id"):
            start = _journey_origin(tt, dep)
            for when, sid in called_off:
                if start and when and abs((start - when).total_seconds()) <= 60:
                    dep = {**dep, "status": "Cancelled", "expected_departure": None,
                           "delay_seconds": None, "live_source": "disruption"}
                    ids.append(sid)
                    break
        out.append({**dep, "disruption_ids": ids} if ids else dep)
    # A sub-entry is about some journeys: on the board only if one is here.
    on_rows = {i for dep in out for i in dep.get("disruption_ids") or []}
    here = [d for d in here if not d.get("parent") or d["id"] in on_rows]
    return {**payload, "departures": out, **({"disruptions": here} if here else {})}


def _journey_origin(tt, dep: dict):
    """When a board row's journey leaves its first stop, as a moment."""
    calls = tt.trip_stops_for(dep["_trip_id"]) or []
    aimed = _parse_iso_datetime(dep.get("aimed_departure"))
    if not calls or calls[0][0] is None or aimed is None:
        return None
    return live_eta.place_on_day(calls[0][0], aimed)


async def _live_vehicles() -> list:
    """
    Live vehicles, trip-matched, from the one 15 s cache every caller shares.

    There is exactly one way in, so concurrent callers join the same fetch and
    the feed is asked at most once per 15 s whoever is asking. /api/vehicle and
    the gap monitor used to have a second way in that fetched on a cache miss
    and matched trips on the event loop, and with the monitor asking every
    minute that stalled the whole API for seconds at a time.
    """
    cached = await cache_single_flight_async("vehicles", _fetch_and_match_vehicles, 15)
    return cached["vehicles"]


async def _device_vehicles() -> tuple:
    """(vehicles, whether the feed answered), for the device API: a failed
    feed is said as such, not passed off as a road with no buses on it."""
    try:
        return await _live_vehicles(), True
    except Exception as exc:                            # noqa: BLE001
        log.warning("Live vehicle fetch failed (device API): %s", exc)
        return [], False


async def _get_vehicles_or_empty() -> list:
    """
    `_live_vehicles`, for callers that can do without: never raises, and an
    unreachable feed is an empty list.
    """
    try:
        return await _live_vehicles()
    except HTTPException:
        return []
    except Exception as exc:
        log.warning("Live vehicle fetch failed: %s", exc)
        return []


async def _fetch_nextbuses(stop_id: str) -> Optional[list]:
    """
    GET live departures from Transport API for a single stop.

    Returns:
      list  — parsed predictions, possibly empty (no live data for this stop)
      None  — network / HTTP / JSON error; caller should show "upstream" notice

    Does NOT handle caching or quota — that is the caller's responsibility.
    """
    if NEXTBUSES_MODE == "siri":
        return await _fetch_nextbuses_siri(stop_id)
    # One path segment, whatever reaches here: a "/" or ".." in the id must
    # not be able to choose a different TransportAPI address.
    url = f"{NEXTBUSES_BASE_URL}/{quote(stop_id, safe='')}/live.json"
    try:
        async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
            resp = await client.get(
                url,
                params={
                    "app_id":    NEXTBUSES_APP_ID,
                    "app_key":   NEXTBUSES_APP_KEY,
                    "group":     "no",
                    "nextbuses": "yes",
                },
            )
        resp.raise_for_status()
        return _parse_transportapi_json(resp.json())
    except Exception as exc:
        log.warning("Transport API request failed for stop %s: %s", stop_id, _upstream_failure(exc))
        return None


def _siri_sm_request(stop_id: str, now: Optional[datetime] = None) -> str:
    """The SIRI-SM ServiceRequest for one stop's next two hours, as TransportAPI documents it."""
    stamp = (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    from xml.sax.saxutils import escape
    return (
        '<Siri xmlns="http://www.siri.org.uk/" version="1.0"><ServiceRequest>'
        f"<RequestTimestamp>{stamp}</RequestTimestamp>"
        "<RequestorRef>adur-worthing-bus</RequestorRef>"
        '<StopMonitoringRequest version="1.0">'
        f"<RequestTimestamp>{stamp}</RequestTimestamp>"
        f"<MessageIdentifier>{escape(stop_id)}-{int(time.time())}</MessageIdentifier>"
        f"<MonitoringRef>{escape(stop_id)}</MonitoringRef>"
        "<MaximumStopVisits>30</MaximumStopVisits>"
        "<PreviewInterval>PT2H</PreviewInterval>"
        "</StopMonitoringRequest></ServiceRequest></Siri>")


async def _fetch_nextbuses_siri(stop_id: str) -> Optional[list]:
    """POST a SIRI-SM request to NextBuses for one stop. Same contract as _fetch_nextbuses."""
    try:
        async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
            resp = await client.post(
                NEXTBUSES_SIRI_URL,
                params={"app_id": NEXTBUSES_APP_ID, "app_key": NEXTBUSES_APP_KEY},
                content=_siri_sm_request(stop_id).encode("utf-8"),
                headers={"Content-Type": "application/xml", "Accept": "application/xml"},
            )
        resp.raise_for_status()
        return _parse_siri_sm(resp.content)
    except Exception as exc:
        log.warning("NextBuses SIRI-SM request failed for stop %s: %s", stop_id, _upstream_failure(exc))
        return None


def _parse_siri_sm(payload: bytes) -> list:
    """SIRI-SM MonitoredStopVisits as the same prediction dicts as the REST parser.

    Adds what the REST response cannot say: which operator runs the departure,
    which vehicle is working it, whether it is cancelled, and whether the time
    is monitored at all. Namespace-agnostic, because producers disagree about
    which SIRI namespace URI to use. Raises on a document that is not XML, so
    the caller reports an upstream failure rather than an empty stop.
    """
    root = ET.fromstring(payload)

    def local(tag):
        return tag.rsplit("}", 1)[-1]

    def first(el, name):
        for c in el.iter():
            if local(c.tag) == name and c.text and c.text.strip():
                return c.text.strip()
        return ""

    def to_local(value):
        dt = _parse_iso_datetime(value)
        return dt.astimezone(UK_TZ).isoformat() if dt else None

    predictions = []
    for visit in root.iter():
        if local(visit.tag) != "MonitoredStopVisit":
            continue
        service = first(visit, "PublishedLineName") or first(visit, "LineRef")
        aimed = to_local(first(visit, "AimedDepartureTime") or first(visit, "AimedArrivalTime"))
        if not service or aimed is None:
            continue
        status = (first(visit, "DepartureStatus") or first(visit, "ArrivalStatus")).lower()
        cancelled = status == "cancelled"
        # Monitored=false means no vehicle is being tracked for this journey:
        # any "expected" time is the timetable repeated, and passing it on
        # would put a live dot on a guess.
        monitored = first(visit, "Monitored").lower() != "false"
        predictions.append({
            "service":    service,
            "aimed":      aimed,
            "expected":   None if (cancelled or not monitored) else to_local(
                first(visit, "ExpectedDepartureTime") or first(visit, "ExpectedArrivalTime")),
            "direction":  first(visit, "DirectionName") or first(visit, "DestinationName"),
            "operator":   first(visit, "OperatorRef"),
            "vehicle_ref": first(visit, "VehicleRef"),
            "cancelled":  cancelled,
            "monitored":  monitored,
        })
    return predictions


def _parse_transportapi_json(data: dict) -> list:
    """
    Parse a Transport API /live.json response into prediction dicts.
    Each dict: {service, aimed (ISO str), expected (ISO str | None)}.
    Times in the response are "HH:MM" local UK time (possibly "24:xx"
    for past-midnight services); these are converted to ISO 8601.
    """
    predictions = []
    for dep in data.get("departures", {}).get("all", []):
        service = (dep.get("line_name") or dep.get("line") or "").strip()
        if not service:
            continue
        aimed_iso = _hhmm_to_iso(dep.get("date"), dep.get("aimed_departure_time"))
        if aimed_iso is None:
            continue
        exp_iso   = _hhmm_to_iso(dep.get("date"), dep.get("expected_departure_time"))
        direction = (dep.get("direction") or dep.get("dir") or "").strip()
        predictions.append({
            "service":   service,
            "aimed":     aimed_iso,
            "expected":  exp_iso,
            "direction": direction,
        })
    return predictions


# Operators that publish under more than one code for the same buses.
_NOC_FAMILIES = {"SCSC": "SCSO", "CMPA": "COMT"}


def _same_operator(a: Optional[str], b: Optional[str]) -> bool:
    """True unless both sides name an operator and they differ."""
    if not a or not b:
        return True
    return _NOC_FAMILIES.get(a, a) == _NOC_FAMILIES.get(b, b)


def _transportapi_to_departures(predictions: list) -> list:
    """
    Convert Transport API prediction dicts into our departure row format.
    Used when the GTFS timetable has no data for a stop — Transport API
    becomes the sole source of both scheduled and live times.
    """
    now_utc    = datetime.now(timezone.utc)
    departures = []
    for pred in predictions:
        aimed_dt = _parse_iso_datetime(pred.get("aimed"))
        if aimed_dt is None:
            continue
        if (aimed_dt - now_utc).total_seconds() < -30:
            continue   # already departed
        dep = {
            "service":         pred.get("service", "?"),
            "destination":     (pred.get("direction") or "").replace("_", " "),
            "aimed_departure": aimed_dt.isoformat(),
            "status":          "Scheduled",
        }
        if pred.get("operator"):
            dep["operator"] = pred["operator"]
        if pred.get("vehicle_ref"):
            dep["vehicle_ref"] = pred["vehicle_ref"]
        if pred.get("cancelled"):
            dep["status"] = "Cancelled"
            departures.append(dep)
            continue
        exp_dt = _parse_iso_datetime(pred.get("expected"))
        if exp_dt is not None:
            delay              = int((exp_dt - aimed_dt).total_seconds())
            dep["expected_departure"] = exp_dt.isoformat()
            dep["delay_seconds"]      = delay
            dep["status"]             = _delay_to_status(delay)
        departures.append(dep)
    return sorted(departures, key=_aimed_key)


def _hhmm_to_iso(date_str: Optional[str], time_str: Optional[str]) -> Optional[str]:
    """
    Convert a Transport API date "YYYY-MM-DD" and time "HH:MM" (which may
    use hours >= 24 for past-midnight services) into a timezone-aware ISO
    8601 string using the UK local timezone.
    """
    if not date_str or not time_str:
        return None
    try:
        h, m    = time_str.split(":")
        hours   = int(h)
        mins    = int(m)
        base    = date.fromisoformat(date_str) + timedelta(days=hours // 24)
        dt      = datetime(base.year, base.month, base.day,
                           hours % 24, mins, tzinfo=UK_TZ)
        return dt.isoformat()
    except (ValueError, IndexError, TypeError, AttributeError):
        return None


async def _nextbuses_predictions(stop_id: str) -> dict:
    """One quota-counted attempt per stop, with bounded failure backoff."""
    async def produce():
        cached = cache_get(f"nb:{stop_id}")
        if cached is not None:
            return {"predictions": cached}
        failed = cache_get(f"nb-failure:{stop_id}")
        if failed is not None:
            return failed
        _nb_quota_rollover()
        if _nb_quota["count"] >= NEXTBUSES_DAILY_LIMIT:
            return {"reason": "quota"}
        _nb_quota_bump(1)
        result = await _fetch_nextbuses(stop_id)
        if result is None:
            failure = {"reason": "upstream"}
            cache_set(f"nb-failure:{stop_id}", failure, 30)
            return failure
        cache_set(f"nb:{stop_id}", result, NEXTBUSES_CACHE_TTL)
        # Fresh, so the prediction log keeps it; a cached answer is not news.
        return {"predictions": result, "fetched_at": int(time.time())}
    return await cache_single_flight_async(f"nb-flight:{stop_id}", produce, 0)


async def _apply_live_overlay(base: dict, stop_id: str) -> dict:
    """
    Overlay real-time departure predictions from Traveline NextBuses onto
    a scheduled departures payload.

    Returns the base payload (scheduled only) when:
    - No NextBuses API key is configured (feature not yet enabled)
    - Next departure is more than NEXTBUSES_SKIP_THRESHOLD_SEC away
    - The daily quota is exhausted
    - NextBuses returns an upstream error or no predictions

    A `live` bool and `live_reason` string are added when live data is
    expected but unavailable, so the frontend can show a subtle notice.
    No flag is added when the feature is simply not configured yet.
    """
    departures = base.get("departures") or []
    if not NEXTBUSES_APP_ID or not NEXTBUSES_APP_KEY:
        return base

    # ── PATH A: timetable empty — use Transport API as sole source ────────
    if not departures:
        result = await _nextbuses_predictions(stop_id)
        if "reason" in result:
            return {**base, "live": False, "live_reason": result["reason"]}
        cached_preds = result["predictions"]
        if not cached_preds:
            return base
        ta_deps = _transportapi_to_departures(cached_preds)
        return {**base, "departures": ta_deps, "live": bool(
            any(d.get("expected_departure") for d in ta_deps)
        )}

    # ── PATH B: timetable has data — overlay Transport API live times ──────
    # Skip-if-far: don't call Transport API when next departure is > threshold away.
    # No banner — this is normal expected behaviour, not a degradation.
    try:
        first_aimed = _parse_iso_datetime(departures[0].get("aimed_departure"))
        if first_aimed:
            gap = (first_aimed - datetime.now(timezone.utc)).total_seconds()
            if gap > NEXTBUSES_SKIP_THRESHOLD_SEC:
                return {**base, "live": False, "live_reason": "too_far"}
    except Exception:
        pass

    # Cache hits never count against quota — check before the quota gate.
    result = await _nextbuses_predictions(stop_id)
    if "reason" in result:
        return {**base, "live": False, "live_reason": result["reason"]}
    predictions = result["predictions"]
    if not predictions:
        return {**base, "live": False, "live_reason": "no_coverage"}

    # Merge predictions onto scheduled departures by service + aimed time.
    overlaid = []
    matched  = 0
    # Each fresh match, to be scored beside our own estimates (api/prediction_log.py).
    fetched_at = result.get("fetched_at")
    logged: list = []
    for dep in departures:
        new      = dict(dep)
        svc      = dep.get("service") or ""
        aimed_dt = _parse_iso_datetime(dep.get("aimed_departure"))
        if aimed_dt is None:
            overlaid.append(new)
            continue

        svc_keys = _svc_variants(svc)

        best       = None
        best_delta = None
        for pred in predictions:
            if pred.get("service") not in svc_keys:
                continue
            # SIRI-SM names the operator. Two operators can run the same
            # number past one stop, and a prediction for one is not about
            # the other's bus.
            if not _same_operator(pred.get("operator"), dep.get("operator")):
                continue
            pred_aimed = _parse_iso_datetime(pred.get("aimed"))
            if pred_aimed is None:
                continue
            delta = abs((pred_aimed - aimed_dt).total_seconds())
            if best_delta is None or delta < best_delta:
                best       = pred
                best_delta = delta

        if best is None or best_delta is None or best_delta > 300:
            overlaid.append(new)
            continue

        if best.get("vehicle_ref"):
            new["vehicle_ref"] = best["vehicle_ref"]
        if best.get("cancelled"):
            # The operator says this one is not running. The row stays, marked,
            # because a departure silently vanishing reads as "already gone".
            new["status"]      = "Cancelled"
            new["live_source"] = "prediction"
            matched += 1
            overlaid.append(new)
            if fetched_at:
                logged.append(prediction_log.row(stop_id, dep.get("_trip_id"), dep.get("aimed_departure"),
                                                 None, True, fetched_at))
            continue

        expected_dt = _parse_iso_datetime(best.get("expected"))
        if expected_dt is None:
            overlaid.append(new)
            continue
        if fetched_at:
            logged.append(prediction_log.row(stop_id, dep.get("_trip_id"), dep.get("aimed_departure"),
                                             expected_dt.isoformat(), False, fetched_at))

        # Lateness is measured against the timetable the prediction was made
        # from. When TransportAPI's and ours disagree by more than a minute, a
        # prediction that only repeats its own time says nothing about the bus
        # (21 October 2026: ours had the 700 five minutes late east of
        # Worthing, and the board called every one of them early).
        delay = int((expected_dt - aimed_dt).total_seconds())
        pred_aimed = _parse_iso_datetime(best.get("aimed"))
        if pred_aimed is not None and abs((pred_aimed - aimed_dt).total_seconds()) > 60:
            delay = int((expected_dt - pred_aimed).total_seconds())
            if delay == 0:
                overlaid.append(new)
                continue

        new["expected_departure"] = expected_dt.isoformat()
        new["delay_seconds"]      = delay
        new["status"]             = _delay_to_status(delay)
        new["live_source"]        = "prediction"
        matched += 1
        overlaid.append(new)

    log.info("NextBuses overlay %s: matched %d/%d departures", stop_id, matched, len(departures))
    if logged:
        prediction_log.record(logged)
        if prediction_log.due():
            task = asyncio.create_task(prediction_log.flush())
            _background_tasks.add(task)
            task.add_done_callback(_background_tasks.discard)

    # Append Transport API departures for services not in the timetable at all.
    # e.g. a stop served by both 700 (in GTFS) and 2 (not in GTFS) should show both.
    timetable_svcs = set()
    for svc in [dep.get("service") or "" for dep in departures] + list(base.get("_services") or []):
        timetable_svcs.update(_svc_variants(svc))

    extra_preds = [p for p in predictions
                   if p.get("service") not in timetable_svcs]
    if extra_preds:
        extra_deps = _transportapi_to_departures(extra_preds)
        overlaid.extend(extra_deps)
        overlaid.sort(key=_aimed_key)
        log.info("NextBuses overlay %s: added %d extra-service departures", stop_id, len(extra_deps))

    return {**base, "departures": overlaid, "live": True}


def _build_prediction_index(vehicles: list) -> dict:
    """
    Build a lookup keyed on (stop_id, service_ref) → list of calls,
    each call being {aimed: datetime|None, expected: datetime|None}.
    Prefers *departure* times; falls back to *arrival* times if the
    feed only publishes those.
    """
    index: dict = {}
    for v in vehicles:
        svc = v.get("service_ref")
        if not svc:
            continue
        for c in v.get("calls") or []:
            stop_id = c.get("stop_id")
            if not stop_id:
                continue
            aimed_dt    = _parse_iso_datetime(
                c.get("aimed_departure") or c.get("aimed_arrival"))
            expected_dt = _parse_iso_datetime(
                c.get("expected_departure") or c.get("expected_arrival"))
            if aimed_dt is None and expected_dt is None:
                continue
            index.setdefault((stop_id, svc), []).append({
                "aimed":    aimed_dt,
                "expected": expected_dt,
            })
    return index


def _delay_to_status(delay_secs: int) -> str:
    """Map a delay at a stop to a human-readable status string.

    On time is from a minute early to two minutes late: RTIG's terminology
    guide (RTIGT035-1.0, "On Time") for a time at a stop, which is what every
    board row is. Punctuality evidence keeps the Traffic Commissioners' window.
    """
    if -60 <= delay_secs <= 120:
        return "On time"
    if delay_secs < 0:
        return "Early"
    return "Late"


# ── Trip matcher & enrichment ─────────────────────────────────
# How far off its declared timetable a bus must claim to be before a heading
# that contradicts the declaration is allowed to overturn it.
DECLARATION_DOUBT_SECS = 15 * 60
# ...and how close to its nearest stop the bus must be, so that it is on the
# declared journey's road rather than on a diversion.
DECLARATION_DOUBT_KM = 0.1


def _attach_declared_journeys(vehicles: list, tt: Timetable,
                              now_local: Optional[datetime] = None,
                              move_outlived: bool = False) -> None:
    """Use the journey the feed names, where it names one we hold.

    Attaches `trip_id`, `trip_headsign` and `lateness_secs` — the last being
    the thing no amount of inference gives honestly: how late this bus is
    against its own timetable, measured at the stop it is nearest.

    `trip_source` records which it was, because "the 14:22, four minutes late"
    and "probably the 14:22" are different claims and the map should not make
    the second sound like the first.

    GTFS-RT's id first ("feed"). Where it gives none we hold, SIRI-VM's line,
    first stop and scheduled start, when they fit exactly one journey
    ("feed_start"). Both are the operator's statement; inference is ours.

    `now_local` is for replaying a recorded minute
    (scripts/score_served_estimates.py); live, it is the clock.
    """
    now_local = now_local or datetime.now(UK_TZ)
    for v in vehicles:
        trip_id = v.get("declared_trip_id")
        if tt.trips.get(trip_id or ""):
            _attach_journey(v, tt, trip_id, "feed", now_local)
    for v, trip_id in _journeys_by_start(vehicles, tt):
        _attach_journey(v, tt, trip_id, "feed_start", now_local)
        # The map finds the bus on a board row's journey by this.
        if v.get("trip_source") == "feed_start":
            v["declared_trip_id"] = trip_id
    if move_outlived:
        _move_outlived_declarations(vehicles, tt, now_local)


# A claim this far behind, with the route's next journey due where the bus is
# and claimed by no bus, has outlived its journey.
OUTLIVED_SECS = 40 * 60


def _move_outlived_declarations(vehicles: list, tt: Timetable, now_local: datetime) -> None:
    """Move a bus off a journey it has outlived, onto the one it is driving.

    A ticket machine can go on naming a journey after the next one has begun.
    On 1 November 2026 Brighton & Hove's 212 named the 17:42 route 20 at 19:20,
    at Open Market, where the 19:03 was due: the board showed it 77 minutes
    late on a journey long over, and its real journey again below, unclaimed.
    The heading rule in `_attach_journey` cannot see this, since both journeys
    go the same way down the same road.

    Moved only when all of these hold: the claim has the bus OUTLIVED_SECS or
    more behind; another journey of the same route is due where the bus is,
    within the matcher's window; and no bus claims that one. A bus really that
    late, with the next journey's bus missing, is moved too, and then shows
    as the one bus coming at that place and time, which it is. Live views
    only (`move_outlived`): the nightly figures keep the operator's claim.
    """
    taken = {v.get("trip_id") for v in vehicles if v.get("trip_source") in trip_match.DECLARED_SOURCES}
    for v in vehicles:
        if v.get("trip_source") not in ("feed", "feed_start"):
            continue
        if (v.get("lateness_secs") or 0) < OUTLIVED_SECS:
            continue
        better = _journey_due_here(v, tt, now_local, taken)
        if not better:
            continue
        old = v["trip_id"]
        taken.discard(old)
        taken.add(better)
        _attach_journey(v, tt, better, "feed_moved", now_local)
        if v.get("trip_source") != "feed_moved":
            continue      # the heading rule refused the new journey too
        v["outlived_trip_id"] = old
        v["declared_trip_id"] = better     # the map finds the bus on the board row by this
        v.setdefault("identity_flags", []).append("declared_journey_outlived")


def _journey_due_here(v: dict, tt: Timetable, now_local: datetime, taken: set) -> Optional[str]:
    """The journey of the bus's own route that has it about on time where it
    is now, among those no bus claims; None when there is none."""
    route_id = (tt.trips.get(v.get("trip_id") or "") or {}).get("route_id")
    if not route_id:
        return None
    reported = _parse_iso_datetime(v.get("recorded_at"))
    at = (reported.astimezone(UK_TZ) if reported else (now_local or datetime.now(UK_TZ)))
    best, best_off = None, None
    for trip_id, trip in tt.trips.items():
        if trip.get("route_id") != route_id or trip_id == v.get("trip_id") or trip_id in taken:
            continue
        calls = [(secs, atco) for secs, atco in tt.trip_stops_for(trip_id) if secs is not None]
        if len(calls) < 2:
            continue
        idx = trip_match.nearest_call(tt, {"calls": calls}, v.get("latitude"), v.get("longitude"))
        if idx is None:
            continue
        stop = tt.stops.get(calls[idx][1]) or {}
        if stop.get("lat") is None or trip_match.km(v["latitude"], v["longitude"],
                                                     stop["lat"], stop["lon"]) > DECLARATION_DOUBT_KM:
            continue
        due = trip_match.scheduled_at_position(tt, calls, idx, v)
        for offset in (-1, 0, 1):
            day = at.date() + timedelta(days=offset)
            off = at.timestamp() - (trip_match._service_origin(day) + due)
            if not (-trip_match.EARLY_TOLERANCE_SECS <= off <= trip_match.MATCH_TOLERANCE_SECS):
                continue
            if not tt.runs_on(trip.get("service_id", ""), day):
                continue
            if best_off is None or abs(off) < best_off:
                best, best_off = trip_id, abs(off)
    return best


def _journeys_by_start(vehicles: list, tt: Timetable) -> list:
    """`(vehicle, trip id)` for buses SIRI-VM names a journey for, by start.

    Only buses no id placed, and only journeys no other bus claims: a journey
    named by two buses, or already named by id, is believed for neither, as
    the nightly processor does with two buses declaring one id. See
    `trip_match.journey_by_start` for why this exists.
    """
    taken = {v["trip_id"] for v in vehicles if v.get("trip_source") == "feed"}
    named: dict = {}
    for v in vehicles:
        if v.get("trip_source") or "declared_journey_contradicted_by_heading" in (
                v.get("identity_flags") or []):
            continue
        start = _parse_iso_datetime(v.get("origin_aimed_departure"))
        trip_id = trip_match.journey_by_start(
            tt, v.get("operator_ref"), v.get("service_ref"), v.get("origin_ref"), start)
        if trip_id and trip_id not in taken:
            named.setdefault(trip_id, []).append(v)
    out = []
    for trip_id, buses in named.items():
        if len(buses) == 1:
            out.append((buses[0], trip_id))
            continue
        for v in buses:
            v.setdefault("identity_flags", []).append("conflicting_declared_vehicles")
    return out


def _attach_journey(v: dict, tt: Timetable, trip_id: str, source: str,
                    now_local: datetime) -> None:
    """Put one bus on the journey it named, `source` saying how it named it."""
    trip = tt.trips[trip_id]
    v["trip_id"] = trip_id
    v["trip_headsign"] = trip.get("headsign", "")
    v["trip_source"] = source
    calls = [(secs, atco) for secs, atco in tt.trip_stops_for(trip_id)
             if secs is not None]
    if not calls:
        return
    v["journey_start"] = _secs_to_hhmm(calls[0][0])
    inst = {"calls": calls}
    idx = trip_match.nearest_call(tt, inst, v.get("latitude"), v.get("longitude"))
    if idx is None:
        return
    # Measured on the bus's own clock, not ours. The feed runs a median
    # 186 seconds behind — three quarters of reports over a minute stale,
    # half over three minutes — so comparing the timetable against the
    # moment we happened to ask added our latency to every bus's lateness,
    # against DfT bands one and six minutes wide. The bus is where it said
    # it was when it said so, and that is the moment to judge.
    reported = _parse_iso_datetime(v.get("recorded_at"))
    at_local = reported.astimezone(UK_TZ) if reported else now_local
    # Against where the timetable has the bus at this point on the road,
    # between the stops either side, not against the nearest stop's time.
    # GTFS writes past-midnight times as 24:xx and beyond, so a night bus
    # is compared on the same clock as the one it is running against.
    due = trip_match.scheduled_at_position(tt, calls, idx, v)
    scheduled = live_eta.place_on_day(due, at_local)
    v['service_origin_epoch'] = scheduled.timestamp() - due
    lateness = round(at_local.timestamp() - scheduled.timestamp())
    # A declaration can outlive its journey. On a loop such as the N48 the
    # ticket machine went on naming the 01:45 outbound while the bus drove
    # the 02:02 return, past the same stop the other way, and the map
    # called an on-time bus 44 minutes late. A bus travelling against the
    # declared journey's direction, by a margin the declaration would need
    # a long delay to explain, is not on it: drop the claim and let
    # inference place it, as for a bus that declared nothing.
    #
    # Both conditions, because either alone misfires: headings are noisy
    # at a stop and on a bend, and buses really do run very late. Not at
    # either end, where a bus on the stand or turning round points
    # anywhere. Feeds send 0 for "no heading", so 0 is not a heading.
    heading = v.get("bearing") or None
    # And only on the route. A stale declaration has the bus driving the
    # declared road the wrong way; a diversion has it off the road
    # altogether, where its heading says nothing about the journey. The
    # Western Road closure (28 Sep 2026) had a 5B 650 m off its route,
    # 21 minutes late and truly on the journey it named.
    stop = tt.stops.get(calls[idx][1]) or {}
    on_route = (stop.get("lat") is not None and v.get("latitude") is not None
                and trip_match.km(v["latitude"], v["longitude"],
                                  stop["lat"], stop["lon"]) <= DECLARATION_DOUBT_KM)
    if (abs(lateness) >= DECLARATION_DOUBT_SECS and heading is not None
            and on_route and 0 < idx < len(calls) - 1
            and not trip_match.heading_agrees(tt, calls, idx, heading)):
        for key in ("trip_id", "trip_headsign", "trip_source", "journey_start", "service_origin_epoch"):
            v.pop(key, None)
        v.setdefault("identity_flags", []).append("declared_journey_contradicted_by_heading")
        return
    # Early at the first stop and not yet pulled away: the bus is on the
    # stand waiting for its time, not running early. The N48 sat at Old
    # Steine "10 minutes early" for its 02:45. It leaves on time, so
    # that is the lateness to carry forward, and the map says when.
    waiting = (idx == 0 and lateness < 0
               and not trip_match.past_pole(tt, v, calls, 0))
    v["waiting_to_start"] = waiting
    # The same at any timing point along the way: drivers must not leave
    # one early, so a bus stood at one before its time will leave on it.
    tps = (list(tt.timepoints_by_call(trip_id) or [])
           if hasattr(tt, "timepoints_by_call") else [])
    held = (lateness < 0 and len(tps) == len(calls)
            and trip_match.waiting_at_timing_point(tt, calls, idx, v, tps))
    v["lateness_secs"] = 0 if (waiting or held) else lateness
    # How old the claim is. A reader looking at a dot on a map assumes it
    # is now; often it is three minutes ago, and on a stale report that is
    # the difference between "on time" and "late". Published so the map can
    # hedge rather than quietly assert.
    v["report_age_secs"] = (
        max(0, round((now_local - reported).total_seconds())) if reported else None)
    # Near a stop no bus calls at, the bus is on a diversion around it:
    # "near Brunswick Place" said of a bus two streets away on Lansdowne
    # Road points a reader at the one place it will not stop.
    closed = local_disruptions.closed_for(
        datetime.now(timezone.utc), v.get("operator_ref") or "", v.get("service_ref") or "",
        lambda: [atco for _secs, atco in calls])
    if calls[idx][1] in closed:
        v["nearest_stop_name"] = ""
        v["on_diversion"] = True
    else:
        v["nearest_stop_name"] = (tt.stops.get(calls[idx][1]) or {}).get("name", "")


def _enrich_vehicles_with_trip_match(vehicles: list, tt: Timetable) -> None:
    """
    For each live vehicle, attempt to find the scheduled GTFS trip it
    is currently running. When a match is found, attach `trip_id` and
    `trip_headsign` to the vehicle dict in place.

    Strategy 1 (preferred): if the vehicle has MonitoredCall data, match
    on (service, next_stop_id, aimed_time).

    Strategy 2 (fallback): match on (service, origin_ref, destination_ref)
    from the SIRI-VM journey, picking the trip whose scheduled start
    is closest to the current time. This works even when operators don't
    publish MonitoredCall/OnwardCall blocks.
    """
    if not vehicles or not tt.ok():
        return

    # What the feed states, before anything we infer. GTFS-RT names the
    # journey; the two strategies below exist because SIRI-VM does not, and
    # they are guesses by comparison — measured at about 80% on this feed.
    # Live, a claim the bus has long outlived moves to the journey it drives.
    _attach_declared_journeys(vehicles, tt, move_outlived=True)

    now_local = datetime.now(UK_TZ)
    now_secs  = (now_local.hour * 3600
                 + now_local.minute * 60
                 + now_local.second)
    today     = now_local.date()
    dow       = today.weekday()
    today_str = today.strftime("%Y%m%d")
    calendar       = tt.calendar
    calendar_dates = tt.calendar_dates
    trips          = tt.trips
    stops          = tt.stops

    matched_n = 0
    # Buses whose journey the feed named are already answered for.
    vehicles = [v for v in vehicles if v.get("trip_source") not in trip_match.DECLARED_SOURCES]
    if not vehicles:
        return
    for v in vehicles:
        svc = v.get("service_ref") or ""
        if not svc:
            continue
        operator = v.get("operator_ref") or ""

        # ── Strategy 1: MonitoredCall-based matching ──
        calls = v.get("calls") or []
        if calls:
            next_call = calls[0]
            next_stop = next_call.get("stop_id")
            aimed_iso = (next_call.get("aimed_departure")
                         or next_call.get("aimed_arrival"))
            aimed_dt  = _parse_iso_datetime(aimed_iso)
            if next_stop and aimed_dt is not None:
                aimed_local = aimed_dt.astimezone(UK_TZ)
                aimed_secs  = (aimed_local.hour * 3600
                               + aimed_local.minute * 60
                               + aimed_local.second)
                match = _match_by_stop(
                    svc, next_stop, aimed_secs, tt,
                    today, today_str, dow, calendar, calendar_dates, 120, operator)
                if match:
                    v["trip_id"]       = match
                    v["trip_headsign"] = trips.get(match, {}).get("headsign") or None
                    matched_n += 1
                    continue

        # ── Strategy 2: service + direction + time-of-day matching ──
        # Without MonitoredCall data, match on service name. Direction
        # (SIRI-VM destination vs trip headsign / last stop name) is used
        # as a primary filter — not just a tiebreaker — so a bus mid-route
        # on a frequent bidirectional corridor isn't matched to a freshly-
        # starting trip in the opposite direction.
        svc_set = _svc_variants(svc)
        dest_name = (v.get("destination") or "").replace("_", " ").lower()
        best_trip      = None   # overall closest (fallback)
        best_delta     = None
        best_dir_trip  = None   # closest with direction match
        best_dir_delta = None

        for svc_key in svc_set:
            if not svc_key:
                continue
            for trip_id, first_stop, last_stop, first_secs in tt.service_endpoints(svc_key):
                trip = trips.get(trip_id, {})
                if not _operator_runs(tt, operator, trip):
                    continue
                if not _runs_today(trip.get("service_id", ""), today,
                                   today_str, dow, calendar, calendar_dates):
                    continue
                delta = abs(first_secs - now_secs)
                if delta > 43200:
                    delta = 86400 - delta

                # Track overall best regardless of direction (fallback)
                if best_delta is None or delta < best_delta:
                    best_trip  = trip_id
                    best_delta = delta

                # Direction filter: destination must overlap with headsign
                # or the name of the last stop in the trip.
                if dest_name:
                    headsign  = (trip.get("headsign") or "").lower()
                    last_name = (stops.get(last_stop, {}).get("name") or "").lower()
                    dir_match = (dest_name in headsign
                                 or dest_name in last_name
                                 or (headsign and headsign in dest_name)
                                 or (last_name and last_name in dest_name))
                    if dir_match and (best_dir_delta is None
                                      or delta < best_dir_delta):
                        best_dir_trip  = trip_id
                        best_dir_delta = delta

        # Prefer direction-matched trip; fall back to overall best when
        # no direction match was found (unknown / ambiguous destination).
        chosen       = best_dir_trip  if best_dir_trip  is not None else best_trip
        chosen_delta = best_dir_delta if best_dir_trip  is not None else best_delta

        if chosen is not None and chosen_delta is not None and chosen_delta <= 7200:
            v["trip_id"]       = chosen
            v["trip_headsign"] = trips.get(chosen, {}).get("headsign") or None
            matched_n += 1

    if vehicles:
        log.info("Trip match: %d/%d vehicles linked to a GTFS trip",
                 matched_n, len(vehicles))


def _operator_runs(tt: Timetable, operator: Optional[str], trip: dict) -> bool:
    """A guessed journey must be the bus's own operator's. "025" is read as
    "25" because feeds drop the zero, so a National Express 025 coach was
    matched to a Brighton & Hove 25 and shown its stops (3 November 2026)."""
    noc = tt.noc_for_route(trip.get("route_id", "")) if hasattr(tt, "noc_for_route") else ""
    return _same_operator(operator, noc)


def _match_by_stop(svc, stop_id, aimed_secs, tt: Timetable,
                   today, today_str, dow, calendar, calendar_dates,
                   max_delta, operator: str = ""):
    """Try to match a vehicle to a trip via a stop_id and aimed time."""
    svc_set = _svc_variants(svc)
    entries = tt.stop_times_for(stop_id)
    best_trip  = None
    best_delta = None
    for dep_secs, trip_id in entries:
        trip  = tt.trips.get(trip_id, {})
        route = tt.routes.get(trip.get("route_id", ""), {})
        short_name = route.get("short_name", "")
        if not (_svc_variants(short_name) & svc_set):
            continue
        if not _operator_runs(tt, operator, trip):
            continue
        if not _runs_today(trip.get("service_id", ""), today, today_str,
                           dow, calendar, calendar_dates):
            continue
        delta = abs(dep_secs - aimed_secs)
        if delta > 43200:
            delta = 86400 - delta
        if best_delta is None or delta < best_delta:
            best_trip  = trip_id
            best_delta = delta
    if best_trip and best_delta is not None and best_delta <= max_delta:
        return best_trip
    return None


def _atco_match(ref: str, stop_id: str) -> bool:
    """Check if a SIRI-VM stop ref matches a GTFS stop_id, allowing
    for ATCO prefix differences (4400 vs 1490 vs 1400)."""
    if not ref or not stop_id:
        return False
    if ref == stop_id:
        return True
    if len(ref) >= 4 and len(stop_id) >= 4 and ref[4:] == stop_id[4:]:
        return True
    return False


def _haversine_sq(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Approximate squared distance in km² — fast, sufficient for closest-stop ranking."""
    dlat = (lat2 - lat1) * 111.0
    dlon = (lon2 - lon1) * 111.0 * math.cos(math.radians((lat1 + lat2) / 2))
    return dlat * dlat + dlon * dlon


def _best_trip_for_vehicle(vehicle: dict, tt: Timetable):
    """Position+time aware trip match for a single vehicle.

    The bulk `_enrich_vehicles_with_trip_match` picks the trip whose *start*
    time is closest to now — cheap, and fine for headsigns. But for a bus
    mid-route on a frequent corridor it systematically prefers a *fresher*
    departure of the same route, so the upcoming-stop times read 30–60 min
    late (the GPS-nearest stop maps to a later trip's schedule).

    Here we instead score each candidate trip by how closely the schedule
    puts a bus at THIS vehicle's current location at NOW: take the trip's
    stop nearest the vehicle, and compare that stop's scheduled time to the
    current time. The correct trip scores ≈ 0 (only the bus's real delay);
    a fresher trip scores +30–60 min. Returns the best direction-matched
    trip, or None if nothing maps to within ~25 min (caller then falls back
    to the cheap match). Runs only for the one clicked vehicle, so the extra
    per-trip stop scans are affordable.
    """
    if not tt.ok():
        return None
    svc = vehicle.get("service_ref") or ""
    vlat = vehicle.get("latitude")
    vlon = vehicle.get("longitude")
    if not svc or vlat is None or vlon is None:
        return None

    now_local = datetime.now(UK_TZ)
    now_secs  = now_local.hour * 3600 + now_local.minute * 60 + now_local.second
    today     = now_local.date()
    dow       = today.weekday()
    today_str = today.strftime("%Y%m%d")
    calendar, calendar_dates = tt.calendar, tt.calendar_dates
    trips, stops = tt.trips, tt.stops
    svc_set   = _svc_variants(svc)
    dest_name = (vehicle.get("destination") or "").replace("_", " ").lower()

    def wrap(d: int) -> int:
        if d > 43200:
            return d - 86400
        if d < -43200:
            return d + 86400
        return d

    best, best_score = None, None              # overall (fallback)
    best_dir, best_dir_score = None, None       # direction-matched

    for svc_key in svc_set:
        if not svc_key:
            continue
        for trip_id, first_stop, last_stop, first_secs in tt.service_endpoints(svc_key):
            trip = trips.get(trip_id, {})
            if not _operator_runs(tt, vehicle.get("operator_ref"), trip):
                continue
            if not _runs_today(trip.get("service_id", ""), today, today_str,
                               dow, calendar, calendar_dates):
                continue
            # Prune by start time: a bus seen now can only be on a trip that
            # started within the last ~3 h (longest local run) or is about to.
            start_delta = wrap(first_secs - now_secs)
            if start_delta > 900 or start_delta < -10800:
                continue
            seq = tt.trip_stops_for(trip_id)
            if not seq:
                continue
            near_secs, near_d = None, None
            for secs, sid in seq:
                s = stops.get(sid)
                if not s:
                    continue
                slat, slon = s.get("lat"), s.get("lon")
                if slat is None or slon is None:
                    continue
                d = _haversine_sq(vlat, vlon, slat, slon)
                if near_d is None or d < near_d:
                    near_d, near_secs = d, secs
            if near_secs is None:
                continue
            score = abs(wrap(near_secs - now_secs))
            if best_score is None or score < best_score:
                best, best_score = trip_id, score
            if dest_name:
                headsign  = (trip.get("headsign") or "").lower()
                last_name = (stops.get(last_stop, {}).get("name") or "").lower()
                if (dest_name in headsign or dest_name in last_name
                        or (headsign and headsign in dest_name)
                        or (last_name and last_name in dest_name)):
                    if best_dir_score is None or score < best_dir_score:
                        best_dir, best_dir_score = trip_id, score

    chosen       = best_dir if best_dir is not None else best
    chosen_score = best_dir_score if best_dir is not None else best_score
    # Only trust the position match if the bus actually lines up with this
    # trip's schedule (≤25 min off). Otherwise let the caller keep the cheap
    # start-time match rather than inventing a worse one.
    if chosen is not None and chosen_score is not None and chosen_score <= 1500:
        return chosen
    return None


def _upcoming_stops_from_calls(vehicle: dict, tt: Timetable) -> list:
    """
    Fallback when no GTFS trip was matched: build the upcoming-stops
    list directly from the vehicle's SIRI-VM MonitoredCall + OnwardCall
    entries. Only as rich as what the operator chose to publish.
    """
    calls = vehicle.get("calls") or []
    if not calls:
        return []
    stops_meta = tt.stops
    out = []
    for c in calls[:12]:
        sid = c.get("stop_id")
        if not sid:
            continue
        # The same row shape as `live_eta.project_trip`, so the Bus tab reads
        # one format whichever source filled it.
        out.append({
            "stop_id":       sid,
            "stop_name":     stops_meta.get(sid, {}).get("name", sid),
            "scheduled":     (c.get("aimed_departure") or c.get("aimed_arrival")),
            "expected":      (c.get("expected_departure") or c.get("expected_arrival")),
            "lateness_secs": None,
            "timing_point":  None,
            "passed":        False,
            "is_next":       not out,
            "is_terminus":   False,
        })
    return out

# ── Timetable loader ──────────────────────────────────────────
#
# Every route in this file is `async def`, which means FastAPI runs it on the
# event loop and offloads nothing. The SQLite queries, the SHA-256 hashing and
# the database download underneath them are all synchronous, so until now they
# ran *on* the loop: one slow call held up every other request in the process.
# A warm production sample during the pre-release audit had vehicles at 13.0s,
# route lines at 6.2s and bus departures at 19.2s.
#
# `off_loop` is the one way that work leaves the loop. Paired with the
# per-thread SQLite connections in timetable_db, that is the whole concurrency
# strategy, and it is deliberately small enough to state in a sentence.
async def off_loop(fn, *args, **kwargs):
    return await run_in_threadpool(functools.partial(fn, *args, **kwargs))


_timetable_lock = threading.Lock()
_timetable_checking = False


def _get_timetable_sync() -> Timetable:
    global _timetable, _timetable_checking
    # Opening reads the file and builds the reference tables. Two requests
    # arriving during a cold start used to do that twice.
    with _timetable_lock:
        if _timetable is None:
            log.info("Opening timetable DB %s", TIMETABLE_PATH)
            _timetable = Timetable(TIMETABLE_PATH)
        elif (time.time() - _timetable.loaded_at) >= TIMETABLE_CACHE_TTL and not _timetable_checking:
            # The hourly check used to run here, on whichever request came
            # next: a network fetch of the hash, every trip re-read and every
            # derived cache dropped, with every other request waiting on this
            # lock. The answer is almost always "unchanged" (a new timetable
            # arrives with a redeploy), so it is asked in the background and
            # this request carries on with the one already open.
            _timetable_checking = True
            threading.Thread(target=_check_timetable, args=(_timetable,),
                             name="timetable-check", daemon=True).start()
        return _timetable


def _check_timetable(current: Timetable) -> None:
    """Swap in a newer published timetable, if there is one. One run, not a loop."""
    global _timetable, _timetable_checking
    try:
        if current.is_current():
            current.loaded_at = time.time()
            return
        log.info("A newer timetable is published; opening it")
        fresh = Timetable(TIMETABLE_PATH)
        if fresh.ok():
            with _timetable_lock:
                _timetable = fresh
            # Built from the old file.
            _cache.pop(ROUTE_LINES_KEY, None)
        else:
            current.loaded_at = time.time()
    except Exception:                                   # noqa: BLE001
        log.exception("Timetable check failed; keeping the one open")
        current.loaded_at = time.time()
    finally:
        with _timetable_lock:
            _timetable_checking = False


async def _warm_timetable() -> None:
    """Open the timetable as the service wakes, not on the first visitor.

    The keep-warm ping only asks for `/`, which never touched it, so the first
    real request after a wake paid for the download and the reference tables.
    Only on Render (which sets RENDER): a test client starting the app must not
    go and fetch the whole timetable database.
    """
    if os.environ.get("RENDER"):
        threading.Thread(target=_get_timetable_sync, name="timetable-warm", daemon=True).start()


async def _get_timetable() -> Timetable:
    """Return the process-wide Timetable, refreshing from disk hourly."""
    return await off_loop(_get_timetable_sync)

# ── Departure calculation ─────────────────────────────────────
# How long after its scheduled time a departure is kept, so a late-running bus
# survives to have its estimate applied. Only a row the estimate puts still
# ahead outlives its scheduled time: `_drop_departed` removes the rest, and a
# bus that has passed the stop gets no estimate (`live_eta.estimate_at`).
#
# It was 15 minutes, on the reasoning that buses further behind were gone or
# not coming. Through the Western Road works the 700 ran 15 to 30 minutes late,
# and on 17 October 2026 a 15:46 running 29 minutes late, four stops from
# Shoreham Terminal, was missing from its board between the 16:08 and 16:24.
DELAY_GRACE_SECS = 90 * 60
BOARD_ROWS = 15
# Buses gone from a stop's board stay this long, at most this many
# (decided 26 November 2026).
DEPARTED_SHOWN_SECS = 120
DEPARTED_ROWS = 2
# A board filtered to one route: its next five departures within six hours
# (decided 26 November 2026).
FILTERED_ROWS = 5
FILTERED_LOOKAHEAD_SECS = 6 * 3600


def _aimed_key(dep: dict):
    """Sort key on the scheduled time as a moment, not as text.

    Timetable rows are written in UK time and predictions in UTC, so as strings
    "12:09+00:00" sorts before "13:00+01:00" although it is nine minutes later.
    """
    when = _parse_iso_datetime(dep.get("aimed_departure"))
    return when or datetime.max.replace(tzinfo=timezone.utc)


def _soonest_key(dep: dict):
    """Order a board by when each bus will actually leave.

    The live time where there is one, the timetable's otherwise, and the
    timetable's again to break a tie. Ordered by timetable alone, a bus due
    at 14:42 and running eighteen minutes late sat above the one leaving on
    time at 15:00, and the top row was not the next bus.
    """
    return (_parse_iso_datetime(dep.get("expected_departure")) or _aimed_key(dep),
            _aimed_key(dep))


def _drop_departed(payload: dict, now: Optional[datetime] = None,
                   keep_departed: bool = False) -> dict:
    """Remove departures whose *effective* time has passed.

    Effective means when a tracked bus was seen to leave (`departed_at`),
    else expected where a prediction exists, scheduled otherwise. Applying
    this after the live overlay rather than before it is the whole point: a
    delayed bus is filtered on when it will actually leave, and an early one
    on when it actually left.

    With `keep_departed` (the stop's own board), the DEPARTED_ROWS most
    recent gone in the last DEPARTED_SHOWN_SECS stay first, marked
    `departed`: a bus that vanished when due could not be told from one
    never coming (25 November 2026 feedback). Only a row with `departed_at`
    says when; a cancelled or closed row is never said to have departed.
    """
    now = now or datetime.now(UK_TZ)
    kept, gone = [], []
    for dep in payload.get("departures") or []:
        left = _parse_iso_datetime(dep.get("departed_at"))
        when = left or (_parse_iso_datetime(dep.get("expected_departure"))
                        or _parse_iso_datetime(dep.get("aimed_departure")))
        if when is None or (when >= now and left is None):
            kept.append(dep)
            continue
        if not keep_departed or dep.get("not_served") or (dep.get("status") or "").lower() == "cancelled":
            continue
        if (now - when).total_seconds() <= DEPARTED_SHOWN_SECS:
            gone.append((when, dep))
    gone.sort(key=lambda g: g[0])
    departed = [{**dep, "departed": True} for _when, dep in gone[-DEPARTED_ROWS:]]
    return {**payload, "departures": departed + kept}


def _service_day_start(day: date) -> datetime:
    """Midnight at the start of `day`, GTFS's way.

    GTFS defines a service day's zero point as noon minus twelve hours, which
    is midnight on every ordinary day and stays correct on the two days a year
    when the clocks move and midnight is not twelve hours after noon.
    """
    noon = datetime(day.year, day.month, day.day, 12, tzinfo=UK_TZ)
    return noon.astimezone(timezone.utc) - timedelta(hours=12)


def _destination_of(headsign: str, stop_name: str,
                    origin_name: str = "", operator: str = "") -> str:
    """The far end of the journey, not the end it started from.

    Local operators write a headsign as a destination — "Portslade Academy",
    "Worthing Pier". Coach operators write it as the whole journey: National
    Express publishes "Belgravia, Victoria - Brighton" and FlixBus
    "Brighton Railway Station - Stroudley Road - Parkside". On a board at the
    coach's own origin the second form reads as though it were about to set off
    for the stop it is already at, and at a stop further along it reads as
    though it were heading back the way it came.

    Measured over the feed, that form is entirely a coach convention: all 883
    FlixBus and all 439 National Express trips use it, against none of the
    27,452 Brighton & Hove, Stagecoach and Metrobus ones.

    Only a name we can prove is the near end is removed — this stop's, or the
    first stop on the trip — and only where the feed puts it first. A
    destination that merely contains a hyphen is left alone: "A - B" by itself
    does not say which half is which, and FlixBus stop names contain hyphens of
    their own, so splitting on the separator would turn
    "… - Brighton Railway Station - Stroudley Road" into "Stroudley Road".
    """
    return _destination_parts(headsign, stop_name, origin_name, operator)[0]


def _destination_parts(headsign: str, stop_name: str, origin_name: str = "",
                       operator: str = "") -> tuple:
    """`(place, stop)`: the far end as `_destination_of` finds it, said as a
    passenger would (data/place_names.json), with the exact stop where the
    published name gives one. "Swansea City Bus Station (Bay B and C)" is
    Swansea, at the City Bus Station, bays B and C.

    `stop_name` and `origin_name` are the *published* names, which is what a
    headsign is written with, not a stop's display name (`_published_name`).
    """
    if not headsign:
        return "Unknown", ""
    far = headsign
    for near in (stop_name, origin_name):
        prefix = f"{near} - "
        if near and headsign.startswith(prefix):
            far = headsign[len(prefix):].strip() or headsign
            break
    return place_names.coach_destination(far, operator)


def _published_name(tt: Timetable, stop_id: str, default: str = "") -> str:
    """A stop's name as its operator publishes it, before any renaming."""
    stop = tt.stops.get(stop_id) or {}
    return stop.get("published_name") or stop.get("name", default)


def _route_matches(service: str, operator: str, want_service: str, want_operator: Optional[str]) -> bool:
    """A row of the route a board is filtered to: the same number, and with
    an operator given, the same operator's (families taken as one)."""
    if (service or "").upper() != (want_service or "").upper():
        return False
    if not want_operator:
        return True
    fam = lambda code: _NOC_FAMILIES.get(code or "", code or "")      # noqa: E731
    return fam(operator) == fam(want_operator)


def _only_route(payload: dict, service: Optional[str], operator: Optional[str]) -> dict:
    """The board with only the chosen route's rows, whatever added them."""
    if not service:
        return payload
    rows = [d for d in payload.get("departures") or []
            if _route_matches(d.get("service"), d.get("operator"), service, operator)]
    return {**payload, "departures": rows}


def _departures_for_stop(tt: Timetable, stop_id: str, service: Optional[str] = None,
                         operator: Optional[str] = None) -> dict:
    """The board at `stop_id`. With `service` (and `operator`, where two
    operators share a number), only that route, looking further ahead: its
    next FILTERED_ROWS departures within FILTERED_LOOKAHEAD_SECS. Filtering
    the whole board's fifteen rows of two hours left an hourly route one row
    among the frequent ones (the 37, 25 November 2026 feedback)."""
    now_local = datetime.now(UK_TZ)
    today     = now_local.date()
    lookahead = FILTERED_LOOKAHEAD_SECS if service else 7200   # 6 hours, else 2

    variants  = _normalise_atco(stop_id)
    matched   = stop_id
    raw_times = []
    for v in variants:
        times = tt.stop_times_for(v)
        if times:
            matched   = v
            raw_times = times
            break

    stop_name = tt.stops.get(matched, {}).get("name", stop_id)
    published = _published_name(tt, matched, stop_id)

    if not raw_times:
        return {
            "stop_name":  stop_name,
            "departures": [],
            "services_here": [],
            "note": (
                f"No timetable entry for stop {stop_id}. "
                "This stop may be served by an operator not yet in the "
                "timetable, or the timetable may need rebuilding via "
                "the GitHub Action."
            ),
        }

    # Two service days, not one.
    #
    # A GTFS time of 24:05 is five past midnight at the *end* of its service
    # day, so at 23:50 tonight the next bus may be a 24:05 on today's calendar,
    # and at 00:01 tomorrow it may still be that same 24:05 — filed under
    # yesterday. A board that only ever asks about today therefore loses every
    # departure in the small hours, which is exactly when a passenger most
    # wants to know whether one is coming.
    departures = []
    seen = set()
    patterns = {}
    for offset_days in (-1, 0, 1):
        service_day  = today + timedelta(days=offset_days)
        day_start    = _service_day_start(service_day)
        # Seconds from the start of *that* service day to now. On the previous
        # day this is a little over 86400, which is precisely the range the
        # 24:xx times live in.
        elapsed = (now_local - day_start).total_seconds()

        for (dep_secs, trip_id) in raw_times:
            # The window opens `DELAY_GRACE_SECS` *before* now. A bus scheduled
            # at 12:00 and running ten minutes late has not left at 12:05, and
            # filtering on the scheduled time here removed the row before any
            # prediction could be applied to it — the board went blank exactly
            # when the passenger was still waiting. `_drop_departed` does the
            # final filtering, on the effective time, after the live overlay.
            if dep_secs < elapsed - DELAY_GRACE_SECS or dep_secs > elapsed + lookahead:
                continue
            trip  = tt.trips.get(trip_id, {})
            route = tt.routes.get(trip.get("route_id", ""), {})
            sid   = trip.get("service_id", "")
            if not tt.runs_on(sid, service_day):
                continue
            # One row per departure a passenger could distinguish, not one per
            # trip id. Operators publish the same journey under several trip
            # ids — Compass writes the 15:20 route 33 to Hurstpierpoint twice
            # under one service_id, and FlixBus publishes every journey six to
            # eight times, so Brighton Station's 64 daily coach trips are nine
            # real departures. Keyed on the trip id, a board capped at fifteen
            # rows filled up with copies of one coach.
            #
            # Measured across a Tuesday, this collapses 1,294 of 227,109 rows,
            # 94% of them FlixBus; the rest are the same artefact at a smaller
            # scale. Nothing legitimate hides behind it: two buses on the same
            # route to the same place in the same minute are one departure
            # slot, which is the argument the headway median already makes.
            headsign = trip.get("headsign", "")
            noc = tt.noc_for_route(trip.get("route_id", ""))
            if service and not _route_matches(route.get("short_name", ""), noc, service, operator):
                continue
            if trip_id not in patterns:
                patterns[trip_id] = tuple(atco for _secs, atco in tt.trip_stops_for(trip_id))
            pattern = patterns[trip_id]
            key = (noc, route.get("short_name", "?"), headsign,
                   dep_secs, service_day, pattern)
            if key in seen:
                continue
            seen.add(key)
            dep_dt = (day_start + timedelta(seconds=dep_secs)).astimezone(UK_TZ)
            # Where the coach set off from, looked up only for the handful of
            # rows written as a journey rather than a destination. A local
            # board never reaches this, so it costs nothing on the busy stops.
            origin_name = ""
            if " - " in headsign:
                calls = tt.trip_stops_for(trip_id)
                if calls:
                    origin_name = _published_name(tt, calls[0][1])
            place, place_stop = _destination_parts(headsign, published, origin_name, noc)
            departures.append({
                "service":            route.get("short_name", "?"),
                "operator":           noc,
                "destination":        place,
                "destination_stop":   place_stop,
                # The timetable's own words: the key of the reviewed short
                # forms in data/destination_names.json, which two places
                # sharing a name ("Brighton", "Brighton, Station") keep apart.
                "headsign":           headsign,
                "aimed_departure":    dep_dt.isoformat(),
                "expected_departure": None,   # Phase 2: filled from GTFS-RT
                "status":             "Scheduled",
                "delay_seconds":      None,   # Phase 2: filled from GTFS-RT
                "_trip_id":           trip_id,
            })

    departures.sort(key=lambda d: d["aimed_departure"])
    # Cap what is still to come, never what is already due. Rows inside the
    # grace window are kept whole and `_drop_departed` settles them once the
    # live times are known. Capping the lot at fifteen emptied the busiest
    # boards: Old Steine sees a bus a minute, so once every Brighton & Hove
    # route was held all fifteen rows were buses due in the last quarter of an
    # hour, every one was then dropped as gone, and the board was left to
    # whatever the predictions supplied.
    due      = [d for d in departures if _aimed_key(d) < now_local]
    upcoming = [d for d in departures if _aimed_key(d) >= now_local]
    services_here = tt.services_at_stop(matched, today) if hasattr(tt, "services_at_stop") else []
    return {"stop_name": stop_name,
            "departures": due + upcoming[:FILTERED_ROWS if service else BOARD_ROWS],
            **({"filtered": {"service": service, "operator": operator or "",
                             "rows": FILTERED_ROWS, "hours": FILTERED_LOOKAHEAD_SECS // 3600}}
               if service else {}),
            # Every service calling here in the next week, for the board's
            # route buttons: a route with nothing in the next two hours still
            # stops here, and its button opens its next timetabled times.
            "services_here": services_here,
            # Every line the timetable has here in the next two hours, so the
            # live overlay can tell a line we hold from one we do not, however
            # few of its rows made the board.
            "_services": sorted({d["service"] for d in departures}),
            **_correction_note(tt, today, departures, services_here)}


def _correction_note(tt, day: date, departures: list, services_here: list | None = None) -> dict:
    """`{"timetable_correction": {summary, url}}` when the weekly build corrected
    BODS's calendars for `day` for an operator on this board
    (scripts/timetable_corrections.py), so the board can say so; else nothing.
    An operator that serves the stop this week counts even with no buses today:
    on a day its data leaves empty, that is when the board most needs to say why."""
    rows = (getattr(tt, "corrections", None) or {}).get(day.strftime("%Y%m%d")) or []
    here = {d.get("operator") for d in departures} | {s.get("operator") for s in (services_here or [])}
    hit = next((r for r in rows if r.get("noc") in here), None)
    return {"timetable_correction": {"summary": hit["summary"], "url": hit["url"]}} if hit else {}


def _runs_today(service_id: str, today: date, today_str: str,
                dow: int, calendar: dict, calendar_dates: dict) -> bool:
    """Whether a service runs on `today`. Delegates, deliberately.

    This used to be a second implementation of the question `Timetable.runs_on`
    already answered, and the two disagreed: a service with no `calendar` row
    returned True here — "no calendar info — assume it runs" — and False there.
    So the departure boards and the evidence figures could describe the same
    bus differently. `today_str` and `dow` are kept in the signature because
    the callers compute them anyway; they are derivable from `today`.
    """
    return service_runs_on(calendar, calendar_dates, service_id, today)

# ── Helpers ───────────────────────────────────────────────────
def _check_api_key():
    if not BODS_API_KEY:
        raise HTTPException(status_code=503,
            detail="BODS_API_KEY not configured.")

def _strip_night_prefix(svc: str) -> str:
    """
    Return the service label with a leading "N" removed when the rest is
    purely digits, so "N700" and "700" can be treated as the same line.
    Used to reconcile operators that publish night variants without the
    N prefix (Stagecoach SCSO) against timetables that keep it.
    """
    if svc and len(svc) > 1 and svc[0] in ("N", "n") and svc[1:].isdigit():
        return svc[1:]
    return svc

def _svc_variants(svc: str) -> set:
    """
    Return the set of service-name variants to try when matching.
    Covers two common mismatches between SIRI-VM and GTFS:
      - Night-prefix: "N700" ↔ "700"  (handled by _strip_night_prefix)
      - Leading zeros: "025" ↔ "25"
    """
    stripped_night = _strip_night_prefix(svc)
    stripped_zero  = svc.lstrip("0") or svc
    stripped_both  = _strip_night_prefix(stripped_zero)
    return {svc, stripped_night, stripped_zero, stripped_both}


def _resolve_stop_id(tt: Timetable,
                      stop_id: str,
                      lat: Optional[float],
                      lon: Optional[float]) -> str:
    """
    Resolve a stop_id to a known timetable stop_id.

    First tries the standard ATCO normalization variants.  If no match
    is found and coordinates are supplied, falls back to finding the
    nearest timetable stop within 100 m.  This handles OSM bus-stop nodes
    that carry a Traveline reference (or a raw OSM node ID) instead of a
    proper NaPTAN ATCO code — e.g. B&H routes like 37/37B whose stops
    appear in OSM with numeric IDs rather than 1490* codes.
    """
    for v in _normalise_atco(stop_id):
        if tt.has_stop_times(v):
            return v

    if lat is not None and lon is not None:
        best_dist_sq: Optional[float] = None
        best_id: Optional[str] = None
        stops_with_times = tt.stops_with_times
        for sid, sdata in tt.stops.items():
            if sid not in stops_with_times:
                continue
            slat = sdata.get("lat") or 0.0
            slon = sdata.get("lon") or 0.0
            if slat == 0.0 or slon == 0.0:
                continue
            d = _haversine_sq(lat, lon, slat, slon)
            if best_dist_sq is None or d < best_dist_sq:
                best_dist_sq = d
                best_id = sid
        # 0.01 km² ≈ 100 m radius
        if best_id and best_dist_sq is not None and best_dist_sq < 0.01:
            log.info(
                "Stop %s resolved via geo-proximity to %s (%.0f m)",
                stop_id, best_id, (best_dist_sq ** 0.5) * 1000,
            )
            return best_id

    return stop_id


def _normalise_atco(stop_id: str) -> list:
    """
    Return lookup variants for a NaPTAN stop ID. West Sussex uses
    prefix 4400, Brighton & Hove uses 1490. SIRI-VM and timetable
    data may reference the same physical stop with either prefix,
    so try both forms.
    """
    variants = [stop_id]
    if stop_id.startswith("1400"):
        variants.append("4400" + stop_id[4:])
    elif stop_id.startswith("4400"):
        variants.append("1400" + stop_id[4:])
    return variants

def _safe_float(v) -> Optional[float]:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None

def _parse_iso_datetime(s: Optional[str]) -> Optional[datetime]:
    """
    Parse an ISO 8601 timestamp (as emitted by BODS SIRI-VM) into a
    timezone-aware UTC datetime. Returns None if it can't be parsed.
    """
    if not s:
        return None
    try:
        # Python's fromisoformat only gained 'Z' support in 3.11;
        # normalise for older runtimes just in case.
        normalised = s.strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalised)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (ValueError, TypeError):
        return None


def _parse_iso_duration(duration: str) -> Optional[int]:
    if not duration:
        return None
    duration = duration.strip()
    negative = duration.startswith("-")
    duration = duration.lstrip("-P")
    parts    = duration.split("T")
    t        = parts[1] if len(parts) > 1 else parts[0]
    secs     = 0
    for token, mult in [("H", 3600), ("M", 60), ("S", 1)]:
        idx = t.find(token)
        if idx >= 0:
            try:
                secs += int(float(t[:idx])) * mult
            except ValueError:
                pass
            t = t[idx + 1:]
    return -secs if negative else secs


# Registered last: include_router copies the routes that exist at call time,
# so every @debug_router.get above must already have run.
app.include_router(debug_router)
