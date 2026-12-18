# Free-tier limits

This site runs **entirely on free tiers**. Every external service it depends on
has a usage cap that, if exceeded, will silently degrade the site or push us
onto a paid plan. Before adding a new external call, scheduled job, polling
loop, or build step, check the relevant section below and confirm the change
fits within the existing envelope.

> **Numbers below are accurate as of 2026-05-20.** Free-tier policies change.
> When in doubt, verify on the provider's dashboard or pricing page before
> committing.

---

## Render.com — backend host

- Plan: free web service (see `render.yaml`, `plan: free`).
- **750 instance-hours / month**, per workspace — not per service. A second
  free service running alongside this one shares the same allowance.
- Sleeps after ~15 min idle → cold start on the next request. **Measured
  2026-09-11: 22.4 s to first byte after a 17-minute idle, against 0.15 s
  warm.** The frontend handles cold starts; do not regress that behavior.

**The keep-warm budget.** A cron trigger on the Cloudflare Worker
(`worker/wrangler.toml`, `keepWarm()` in `worker/src/index.js`) pings the service
every 10 minutes between 07:30 and 23:30 Europe/London. The last ping, at 23:20,
keeps it up until about 23:35, so the instance is warm roughly 16 hours a day:
**about 500 hours in a 31-day month, two thirds of the allowance.** The third
left over is deliberate. Every overnight visit wakes the service for at least
15 minutes, redeploys count, and a second free service in the workspace would
draw on the same 750. (The first version slept only 01:30 to 06:30 and used
about 597 hours, 80%; it was narrowed on 13 September 2026 to leave more room.)

The window is checked as *inside the warm hours*, not *inside the quiet ones*.
The quiet period crosses midnight, and a `from < now < to` test across midnight
is never true, so written the other way round the job pings around the clock.

**Why a Worker and not GitHub Actions.** It started as a GitHub schedule set to
every 10 minutes. GitHub treats schedules as best effort, and between 12 and 13
September 2026 it started that workflow 13 times in 38 hours instead of about
228, with a median gap of 163 minutes. Every gap was longer than Render's
15-minute idle limit, so the service slept regardless. Cloudflare cron triggers
fire on time. The GitHub workflow is kept only as a backup and should not be
relied on. The idle limit is 15 minutes, so the cadence stays at 10.

The static stop list (`data/stops.json`, see below) is what makes the overnight
window cheap: the map draws without the API, so someone checking a night bus
after 23:30 still gets the map and its stops while the container wakes. Route
lines are a static file too (`data/route_lines.json`, from 6 November 2026);
timetables are API calls, and arrive with it. The API opens the timetable as it
wakes (on Render only), and its hourly check for a newer one runs in the
background rather than on the request that happens to come next.
- 512 MB RAM, ~0.1 vCPU (shared).
- **No persistent disk.** Anything written to disk is lost on redeploy. The
  GTFS SQLite (`data/timetable.sqlite`) is fetched from a GitHub Release on
  startup (`api/timetable_db.py`) — keep that flow intact.
- 100 GB egress / month.
- Build time: ~15 min hard ceiling.

**Implications**

- No long-running background workers; no cron-style processes inside the
  Render service. Use GitHub Actions for scheduled work instead.
- No in-memory caches that assume the process stays warm overnight. The
  process will be killed between idle periods.
- Don't ship large model files or datasets into the repo or build.

## GitHub — source, Actions, Releases, Pages

- Public repos: **unlimited Actions minutes**. Going private would re-introduce
  a 2,000 min / month cap.
- Release asset size: up to 2 GB per asset (the weekly `timetable-latest`
  release sits well under this).
- GitHub Pages hosts the frontend at **worthingbrightonbus.co.uk** (custom
  domain via the root `CNAME` file; the `dennislemennace.github.io` URL 301s
  across): 100 GB / month soft bandwidth cap, 1 GB site size, 10 builds / hour.
  Cloudflare serves DNS only — it is not proxying, so it absorbs none of that
  bandwidth and none of these limits are shared with it.
- `.github/workflows/update-timetable.yml` runs weekly — keep that cadence.
  Increasing the schedule eats into the (currently unlimited) public-repo
  budget needlessly.
- `.github/workflows/keep-warm.yml` is a backup for the Worker's cron. It is
  scheduled every 10 minutes but GitHub runs it every few hours in practice
  (see the Render section). Free on a public repo; if the repo went private it
  should be deleted rather than budgeted for.
- **GitHub disables scheduled workflows in a repository with no activity for 60
  days**, and the nightly processor no longer commits. `keepalive.yml` re-enables
  every scheduled workflow each Monday, and makes an empty commit if there has
  been none for 45 days. The Worker's crons are Cloudflare's and unaffected.
- Pages also serves `data/stops.json` (~290 KB, ~41 KB gzipped), downloaded on
  a visitor's first load and then cached. At the 100 GB monthly Pages
  allowance that is not a constraint; it is listed so a future change that
  inflates it is a deliberate one. The last one was: from 24 September 2026
  every stop carries its `services` and `locality`, adding 3.4 KB gzipped
  (0.5 KB for the services on 189 unique-name stops, 2.9 KB for localities),
  so the journey-time view can offer every stop and find one by its town.
- Pages serves `data/route_lines.json` (~440 KB, ~70 KB gzipped, 6 November
  2026), Route view's lines, rebuilt weekly by `scripts/build_route_lines.py`.
  Fetched when Route view opens or is prefetched while the page is idle. It
  replaced `/api/route-lines` (2.7 MB, 514 KB gzipped) as the source, because
  the API took 14 seconds to build the lines and 3 to 4 seconds to send them
  from its cache, and the build held up departure boards on the same CPU. The
  endpoint stays as the fallback. Keep the file under 250 KB gzipped: the
  lines are thinned to 4 m, and a change that thickens them should be a
  deliberate one.
- Pages serves `data/comparisons.json` (169 KB, 21 KB gzipped, for all 264
  Sussex wards since 17 December 2026), the compare page's figures, rebuilt
  weekly by `scripts/build_comparisons.py` in the Sussex network run, from
  local files only (no external call). Fetched only by `compare.html`. Split
  it by district if it passes ~250 KB gzipped.
- Pages serves `brand/og-card.png` (142 KB), the preview picture that link
  unfurlers (Reddit, Facebook, WhatsApp, Slack) fetch once per shared address
  and cache. Not loaded by visitors' browsers.

## BODS — Bus Open Data Service (SIRI-VM vehicles)

- Free, requires `BODS_API_KEY` (Render env var).
- No published hard rate limit; "fair use" applies.
- Current usage: a single bounding-box poll of `/datafeed/` every
  `VEHICLE_REFRESH_MS` (default 20 s) per active browser tab.
- Every caller of the feed goes through one single-flight cache
  (`_live_vehicles` in `api/main.py`): the map, a bus panel and the gap monitor
  share one fetch per 15 s whoever asks. `/api/vehicle` and the monitor once
  had their own path that fetched on a cache miss and matched trips on the
  event loop, which stalled the API for seconds on the free instance.
- The A259 gap monitor (`/api/corridor-gaps`, `api/corridor_gaps.py`) covers
  both directions in one answer, cached for 30 s, from that shared cache. The
  page asks once a minute, only in Live view, and not at all from 23:30 to
  04:30 London time, so it never wakes the service overnight. It does not use
  TransportAPI: six stops polled every minute would have spent the 300-a-day
  cap by mid-morning.

**Implications**

- Do not add per-stop or per-bus BODS calls — the bounding-box poll is the
  supported pattern.
- Don't drop `VEHICLE_REFRESH_MS` below ~15 s without a strong reason; many
  concurrent users multiplied by a fast poll will trigger fair-use throttling.

## The device API — `/api/device/v1/` for the bus-companion travel aid

Approved by the owner on 7 December 2026 (`api/device.py`; the device's
side is the bus-companion repo's ADR-0011 and `protocol/device-api.md`).

- **`vehicles?noc=&line=`** answers from the same single-flight 15 s vehicle
  cache as the map: a device adds **no BODS call** beyond the one bbox poll
  per 15 s, and only while nobody else is keeping that cache warm.
- **`lines?want=NOC.LINE,…`** (added 9 December 2026, with the owner's go-ahead
  for device-only changes): the buses on up to 12 lines in one answer, from the
  same cache, for a stop that many lines serve. It replaces up to 12 one-line
  requests, so it lowers the request count; it adds no upstream call.
- **`disruptions?noc=&line=`** reads `data/disruptions.json` only.
  **`status`** opens and fetches nothing.
- **TransportAPI: never.** No device route reaches `/api/departures` or any
  prediction path.
- **No passenger position** is ever sent: the device asks for a line's buses
  and matches them itself. Requests are not logged (`--no-access-log`).
- **A courtesy limit:** 12 requests a minute per address per endpoint, in
  memory (`429` beyond it). The address is the last `X-Forwarded-For` entry,
  the one Render's proxy adds. Mobile networks share addresses, so the limit
  allows a few devices polling every 15 s.
- `Cache-Control: public, max-age=10`. Answers are about 3 KB for the 700,
  so no compression was added.
- **Render hours:** the device polls only while a passenger's journey is
  active, and not at all between 23:30 and 07:30 unless one is. Inside the
  keep-warm window it costs no hours; a journey at night wakes the service
  as any visitor would (at least 15 minutes).

## FlixBus — its own timetable and live feeds

FlixBus publishes no locations to BODS. FlixBus France publishes its timetable
and two GTFS-RT feeds on transport.data.gouv.fr, under the Open Database
Licence, with **no key and no published rate limit** (`api/flixbus.py`,
`scripts/flixbus_gtfs.py`). The licence's condition is attribution, which the
About page and both footers carry.

- **Weekly, in the timetable workflow:** one download of
  `gtfs_generic_eu.zip` (31 MB). If it fails, the build keeps BODS's copy of
  FlixBus and files a `flixbus-timetable` notice; it never fails the build.
- **Positions** (`vehicle-position`, ~160 KB): fetched with the map's vehicle
  poll, at most once per `FLIXBUS_VEHICLES_TTL` (30 s), shared by every caller.
- **Delays** (`trip-update`, ~800 KB): at most once per `FLIXBUS_UPDATES_TTL`
  (60 s), and only while a board shows a FlixBus departure or a FlixBus coach
  is inside the box. Reading only the journeys we hold took 4 ms locally against
  72 ms for the whole feed, so the free instance's share of a CPU is not the
  constraint. The feeds send no compression (checked 29 October 2026).
- Either feed down costs the site its coaches' live times, never the buses':
  every fetch returns nothing rather than raising, and the result is cached
  for the same interval either way, so an outage is not retried every request.

**Implications**

- Do not poll FlixBus from anywhere else, or faster. The recorder and the
  nightly scoring do not record FlixBus yet; adding that means storing only the
  journeys in the box, not 800 KB a minute in R2.

## TransportAPI — real-time departure predictions

(Env vars are named `NEXTBUSES_*` for legacy reasons — they point at
`transportapi.com`. Do not rename without updating Render env config.)

- Free developer plan: **1,000 hits / day** (historical; verify on dashboard).
- Current cap: `NEXTBUSES_DAILY_LIMIT=5000`, set in Render on 2 Oct 2026 for
  the Green Party Conference after the TransportAPI plan was changed (the
  code default is still 300). At £0.0009 a hit the cap allows at most £4.50
  a day; actual use is far lower, because each stop is fetched at most once
  per 90-second cache window and only within 30 minutes of a departure.
- Two routes to the same NextBuses data, chosen by `NEXTBUSES_MODE`:
  `rest` (default) calls `GET /v3/uk/bus/stop/{atco}/live.json?nextbuses=yes`,
  which the bundled £5/month plan covers (300 hits a day, all endpoints);
  `siri` calls `POST /nextbuses` (SIRI Stop Monitoring), the only endpoint the
  NextBuses-only plan covers, at £0.0009 a hit. At the 450 hits a month
  measured to 26 Sep 2026 that is about 41p. Changing plan means changing
  `NEXTBUSES_MODE` in Render at the same moment, or every call fails and the
  board falls back to our own estimates and timetable times. On the per-hit
  plan the daily cap is a spending cap: 1,000 a day is at most 90p.
- Per-stop response cache: `nb:{stop_id}` for `NEXTBUSES_CACHE_TTL=90` s.
  Concurrent stop-board requests share one upstream attempt. Failed attempts
  remain counted and back off for 30 seconds; the SIRI diagnostic shares this
  gate. Counters are local files, not a provider-enforced spending cap: a
  redeploy that replaces the filesystem, or multiple processes, can reset or
  duplicate the allowance. At the user-supplied £0.0009/hit, 600 attempts across
  two days cost £0.54, conditional on one surviving 300/day counter. Visitor
  count alone cannot determine requests or the actual bill.
  **Hardcoded constant** at `api/main.py:67` — not env-configurable; change
  requires a code edit.
- Skip threshold: don't query if the next scheduled departure is more than
  `NEXTBUSES_SKIP_THRESHOLD_MINUTES=30` away.

**Implications**

- Don't raise the daily cap without confirming the current plan still allows
  it.
- Per-stop caching is load-bearing — don't remove it. The site must continue
  to work when the daily quota is exhausted (timetable-only fallback exists).
- The stop board no longer depends on this quota alone. A row whose bus names
  its journey in GTFS-RT is estimated from that bus's own lateness
  (`api/live_eta.py`, `_apply_own_feed_estimates`) at no cost, reading the
  vehicles a recent poll left in the cache and never fetching them. When the
  300 are spent, those rows stay live; only buses that don't name a journey
  fall back to timetable times.
- **Every path that calls upstream must go through the quota gate.**
  `/api/debug/live-raw` did not: it called TransportAPI directly with no cache
  and no counter, so it bypassed `NEXTBUSES_DAILY_LIMIT` *and* spent the real
  upstream allowance, unauthenticated. It now shares the cache and gate. A
  diagnostic is still a caller.

## BODS fares (dataset metadata)

- `GET /api/fares-coverage` lists the fares datasets this area's operators
  publish to BODS: metadata only, one call a day (cached for 24 hours), on the
  same free `BODS_API_KEY`. The key never appears in the response or the logs.
- `scripts/build_fares.py` downloads the four operators' NeTEx fares zips
  (Brighton & Hove, Stagecoach South, Compass, Metrobus; about 90 MB in all)
  once a week, in the timetable workflow. The downloads need no key. The result
  is `data/fare_tables.json`, a static file; nothing is fetched at request
  time. A failed download keeps last week's file.

## DVSA bus registrations

- `scripts/build_registrations.py` downloads two CSVs from DVSA's open-data
  export once a week, in the timetable workflow: `Bus_RegisteredOnly_K.csv`
  (about 1 MB) and `Bus_Variation_K.csv` (about 17 MB). No key, no quota.
  The result is `data/registrations.json`, a static file; nothing is fetched
  at request time. A failed download keeps last week's file.

## BODS disruptions (SIRI-SX)

- `GET {BODS_BASE}/siri-sx/` with the same BODS key: the national feed,
  filtered to our stops and routes (`api/disruptions.py`).
- Fetched at most once every 10 minutes (`DISRUPTIONS_TTL`), by whichever
  request finds the cache empty; the board never waits on it. No key, or an
  unreachable feed, means no notices and `/api/disruptions` says why.

## Buses & Trains API — journey planner (experimental)

- `GET /api/plan` proxies `https://api.busesandtrains.co.uk/v1/journey/plan`
  (OpenTripPlanner behind it). Public from 29 September 2026, labelled
  experimental. Now that everyone can reach it, the daily cap below is what
  stands between a busy day and the free tier: past it, the page says the
  allowance is used up, and no call is made.
- Free tier: **300 requests / day**. Paid tiers are £29/month for 10,000 a day
  and £99/month for 100,000.
- `BAT_API_KEY` (Render env var) enables it. With no key, `/api/plan` answers
  `not_configured` and makes no call. The key is sent as a header, never in a
  URL.
- Capped at `BAT_DAILY_LIMIT` (default **250**, below the free tier), counted
  in `.bat_quota.json`. Every attempted call counts, including errors/timeouts;
  simultaneous identical requests share one call. This counter survives only
  while its filesystem survives: ephemeral redeploys and multiple instances
  are not covered by a shared, durable billing cap.
- Successful questions are cached for 5 minutes (upstream failures for 30 seconds).
  "Now" rounds up to the next minute, and responses exclude departed options.
  Coordinates are rounded to four decimal places before transmission.
  Coordinates more than about 15 km outside the live-map box
  are refused before any call.
- Its terms of use were not found when this was added (28 Sep 2026). Read
  them before the planner leaves preview.

## NaPTAN — stop letters, streets, landmarks

- `scripts/build_stop_details.py`, weekly in update-timetable.yml, writes
  `data/stop_details.json` (about 20 KB compressed). No key, no live calls:
  the site loads the file when a stop is opened or searched. If NaPTAN is
  down the workflow keeps last week's file.

## bustimes.org — the fleet list, and plate to fleet number

- **Weekly, in the timetable workflow** (asked for 2 November 2026, credited on
  the About page and in the footer): `scripts/build_fleet.py` reads `/api/vehicles/`
  once for each of BHBC, METR, SCSO and COMT (four requests, a second apart,
  `limit=1000` so none pages, a User-Agent naming the site) and writes
  `data/fleet.json`: each bus's livery, model and deck, and the icon drawn
  for its livery. If it fails, last week's file stays and the run warns; the
  map never calls bustimes.org. Shown to everyone from 3 November 2026; the
  map fetches `data/fleet.json` once per visit after it has drawn.
- `scripts/validate_hand_timings.py`, run by hand, never in a workflow. Only
  when a timing log has a registration typed, and only when its cached
  `fleet.json` is missing (or `--refresh-fleet`): one paged read of
  `/api/vehicles/` for each of BHBC, METR, SCSO and COMT, about 4 requests of
  500 vehicles, a second apart, with a User-Agent naming the site. The list is
  community-maintained and is used only to read a typed plate; it is never
  published or committed.

## OSRM — road lines for journeys, in the weekly timetable build

- `scripts/build_timetable.py` (`_osrm_fill`) asks the public OSRM demo server
  (`router.project-osrm.org`, fair use: at most one request a second, no SLA)
  for a road-following line for each journey pattern that touches the map and
  has none: about 230 requests once a week, 1.2 seconds apart, about seven
  minutes of the run (measured 2 November 2026; before then it traced one or
  two journeys per route, 30 to 50 requests). A pattern the API can already
  cut from a line its route has is not traced. A failed request leaves that
  pattern drawn stop to stop; the build never fails on OSRM. Weekly only:
  the nightly delay map must not call it (see the delay map section).

## OpenStreetMap Overpass — stop accessibility

- `scripts/build_stop_osm.py`, weekly in update-timetable.yml, asks Overpass
  once for the bus stops in the box, their platform ways, and the kerbs mapped
  within 12 m of them (one request, from 6 November 2026), and writes
  `data/stop_osm.json` (about 90 KB, ODbL). No key. It tries overpass-api.de,
  then one mirror, twice each, and if both fail the workflow keeps last week's
  file. The site loads the file when a stop is opened; there are no live
  Overpass calls.

## Diversion allowances — the API reads the published build

- `api/main.py` fetches the published `index.json` and
  `diversion-adjustments.json` from the Worker at most once an hour per
  instance (`PUBLISHED_INDEX_URL`; empty switches it off), about 50 Worker
  requests a day against the free tier's 100,000. Never on a request's path:
  a board reads the cache, and without the file estimates are as before.

## GoatCounter — visit counting

(`loadAnalytics` and `track` in `app.js`, and `analytics-page.js` for the
static pages. Off without a site code, and for readers who switch it off on
`privacy.html`.)

- Hosted service, free for "reasonable public usage". There is no published
  hard cap, only a note that millions of page views a day is beyond it. This
  site is several orders of magnitude below that.
- Each page load is one page view. Events (`track()` names: views, journey
  checks, councillor letters, submissions, gap alerts, cold starts,
  accessibility changes) are counted the same way, so a busy session can be a
  dozen or so. The Live view's polling never counts.
- Not loaded for Do Not Track, Global Privacy Control, localhost or LAN
  previews, and usually stopped by content blockers, so every figure is an
  undercount. Say so beside any number quoted from it (evidence-provenance).

**Implications**

- Do not add a `track()` call inside a timer or a poll. Count things a person
  did, once.
- If the free service ever becomes unsuitable, GoatCounter can be self-hosted,
  and Umami Cloud's free tier (100K events a month) takes the same event model.
- `privacy.html` lists what is counted. A new event name is a change to that
  list, and `tests/test_privacy_notice.py` fails until the list says so.

## Cloudflare Workers + KV — community submission relay

(`worker/` — takes idea / proposal / stop-issue submissions and files them as
GitHub issues. Replaced the Web3Forms email relay.)

- Workers free plan: **100,000 requests / day**, 10 ms CPU per request, and up
  to 5 cron triggers per account.
- The keep-warm cron runs about 108 times a day (every 10 minutes, 06:00 to
  23:50 UTC); runs outside the London window return without a request. Waiting
  on Render's reply is wall time, not CPU time.
- Workers KV free plan: **100,000 reads / day, 1,000 writes / day**, shared with
  the snapshot recorder below (~1,170 reads and ~24 writes a day).
- Turnstile: free, unlimited.
- Each submission costs 3 KV reads + 3 KV writes (hour, day and global
  counters), so **the KV write budget caps out around 300 submissions/day** —
  the binding constraint, well before the request limit.

**Implications**

- The Worker enforces its own global cap of **200 submissions/day**, deliberately
  under the ~300/day KV write ceiling. Don't raise it without recalculating
  against the write budget.
- Per-client limits are 5/hour and 20/day, keyed on a salted hash of the IP.
- Rate-limit counters use read-modify-write and can undercount under
  concurrency. That's accepted: these are coarse abuse bounds, not accounting.
- If the Worker is unreachable the forms fail with a visible message and nothing
  is lost silently — but submissions are simply not accepted until it returns.
  There is no queue and no fallback path.

## Cloudflare R2 — the reliability record

(`worker/src/recorder.js` — two feeds, a minute apiece, for the nightly
processor: BODS SIRI-VM positions 05:00 to 00:30 London as
`raw/YYYY-MM-DD/HHMM-<UTC-epoch-seconds>.xml`, and BODS GTFS-RT **around the clock** as
`rt/YYYY-MM-DD/HHMM-<UTC-epoch-seconds>.pb`.

The hours differ because the costs do. SIRI-VM is 285 KB a minute and says only
where a bus is; GTFS-RT is 34 KB and names the scheduled journey it is running,
which is what makes an arrival measurable. Recording the cheap feed all night
is what puts the night services — the ones this site is arguing about — into the
evidence at all; they were simply absent while both feeds shared one window.)

**R2 charges automatically past the free allowances and has no "stop at the
free tier" switch.** The only cut-off is the one in our own code, so this
section is the arithmetic that cut-off is set from.

| Free each month | Then | What we use |
|---|---|---|
| 10 GB stored | $0.015 / GB | ~392 MB a day written, pruned to ≤ 7 days → 2.74 GB held |
| 1M Class A (write, list, delete) | $4.50 / M | ~81k writes, ~14k lists, ~81k deletes — 176k, 17.6% |
| 10M Class B (read) | $0.36 / M | ~81k, the processor reading each object once |

- **Operations cannot breach the free tier by construction.** 2,610 writes a
  day — 1,170 SIRI plus 1,440 GTFS-RT — is 80,910 in the longest month; lists
  and deletes are bounded by those writes. The total is 17.6% of the Class A
  allowance. A test in `worker/test/recorder.test.js` asserts this arithmetic
  *from the constants themselves*, so neither a faster cadence nor a third feed
  can be introduced without failing it. It used to assert a hard-coded 44,640
  and said nothing when the second feed doubled it.
- **Storage is the only real risk**, and only if the nightly processor stops
  deleting what it has used. A month of unnoticed failure would reach 10 GB.

**The hard limits, all enforced in the recorder before anything is written**

- **Retention: 7 days, and only once a day is safe.** Once an hour the Worker
  lists the bucket and deletes whole days older than that *if the published
  catalogue (`journey-times/index.json`) names them*: the nightly run archives a
  day's raw objects in an immutable release before it publishes the day. A day
  no run has processed is kept, and still counts against the budget below; if
  the catalogue cannot be read, nothing is deleted. Until 26 September 2026
  days went at seven regardless, so a week of failed runs lost them for good.
  Unattended failure now fills the 4 GB budget in about 12 days and recording
  pauses: new minutes are lost, the unprocessed days are not.
- **Storage budget: 4 GB and 30,000 objects.** The 4 GB is 40% of the free
  allowance and is the limit that matters, because bytes are what R2 charges
  for. Past either, the recorder stops writing and logs `snapshots paused`
  rather than spending. Each feed object is capped at 1 MiB; the usage check
  reserves 142 objects and 142 MiB for 70 minutes of two feeds before writing.
- **The object ceiling is a runaway guard, not a cost control** — objects are
  billed as operations, which are nowhere near their limit. It was 15,000, sized
  when one feed was recorded, and a week of two feeds is 18,270: the recorder
  would have refused itself partway through every week, which is a scheduled
  outage written into a constant. A test now derives the window from
  window × feeds × retention and fails if it does not fit, with headroom.
- **The measurement is cached in KV** (`r2-usage`), read each minute and written
  only when it is taken — once an hour, ~24 writes a day against the 1,000 the
  submission counters share. Measuring every minute would spend 1,440 of them,
  which is what the hourly test exists to prevent.
- Missing, malformed, unavailable or over-70-minute-old accounting pauses
  recording. A missing cache can be bootstrapped by a measurement; a stale
  cache waits for the hourly retry. This favours the explicit spending budget
  over continuous collection when storage cannot be verified.

**Implications**

- Raising the cadence, the retention window or either budget means redoing the
  arithmetic above. The tests fail on the arithmetic, not on the constants.
- R2 has no per-account spending cap to fall back on, so treat "the code stops
  it" as the whole control. A billing alert in the Cloudflare dashboard is worth
  adding as a second pair of eyes, not as the limit.

## Diagnostics — `/api/debug/*`

Gated behind `DEBUG_ENABLED` (off unless set) via a router-level dependency in
`api/main.py`, so a diagnostic added later is gated by construction rather than
by remembering. `/docs`, `/redoc` and `/openapi.json` are gated by the same
flag — the schema is a map of the surface.

**Implications**

- Add new diagnostics to `debug_router`, never to `app`. A test walks the
  routes and fails if one is missing the gate.
- The gate raises **404, not 403** — a 403 confirms the route exists.
- Leave `DEBUG_ENABLED` unset in Render. Turn it on to diagnose, then off.

## GitHub REST API — issue creation

- 5,000 authenticated requests / hour for the fine-grained PAT.
- One submission = 1 call, or 2 when stop-issue dedupe search runs.
- At the Worker's own 200/day cap this is ~400 calls/day against a 120,000/day
  allowance — not a constraint, but don't add per-submission API chatter
  (label lookups, project-board moves) without rechecking.
- The nightly run's notices (`scripts/notify_warnings.py`) use the run's own
  `GITHUB_TOKEN`, not the PAT: one listing call, plus one or two per warning
  that opens, updates or clears. A handful a night, against the token's 1,000
  requests an hour.

## ONS Open Geography — ward boundaries, weekly

- `scripts/build_localities.py`, weekly in update-timetable.yml, asks the ONS
  ArcGIS service once for the ward boundaries of Adur, Worthing and Brighton &
  Hove ("Wards (May 2025) UK BGC V2", about 60 KB). No key. If it does not
  answer, the build counts the week's buses on last week's boundaries, so the
  ward figures never fall a week behind the boundary evidence.
- It writes `data/localities.json` (about 85 KB, 20 KB gzipped, 6 November
  2026), which Pages serves to Route view's Areas section only when it is
  opened. There are no live ONS calls from the site.

## Nominatim — where each Discover place is, by hand

- `scripts/locate_destinations.py`, run by hand when a place is added to
  `data/destinations.json`, asks OpenStreetMap's Nominatim once a place, a
  second apart, with a real User-Agent (its usage policy). About twenty
  requests a run. No live calls from the site.
- `/api/direct-from` (Discover) reads only the local timetable: no upstream
  call, cached five minutes per set of stops.

## Wikimedia — Discover's photos, by hand

- `scripts/fetch_destination_photos.py`, run by hand when a place is added,
  asks Nominatim once (every place's OpenStreetMap tags in one lookup),
  Wikidata once and the Commons API once, then downloads one image a place
  half a second apart, with a named User-Agent as Wikimedia's policy asks:
  about twenty-five requests a run. The images are saved in the repository,
  so the site itself never calls Wikimedia.

## National Rail — rail replacement posters, by hand

- `scripts/fetch_rail_replacement.py`, run by hand when posters change, reads
  each of the fifteen stations' National Rail pages and the Southern poster
  PDF each links, a second apart, with a named User-Agent: about thirty
  requests a run. The site never calls National Rail; the stops are saved in
  `data/rail_replacement_stops.json`.

## The Sussex network, stop lists and ward figures — weekly

- `scripts/regional/build_network.py` downloads the same BODS South East GTFS
  the weekly timetable build does (354 MB on 17 December 2026) and writes the
  Sussex network (75 MB). Both stay out of git, under `build/` (on the owner's
  machine, a link to the larger drive). The network will be a release asset,
  well under GitHub's 2 GB limit.
- `scripts/regional/build_stops.py` reads NaPTAN for ATCO areas 140, 149 and
  440 (keyless CSV, 2.9 MB) and ONS Wards (May 2025) for the 13 Sussex
  districts (264 wards, 0.6 MB GeoJSON), one request each.
- Pages serves `data/stop_report/stops/{440,149,140}.json`: 632 KB, 192 KB
  and 424 KB, or 115 KB, 37 KB and 80 KB compressed, fetched only by Stop
  Report. `tests/test_curated_data.py` holds each under 250 KB compressed.
- `.github/workflows/sussex-network.yml` rebuilds both after each successful
  `update-timetable.yml` run (or by hand): one more BODS South East download a
  week (354 MB), one NaPTAN and one ONS request, about 5 minutes of Actions.
  It publishes the network to the rolling release `sussex-network-latest`
  (with its SHA-256) and commits the stop lists when they change; each
  carries its build date, so expect one small commit a week.
- The same run counts every Sussex ward's buses
  (`data/regional/ward_buses_sussex.json`, about 285 KB, never fetched by a
  page) and rebuilds `data/localities.json` (85 KB) and `data/comparisons.json`
  (169 KB, 21 KB compressed) from it, and writes `data/stop_report/version.json`
  (2 KB), which the Stop Report app fetches at most once a day. Local files
  only, apart from one ONS request for ward names: no extra quota.

## DfT bus statistics — councils on the compare page, by hand, yearly

`scripts/fetch_dft_bus_stats.py` downloads two GOV.UK spreadsheets (`bus01.ods`,
~156 KB; `bus02_mi.ods`, ~235 KB) from assets.publishing.service.gov.uk and
writes `data/dft_bus_by_authority.json` (~2 KB). Run by hand when DfT publishes
its annual bus statistics (December); never on a schedule. No key, no account.
Open Government Licence v3.0. The file records each spreadsheet's SHA-256, so a
silent republication shows as a changed hash.

## Nomis and the ONS lookup — Census 2021 by ward, once

- `scripts/build_ward_census.py`, run by hand once (Census figures do not
  change; again only if the wards do), asks Nomis for two Census 2021 tables
  by output area (TS045 and TS007A, paged at Nomis's 25,000-row limit) and the
  ONS for its output-area-to-2025-ward lookup (paged at 1,000). No keys. It
  writes `data/ward_census.json` (about 7 KB). No live calls from the site.

## postcodes.io — postcode to councillor lookup

- Free, no API key, no registration, CORS-enabled. Run by Ideal Postcodes as a
  public service over ONS ONSPD data.
- No published hard rate limit; fair use applies. Bulk lookups are explicitly
  supported via `POST /postcodes` (100 at a time) if that is ever needed.
- **Called from the browser, not the backend.** One request per postcode the
  reader actually types, in the "Email your councillor" flow. Nothing is
  cached, because nothing is repeated: a reader looks up their own postcode
  once.
- This costs no Render, Worker or BODS quota, and the reader's postcode never
  reaches a server this project controls. Keep it that way — proxying it
  through the API would add a cold-start-prone hop and turn a lookup nobody
  stores into one we would have to promise not to.

**Implications**

- Do not pre-fetch, warm, or batch-validate postcodes. The only acceptable
  volume here is one call per deliberate user action.
- `data/representatives.json` is committed, so the councillor half of the
  lookup costs no request at all. It is rebuilt by
  `scripts/build_representatives.py`, which hits each council's ModernGov
  directory and the ONS Open Geography Portal — a build-time cost, not a
  runtime one, and one that should be re-run after an election rather than on
  a schedule.

## OpenStreetMap — `tile.openstreetmap.org` (both themes)

- Tile usage policy: https://operations.osmfoundation.org/policies/tiles/
- No per-key limit, but expects moderate non-commercial use, correct
  attribution, and no hot-linking from very high-traffic sites.
- If traffic ever grows past hobbyist scale, move to a self-hosted /
  CDN-fronted tile source rather than hammering the OSMF tile servers.

## Dark theme — no second tile provider

Dark mode is a CSS filter over the same OpenStreetMap tiles the light theme
loads (`html.dark-mode .leaflet-tile-pane` in `style.css`). It is **not** a
separate basemap, so it adds no requests, no key and no third-party cap.

**This replaced CARTO in August 2026, and the reason is worth keeping.**
`basemaps.cartocdn.com` was free-for-non-commercial-use with attribution, and
then started requiring an API key: every tile came back stamped "API KEY
REQUIRED" — but with **HTTP 200**, so no error handling anywhere caught it and
dark mode broke silently for every user until someone happened to look.

**Implications**

- Prefer rendering over fetching. A filter over tiles already being requested
  cannot be withdrawn, rate-limited or keyed by a third party.
- If a dark basemap provider is ever adopted again, monitor the *content* of a
  tile, not just its status code. A 200 proves nothing.
- Switching theme no longer refetches tiles, which is also kinder to the OSM
  tile policy below.

---

## Guidance for future edits

1. **Any new external HTTP call** — from the API layer or the frontend —
   must declare:
   - The cap and pricing tier you're on.
   - A caching strategy (TTL, key) that keeps expected traffic safely under
     the cap.
   - A graceful-degradation path when the cap is hit.

2. **Reducing a poll interval** (e.g. `VEHICLE_REFRESH_MS`) or **raising a
   cache TTL** needs a back-of-envelope calc against the relevant cap.
   Document the calc in the PR.

3. **Scheduled GitHub Actions:** cron frequency should fit the unlimited
   public-repo budget. If the repo ever goes private, audit Actions usage
   before merging anything that runs on a schedule.

4. **The site must continue to work when:**
   - Render is cold-starting (~30 s of unavailability).
   - TransportAPI's daily quota is exhausted.
   - BODS returns an empty / stale feed.

   Both fallback code paths exist today (`api/main.py` quota check, frontend
   stale-vehicle filtering). Don't regress them.

5. **Don't switch to a paid tier of any service** without a separate decision —
   this doc exists to keep that pressure off, not to enable it.

## Reliability evidence and immutable publication — implementation budget

Added 23 September 2026. These are application safeguards, not a new verification
of provider pricing. No paid tier or increased raw retention is introduced.

- Recorder keys now include UTC minute identity:
  `raw/YYYY-MM-DD/HHMM-<UTC-epoch-seconds>.xml` and
  `rt/YYYY-MM-DD/HHMM-<UTC-epoch-seconds>.pb`. Readers accept old HHMM-only keys too.
  This prevents overwriting the repeated autumn clock hour without increasing
  poll cadence. The existing 7-day / 4 GiB / 30,000-object raw limits remain.
- Replay evidence goes into immutable GitHub releases. A compressed daily
  archive over **250 MiB** stops publication before upload. Each includes exact
  raw objects, timetable and code, so repeated timetable bytes are deliberate.
  Actual daily compression/storage growth must be measured on live inputs;
  this is a maximum, not a forecast or a cumulative retention policy.
- The published R2 bucket has a separate **5 GiB** pre-upload budget (4 GiB
  until 8 November 2026), including old generations. Together with the raw
  recorder's 4 GiB that is **9 GiB, 9.66 GB**, inside the free 10 GB however
  Cloudflare counts a gigabyte; `tests/test_publication_bundle.py` fails if the
  two caps ever add up to more than 10,000,000,000 bytes. It assumes nothing
  else on the account stores data in R2: check the dashboard before adding
  anything that does.
  **Retention (from 26 September 2026): the newest seven generations**, plus the
  live one and its rollback whatever their age (`scripts/prune_published.py`,
  run before the budget check). All retained manifests are read before deletion;
  their exact referenced evidence objects survive even in older generations.
  Unreadable manifests stop cleanup and emit a workflow warning. Retained
  evidence still grows; the pre-upload cap remains necessary.
  A link pinned to a retired generation with
  `?jt-build=` stops working after about a week. If the budget is still
  exceeded, the workflow stops and keeps the previous public generation.
- **What actually filled it (6 October 2026, run 37448955929).** The 5 October
  generation measured **882 MB**: service files 88 MB, delay-map files 16 MB,
  and **`hotspot-preview.json`, the full delay-map evidence, 559 MB** as plain
  JSON. Seven retained copies of that file filled the budget by themselves, and
  the publish step stopped on a bare `test` that printed nothing. Since then:
  - the evidence is stored as `hotspot-preview.json.gz`, **52 MB** for the same
    night;
  - only the live generation and its rollback keep a copy in the bucket
    (`NIGHTLY_EVIDENCE` in `scripts/prune_published.py`); each night's copy is
    in that run's release, inside `publication.tar.gz`;
  - day artifacts (`observations-*`, `summary-*`) and monthly rollups stop being
    carried once their day or month leaves `observation_sources`
    (`carried_artifacts` in `scripts/publication_bundle.py`), so retention can
    retire them. Carried unconditionally, about 20 MB a day stayed linked for
    ever;
  - the step prints held, new and total sizes, warns past 80% of the budget, and
    says why it stops.
- **Stored compressed (8 November 2026).** One generation measured 417 MB, of
  which 251 MB was plain JSON (96 service files 215 MB, 97 delay maps 25 MB)
  that `gzip -9` takes to **30.6 MB**; every file unpacks to the sha256 in its
  index. The nightly now stores each `.json` gzip-compressed with
  `Content-Encoding: gzip`, once the Worker answers with
  `x-published-encoding: gzip` (`servePublished`, `worker/src/index.js`);
  `.json.gz` files are stored as they are. Expect the bucket to fall from about
  3 GiB to about 1 GiB as the seven retained uncompressed generations retire.
  Browsers and httpx unpack it themselves, and phones download about a third
  less than Cloudflare's own on-the-fly compression gave (1.0 MB against
  1.43 MB for the 700). Our scripts ask for gzip and unpack it
  (`scripts/published_fetch.py`), because the Worker unpacking for a client
  that does not ask (plain `curl`, Python's urllib) costs **30 to 50 ms of CPU**
  for the largest file (measured in Node), against the free plan's 10 ms a
  request. `journey-times/README.txt` in the bucket says how the files are
  stored, for anyone reading it through the storage API, where nothing unpacks
  them.
- **The delay map's nine weeks (8 November 2026).** The evidence had grown to
  **141 MB compressed** (559,923 traversals, 35 days, every route in the box);
  the bucket held 3.06 GiB of the then 4 after that night's generation (0.39 GiB new).
  From 8 November the map reads 63 days, so the evidence grows towards about
  twice that as method-4+ days fill the longer window (fully by early January
  2027). Only two copies are held (live and rollback), so expect roughly
  **+0.15 to 0.3 GiB**, well inside the 5 GiB cap, and less once files are stored compressed. If it warns, the
  evidence file is the one to shrink first (it is not read by the site). Each
  run downloads about 28 more observation files from GitHub Releases, which
  has no download quota. Peak memory for 35 days of evidence was 4.7 GB parsed;
  the builder now writes the file as it encodes it rather than as one string.
- **Waiting and punctuality files** (`headways-*.json`, `scripts/build_headways.py`,
  added 7 October 2026). Measured on 25 September to 5 October (11 days): 96
  files, 4.8 MB in all, the largest 163 KB raw and 7 KB compressed. The build
  took 24 seconds and **1.9 GB peak memory** with compact rows; a 35-day window
  would need roughly three times that, inside a standard Actions runner's
  16 GB but not a small machine. No new external calls.
- **Identification counts and route reports** (`identification.json`,
  `route-report-*.json`; `scripts/build_identification.py`,
  `scripts/build_route_reports.py`, added 16 October 2026). Measured on
  25 September to 14 October (20 days): one 23 KB identification file and 96
  route reports, 816 KB in all, the largest 10 KB. Each build reads the window
  once, about 35 and 47 seconds locally. No new external calls.
- Every new generation adds per-service documents, summaries and observations,
  then reads each uploaded object back once before switching the pointer.
  Service documents are written compact (`scripts/journey_times_codec.py`; the
  build refuses a file that does not expand back exactly). Measured on
  24 September 2026, one complete method-5 day across all 40 service files is
  4.73 MB compact (11.7 MB in the full form), about 0.9 MB as Brotli. Each
  rebuild stores the whole window again, even when most of it overlaps, so a
  full 35-day generation is roughly 165 MB of service files before maps,
  summaries and read-back. That is an estimate from one weekday, not a 35-day
  measurement, but it puts the **4 GiB published budget about a month of
  nightly builds away**: decide how old generations are retired before then.
  Deleting one breaks its build-pinned (`?jt-build=`) links.
- Heavy processing stays in Actions. The five-day local builder used about
  **832 MiB peak RSS** and 6.96 seconds on the review machine. This does not fit
  the Render free instance and is not a 35-day capacity test. Compact consumer
  projections avoid retaining full raw-report payloads in aggregate jobs;
  benchmark the complete method-4 window before expanding collection or UI
  retention.
- Historical restore downloads are bounded by the current 35-day window and
  the requested month, while the small source catalog retains the complete
  known history. A missing archived day is an error, never silently omitted.
  Timetable archive searches paginate because daily evidence releases can
  push older timetable tags beyond the first page.

## Recorded timetable and delay map — measured sizes

Added 23 September 2026, measured on that day's timetable rather than estimated.

- **The day's timetable now travels inside each observations file**
  (`observations-DAY.json.gz`, key `schedule`), so it is archived wherever the
  observations are: the immutable evidence release, the monthly release and the
  publication bundle. No new upload path, no new request. On 23 September it held
  2,824 scheduled trips over 197 route patterns and 1,135 run-time profiles:
  **about 236 KB gzipped a day**, roughly 15–20% on top of the observation file
  itself. (30–50 KB was expected; run times vary far more per trip than
  assumed, so profiles barely deduplicate. Delta encoding would save about 20%
  and was declined: plain offsets are easier to audit.) At that rate a year of
  recorded timetables is under 90 MB of release storage. Publication refuses a
  day without one.
- **Service documents** fold the window's timetables in as `schedule`, with each
  day pointing at a deduplicated set of trips. Every weekday under one timetable
  is identical, so a 35-day window stores a handful of sets per service.
- **Delay-map files** (`hotspot-map-*.json`, one per service, plus an index):
  48 files and **675 KB in total** for 23 September's timetable before any
  current-method journeys were in them, the largest 66 KB. They grow with the
  cells measured: on 24 September one day of journeys took the 2's file to
  507 KB, over the 500 KB raw cap then in force, and the whole night's
  publication stopped. Map cells now carry only what the map uses (no route
  pattern hash or status; builds named by a 16-character hash), about a third
  smaller, and `check_published.py` judges a file by what a phone downloads:
  at most **200 KB compressed** (gzip, as a cautious stand-in for the Worker's
  Brotli), with a 4 MB raw ceiling. A simulated 2,100-cell file, weekdays and
  weekends for a route like the 2, is about 640 KB raw and 32 KB compressed.
  They are rebuilt into every publication generation, so budget about 1 to 2 MB
  of each generation's share of the 4 GiB published total for them.
- Building the delay map with its geometry took 3.4 seconds and 430 MB peak RSS
  on the review machine. Heavy, but in Actions, and nowhere near Render.
- No new external calls. Stretch geometry comes from the timetable's own shapes;
  where the feed has none (about half of trips), the line runs through the stops
  and is labelled approximate. Filling those from OSRM would mean hundreds of
  requests a night against a public demo server's fair-use terms, so it is not
  done.

## Bus Service Watch origins — by hand, once

`scripts/snls/origins.py` places every Sussex output area (5,573) and says who
lives there. One run, 18 December 2026, about 20 seconds: 28 POSTed queries to
the ONS Output Areas (2021) boundary layer (attributes only, no shapes), two
Nomis tables for the Sussex output areas (TS007B under-16 bands, ~17,000 rows;
TS038, 5,573 rows) and one for the 13 district totals, plus the English Indices
of Deprivation 2025 File 7 CSV from GOV.UK (9.9 MB, saved under `build/snls/`).
No keys, no accounts. The rows (`build/snls/origins.csv`, ~800 KB) stay out of
git; `data/snls/origins_summary.json` (small) is committed. Rerun only when an
input changes (a new Census, new IoD, or the centroid file).

