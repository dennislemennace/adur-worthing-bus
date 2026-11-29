# Runbook

The short, current, authoritative description of how this thing runs.
`docs/archive/ROADMAP.md` is kept as historical planning — it records what was
intended at various points and is not a description of what exists.

## What runs where

| Piece | Where | Notes |
|---|---|---|
| Static site | GitHub Pages, legacy branch build from `main` at `/` | `CNAME` claims `worthingbrightonbus.co.uk`; the `dennislemennace.github.io` URL 301s to it. |
| API | Render (free plan), `api/main.py` | Sleeps when idle; the first request after a sleep is slow. Health check is `/`. |
| Submissions | Cloudflare Worker, `worker/src/index.js` | Files issues in the private `adur-worthing-bus-inbox` repo; nothing is public until published with `scripts/add_*.py`. Secrets set via `wrangler secret put`, never in the repo. |
| Timetable | SQLite, published as a GitHub release asset | The API downloads it at startup and re-checks hourly. |
| Operator notices | Release asset `notices-latest/notices.json`, hourly (`collect-notices.yml`) | Facts and a link only. A page that answers but is not a service-updates page counts as unread; after three hours unread, a `notices-collect` issue opens. |
| Changelist | Release `changes-latest` ("Site changes"), on every push to `main` (`changelist.yml`) | The notes are the newest update's commits; `changelog.json` holds the last 200. Written from commit messages, so a commit's subject and first paragraph are public twice over: write them for a reader. |

## Routine operations

**Rebuild the timetable.** Run the *Update Timetable Data* workflow. It runs
the test suites first, builds, checks the result semantically
(`scripts/check_timetable.py`), commits refreshed evidence, publishes a dated
release, then moves the `timetable-latest` tag onto it.

The build takes out timed waits the BODS GTFS counts twice. Since 18 October
2026 every Stagecoach wait also appears at the stop before the timing point,
and Compass's do too; left in, the 700 east of Worthing was timetabled five
minutes after the buses run, and every board and measurement called those
buses early. The log line `waits counted twice, now counted once, on N kept
trips` says how many journeys were corrected, by operator. If the count drops
to zero, the feed has probably been fixed upstream; if a new operator appears
in it, check one of its journeys against bustimes.org before trusting it. The
rule is in `scripts/build_timetable.py` (`DUPLICATE_WAIT_MAX_GAP_SECS`).

The build swaps BODS's copy of FlixBus for FlixBus's own timetable
(`scripts/flixbus_gtfs.py`), because only FlixBus's trip ids match its live
feeds (`api/flixbus.py`). FlixBus writes times in UTC; the build moves them to
UK time. The log line `FlixBus: N journeys at M stops` says what was merged;
expect about 900 journeys at 4 stops (Brighton station, Preston Park, both
Gatwick terminals). If the file cannot be had, or has nothing here, the build
keeps BODS's copy and raises a `flixbus-timetable` issue: boards still show
the coaches, but FlixBus live times and positions stop matching them until a
later build succeeds. A new FlixBus stop in the area is joined to ours only if
it is within 60 m of one (300 m of a stop BODS's FlixBus copy already uses);
check the `aliases` count against the stops FlixBus lists here.

**Rebuild the static stop list.** `python scripts/build_stops_json.py` writes
`data/stops.json` from `data/timetable.sqlite`. The *Update Timetable Data*
workflow already runs it and commits the result, so this is only for when you
have rebuilt the database by hand. It refuses to write a list of fewer than 800
stops — a short file is worse than none, because the frontend falls back to the
API only when the *fetch* fails, and a successful download of a near-empty list
would give every visitor a blank map.

**If the recorder stops.** The nightly run fails with "only N snapshots" and
opens a *The recorder saved nothing for a day* issue. Every minute it is down is
lost: BODS keeps no history. From `worker/`, `npx wrangler tail
adur-worthing-submissions` shows each minute's result.

- **`feed returned HTTP 403`** means BODS is refusing the recorder's key. A
  wrong key gets 401, from Cloudflare's network as from anywhere else, so 403
  is that key, not the network (checked 19 October 2026, the last time it
  happened). Check the account at bus-data.dft.gov.uk, then set a working
  key with `npx wrangler secret put BODS_API_KEY`. The Render API has its own
  copy of a key: if the key is regenerated, update Render too, or the live
  map stops.
- **`snapshots paused: …`** means the storage budget: see `worker/src/recorder.js`
  and `npx wrangler kv key get r2-usage --binding RATE_LIMIT --remote`.

**If cold starts come back.** The Cloudflare Worker's cron trigger pings the
API every 10 minutes between 07:30 and 23:30 Europe/London. Outside those hours
a cold start is expected, not a fault. Inside them, check the Worker first: in
the Cloudflare dashboard, Workers & Pages → `adur-worthing-submissions` →
Settings → Triggers should list `*/10 6-23 * * *`, and its Logs should show a
`keep-warm HH:MM: HTTP 200` line every 10 minutes. `npx wrangler tail` from
`worker/` shows the same live. The GitHub `keep-warm.yml` workflow is only a
backup; GitHub runs it every few hours, so its run history proves nothing.
The arithmetic behind the window is in `LIMITS.md`: the service is up about
500 hours a month against a 750-hour allowance, so widening the window is not
free.

**Roll back a bad timetable.** Dated releases are retained for historical measurement and replay (no five-release pruning). Copy the
assets from a good one onto the rolling tag:

```sh
gh release download timetable-2026-09-01-0300 -D /tmp/rollback
gh release upload timetable-latest /tmp/rollback/* --clobber
```

Then redeploy the API, or wait an hour for its own refresh. The API verifies a
download before replacing its working copy (`db_is_usable`), so a corrupt
asset will be refused rather than installed.

**Publish a community submission.** `scripts/add_proposal.py --from-issue N`
or `scripts/add_suggestion.py --from-issue N`. Both refuse geometry they
cannot place on this coast, write the category themselves rather than reading
it from the submission, close the issue and clear its `unverified` label.
Both say "approved for publication", not "published": committing and
deploying is still a separate step you have to take.

**Adding a disruption.** No council or operator here publishes to the BODS
disruptions feed, so a closure the site should know about is copied in from the
operator's own page into `data/disruptions.json`:

1. Find the notice. For Brighton & Hove Buses, it is the service-updates page or
   any affected stop's `buses.co.uk/stops/<ATCO>/updates` page. Copy its body
   verbatim into a text file.
2. Find the stop codes it names, with the direction each pole faces:
   `python scripts/add_disruption.py --find "Norfolk Square"`. Take only the
   stops the notice itself lists as not served.
3. Add the entry:
   `python scripts/add_disruption.py --id ... --summary ... --publisher ...
   --source-url ... --starts 2026-09-28T07:00+01:00 --ends ...
   --lines BHBC:1,BHBC:2 --not-served <codes> --diversion
   "towards|routes|street;street|rejoins" --description-file notice.txt`.
   It refuses unknown stops, times without a UTC offset, and entries with no
   source.
4. Run `pytest tests/test_local_disruptions.py`, commit the file and push. The
   API reads it on redeploy.
5. If buses lose time going round it, let live estimates allow for that: in its
   `data/analysis_exclusions.json` entry set `"adjust_predictions": true` and a
   short `"label"` ("the Western Road diversion"). The nightly build measures
   the allowance (`scripts/build_diversion_adjustments.py`) once 30 journeys over
   5 days have gone round, and the API picks it up within the hour; it stops on
   the entry's `to` date. Check it with
   `scripts/backtest_diversion_adjustments.py` before relying on it
   (docs/reliability/diversion-adjustments-backtest-2026-10-15.md).

What it does on the site:
- The entry shows as a notice on every board and Bus tab for its lines and stops.
- A stop not served is not served by the entry's `--lines` only. Their rows
  say "Not calling" and lose their live estimates; other routes at the same
  stop stay live (the 21's notice once took the 27B, 55 and 98 off Elizabeth
  Avenue). The board says no bus calls at all only when the entry names no
  lines, or the entries in force between them name every route that calls
  there. Either way the nearest stops still served on each side are offered,
  worked out from the timetable, with distance, direction and routes.
- A bus nearest a closed stop reads "on diversion".
- Entries stop showing after their end time, and `--prune` removes them.

**One notice, different words for different routes.** The Old Steine notice
of October 2026 (`bhbc-old-steine-2026-10-23`) closed one stop to every bus, but
kept routes towards Imperial Arcade off five more, the 1, 1X, 2 and 7 off two
westbound, and the 25, 25X and 78 off the Old Steine only from 07:00 to 18:00.
Record the notice once, with every route it lists and `--affected-stops` for
the stops it lists as affected, and close with `--not-served` only the stops
none of its routes call at. Then add one sub-entry per group with `--parent <the notice's
id>`. A sub-entry's `--not-served` stops are not served by its own `--lines`
only, so other routes' rows on the same board stay live, and the board names
the routes that skip the stop. Narrow it with `--only-journeys-via <stop>` to
journeys calling at that stop (one direction of a route), and with
`--daily 07:00-18:00` to those hours each day, UK time; outside them it is not
shown at all. A route the operator has not published anything for, but which
is plainly affected (the 700, which Stagecoach did not post), is a sub-entry
with `--observed`: its description is ours, and the site says it was seen on
the road, not that it is anyone's notice. Use `--diversion-stops-served` only
when the notice says every stop on the diversion is served.

**Two publishers, one works.** When a second notice covers the same works for
other routes (the council's Western Road notice for the 700, beside Brighton &
Hove Buses' own), record it as its own entry with `--same-event-as <the first
notice's id>`. Each keeps its own dates, stops and words, but a board showing
both shows one notice with the second's words inside it, as it does for a
sub-entry under its parent.

**Recording it for analysis.** A closure that lasts days or weeks, or changes
the route buses take, distorts the journey times and delay map for as long as it
runs. Add `--record-for-analysis --area "lat,lon;lat,lon;lat,lon;lat,lon"`, the
area being a polygon around the closed and diverted streets. This also writes a
permanent entry to `data/analysis_exclusions.json`, which `--prune` never touches.
It will also not prune a flagged notice whose permanent entry is missing.

The builders mark every journey (`exclusions`) and delay-map cell (`excluded_by`)
the entry touches. Nothing is left out until `--exclude` is passed to
`build_journey_times.py` or `build_delay_hotspots.py`, so deciding to exclude it
later is one flag on a rebuild. The Western Road diversion (28 Sep to 6 Nov 2026)
is the first entry.

**Rebuild the councillor data.** `python scripts/build_representatives.py`.
It refuses to write if coverage falls more than 10% below the existing file;
`--force` if the loss is genuine, which it will be after boundary changes.

**Rebuild the brand mark.** `python scripts/prepare_brand_mark.py` regenerates
every size, the favicons and the share-preview image from
`brand/mark-source.png`. Deterministic — re-running it produces byte-identical
files.

## Tools that change release assets

Do not run these as a routine check. They rewrite committed artefacts and
their diffs need reading.

| Script | Needs | Writes |
|---|---|---|
| `scripts/build_timetable.py` | network (BODS, ~hundreds of MB; OSRM unless `SKIP_OSRM=1`) | `data/timetable.json` |
| `scripts/json_to_sqlite.py` | `data/timetable.json` | `data/timetable.sqlite` |
| `scripts/build_evidence.py` | `data/timetable.sqlite` | `data/boundary_evidence.json` |
| `scripts/build_representatives.py` | network (council directories, ONS) | `data/representatives.json` |
| `scripts/build_icons.py`, `scripts/prepare_bus_icon.py`, `scripts/prepare_brand_mark.py` | Pillow (`requirements-dev.txt`) | `icons/`, `brand/`, favicons |
| `scripts/migrate_proposals_to_atco.py` | — | `data/proposals.json` — one-time migration, already run |

## Tests

```sh
.venv/bin/python -m pytest -q
node --test --test-isolation=none "tests/*.mjs" "worker/test/*.js"
SITE_URL='http://127.0.0.1:8765/' node scripts/browser_check.mjs
```

The browser check needs Chrome on `--remote-debugging-port=9222` and
`scripts/dev_server.py` running. It is timing-sensitive across five viewports;
a lone failure is worth re-running before believing.

## Event travel guides

A travel guide for visitors to a large event in the area: how to reach the
venue by bus and train, from where people stay, with tickets, late buses and
access. The guide is neutral: it covers getting there, never the event's
content, and any large event can have one (a conference, a match, a festival).
The first was for the Green Party conference at the Brighton Centre (2 to 4
October 2026); it hid itself after its `show_until` date and its data is kept
as the template for the next.

**Files.** `data/conference.json` (everything the guide says),
`data/conference_stops.json` (built, for Find my nearest stop),
`conference.js` (rendering, map pins, locator), the menu item and panel in
`index.html`, the `.conf-*` block in `style.css`, `tests/test_conference.py`,
`tests/test_conference.mjs` and `checkConference` in
`scripts/browser_check.mjs`. The view's deep link is `#view=c`.

**For a new event:**

1. Edit `data/conference.json`. Set `conference`, `checked_on`, `show_until`
   (the last day, by London's date) and `"preview_only": true` while it is
   being written. Then set `venue` (`walk_point` is the main entrance;
   walking minutes are measured from it) and `nearest_stops` (`limited: true`
   draws a dashed card for a stop with a thin service). Every place needs
   `id`, `name`, `lat` and `lon`; sources go in `source_url`,
   `coach_sources` and `taxi_source`. Rewrite the prose: `station`
   (including `back_from`), `coaches`, `driving`, `hotel_areas` (a diversion
   goes in `note`), `social_venues`, `tickets` and `tickets_label`,
   `socials_label`, `taxi_ranks`, `accessibility` and `late_night`.
2. Set `derive`: the venue's stop ATCO codes in both directions, a
   representative `day` inside the event, the hours, and the trip floors.
   The timetable (`data/timetable.sqlite`) must cover that day.
3. Fill in the buses and the derived fields:

   ```sh
   .venv/bin/python scripts/build_event_guide.py direct LAT LON   # a place's buses
   .venv/bin/python scripts/build_event_guide.py walks             # walk_minutes, quickest
   .venv/bin/python scripts/build_event_guide.py stops             # conference_stops.json
   ```

4. Rename the menu item and panel tab in `index.html` if "Conference travel
   info" does not fit. The item stays last in the list, with its New badge.
5. Run `tests/test_conference.py`, `tests/test_conference.mjs` and the
   browser check. They read the data, so they need no event-specific edits.
   The browser check only exercises the guide while it is offered: before
   the event, or with `preview_only` set, it skips the guide unless
   `SITE_URL` carries `?preview=1`.
6. When it is ready, set `"preview_only": false` and ship. It leaves the
   menu by itself after `show_until`; `#view=c` then says the event has
   finished.

During the conference, `NEXTBUSES_DAILY_LIMIT` was raised to 5000 in Render
(see `LIMITS.md`). Check the setting before the next event, and whether it
should come back down afterwards.

## Latest verified timetable release

On 8 September 2026, workflow run `34241330364` published
`timetable-2026-09-08-1458` and updated `timetable-latest`. The downloaded
database passes checksum and semantic validation: 14,098 stop times retain
their service-day offset past midnight, with no decreasing trip sequences.
The live API reports the new 5,374 stops, 188 routes and 35,433 trips; the
public evidence hash matches the release. See `docs/archive/REVIEW_FOLLOWUP.md` for
the verification record and scoped commits.

## Known open items

- **23 and 24 September 2026 were measured with method 4**, which discarded
  almost every declared Stagecoach, Metrobus and Compass bus: those operators'
  GTFS-RT `start_date`/`start_time` are UTC, and method 4 read them only as
  local time. The 700 was measured on 12 journeys on 24 September, against
  173 on the 22nd. Method 5 reads both
  (`api/trip_match.declared_start`). Once it is on `main`, re-run each day with
  `gh workflow run process-snapshots.yml -f day=2026-09-23` (then `-24`, and
  any later day processed before the fix). Raw objects leave R2 after 7 days;
  after that only the day's release replay archive can recover it.
  *Done 25 September: both days re-run on method 5 (runs 36141272609 and
  36141290620); the 700 now has 182 and 170 journeys on them.*
- A journey that crosses midnight where the method or timetable build changes
  is published as two partial journeys, because a journey's identity includes
  its method and data version (`observation_contract.row_identity`). On
  22 September 2026 (method 3 to 5) that is 32 of 20,261 journeys across all
  services. The halves cover different stops, so no stop-pair time is counted
  twice, but journey counts include both. The same split will recur at each
  weekly timetable change.
- ~~The published R2 bucket will reach its 4 GiB budget.~~ Retention keeps the
  newest seven generations and prunes unreferenced objects
  (`scripts/prune_published.py`); the nightly run warns past 80%.

- GitHub Pages domain verification (`_github-pages-challenge-*` TXT record) has
  not been added.
- Three update photographs have no recorded provenance: see
  `docs/ASSET_RIGHTS.md`.

## Stop board, last bus home and Route view's stops

**Route buttons.** The buttons above a stop's board list every service that
calls at that pole on any of the next eight days (`services_here` on
`/api/departures`, `Timetable.services_at_stop`), not only those in the
board's two hours. Choosing one with nothing on the board shows its next
timetabled times below it, dated by the day they run (`/api/next-departures`,
`app.js` `showBoardNext`): a weekday-only route asked about on a Saturday
answers with Monday. An empty board shows the next times of every route.

**Stops nearby.** An empty board also carries `nearby_active` on
`/api/departures`: the three nearest stops within 1 km whose own board has a
bus in the next two hours (`api/main.py` `_nearby_active_stops`), each with
its distance, which way to walk, the routes due and where the next bus goes.
Each is asked exactly as its board is, closures included, so a button never
opens another empty board; the search tries the 30 nearest stops at most and
shares the boards' one-minute cache. The page draws them as buttons above the
next times (`app.js` `showBoardNearby`).

**Last bus home.** From Brighton (Old Steine, Churchill Square, North Street)
and from Worthing (the eight Marine Parade poles by the pier), whichever serve
the stop; a stop in one town shows only the other. The boxes are
`Timetable.HUBS`. Coaches are left out, and the last day bus is the one before
the night's longest break in service, so the first 700 of the morning, filed
by GTFS as 03:45 on the day before, is not offered as the last of the evening
(`_last_before_the_night`, tests in `tests/test_stop_services.py`).

**Route view.** Clicking a stop opens a panel at the top of the About tab
(`openRouteStop`): every service calling there with its first and last times
and usual frequency on a weekday, Saturday and Sunday (`services` on
`/api/stop-span`, `Timetable.stop_services`), the last bus home, which day
tickets are valid at the stop, what OpenStreetMap records about it, and a link
to its live departures. All from the timetable and the site's own files: no
live-prediction quota is spent.

## Route reports and live-estimate accuracy

**Route reports** (`report.html?service=700&operator=SCSO`). Built nightly by
`scripts/build_route_reports.py` from the window, `identification.json`, the
headways files and the delay maps, one `route-report-*.json` per service,
checked by `check_published.check_route_report`. Public from 3 November 2026:
offered as a card (`routeReportCardHtml`, app.js) in Bus Performance's Simple
and Detailed views, on the delay map, in Route view for the route chosen, and
in the tour. The page keeps its Draft banner, saying hand-timed checks are
under way, until the roadmap's hand-timed check of stop times has a result.

**Hand timings.** Two phone pages log times seen by hand, kept on the phone
until exported as CSV: `timing.html` at a stop (every bus that calls) and
`ride.html` on a bus (its doors at every stop, the stop found from the phone's
position and correctable in the list). Both export the columns
`scripts/validate_hand_timings.py` reads, so they are checked the same way:
`--timings timings-*.csv rides-*.csv`. A ride gives doors closed as the
departure, a few seconds before the bus moves.

**Live-estimate accuracy.** `scripts/backtest_live_eta.py` replays the live
estimate (`api/live_eta.projected_lateness`) from every timing point a declared
bus was recorded leaving, against when it really left each later stop. Run it
by hand on downloaded observation files. Each estimate is judged by RTIG's
accuracy window for how far ahead it said the bus was (RTIGT041-1.0, December
2020, section 6.9; the windows are in `scripts/rtig_windows.py`, which the
diversion backtest uses too). The current results are
`docs/reliability/live-eta-accuracy-2026-10-25.md`; quote its figures, not the
superseded "within 2 minutes" ones of 16 October. Check each downloaded file
against its `sha256` in `journey-times/index.json` before replaying it.

**What the board showed.** The replay above starts from a fresh timing point,
so it is a ceiling. `scripts/score_served_estimates.py` rebuilds the board
itself for every recorded minute, with the API's own code
(`main._parse_siri_vm`, `_attach_declared_journeys`, `live_eta.project_trip`),
and judges each estimate by RTIG's window. It also counts coverage (departures
with a live time 15 minutes before they were due, and why not), cleardown
(departures still listed after the bus left), first-stop figures, and the
TransportAPI comparison below. The nightly step "Score what the board showed"
scores the night's day while its raw feeds are present;
`scripts/collect_served_window.py` adds the window's other days from the last
generation or from the backfill in `data/reliability/served/`, and publishes
`served-accuracy.json`, which `health.html` reads. A failure there never stops
the night: the step is dropped and the `served-scores` warning raised. To
re-score an old day by hand, restore its feeds and its timetable from its
`evidence.tar.gz` (`scripts/restore_recorded_day.py`; `timetable.sqlite` is in
the archive) and run the script's `day` command, passing `--diversions` only
for days from 16 October 2026, when the board started adding allowances.
Journeys through a recorded disruption are scored under `disrupted|`; the
headline is ordinary days.

**TransportAPI's predictions, kept.** `api/prediction_log.py` keeps each fresh
prediction the board already fetched (no extra calls) and sends batches to the
Worker's `POST /prediction-log` (`worker/src/predlog.js`), which stores them
under `predlog/<day>/` beside the snapshots, inside the recorder's budget. Off
until three settings exist: `PREDICTION_LOG_URL`
(`https://adur-worthing-submissions.dennislemennace.workers.dev/prediction-log`)
and `PREDICTION_LOG_TOKEN` in Render, and the same token as a Worker secret
(`cd worker && npx wrangler secret put PREDICTION_LOG_TOKEN`, then deploy). The
night's scoring compares them with ours on the same departures (`versus` in
the served files). `health.js` shows the comparison only when
`SHOW_NEXTBUSES_COMPARISON` is true, and only past 1,000 departures. Their
licence allows storing and processing the data (Sch. 4, 2.1.3–2.1.4) and asks
for credit (2.3.6); it also asks us not to damage their reputation knowingly
(2.4.4), so publishing a comparison is the maintainer's decision.

**Running recovery.** `scripts/build_running_recovery.py` measures how lateness
changes between timing points (route, timing points, day type, time band, how
late), and `api/recovery.py` looks it up; `scripts/backtest_live_eta.py
--model ... --from-day ...` tests a model on days it never saw. It goes live
only if RTIG acceptable rises and "bus came early" rises by no more than a
point overall or for any operator.

**Estimates before a journey starts.** `live_eta.from_previous_journey` gives
the next journey of a bus's block (Stagecoach and Compass publish blocks) the
lateness it will start with. The board uses it only for the operators in
`main.PREVIOUS_JOURNEY_OPERATORS`, set from the night's `previous_journey`
scores (ours against the timetable on the same departures), and marks those
rows with a ring rather than the live dot.

## Journey times: Simple, Detailed and the delay map

The journey-time view has three parts, each with its own switch in `CONFIG`
at the top of `app.js`:

| Switch | What it shows | Default |
|---|---|---|
| `JOURNEY_TIMES_PUBLIC` | The **Simple** view: type or tap two stops, see how long buses usually take, how long to allow, and how that changes through the day against the timetable. | `true` |
| `JOURNEY_TIMES_DETAILED_PUBLIC` | The **Detailed** view: every evidence filter, cohorts, CSV/JSON exports, the evidence panel. | `false` |
| `DELAY_MAP_PUBLIC` | **Where buses lose time**: road stretches coloured by the median time lost on each. | `false` |

**Service files are compact on the wire.** `build_journey_times.py` writes
each `<service>-<NOC>.json` through `scripts/journey_times_codec.py`, and
refuses to write one that does not expand back to exactly the document it
built. `check_published.py` checks the expanded form, as does the browser
(`jtExpandDocument` in `app.js`), and older full-form builds still load. To
read one by hand:

```sh
python -c 'import json, sys; sys.path.insert(0, "scripts"); import journey_times_codec as c; print(json.dumps(c.expand(json.load(open(sys.argv[1])))))' 700-SCSO.json
```

Ship any change to the encoding on the site before the pipeline publishes it:
a compact build does not render in an `app.js` that predates the decoder.

Both halves (Detailed, and the delay map) are public from 29 September 2026,
labelled experimental; `?preview=1` still reaches anything whose switch is
turned off again. Both views
share one selection and one set of default filters, so the same trip always
shows the same headline number in both; a node test reads the Detailed
controls' defaults out of `index.html` to hold that.

**Choosing stops.** One bar at the top of both views takes a typed stop or a
tap on the map. Suggestions come from the same places as the ticket checker
(`stopPickerIndex`), limited to stops a published service calls at; once From is
chosen, To offers only stops sharing a service with it, and the map shows only
those. Typed words match in any order against the stop's name and its NaPTAN
locality, so "shoreham high" finds the stop NaPTAN calls "High Street". Both
come from `data/stops.json`, which carries `services` and `locality` for every
stop: rebuild it with `scripts/build_stops_json.py` if either is missing.

**Worked examples.** `data/journey_time_presets.json` holds the popular
journeys, grouped by area (Brighton & Hove, Worthing, Shoreham & Lancing,
Between towns), at most five shown per area. They are separate from the ticket
checker's `journey_presets.json`. A preset is only shown when a published
service calls at both ends, so a stale one hides itself rather than failing;
pytest checks the schema and that every stop is in the timetable. When the
network changes, re-check that each still resolves to at least ten journeys
(open it on the site), update `why` and `checked_on`.

**When you travel.** Simple, and the delay map's Simple view, share one pair of
chip rows: Weekdays or Weekends, then All day or one of four periods: morning
peak 08:00–10:00 (`08-10`), daytime 10:00–16:00, evening peak 16:00–18:00
(`16-18`), and early and late, everything else (`other`). The map has no
all-day figure. A choice made in one is the choice the other opens on. The
delay-map pipeline groups its cells by the same hours
(`entry_period` in `scripts/build_delay_hotspots.py`), and a pytest reads
`JT_PERIODS` from `app.js` to hold the two together. The peaks were 07-10 and
16-19 until 24 September 2026: old links open on the new ones, and the first
nightly run after that change reached the site rebuilds the map's cells, so
until it has run the map's peak cells read as not enough journeys.

**How often buses run.** The badge beside the answer is service frequency, not
evidence: plenty of buses is every 15 minutes or better, some up to every 30,
only a few anything less often (`jtFrequency`). It is the typical gap between
departures in the chosen time, from the timetable recorded each night; until a
day type has one, from the tracked buses' departures pooled over at least three
days of that type, so weekends show no badge until a recorded Saturday and
Sunday are in the window. How much evidence sits behind the answer is in its
"Based on" line, and a rough-guide warning below ten journeys over five days
(`JT_PERCENTILE_FLOOR`, `JT_MIN_DAYS`). Below that floor there is no "9 in
10" figure, no "do I need the bus before?" verdict and no slowest time of
day: ten buses timed on one day describe that day.

**The timetable line.** Every observations file now carries the day's timetable
(`schedule`), and service documents fold it in. Charts draw it as a step line
across the day, one per day type. Documents built before 23 September have no
recorded timetable, and their line is drawn from the journeys that were tracked
instead, labelled as such.

**The delay map** colours time *lost on a stretch*, never lateness. Colours:
green under 1 min, yellow 1–2, amber 2–2.5, red 2.5 or more (`DELAY_BANDS`).
A stretch below 30 journeys over 5 days is grey and dashed, never green.
Method-4 data starts on 23 September, so expect "Collecting evidence" for about
a week on the busiest corridors' peaks, several weeks for most services, and
longer for hourly cells. Weekly timetable builds pool per stretch where every
departure they share is scheduled within a minute of the other build, or,
sharing none, their median section time for each day type is
(`ERA_TOLERANCE_SECS`, from 8 November 2026; identical times only before).
The map reads nine weeks of observations (`inputs/window-long`), every other
nightly builder five (`inputs/window`), both from
`scripts/prepare_reliability_inputs.py`. On 8 November 2026 the delay map had
been flat at about a third of cells for a week: quieter hours on hourly routes
cannot reach 30 journeys in five weeks, and every rebuild that moved a stretch
by a minute set its count back to zero.

Before flipping `DELAY_MAP_PUBLIC`: check some coloured stretches against the
journeys behind them (Detailed view, "See journey times for this stretch"), and
confirm the independent validation the 22 September review asked for.

To check a night's output:

```sh
# the day's timetable recorded beside the observations
python3 -c "import gzip,json; d=json.load(gzip.open('observations-YYYY-MM-DD.json.gz','rt')); print(d['schedule']['counts'])"
# the delay-map files, built exactly as the workflow does
.venv/bin/python scripts/build_delay_hotspots.py --observations inputs/window-long \
  --out hotspot-preview.json --map-out hotspot-map --timetable data/timetable.sqlite
```

## Reliability publication and replay (23 September implementation)

### September 30 review changes (local implementation; deploy separately)

Processing method 6 retains disjoint declared vehicle tracks even if their
scheduled windows overlap. Reprocess affected days from verified archives to
apply it; changing the code does not change already published observations.
Do not relabel method-5 observations as method 6.
Delay-map cells pool the compatible v5/v6 traversals while retaining both in
`method_versions`; their timing arithmetic is identical. Method 4 and future
unreviewed versions remain separate. Rebuilding the map therefore retains
eligible v5 history rather than restarting its sample threshold at v6.

New publication archives contain `analysis-inputs.json`, with hashes and exact
source text for the builders, event registry and stop coordinates. Daily replay
archives also include these inputs through `code_sha256`. To restore a
publication's code/data into a separate scratch directory:

```sh
python scripts/replay_inputs.py path/to/analysis-inputs.json /tmp/publication-replay
```

Verify the archive and snapshot against the published manifest first. Run the
restored builders with that publication's archived observations and timetable;
do not substitute today's event registry. Restoration checks hashes and rejects
paths outside the destination before writing anything. It writes into the
chosen directory, so use a new empty directory. Hashes establish consistency
with the trusted manifest, not authenticity of an arbitrary downloaded archive.

Publication now stops if a known operator has at least ten scheduled journeys
inside the recording span and no measured journeys. This catches complete
operator loss; it does not certify each route, feed or independent timing.

Recorder writes require usable accounting less than 70 minutes old and space
reserved for 142 feed objects of at most 1 MiB each. Investigate `snapshots
paused` logs; missing evidence during a pause must not become an on-time claim.
Public pause status and automated alerts remain a follow-up. The API health
endpoint is a separate service and currently has no recorder-state connection;
a future status must name its observation time and show unknown/stale status
instead of presenting an old successful record as current health.

Before release, deploy the site/API/Worker/workflow changes together as needed,
rebuild fare tables to record validity end dates, and rebuild affected evidence.
Keep the production rollback drill, independent timing sample and measured
35-day capacity run as separate unchecked prerequisites. See
[the complete change summary](archive/FIX_SUMMARY_2026-09-30.md) for local validation and
remaining review scope.

This workflow is implemented locally; deployment is not established by this
runbook. See [implementation status](archive/IMPLEMENTATION_DATA_UI_2026-09-22.md) for
validation and the current timetable cohort blocker.

Deploy the compatible Worker routes/recorder, API and frontend before enabling
new processing. The Worker must serve `journey-times/builds/<sha256>/...` as
well as the root index. Leave `JOURNEY_TIMES_PUBLIC` false until recording
coverage, independent timing checks and replay have been verified.

The nightly *Process Snapshots* workflow now:

1. Selects a checksum-verified timetable describing the day and every relevant
   local operator/service cohort, searching all pages of archived releases.
   A global date range is insufficient. The local 21 September build cannot
   validate 23 September for BHBC 25X; do not bypass this as a routine fix.
2. Downloads SIRI and RT independently, accepting either feed on its own.
   The combined object floor is a download sanity check, not a coverage score.
3. Generates method-5 observations and a daily summary; restores every known
   input for the rolling 35-day view and the requested calendar month. Failed
   downloads, altered hashes and wrong-day files stop the run. Old-month reruns
   do not move or widen the latest rolling window.
4. Creates a replay archive of exact recorded objects, timetable, code,
   configuration and runtime-version evidence. Validates all candidate
   derivatives before any release/publication upload.
5. Publishes a unique `reliability-run-<run-id>-<attempt>` release containing
   replay evidence, observations and the complete candidate archive. Assets
   are not overwritten. The historical source catalog remains in the index.
6. Enforces the published bucket's separate 4 GiB budget, uploads the immutable
   generation, reads back and hashes every object, then switches the single
   public `journey-times/index.json` pointer. Old generations remain available.

The manifest is authoritative for observation, summary and rollup versions;
there is no daily Git commit of refreshed summaries. Known legacy inputs are
migrated to unique release assets when restored; that freezes their bytes but
cannot supply missing raw evidence or upgrade their method.

### Local preparation

Use an isolated output directory and the original historical timetable. This
example writes only local files; replace the example date with the input day.
`raw/<day>/` and `rt/<day>/` contain the original recorded objects.

```sh
DAY=2026-09-22
python scripts/timetable_covers.py --timetable replay/timetable.sqlite --day "$DAY"
python scripts/process_snapshots.py --day "$DAY" \
  --snapshots "replay/raw/$DAY" --gtfs-rt "replay/rt/$DAY" \
  --timetable replay/timetable.sqlite --out observations.json \
  --summary-out summary.json
python scripts/archive_reliability_evidence.py --observations observations.json \
  --snapshots replay/raw --rt replay/rt --timetable replay/timetable.sqlite \
  --out evidence.tar.gz
python scripts/build_journey_times.py --observations observations.json \
  --out candidate-journeys --timetable replay/timetable.sqlite
python scripts/build_delay_hotspots.py --observations observations.json \
  --out hotspot-preview.json
python scripts/check_published.py --journey-times candidate-journeys \
  --summaries summary.json
```

Use the workflow's `prepare_reliability_inputs.py` and `publication_bundle.py`
steps for a complete multi-day candidate. A single-day local check does not
validate replacement of the rolling public view.

### Running unattended

Three safeguards let the record run for months without anyone watching:

- **Nothing unprocessed is deleted.** The recorder keeps a raw day past its
  seven days until the published catalogue names it (`archivedDays` in
  `worker/src/recorder.js`). If the nightly runs stop, the recorder pauses at
  its 4 GB budget rather than deleting evidence, and the hourly log line says
  `held unprocessed: <days>`.
- **Missed days catch up by themselves.** After a successful publication the
  nightly run lists the days held in R2 and dispatches a run for the oldest one
  the catalogue lacks (`Process Snapshots <day> (catch-up)`). Each catch-up
  does the same, so a backlog clears a day at a time. A day whose catch-up
  failed is not retried: re-run it by hand once the cause is fixed.
- **Schedules stay switched on.** `keepalive.yml` (Mondays) re-enables the
  scheduled workflows and commits if the repository has been quiet for 45 days.
- **The public bucket has a pre-upload cap.** Before each upload the nightly run
  keeps the newest seven generations plus live/rollback. It reads every retained
  manifest and preserves its referenced evidence objects in older generations,
  deleting only unreferenced objects (`scripts/prune_published.py --objects`).
  Each deletion is logged as `retiring unreferenced object <key>`. An unreadable
  manifest prevents cleanup and emits a workflow warning. Evidence can continue
  growing; publication still stops at the 4 GiB cap rather than breaking links.

- **Warnings reach a person.** A `::warning::` in the log reaches nobody, so
  each check that can warn also writes a notice (`$NOTICES`), and the run's last
  step, `scripts/notify_warnings.py`, turns it into an issue on this repository
  that mentions the owner: an operator's journeys not matching our timetable,
  hours the recorder missed, a catch-up started, the published bucket over 80%,
  or retention unable to delete. One issue per condition: while it continues
  the issue's "Last seen" line is updated silently, and the first night it has
  cleared the issue closes itself with a comment. To mute a known condition,
  close its issue as **not planned**; it stays quiet until it clears and comes
  back. The issues are public, as the repository is.
- **How each journey was identified is published.** `identification.json`
  (`scripts/build_identification.py`) counts, per operator and service over the
  window, the timetabled journeys, those tracked, and how each was known: by
  journey ID, by line, first stop and start time (method 7), or from position.
  Journey times show it under "How we measure" and "Evidence and limitations".

Re-running a day that is already published replaces it. When its raw objects
may have started to expire, demand complete feeds:
`gh workflow run process-snapshots.yml -f day=YYYY-MM-DD -f min_objects_per_feed=1150`.

When the timetable that was in force was itself wrong, publish a corrected
copy of it under a suffixed tag (`timetable-YYYY-MM-DD-HHMM-corrected`, with
its `.sha256` sidecar, the script that made it and what it changed) and name
it: `-f timetable_tag=timetable-YYYY-MM-DD-HHMM-corrected`. The run still checks
the release covers the day. The nightly walk only takes plain dated tags, so a
corrected copy is never picked up by accident.

Once a published day's raw objects have left R2 (seven days), re-run it from
its replay archive instead: `-f replay_from=reliability-run-<run>-<attempt>`,
the release named in that day's `evidence.url` in the published index.
`scripts/restore_recorded_day.py` checks the archive against its evidence
record and every recording against the archive's manifest before the run
reads any of them. The four days before 20 September 2026 have no archive.

### Replay and rollback

Download the source catalog's day-specific replay archive and observation
asset; verify their SHA-256 values against the immutable index before use.
Extract into an isolated directory. `manifest.json` hashes every archived raw
object, code file and timetable; verify all of them. `provenance.json` records
configuration and runtime/package versions. Run the archived code with those
inputs and settings in an isolated environment, and compare observation
identities, epochs, quality flags, intervals and downstream statistics.
Generation timestamps may differ; do not treat timestamp-only differences as
changed measurements. Legacy days without archives cannot pass this replay.

For rollback, obtain the current immutable index's `rollback_index`, verify
that its referenced generation and objects are available and their hashes
match, then replace only the root `journey-times/index.json` with that previous
index using the existing publication credentials. No service file needs an
in-place overwrite. A failed upload/read-back leaves the old pointer active;
its unused release/generation is not proof of successful publication. Check
both fresh and build-pinned links after rollback. These remote recovery steps
have not yet been exercised by this implementation.
