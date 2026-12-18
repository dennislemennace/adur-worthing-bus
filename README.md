<div align="center">

<img src="brand/mark-120.png" width="96" alt="Worthing Brighton Bus logo">

# Worthing Brighton Bus

**Live bus times, a cross-operator map, and independent evidence of how the
buses really perform on the Sussex coast. Built entirely from open data, open
source, and run on free hosting.**

[**worthingbrightonbus.co.uk**](https://worthingbrightonbus.co.uk) ·
[Take the tour](https://worthingbrightonbus.co.uk/tour.html) ·
[Key figures](https://worthingbrightonbus.co.uk/figures.html) ·
[Compare areas](https://worthingbrightonbus.co.uk/compare.html) ·
[Route reports](https://worthingbrightonbus.co.uk/report.html?service=700&operator=SCSO)

[![Tests](https://github.com/dennislemennace/adur-worthing-bus/actions/workflows/ci.yml/badge.svg)](https://github.com/dennislemennace/adur-worthing-bus/actions/workflows/ci.yml)
[![Timetable](https://github.com/dennislemennace/adur-worthing-bus/actions/workflows/update-timetable.yml/badge.svg)](https://github.com/dennislemennace/adur-worthing-bus/actions/workflows/update-timetable.yml)
[![Code: MIT](https://img.shields.io/badge/code-MIT-1a4b82)](./LICENSE)
[![Content: CC BY 4.0](https://img.shields.io/badge/content-CC%20BY%204.0-1a4b82)](./LICENSE-content.md)
[![Open data: BODS](https://img.shields.io/badge/open%20data-BODS%20%C2%B7%20NaPTAN%20%C2%B7%20OSM-c07808)](./THIRD_PARTY_NOTICES.md)
[![WCAG 2.2 AA](https://img.shields.io/badge/accessibility-WCAG%202.2%20AA-2e7d32)](https://worthingbrightonbus.co.uk/accessibility.html)

</div>

<table>
<tr>
<td width="62%"><img src="media/readme/live-map.png" alt="The live map: every operator's buses on one map of Worthing, Lancing and Shoreham, with a summary of how many are on time"></td>
<td width="38%"><img src="media/readme/stop-board.png" alt="A stop's departure board on a phone: each departure labelled live, on time or timetabled, with strike notices"></td>
</tr>
<tr>
<td><img src="media/readme/route-report.png" alt="A route performance report for the 700: punctuality at timing points by direction and day, with counts"></td>
<td><img src="media/readme/compare.png" alt="The compare page: Adur, Brighton and Hove and Worthing side by side, buses per stop with ranks"></td>
</tr>
</table>

## At a glance

- **What:** a public website for bus passengers and a measurement platform for
  bus service performance, covering Worthing, Adur (Shoreham, Lancing,
  Southwick) and Brighton & Hove, with Sussex-wide comparisons.
- **For:** passengers, campaigners, councillors, journalists and transport
  planners.
- **Operators:** Brighton & Hove, Metrobus, Stagecoach South, Compass Travel,
  National Express and FlixBus, with National Rail alongside.
- **Data:** the Bus Open Data Service (BODS: GTFS, SIRI-VM, GTFS-RT, SIRI-SX,
  NeTEx), NaPTAN, the DVSA register, ONS, Census 2021, DfT statistics and
  OpenStreetMap.
- **Stack:** plain HTML, CSS and JavaScript with Leaflet on GitHub Pages; a
  FastAPI service on Render; a Cloudflare Worker that records the live feeds;
  GitHub Actions for the data pipelines. No framework, no build step, about
  £20 a year to run.
- **Status:** live since September 2026, independent and volunteer-run. Not
  run by, funded by or endorsed by any operator or authority.

## Why it exists

Buses on the Sussex coast are run by several companies and planned by several
councils, and nobody shows the whole picture. Passengers get one operator's
app at a time; councils and campaigners argue without shared, checkable
numbers. This project does two jobs from the same open data:

1. **Help people catch the bus:** every operator on one map, one board and one
   fare checker, with each time honestly labelled live, estimated or
   timetabled.
2. **Show where the network is weak:** record every bus, every minute, and
   publish punctuality, waiting time, bunching and service levels, so the case
   for better buses rests on evidence anyone can check.

Every published figure states what it divides by what, how and when it was
made, and which way its known biases run. The recordings behind it are archived
in public.

---

## Features

### For passengers

| Feature | What it does |
|---|---|
| **Live map, every operator** | Bus positions from BODS (SIRI-VM and GTFS-RT) every 20 seconds, each bus in its own livery; FlixBus and National Express coaches; trains and platforms from Realtime Trains; rail replacement stops. Tap a bus for its stops ahead, fleet number and route history. |
| **Departure boards** | Any stop, across operators. Every row is labelled **Live** (the operator's prediction), **Estimated** (ours, from where the bus is) or **Timetabled**, never mixed. Strike days, diversions and closures shown in place, with the nearest open stop. |
| **Honest live estimates** | Only for buses whose own feed names the journey; they lean early so you're more likely to wait than miss the bus; measured allowances for recorded diversions; a live time even before the bus sets off. Scored every night against RTIG's accuracy windows. |
| **Routes, day and night** | Every route coloured by operator, with stops, timing points, how often it runs today, notices and valid tickets. |
| **Fares and tickets** | Each operator's day-ticket zones on the map and a checker for the cheapest way to cover a journey, including multi-operator, weekly and capped fares. Every price carries its source and check date. |
| **Stop details** | Shelter, seating and step-free access from OpenStreetMap; the last bus home; when buses run each day; share any stop as a link. |
| **Discover** | Places worth a visit along the coast that a bus reaches without changing. |

### For evidence and accountability

| Feature | What it does |
|---|---|
| **Route performance reports** | Rebuilt nightly and printable: punctuality at timing points against the Traffic Commissioners' window, excess waiting time, bunching, where time is lost, and weekly trends, with and without recorded disruptions. |
| **Journey times and delay map** | Median and "allow" times between any two stops, by day type and time of day, and where time is lost segment by segment. |
| **Compare areas** | Any of Sussex's 264 wards and 13 districts side by side, plus the three councils and England: buses per stop and per resident, the last bus, households without a car. |
| **Ward cards** | Every ward on the map shaded by buses per stop, with residents, shelters and councillors, and a draft letter to them. |
| **Key figures** | The headline numbers on one page, including the service gap across the council boundary at Portslade, each with its method and date. |
| **Live data health** | How well each operator's live data and our own estimates performed, re-scored every night. |
| **Travel updates** | Diversions in the operators' own words, FOI replies and analysis. |

**Minimum samples:** a figure needs at least 10 journeys over at least 5 days;
below that the site says "too few", never a number. A journey we did not see is
"missing", never "cancelled".

---

## Ambitions

- **A joined-up network for the coast,** planned across council and operator
  boundaries, with the evidence to show where it falls short.
- **All of Sussex.** The compare page already covers every Sussex ward; the
  live tools are growing out from the coast.
- **FixMyStop Sussex,** in development: report a problem at a bus stop in your
  own words, with numbered photos, and it goes to whoever is actually
  responsible: the county, the district, the parish or the bus company.
- **Bus Service Watch,** in development: which supported services matter most,
  using the Department for Transport's 2026 method for socially necessary
  services, and an early warning when one is cut.
- **Reusable elsewhere.** Everything is open source and built from national
  open data, so another town can run its own.

---

## How it works

```mermaid
flowchart LR
  subgraph Sources["Open data"]
    BODS["BODS<br/>timetables, live positions,<br/>disruptions, fares"]
    Other["NaPTAN · DVSA · ONS<br/>Census · DfT · OpenStreetMap"]
  end
  subgraph Run["Free hosting"]
    Worker["Cloudflare Worker<br/>records feeds every minute"]
    API["FastAPI on Render<br/>boards, buses, estimates"]
    Actions["GitHub Actions<br/>weekly timetable build,<br/>nightly matching and scoring"]
  end
  Site["worthingbrightonbus.co.uk<br/>GitHub Pages"]
  BODS --> Worker --> Actions
  BODS --> API
  Other --> Actions
  Actions -->|"timetable, figures,<br/>reports"| Site
  API -->|"live times"| Site
```

**Measuring performance.** The Worker records the BODS feeds once a minute. Each
night a GitHub Actions job matches every vehicle to its timetabled journey and
times it leaving each stop (the last position within 150 m, so a bus that dwells
is timed when it leaves). Journeys are identified by the operator's declared
journey ID, then by line, first stop and start time, then by position and time;
in recent recordings 96% of tracked journeys were identified from the
operator's own feed.

### Data standards and sources

| Data | Source | Format |
|---|---|---|
| Timetables | Bus Open Data Service, South East GTFS export, rebuilt weekly | GTFS, built into SQLite |
| Live positions | Bus Open Data Service | SIRI-VM, GTFS-RT |
| Disruptions | Bus Open Data Service, plus hand-recorded notices | SIRI-SX |
| Fares | Bus Open Data Service | NeTEx |
| Live predictions | TransportAPI | JSON |
| Stops | NaPTAN | CSV |
| Route registrations | DVSA, Traffic Commissioners' register | CSV |
| Coaches | FlixBus (transport.data.gouv.fr), National Express (BODS) | GTFS, GTFS-RT |
| Trains | Realtime Trains | JSON |
| Liveries and fleet | bustimes.org vehicle list | JSON |
| Stop facilities and maps | OpenStreetMap | ODbL |
| Wards, census and statistics | ONS, Nomis (Census 2021), DfT bus statistics | GeoJSON, CSV, ODS |

Full credits and licences: [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md)
and the site's [About page](https://worthingbrightonbus.co.uk/about.html#data).
Method notes for the published measures are in
[`docs/reliability/`](./docs/reliability/).

### Built to last

| Piece | Where | What it does |
|---|---|---|
| Site | GitHub Pages | Plain HTML, CSS and JavaScript with Leaflet: no framework, no build step |
| API | FastAPI on Render's free tier ([`api/`](./api/)) | Boards, vehicles, routes, journeys and estimates |
| Recorder and submissions | Cloudflare Worker ([`worker/`](./worker/)) | Records the feeds every minute into R2, keeps the API warm, files submissions privately for review |
| Pipelines | GitHub Actions ([`.github/workflows/`](./.github/workflows/)) | Weekly timetable and Sussex network builds; nightly matching, scoring and route reports |

- **Accessibility:** WCAG 2.2 AA: 44 px targets, full keyboard access, a stop
  search that does the map's job without a pointer, dark mode, text size,
  reduced motion and a colour-blind-safe palette.
- **Testing:** Python and Node suites in CI, and
  [`scripts/browser_check.mjs`](./scripts/browser_check.mjs), which drives the
  real site in headless Chrome at phone and desktop sizes, light and dark, and
  checks layout, contrast and reachability.

---

## Running it locally

```sh
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
python -m http.server 8765                       # the site
uvicorn api.main:app --port 8000                 # the API (needs BODS_API_KEY)
```

Open <http://127.0.0.1:8765/?api=http://localhost:8000>. Without `?api=`, the
page uses the deployed API; the override works only from localhost.
`DEBUG_ENABLED=1` turns on `/docs` and the `/api/debug/*` diagnostics.

```sh
.venv/bin/python -m pytest -q        # Python tests
node --test "tests/*.mjs"            # Node tests
node scripts/browser_check.mjs       # with Chrome on --remote-debugging-port=9222
```

## Contributing

Issues and pull requests are welcome. Please keep the frontend plain HTML, CSS
and JavaScript, and the backend plain FastAPI. The site runs on free tiers, so
please ask before adding an external call, a scheduled job or any polling.

Operators, authorities and other regions that want to check the figures or
reuse the platform can reach Connor Ranahan at
<privacy@worthingbrightonbus.co.uk>.

## Licence

- **Code:** MIT ([`LICENSE`](./LICENSE)).
- **Written content and the project's own data:** CC BY 4.0
  ([`LICENSE-content.md`](./LICENSE-content.md)).
- **Third-party data, fonts, libraries, operator names and liveries:** keep
  their own terms ([`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md)).

<sub>Keywords: Worthing bus times · Brighton bus times · Shoreham bus · Sussex
live bus tracker · bus departure boards · Stagecoach 700 · Brighton & Hove Buses
· Metrobus · Compass Travel · Bus Open Data Service (BODS) · GTFS · GTFS-RT ·
SIRI-VM · NeTEx · NaPTAN · bus punctuality · excess waiting time · bus
bunching · transport open data · public transport advocacy · bus service
improvement · Leaflet · FastAPI · Cloudflare Workers · GitHub Pages</sub>
