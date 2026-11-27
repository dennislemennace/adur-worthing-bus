# Where the operators' notices can come from (27 November 2026)

Batch 4.1 of `docs/PLAN_2026-11-26.md`: for each source you named, its
robots.txt, its terms of reuse, and whether its notices can be read without
running the page's JavaScript. The plan's rule was that a source failing the
check is dropped or becomes link only, and that you are told why.

| Source | robots.txt | Terms of reuse | Notices readable | Verdict |
|---|---|---|---|---|
| Brighton & Hove Buses, [service updates](https://www.buses.co.uk/service-updates) | None published (404) | "Copyright in these pages is owned by Brighton & Hove Bus and Coach Company Ltd": a personal print copy is allowed, and "All other use is prohibited" ([terms](https://www.buses.co.uk/terms-and-conditions)) | Yes, in the HTML: title, in-force window, routes, stops | **Facts and a link**, collected hourly. Not their words. |
| Metrobus, [service updates](https://www.metrobus.co.uk/service-updates) | None published (404) | The same Go-Ahead site as B&H; its terms are taken to say the same | Yes, the same layout | **Facts and a link**, collected hourly. |
| Stagecoach South, [service updates](https://www.stagecoachbus.com/service-updates) | Allows it (blocks only system paths) | Personal use only, "not to use our website for any commercial or business purposes", authorship to be acknowledged ([terms](https://www.stagecoachbus.com/terms-of-website-use)) | No: the page loads its notices with JavaScript | **Link only.** Dropped from the collector. |
| Compass Travel, [service updates](https://www.compass-travel.co.uk/service-updates/) | Allows it, with a 10-second crawl delay | No website terms published, only conditions of carriage and privacy | No: no notices in the HTML, and its RSS feed has none | **Link only.** Dropped from the collector. |
| Brighton & Hove City Council, [road maintenance programme](https://www.brighton-hove.gov.uk/travel-and-road-safety/roads-and-highways/road-maintenance-programme-2026-2027) | Allows it | Open Government Licence v3.0 ([our council website](https://www.brighton-hove.gov.uk/about-website/our-council-website)) | Yes | **Allowed with attribution.** Not collected yet: it lists planned works, not bus notices, so it needs matching to routes first. |
| West Sussex County Council, [roadworks](https://www.westsussex.gov.uk/roads-and-travel/roadworks-and-projects/roadworks/roadworks-map/) | Allows it (its own site) | Its roadworks are on one.network, a third-party map | No: an interactive map | **Link only.** Dropped. |

## What this changes from the plan

- **The operators' own words** were the plan's choice for wording. B&H's terms
  forbid copying them, and Metrobus's site is the same. The collector
  therefore keeps the title, the routes and stops named, and the in-force
  window. It links to the notice, and Travel Updates says "From Brighton &
  Hove Buses' website, collected automatically at 14:07. The details are in
  their notice."
- **"Logged first"** needs a notice's own published date. Neither collected
  source gives one: the date shown is when it is in force, written relative
  to the day ("Today 18:00 - 20th Dec 2026"). So the comparison is not shown.
  Each notice keeps when we first saw it (`first_seen`), ready if a source
  starts publishing dates.
- **Closing stops automatically** from a notice was to need an exact stop
  match with the detector agreeing. The collected stop names are written
  "Diplocks Way, SW-bound", not as our stop list writes them. Matching waits
  for a week of collected notices, to see how often an exact match exists.

## Found on the way: strikes on 1, 10 and 19 December

On 27 November both B&H's and Metrobus's pages carried "Travel Advice for
Strike Days". It says industrial action on Tuesday 1, Thursday 10 and Saturday
19 December will cause significant disruption, and advises other travel
arrangements. Once the collector runs, this notice reaches every B&H and
Metrobus board, as a network notice. The timetable for 1 December, corrected
in batch 0, shows a normal Tuesday, which is what B&H's timetable says; the
strike is what the notice says.

## Load

Two requests an hour, one to each Go-Ahead site, named
("worthingbrightonbus.co.uk notice check"). Published as the release asset
`notices-latest/notices.json` (`.github/workflows/collect-notices.yml`), read
by the API hourly (`/api/operator-notices`).
