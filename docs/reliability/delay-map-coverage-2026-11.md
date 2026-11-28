# Delay map coverage: the full picture (27 November 2026)

You asked what near-full coverage of the delay map needs. This is the answer,
measured from the published map build of 27 November 2026 (`as_of`
2026-11-27T12:44Z, timetable day 2026-11-26, a window of 62 collected days
from 24 September to 26 November). The scripts and their one input are in
[`delay-map-coverage-2026-11/`](delay-map-coverage-2026-11/). To rerun them,
put the published `hotspot-map-*.json` files in a `maps/` folder beside them,
then run `python dv.py index.json` (the published `index.json`, giving
`day_versions.json`), `python coverage.py` and `python measures.py`.

> **Correction, 28 November 2026: do not quote the figures below yet.** An
> adversarial review (Codex) found three faults in `coverage.py`, now fixed
> and pinned by `tests/test_delay_map_coverage.py`:
>
> - A slot took the last cell in the file, not the cell the map colours it
>   by (`delayCellFor`: one past the floor, then the most journeys). So some
>   slots the map draws counted as undrawn, which understates the 48.0%.
> - The projection ignored the floor's 5 days, so one busy day could count
>   as sufficient the next day. That overstates the 2.2% to 10.4%.
> - The window was 63 collected days, not the pipeline's 63 calendar days.
>
> The figures will be recomputed once Stagecoach's 2 to 26 November are
> reprocessed (below). Until then, the size of each correction is unknown,
> and so is its direction for the measures' costings.

## In short

- **48.0% of what the timetable runs is drawn today**: 3,026 of 6,306 slots,
  where a slot is one stretch between timing points, on weekdays or at
  weekends, in one of the map's four periods (08–10, 10–16, 16–18, other).
  That is 62.6% of the slots that have any cell at all, the figure given on 26
  November.
- **Time alone adds little.** If no timetable changed, a further 2.2% to 10.4%
  of slots would reach the floor within nine weeks, depending on when the older
  eras began. The first cut of 26 November said 22%, because it divided by the
  days a cell was *seen*, not the days it could run.
- **The biggest single gap is a processing fault, now fixed.** Since 2
  November almost every Stagecoach observation has been kept off the map (see
  below). Stagecoach's slots are 23% drawn on weekdays and 10% at weekends.
- **Weekends need a coarser cell or a longer window**, and both are costed
  below. Neither gets near full coverage on its own.
- **A quarter of the slots have no cell at all** (23.3%), for three separate
  reasons, each with its own remedy.

## Where the slots stand

Slowest case: an older era is taken to have begun at the window's start. The
fastest case (older eras began on 21 October) is in the second table.

| Operator, day type | Slots | Drawn now | Within 4 weeks | 5–9 weeks | Never in a 63-day window | No cell yet |
|---|---:|---:|---:|---:|---:|---:|
| B&H weekday | 1,917 | 76% | 0% | 0% | 15% | 8% |
| B&H weekend | 1,727 | 54% | 4% | 0% | 29% | 13% |
| Compass weekday | 793 | 42% | 0% | 0% | 27% | 31% |
| Compass weekend | 680 | 15% | 2% | 0% | 44% | 38% |
| Metrobus weekday | 151 | 30% | 0% | 1% | 16% | 53% |
| Metrobus weekend | 134 | 5% | 2% | 0% | 25% | 67% |
| Stagecoach weekday | 457 | 23% | 2% | 1% | 29% | 44% |
| Stagecoach weekend | 447 | 10% | 3% | 1% | 38% | 48% |
| **All** | **6,306** | **48.0%** | **1.9%** | **0.3%** | **26.5%** | **23.3%** |

Fastest case, all operators: drawn now 48.0%, within 4 weeks 10.1%, 5–9 weeks
0.3%, never 18.3%, no cell 23.3%. Weekdays reach 67.4% at best and weekends
48.2%.

"Never" means the cell's rate (journeys per day of its type since its era
began) times the 45 weekdays or 18 weekend days in a 63-day window is under
30 journeys.

## Why slots stay empty, and what each remedy is worth

### 1. Stagecoach's doubled reports (fixed in code, needs a reprocess)

From 2 November Stagecoach's GTFS-RT sent each bus twice, as "10944" and
"SCSO-10944", both naming the same journey. The nightly processor merged
SIRI-VM's doubled reports (fixed on 2 November) but not GTFS-RT's. Each
journey therefore looked claimed by two buses, and was flagged
`conflicting_declared_vehicles`. The map takes no flagged observation.

| Day | Stagecoach timing-point rows | Flagged conflicting |
|---|---:|---:|
| 30 October | 2,585 | 1% |
| 1 November | 1,553 | 0% |
| 2 November | 2,901 | 54% |
| 3 November | 2,754 | 43% |
| 12 November | 2,922 | 98% |
| 16 November | 2,906 | 97% |

- **Fix:** `scripts/recorded_inputs.py` now merges GTFS-RT's doubled reports
  the same way. The test reproducing the fault failed first, then passed:
  `test_a_bus_gtfs_rt_reports_twice_is_one_bus_and_its_journey_is_not_disputed`
  in `tests/test_review_accuracy.py`.
- **Worth:** most of Stagecoach's 904 slots. Its observations were unflagged
  before 2 November, so its coverage should recover towards the levels of its
  October eras. It cannot be counted exactly until the days are reprocessed.
- **To recover 2–26 November:** re-run *Process Snapshots* for each day with
  `-f day=<day> -f replay_from=<that day's reliability-run release>`. Each day's
  replay archive is attached to its run's release. That is 25 runs, and needs
  your go-ahead. Without it, Stagecoach's map refills over the next nine weeks.

The same flag also keeps these days out of Stagecoach's journey times and
anything else that requires unflagged observations.

### 2. Slots with no cell yet (23.3%, 1,472 slots)

- **688 had a cell in an older era only.** A retime of more than a minute
  starts a new era (the map's `pooling` rule), and the new era starts from
  nothing. Since 1 November that has reset 2% of B&H's and Compass's drawn
  slots, 11% of Stagecoach's weekday slots and 17% of its weekend slots. Time
  fixes these, at the rates in the table.
- **613 sit on 117 stretches never measured in any slot** of the window.
  Compass's 52 and 47 hold 50 of them, all westbound. On 16 November their
  eastbound journeys were matched on 16 trips each, westbound on 1 or 2. The
  westbound buses run, but are not identified as their journeys. *Next step:*
  compare the journey ids Compass's GTFS-RT declares for westbound 47 and 52
  with the timetable's (`scripts/check_declared_journeys.py`). It is an open
  finding; nothing is changed yet.
- **The rest (171)** are stretches measured in some periods but not this
  one: an early or late journey, or one a day.

### 3. Weekends: rate too low for a 63-day window

A weekend cell has 18 days in the window against a weekday cell's 45. Costed
in slots that would be drawn, with eras holding:

| Measure | Slots gained | Cost |
|---|---:|---|
| Pool the four weekend periods into one weekend cell per stretch and era | +682 (10.8%) | Weekend cells lose the time of day. The tooltip says "all day". |
| Pool every period into one cell per day type | +951 (15.1%) | Weekday peaks disappear into the day. Not recommended. |
| A 13-week window | +512 (8.1%) | Older evidence. Pays only while timetables hold that long. |
| An 18-week window | +812 (12.9%) | As above. Eras have lasted 1–5 weeks this autumn. |
| A 26-week window | +1,053 (16.7%) | As above, and the map then describes the spring. |
| Pool every era of a slot (upper bound) | +731 (11.6%) | Mixes timetables more than a minute apart, which the pooling rule exists to prevent. |

The window rows are upper bounds. Every rebuild since 1 November has started
new eras somewhere, and a longer window does nothing for a cell whose era is
younger than the window.

## What near-full coverage needs

1. **Stagecoach:** the processing fix (done), the reprocess of 2–26 November
   (your decision), and then stable eras. Its October retimes reset a
   tenth of its cells.
2. **Weekdays:** time and stable eras. B&H weekdays are at 76% drawn with 8%
   empty, the ceiling the method reaches on a well-identified operator.
3. **Compass's westbound 47 and 52:** the identification gap above. Fixing it
   would draw on up to 50 stretches.
4. **Weekends:** a coarser weekend cell is the cheapest real gain (+10.8%).
   A longer window helps only once timetables stop changing weekly.
5. **Health page:** show the coverage figure regardless, recomputed by the
   map build: "Delay map: 48% of timetabled stretch-periods have enough
   journeys (30 on 5 days), 24 September – 26 November".

Even with every measure, the map will not reach 100%. Journeys that run once a
day, and timing points too close together to bound, stay below any honest
floor.

## Method, data and caveats

- **Slots:** each stretch's `timetabled_hours` in the map files. They come from
  the current timetable, so a slot whose service ended in the window is not
  counted, and one whose service began this week is counted as empty.
- **Era start:** the first day whose timetable build (`data_version`, read
  from the published observation files, 22 October onwards) is in the cell's
  `data_versions`. Observation files before 22 October are no longer
  published. A cell that pools an older build therefore has its era start
  bounded (24 September to 21 October), and both cases are shown.
- **Rate:** the cell's journeys divided by the collected days of its day type
  since its era began. Recording gaps (18 and 19 October) are not counted as
  days it could run.
- **Projection:** that rate, every future day, a 63-day sliding window and
  timetables held as they are. A retime in that time resets the cell, so every
  "within" figure is an upper bound. The five-day floor is always met first at
  these rates.
- **Pooling measures:** journeys summed across the pooled cells. Distinct days
  are taken as the largest single cell's, which understates them, so the
  measure is slightly conservative.
- **Data version:** published map build `as_of` 2026-11-27T12:44Z. Observation
  files for 2–16 November (fault rates). Day versions in
  `delay-map-coverage-2026-11/day_versions.json`.
- **Bias:** the fault, and the slots defined from the current timetable, both
  make today's coverage look lower than the method can achieve. The projection
  ignores retimes, which makes it look faster.
