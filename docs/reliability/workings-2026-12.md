# Which journey a bus works next: BlockRef, and whether Mondays differ

Measured 11 December 2026 on twelve recorded weekdays, 23 November to
9 December 2026 (1 December, the strike day, left out). Learning only: nothing
on the site uses this yet.

## The questions

Another project that tracks buses from BODS (nickw1/bods-experiments, GPL-3.0;
ideas only, no code taken) reads each bus's **BlockRef**, the working number
SIRI-VM carries, and says Mondays have different workings from Tuesday to
Friday. This site does not read BlockRef: `api/turnarounds.py` learns which
journey a bus works next from the journeys buses really ran, by service,
terminus, day type and time band, and `api/recovery.py` folds Monday into
"weekday". So:

1. Do our operators send BlockRef, and does it follow a bus through its day?
2. Would it name the next journey better than learning from earlier days?
3. Are Mondays different here?

## Method

- Input: each day's raw SIRI-VM snapshots from its `reliability-run-*`
  release (`evidence.tar.gz`, `raw/`), as recorded by the Worker, about one a
  minute. Brighton & Hove (BHBC), Compass (COMT), Metrobus (METR) and
  Stagecoach South (SCSO) only.
- A journey is its line, direction, first stop and scheduled start
  (`OriginAimedDepartureTime`, in UK time). Brighton & Hove sends no start
  time, so its journeys are told apart by `DatedVehicleJourneyRef` instead.
  A journey seen in fewer than two reports is dropped, as is B&H's "RTL"
  retail running.
- A **pair** is two journeys the same bus ran one after the other, the second
  starting within 60 minutes of the last report on the first (as
  `api/turnarounds.py`'s `WITHIN_SECS`), both inside the recorded area.
- Two ways of naming a bus's next journey, each learned from earlier days of
  the same type (up to three; Monday from Mondays, Tuesday to Friday from
  those), majority vote, judged right only if it names exactly the journey
  the bus really ran next:
  - **BlockRef**: the journey after this one in the same block on those days;
  - **History**: what the bus that ran this same journey ran next on those days.
- Monday test: each test day scored twice, once learning from the latest
  Monday only and once from the latest Tuesday to Friday only.
- Scripts: `workings-2026-12/extract.py` (one day's `raw/` folder to a JSON
  of runs) and `workings-2026-12/analyse.py` (reads the day files placed
  beside it).

## Results

### 1. BlockRef as sent (all twelve days)

| operator | journeys | BlockRef filled | bus keeps one block all day | next journey in the same block | block worked by more than one bus in a day |
|---|---:|---:|---:|---:|---:|
| Brighton & Hove | 43,982 | 100% | 3% | 77% of 34,409 | 87% |
| Compass | 3,027 | 100% | 32% | 79% of 2,572 | 66% |
| Metrobus | 1,605 | 100% | 38% | 100% of 783 | 21% |
| Stagecoach | 7,822 | 100% | 29% | 97% of 5,046 | 71% |

Every operator fills it in, and it is never the fleet number. But at Brighton
& Hove (555 distinct values on 8 December) and Compass a block passes from
bus to bus during the day and a bus moves between blocks: it behaves like a
driver's duty, not the bus's working. Stagecoach's and Metrobus's follow the
bus from one journey to the next.

### 2. Naming the next journey (test days 30 November to 9 December)

| operator | pairs | BlockRef: answers / right | History: answers / right | both answer: BlockRef / History |
|---|---:|---:|---:|---:|
| Brighton & Hove | 20,045 | 88% / 81% | 98% / 97% | 81% / 97% (17,414) |
| Compass | 1,501 | 90% / 82% | 99% / 98% | 82% / 98% (1,344) |
| Metrobus | 459 | 100% / 100% | 99% / 100% | 100% / 100% (456) |
| Stagecoach | 2,934 | 94% / 90% | 96% / 91% | 90% / 91% (2,731) |

Where history has no answer, BlockRef rarely rescues it: of 485 such Brighton
& Hove pairs it answered 173 and was right on 89. Keyed by block and line
together it did no better (B&H 70% answered, 84% right).

### 3. Are Mondays different? (exact journey, history method)

| test days | learned from | B&H | Compass | Metrobus | Stagecoach |
|---|---|---:|---:|---:|---:|
| Mondays | last Monday | 95% | 97% | 100% | 91% |
| Mondays | last Tue-Fri | 95% | 97% | 99% | 91% |
| Tue-Fri | last Monday | 96% | 98% | 100% | 96% |
| Tue-Fri | last Tue-Fri | 96% | 97% | 100% | 96% |

No: on these days a Monday's workings are named as well from a Tuesday to
Friday as from another Monday, and the other way round.

## What it means

- **BlockRef: not worth adopting.** It adds nothing where the bus's own
  history answers, and is a weak fallback where history is silent. At
  Brighton & Hove and Compass it does not describe the bus at all.
- **Mondays: no change needed** to `api/recovery.py`'s day types for
  workings.
- **Worth testing next:** learning the next journey per exact journey, as the
  History method here does, named it right 96-98% of the time for Brighton &
  Hove and Compass. `api/turnarounds.py`'s docstring gives 86% (B&H) to 97%
  (Stagecoach) for its coarser service, terminus and time-band cells, measured
  on 13 days from 22 October to 1 November 2026. The two are **not**
  comparable as they stand (different days, and the turnarounds figure judges
  the service and gap, not one exact journey), so the next step is to replay
  both on the same days before changing anything.

## Caveats

- Only pairs seen inside the recorded area count; journeys mostly outside it
  (much of Metrobus's network) are under-represented, and pairs separated by
  a gap of more than 60 minutes are left out.
- Brighton & Hove's journey key leans on `DatedVehicleJourneyRef` being the
  same for the same journey from day to day. The history method's 97% says it
  mostly is, but it was not checked against the timetable.
- Three weeks inside one timetable period, before Christmas. Term dates and
  timetable changes move workings and were not tested.
- Twelve days of evidence; each figure is a share of pairs, not of days.

## What would show this wrong

A replay of `build_turnarounds.py`'s cells on these same days scoring at or
above 96% for Brighton & Hove would remove the case for per-journey learning.
A term-time change or a Monday-only timetable would reopen the Monday question.
