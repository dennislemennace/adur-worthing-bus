# When the buses went back to Western Road (10 November 2026)

The evidence behind the end of the Western Road diversion in
`data/disruptions.json` and `data/analysis_exclusions.json`. Rebuilt on 28
November 2026, after Codex's review found that the figures cited mutable
file names with no build identities, counts or uncertainty.

## Value

- **Brighton & Hove:** back on Western Road from the 14:00 hour on 10 November
  2026. The first journey back was seen at Palmeira Square at 14:05, and at
  the closed stops at 14:07. Brighton & Hove's notice gave 6 November.
- **The 700:** back in the same hour. Its first journey back was seen at
  Palmeira Square at 14:02, and called at Brunswick Place at 14:03.
- **The 700's westbound time** from Churchill Square to King Alfred (median of
  the day's journeys seen at both): 13.1 to 15.5 minutes on weekdays 3 to 9
  November, and 11.8 to 12.1 minutes on weekdays 11 to 13 and 16 November.
  On the weekend of 14 and 15 November it was 11.1 to 11.4.

| Day | Brighton & Hove: near the closed stops, of journeys at Palmeira Square | The 700 |
|---|---:|---:|
| 3 to 9 November (each day) | 2 to 7 of 710 to 1,163 (0.2% to 1.0%) | 0 of 97 to 165 (0%) |
| 10 November, the whole day | 300 of 1,169 (25.7%) | 40 of 156 (25.6%) |
| 10 November, 13:00 hour | 1 of 67 | 0 of 7 |
| 10 November, 14:00 hour | 34 of 77 | 7 of 9 |
| 11 to 16 November (each day) | 399 to 646 of 728 to 1,189 (49.8% to 54.9%) | 69 to 110 of 107 to 161 (55.9% to 69.2%) |

All the counts are in `results.json`, by day and hour.

## Method

`measure.py`, run on the published observation files for 3 to 16 November.
`manifest.json` gives each file's sha256 and its timetable build
(`data_version`).

- **The count:** journeys seen at Palmeira Square by an actual sighting
  (`estimated` false).
- **The share:** of those, the journeys also seen within 40 m of Norfolk
  Square or Brunswick Place.
- **"Back":** an hour counts as back once a quarter or more of at least five
  journeys were near the stops. Closed, the share is GPS noise. Open, it is
  the routes' usual share, because positions come once a minute and a bus is
  seen at only some of its stops.

## Data version

The 14 inputs were built with method version 7, against three timetable
builds:

- `timetable.sqlite sha256:007e98e9…`
- `20ccce32…`
- `e50beb91…`

The full hashes are in `manifest.json`.

## As of

28 November 2026.

## Caveats

- **The transition hour is excluded whole.** The analysis exclusion runs to
  14:59 on 10 November, not to a minute. That is the conservative choice: some
  journeys from 14:00 to 14:59 ran the normal way and are set aside with the
  diverted ones. It never counts a diverted journey as normal.
- **Stagecoach's files will change.** From 2 November, Stagecoach's GTFS-RT
  sent each bus twice, and the 700's observations in these files were built
  before that was fixed (`scripts/recorded_inputs.py`). The sightings counted
  here are positions and are unaffected by the match flag. Even so,
  reprocessing those days changes the files and their hashes, so run this
  again from the reprocessed files. If the figures change, update the entries.
- **40 m is a choice.** A bus on a parallel street 40 m away would count. None
  of the diversion roads runs that close to the two stops, and the closed days
  show at most 1% near them.
- **The before and after times are medians of all the day's journeys,** in
  every traffic condition. The fall after 10 November is the diversion
  ending, and traffic varies from day to day too.
