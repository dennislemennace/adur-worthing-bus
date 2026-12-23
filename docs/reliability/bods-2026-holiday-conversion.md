# BODS's timetable data and the 2026 holidays

## If you came here from a stop board

Over Christmas and New Year the national timetable data does not always match
what the bus companies say they will run. Where we can, our boards show what
the companies' own Christmas pages say (read on 22 and 23 December 2026):

- **Christmas Eve:** Compass runs its school holiday timetable, with earlier
  last buses on the 37, 47 and 52. Metrobus's 270 and 272 run.
- **Christmas Day:** no Compass buses. Stagecoach runs only a few 700s between
  Chichester and Havant.
- **Boxing Day:** no Compass buses. Stagecoach runs its Sunday timetable,
  without the night buses.
- **New Year's Eve:** Stagecoach runs its Saturday timetable, with earlier last
  buses on the 701 and on routes from Chichester. Compass runs its school
  holiday timetable.
- **New Year's Day:** round Worthing, Stagecoach runs only the 5, 11, 700 and
  701, to special timetables that are not in the national data. We copied them
  from [Stagecoach's Christmas page][sc]. The times at the main stops are
  Stagecoach's. **The times at the stops in between are our estimate**, so allow
  a few minutes. Compass runs its Sunday timetable.

The rest of this page is the evidence for each change.

## How this was checked

Checked 26 November 2026 against BODS's south-east GTFS, `feed_version
20261124_044012`, and the operators' own TransXChange in BODS's bulk archive
(`https://data.bus-data.dft.gov.uk/timetable/download/bulk_archive`, the
archive of 26 November). This site corrects these faults, and others found
since (sections 3 and 4), in its weekly timetable build
(`scripts/timetable_corrections.py`, entries and caveats in
`data/timetable_corrections.json`), and a board on an affected day says so.

## 1. New Year's Eve arrives as 1 December

**What the operators publish.** Brighton & Hove's route 7 file for 29 November
to 20 December, and Stagecoach's two Coastliner 700 files (`PK0002571-53` V31
and `PK0002571-116` V1), never mention 1 December. Every profile that does not
run on holidays lists the same 13: Christmas Day, Boxing Day, Good Friday, New
Year's Day, the late summer, May and spring holidays, Easter Monday, the three
substitute days, Christmas Eve and New Year's Eve. Brighton & Hove's own
website shows route 7 running its normal Tuesday timetable on 1 December.

**What BODS's GTFS says.**

- Brighton & Hove route 7, Monday to Friday, 29 November to 20 December:
  calendar `18949` removes one date, 1 December. No holiday falls in that
  window.
- The 700, Monday to Friday (calendar `83`, 184 journeys, the same 184 as the
  V1 file): it removes every one of its holidays, except that 31 December is
  missing and 1 December is there instead. Its Sunday calendar (`806`, 130 +
  122 journeys) does the same.
- Across the region: of the 313 calendars covering December that skip
  Christmas Eve, 268 also skip 1 December, and only 11 skip 31 December outside
  a school-holiday run.
- The fault works both ways. Services that run *only* on New Year's Eve are
  added on 1 December. A Thursday-only calendar (First Essex 703) and a
  Saturday-only one are added on Tuesday 1 December, and calendars that run
  only on holidays are added on 1 December alongside them, which is why some
  operators show more trips on 1 December than on a normal Tuesday.
- Services dated day by day (school days) have 1 December missing from
  otherwise unbroken runs of weekdays.

**What it does.**

- On 1 December 2026, 30 of the region's 49 larger operators lose over half
  their trips against Tuesday 8 December. Brighton & Hove and the 700 lose
  every one.
- On 31 December, journeys the operators exclude on New Year's Eve stay in,
  while their New Year's Eve services sit on 1 December instead.

**Not this.** The earlier explanation, that St Andrew's Day's 2025 substitute
date was carried over, does not fit. The files above contain no Scottish
holiday at all. And it would not explain 31 December going missing, or
Thursday and Saturday services being added on a Tuesday.

## 2. Christmas Day and New Year's Day services that never run

Brighton & Hove's route 7 files define both services:

- a Christmas Day service: `…20261220_20261226_2464816.xml`, Friday, running
  on Christmas Day;
- a New Year's Day service: `…20261231_20270102_2465233.xml`, Monday and
  Friday, running on New Year's Day.

BODS's calendars for them (`16612` and `18970`) remove 25 December and 1
January, the only days each can run, so the services vanish. Brighton & Hove's
website lists route 7 on both days (144 and 808 times).

Each profile also lists `ChristmasDayHoliday` or `NewYearsDayHoliday` (the
substitute days) among the days it does not run. Neither falls on a weekend in
2026–27, so neither should be a date at all. It looks as if they are being
turned into the day itself. That is our reading, not shown.

## 3. Sunday 20 December listed twice

Checked 11 December 2026 against our timetable build of 9 December, from
BODS's south-east GTFS (the build does not record BODS's feed version).

**What the data says.** Brighton & Hove's Sunday calendar for 29 November to
20 December (service `20368`) and its Sunday calendar for 20 to 26 December
(service `1699`) both run on Sunday 20 December. Each has 2,165 journeys, and
every one leaves the same first stop at the same time as one in the other:
4,330 journeys that day, against 2,165 on Sunday 13 and Sunday 27 December.
1,961 are identical throughout. The other 204, on routes 1, 7, 23, N1 and N7,
leave out Chesham Street (`149000006425`) in the later period.

**What it does.** Every Brighton & Hove bus on that day would be listed twice,
on the boards and in the travel aid's route packs.

**What we do.** The ending period stands down for that one day, so each bus is
listed once, as the later period has it (`drop_overlap_duplicates` in
`scripts/timetable_corrections.py`). It applies only where one period ends on
the day the next begins, between 1 December 2026 and 31 January 2027, and only
when every journey of the ending period that day has such a twin. No other day
from 7 December 2026 to 10 January 2027 shows the pattern for Brighton & Hove,
Stagecoach South, Metrobus or Compass.

**Not known.** Whether the overlap is in Brighton & Hove's TransXChange or in
BODS's conversion, and which period is right about Chesham Street on 20
December.

## 4. Days the operators' data leaves empty, or fills with the wrong buses

First checked 11 December 2026 against our timetable build of 9 December.
Checked again 22 December, day by day from 22 December to 5 January, on BODS's
south-east GTFS `20261222_051046` against each operator's own Christmas page,
read the same day. RTIG's advice to operators (*Christmas & New Year Timetable
Data 2026-27*, RTIGT068, September 2026) asked for this season's data in BODS
by 19 November 2026.

| Day | The operator says | Its data has | What we do |
|---|---|---|---|
| Thu 24 Dec | Compass: "normal School Holiday service", with earlier last buses on the 37, 47 and 52 ([page][ct]) | 102 journeys, all of them Sunday's 37, 37B, 47 and 52 | those come off; the timetable of Thursday 18 February 2027 (school holidays) runs, up to the last buses Compass lists: 510 journeys |
| Thu 24 Dec | Metrobus: "Monday to Friday (school holiday) service" ([page][mb]) | no 270 or 272, against 27 and 22 journeys on Wed 23 Dec | both run as on 23 December |
| Fri 25 and Sat 26 Dec | Compass: "services not operating anywhere" ([page][ct]) | 42 journeys each day: Sunday's 47 and 52 | they come off |
| Fri 25 Dec and Fri 1 Jan | Stagecoach South, Guildford and Haslemere: "No service" ([page][sc]) | none, but **we** added 52 a day on the 63 and 70 (below) | fixed 22 December |
| Sat 26 Dec | Stagecoach South: "Sunday service except overnight buses will not run" ([page][sc]) | 70 journeys against 788 on Sun 27 Dec | its 27 December calendars run, less the N700 |
| Thu 31 Dec | Stagecoach South: "Saturday service, including N700" round Worthing; "Saturday service with early finish" round Chichester; early last buses for the 701 ([page][sc]) | 62 journeys (routes 7, 63, 70) against 1,425 on Sat 2 Jan | Worthing's routes run as on 2 January; Chichester's and the 701 as on 24 December, whose last buses match the page |
| Thu 31 Dec | Compass: "normal School Holiday service" ([page][ct]) | 102 journeys, all Sunday's | those come off; the timetable of 18 February runs: 522 journeys |
| Fri 1 Jan | Compass: "Sunday service only" ([page][ct]) | the 47 and 52, but no 37 or 37B | both run as on Sunday 27 December |
| Fri 1 Jan | Metrobus: "Friday 1st January - Sunday service" ([page][mb], updated 17 Nov 2026) | no journeys against 913 on Sun 27 Dec | its 27 December calendars run |
| Fri 1 Jan | Stagecoach South: "Special timetables on services 5, 11, 700 & 701" ([page][sc]) | no journeys on any of the four, against 292 on Sun 3 Jan | added 23 December from its own timetables, 134 journeys (below) |

[sc]: https://www.stagecoachbus.com/promos-and-offers/south/christmas-and-new-year-bus-timetables
[mb]: https://www.metrobus.co.uk/christmas
[ct]: https://www.compass-travel.co.uk/christmas/

**Our own mistake.** The rule of section 2 puts a day back when a short
calendar has no running day left. Stagecoach's old weekday timetable for the 63
and 70 (Horsham, Haslemere and Guildford) looked like that: a newer one
replaced it, so every weekday from 22 December had been taken out. The rule put
back 25 December and 1 January, and this site listed 52 journeys on each day
that will not run. A calendar that stops on any ordinary day is now left alone.

**New Year's Day, from Stagecoach's own timetables.** Its page links one for
each route (files dated 27 November 2026), giving the times at the main stops. We
added every journey they print: 23 on the 5, 22 on the 11, 60 on the 700 and 29
on the 701. The printed times are used as they are. Where a bus waits, the board
gives the time it leaves. Each journey calls at its route's usual stops, and a
stop between two printed ones keeps its usual share of the time between them, to
the nearest minute. Checked by reading the finished timetable back against the
four files: every time they print is there, apart from arrivals before a wait,
and nothing else appears at those stops. The 69 and the 700s west of
Littlehampton also run, but none of their stops is on our boards, so they are
not added.

**Corrected since the first check.** Stagecoach's Christmas Eve was missing on
9 December (62 journeys). BODS's file of 22 December has it: 1,234 journeys,
ending with the last buses on Stagecoach's page. Our notice for that day
switched itself off. From 18 to 22 December we also ran the 701 and the 700
between Chichester and Littlehampton as a full Saturday on New Year's Eve, with
evening journeys after the last ones Stagecoach lists.

Metrobus's Christmas-week Sunday calendar is dated 27 December to 1 January,
yet removes 1 January. That fits section 2: RTIG's advice has operators mark
the substitute days, including NewYearsDayHoliday, as days of non-operation
even in a year they do not fall, and the conversion appears to land that on
New Year's Day itself. Our reading, not shown: the operators' TransXChange for
these calendars was not read.

Each entry stands down by itself once the feed is put right: when the operator
has more than a quarter of the journeys of the day it is compared with or, for
Compass's Sunday buses, when any journey that day is not one of Sunday's.

Brighton & Hove needed nothing: apart from the 13 on Boxing Day (below), its
routes on each day are the ones its [page][bh] lists, and the last buses we
compared for Christmas Eve (routes 1, 2, 6, 25, 46 and 49) match.

**Still missing.** These run, but are not in the data, and we have not added
them. All but the last are outside the area our boards cover:

- Stagecoach's 69, and its 700s west of Littlehampton, on New Year's Day;
- its extra 700s between Chichester and Bognor Regis on New Year's Eve, from
  21:15 until after 04:00;
- its 700 between Chichester, Havant and Portsmouth on 24 and 31 December;
- Brighton & Hove's 13 on Boxing Day.

[bh]: https://www.buses.co.uk/christmas

## 5. Caveats

- Shown in full for Brighton & Hove route 7 and the Coastliner 700. Other
  operators' files were not all read. The pattern across the feed fits, but is
  not proof for each one.
- The counts are of scheduled trips in one region's file (south east), not of
  buses or passengers. Other regions were not checked.
- What each operator actually runs on New Year's Eve evening is not
  established. Our correction restores what their files say.
- Our correction leaves a 1 December exception alone where it sits in a run of
  dates. A school genuinely closed on 1 December and dated day by day would
  wrongly get the day back.

## 6. What would show this wrong

An operator saying it runs no service, or a reduced one, on 1 December 2026, or
that its regular timetable runs on New Year's Eve. Or a TransXChange file that
names 1 December as a day of non-operation.

## 7. Reproduce

```sh
curl -L -o south_east.zip https://data.bus-data.dft.gov.uk/timetable/download/gtfs-file/south_east/
python docs/reliability/bods_holiday_check.py south_east.zip
```

The script is `docs/reliability/bods_holiday_check.py` in this repository. Its
output on feed `20261124_044012` gives the figures in section 1.
