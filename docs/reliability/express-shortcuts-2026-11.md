# Express shortcuts: the two examples, worked (27 November 2026)

Batch 6 of `docs/PLAN_2026-11-26.md`. You gave two examples: the 6 and the
1X, and the 46 and the 2. Both were worked from the served timetable (build of
26 November, weekday Wednesday 2 December 2026), journeys on the stretch the
two routes share, in the same direction.

## What the timetable says

| Pair | Shared stretch | Slower route, median | Faster route, median | Slower journeys a later faster bus beats (leaving within 15 min) | Gain, median and best |
|---|---|---|---|---|---|
| 6 and 1X, westbound | Churchill Square to Portslade station | 6: 21 min (57 journeys) | 1X: 16 min (80) | 22 of 57 | 3 min, 5 min |
| 6 and 1X, eastbound | Boundary Road to Palmeira Square | 6: 14 min (59) | 1X: 10 min (81) | 13 of 59 | 2 min, 3 min |
| 46 and 2, eastbound | Old Steine to Holmbush Centre | 46: 55 min (46) | 2: 43 min (49) | 15 of 46 | 5 min, 14 min |
| 46 and 2, westbound | Holmbush Centre to Waitrose | 46: 42 min (46) | 2: 35 min (50) | 9 of 46 | 4 min, 7 min |

The gain is the difference in arrival times at the end of the shared stretch.
It includes the wait for the later bus, since that one leaves after the slower
bus. Those journeys are the ones where waiting for the later bus gets you there
sooner.

## What was built (preview)

The "overtaken by a later bus" hint, which needs no change of bus.

- **Server:** `api/overtaken.py` and `/api/overtaken`. For one departure at one
  stop it finds the later bus that reaches the furthest stop both share sooner
  by at least 2 minutes. The later bus must leave within 20 minutes, from the
  same stop or one within the walk the reader allows.
- **Walking limit:** same stop, about 200 m on foot, or about 5 minutes at 80 m a
  minute. On foot is the straight line times 1.3 for streets, not a walked
  route (changed on 28 November after Codex's review: a straight 150 m can be
  far more across a railway).
- **Check:** with a gain of 2 minutes or more, it finds 12 of the 57 westbound
  6s from Churchill Square overtaken by a 1X (about 2 ms each).
- **Wording:** "This 6 will be overtaken: the 14:20 1X gets to Portslade
  Railway Station 4 minutes sooner (by the timetable)." It is labelled as the
  timetable's answer, because a late express can lose.
- **Fares:** the hint changes no bus, so no second fare and no connection to
  miss. When the faster bus is another operator's, it says your ticket may not
  be valid on it.

## Not built yet, and why

- **Changing buses part way** (ride the 6, change to the 1X). It needs fares
  across a change, the site's ticket rules (operator, day tickets, zones), and
  the risk of missing the connection, which `scripts/build_journey_times.py`'s
  measured times could state. That is the weekly `build_shortcuts.py` of the
  plan. The hint above covers the case your examples describe, waiting for the
  faster bus, without any of that.
- **Checking against measured times.** The table above is the timetable. The
  next step is the same comparison from `journey-times` observations, so a
  shortcut that only exists on paper is not offered. Stagecoach's measured
  times first need the reprocess in
  `docs/reliability/delay-map-coverage-2026-11.md`.
- **Live estimates for both buses.** Planned for when both are tracked; the
  preview is timetable only, and says so.
