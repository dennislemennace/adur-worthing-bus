# Lessons from other bus trackers (27 November 2026)

Batch 2.2 of `docs/PLAN_2026-11-26.md`. Each source was read on 27 November
2026, from its public pages and its README. Each lesson is marked **adopt**,
**already** (we do it), **later** or **skip**, with the reason. No code was
copied. bristolbusbot is AGPL-3.0, Travigo GPL-3.0, OneBusAway's web frontend
AGPL-3.0 (its servers Apache-2.0), and bus-metrics-england MIT. Ideas are
taken, never text or code.

## Sources

| Source | What it is | Licence |
|---|---|---|
| [bristolbuses.live](https://bristolbuses.live/) and [bristol-bus-bot/bristolbusbot](https://github.com/bristol-bus-bot/bristolbusbot) | A live map, departure board and punctuality audit for the West of England, on a Raspberry Pi | AGPL-3.0-only (one part MPL-2.0) |
| [wheresthebus.co.uk](https://wheresthebus.co.uk/) | A national live map, with stop search, alerts and a paid tier | Not open source |
| [livebustimes.co.uk](https://livebustimes.co.uk/) | National departures, timetables, disruption counts, punctuality tables | Not open source |
| [travigo.app](https://www.travigo.app/) and [Travigo/travigo](https://github.com/travigo/travigo) | A GB-wide API and site, in Go | GPL-3.0 |
| [OneBusAway](https://github.com/OneBusAway) | The open transit-information platform, used across the US | Apache-2.0 servers; AGPL-3.0 web app |
| [luke-strange/bus-metrics-england](https://github.com/luke-strange/bus-metrics-england) | Coverage and punctuality for England outside London | MIT; docs OGL v3.0 |

**The bus-metrics-england mirror.** Its README carries the Data Science
Campus's branding, and its coverage badge points to
`datasciencecampus/bus-metrics-england`. It is very likely the project you
remembered. GitHub does not mark it as a fork, so that is inferred, not
confirmed. It says it is still in development; punctuality by geography is the
only metric it says runs.

## Lessons

### Data and method

1. **Cross-check BODS's GTFS against the operators' own TransXChange each
   week. Adopt.** Ours, not borrowed: it is the first candidate in the plan,
   and it would have caught all three holiday errors of 2026. Proposed as a
   check in *Update Timetable Data* that compares each operator's running days
   for the next 60 days in both sources, and raises an issue on a difference.
   It uses the keyless bulk archive (the `reference` memory) with range reads,
   so it costs no quota.
2. **Watch each operator's flagged share. Adopt.** Live Bus Times publishes an
   operator data-quality page. Our equivalent would have found the Stagecoach
   fault (`docs/reliability/delay-map-coverage-2026-11.md`) on 3 November, not
   27 November: 1% of Stagecoach's timing-point observations flagged on 1
   November, 54% on the 2nd. Proposed: the nightly run warns, through
   `notify_warnings.py`, when an operator's flagged share is more than double
   its 14-day median and over 10%. A line goes on the health page.
3. **No delay rather than a wrong one. Already.** bristolbusbot gives an
   unmatched bus no delay at all. Ours does the same: only declared identities
   are timed, and flagged observations are kept out.
4. **On time is −1 to +5:59 at timing points. Already.** Bristol's audit and
   ours use the DfT's definition. Bristol says its own standard would be
   stricter. We say "on time" without calling it punctuality.
5. **Publish a timetable only if it passes. Already.** Bristol promotes a new
   timetable only when it validates, otherwise it keeps the old one. Ours is
   the batch 0 rule: a build is refused only if it is worse than the live one.
6. **Excess wait time on frequent routes. Already.** bus-metrics-england aims
   for it; `scripts/build_headways.py` computes it.
7. **Punctuality by small geography. Already, in part.** bus-metrics-england
   aggregates to LSOAs. We aggregate to wards (`scripts/build_ward_delays.py`).
   LSOAs would be too small for our sample here.

### Live map and boards

8. **Live counters with a "no timing" count. Adopt, in batch 5.** Bristol
   shows six counters: on time, early, late, waiting, at depot, no timing. Our
   planned strip leaves unmatched buses out with a note. Showing their number
   ("12 with no timing") keeps the denominator in sight, which suits
   `evidence-provenance` better than a footnote. Strip: "Now: 84 buses · 61 on
   time · 6 early · 13 late · 4 waiting to start · 12 no timing".
9. **Recently departed buses stay on the board. Adopt, in batch 3.**
   OneBusAway's arrivals API includes buses that left in the previous 5 minutes
   by default (`minutesBefore=5`). It confirms your choice of 2 minutes and at
   most two rows.
10. **Predicted and scheduled told apart. Already.** OneBusAway carries a
    `predicted` flag and a `scheduleDeviation` on each arrival. Our rows say
    live or timetable, and give the minutes late.
11. **Buses that move. Adopt, in batch 5.** Where's The Bus animates every
    bus; ours will slide on each update.
12. **Per-bus punctuality. Skip.** Bristol's audit ranks individual buses. A
    bus's figures reflect the routes it is given, not the bus, and invite
    blaming a vehicle or a driver for a timetable.
13. **Alerts when a bus nears a stop. Later.** Where's The Bus sends push
    notifications. It needs a push service and a server awake to send them,
    which Render's free tier, asleep when idle, cannot promise (`LIMITS.md`).
14. **A day's journey replay. Later.** Where's The Bus sells a 24-hour replay.
    We publish every observation already, so a replay of one bus's day is
    feasible from those files without new data. Not in this round.

### Disruptions

15. **Say how little of the disruption feed is filled in. Adopt, in batch 4.**
    Live Bus Times says only 7 of 883 operators publish cancellations, so
    a low count may mean missing data. No operator here publishes to the
    national disruptions feed. Travel Updates should say so in one line above
    the official notices, which our collector copies from the operators' own
    pages instead.
16. **Crowd-reported incidents. Skip for now.** Where's The Bus lets users
    report problems. Ours already separates official notices from our own
    detections ("Unconfirmed · from our tracking"). A third, unmoderated
    source would blur that line. The community submissions form remains the
    way in.

### Running the site

17. **Say what the site does not do. Adopt.** Bristol says "no ads, no
    analytics, no app, no premium tier". Our footer's independence sentence
    stays; the About page gains "no ads and no cookies" beside the Ko-fi link
    (batch 5). Not "no analytics": checked against `privacy.html`, the site
    counts visits with GoatCounter, cookie-free and switchable off.
18. **Ko-fi. Adopt, in batch 5.** Bristol links Ko-fi from its footer. Ours
    is planned for the footer, About and Contact.
19. **Credit fleet data, claim no permission. Already.** Bristol credits
    bustimes.org for fleet and livery details, as we do.
20. **State coverage gaps plainly. Already.** Where's The Bus explains its
    Scotland gap. Our caveats name the operators and days we cannot measure.

## Not taken, and why

- **A database server** (Travigo's MongoDB, OneBusAway's Java stack). The
  site's precomputed files and SQLite suit a free tier, and a server would
  cost more than it gives here.
- **AI-generated commentary** (Bristol's Bluesky bot). It puts words in a
  persona's mouth about real operators; the site's figures speak for
  themselves.
- **A national scope.** Our case is the Adur and Worthing boundary; a
  national map would dilute it.
