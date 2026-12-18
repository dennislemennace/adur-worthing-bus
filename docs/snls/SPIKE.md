# Bus Service Watch: the engine trial

What it costs to answer "who loses what if this service goes", measured
before anything is built on it (decision D-10 in `docs/snls/DECISIONS.md`).

## The network (built 17 December 2026)

`scripts/regional/build_network.py` on the BODS South East GTFS downloaded on
17 December 2026. It took 2 minutes 50 seconds with the download, on the
owner's desktop.

| | |
|---|---|
| Routes kept | 606: 377 call at a Sussex stop, 229 only at stops within 10 km of Sussex |
| Trips, all days | 148,938 |
| Stop times | 6,172,399 |
| Stops | 15,847, of which 8,527 are in Sussex: West Sussex (ATCO 440) 4,449, Brighton & Hove (149) 1,174, East Sussex (140) 2,904 |
| Output | 75 MB zip, too large for Pages: it will be a release asset |
| Buffer box | latitude 50.636 to 51.256, longitude −1.075 to 0.974 |

ATCO area 140 is East Sussex: its stops run from longitude −0.12 to 0.83 and
include Eastbourne. This settles which code East Sussex uses (source D4).

## Engine (b): Connection Scan, plain Python (`scripts/snls/csa.py`)

Tuesday 12 January 2027 (an ordinary week, no bank holiday):

| Measure | Result |
|---|---|
| Connections that day | 558,630 (15,496 trips) |
| Walking links (straight line × 1.3, up to 400 m) | 98,532 |
| Load time | 11.0 s |
| One search: a Sussex stop at 08:00, scanning 90 minutes | median 7 ms |
| The same with route 700 removed (3 route ids) | median 6 ms |
| Searches the 700's removal changes | 22 of 50 random Sussex stops (44%) |
| Sussex stops reachable within an hour, median | 414 with the 700, 358 without |

**What a full Sussex run would cost at this speed:**
- **Without pruning:** about 5,500 output areas × 12 departure times × (1
  baseline + 377 services) × 7 ms = **about 46 CPU hours**. On 20 parallel
  GitHub jobs that is **about 2.3 hours each**, inside the 6-hour limit.
- **With exact pruning** (re-run only the origins a service's removal changes;
  44% for the 700, which is likely the most far-reaching service): **about 20
  CPU hours** at most.

**So plain Python is enough for v1.** numpy or numba (a new dependency) are
not needed on these numbers.

## Engine (a): r5py 1.1.7, on a GitHub runner (17 December 2026)

`scripts/snls/spike_r5py.py` via `.github/workflows/snls-spike.yml`, using the
same day, departure and 50 origins, with all 8,527 Sussex stops as
destinations, a 90-minute limit, and the West and East Sussex OpenStreetMap
extracts merged.

| Measure | Result |
|---|---|
| Building the network (streets and timetable) | 59.6 s |
| One matrix: 50 origins × 8,527 stops | 3.6 s (about 72 ms an origin) |
| The same with route 700 removed: rebuild, then matrix | 53.3 s, then 2.7 s |
| Origins the 700's removal changes | 20 of 50 (engine (b): 22) |

**How far the engines agree,** on the 44,315 origin–stop pairs both reach
within 90 minutes:
- **Median difference:** 5.0 minutes. Engine (b) is slower by a median 2.4
  minutes.
- **Close agreement:** 50% of pairs within 5 minutes, 77% within 10.
- **One-sided pairs:** 8,807 pairs only r5py reaches, 5,455 only engine (b)
  reaches.

**Why they differ, and why this is not yet a fair test:**
- **Departure time.** r5py takes the median over its default 10-minute
  departure window; engine (b) leaves at exactly 08:00, so a bus at 08:09
  counts fully against it.
- **Walking.** r5py walks the street network, with no fixed limit on a
  transfer walk; engine (b) uses straight lines × 1.3, up to 400 m. That
  explains pairs reached by one engine only.
- **The 90-minute bound.** It cuts the two engines' searches differently.

**What it means for D-10:**
- **r5py is affordable.** A scenario costs about a minute to build. On these
  numbers a full run (about 5,500 origins, 3 time windows, 378 scenarios) is
  roughly 130 CPU hours: about 3.3 hours each on 40 parallel jobs.
- **Engine (b) cannot yet replace it.** At 77% within 10 minutes it does not
  meet any sensible tolerance.

**Proposed:** use both.
1. Engine (b) finds, cheaply and with no approximation, which origins a
   service's removal could change.
2. r5py scores only those origins, with real walking and a departure window.

That keeps r5py's quality and cuts its work to the affected origins (44% at
most, for the 700).

**Next:** rerun with r5py's departure window at 1 minute and engine (b)'s
walking links at 800 m, to see how much of the difference is method and how
much is error. If they then agree within 2 minutes for 95% of pairs, engine
(b) could do more than prune.

## The like-for-like rerun (17 December 2026), and the decision

**The owner approved the combined method on 17 December 2026** and asked for
this rerun (Actions run 50186593087, `snls-spike.yml` with its new inputs).
Same day, departure, origins and network as before, with the engines set up
alike: r5py with a 1-minute departure window (one departure, as engine (b))
and walking at 4.8 km/h; engine (b) with walking links up to 800 m.

| | First run | Like-for-like |
|---|---|---|
| Median difference, either way | 5 min | **0.9 min** |
| Engine (b) minus r5py, median | +2.4 min | **0.0 min** |
| Within 5 minutes | 50% | 76% |
| Within 10 minutes | 77% | 85% |
| Pairs both reach within 90 minutes | | 52,690 |
| Reached by one engine only | | 4,223 r5py; 4,399 engine (b) |
| Origins whose times the 700's removal changes | r5py 20, (b) 22 | r5py 22, (b) 22 |
| r5py: network build, matrix, scenario build, matrix | 59.6, 3.6, 53.3, 2.7 s | 55.8, 3.1, 49.5, 2.7 s |

Most of the first run's gap was set-up, not error: the departure window and
the walking speed. What remains is a tail (15% of pairs differ by more than
10 minutes, and about 8% of journeys one engine finds within 90 minutes and
the other does not), most likely walking: engine (b) walks a straight line
times 1.3, r5py the real streets, which round rivers, railways and the Downs
and also let it walk to a stop engine (b) never links.

That misses the bar set above (2 minutes for 95% of pairs), so **engine (b)
filters and r5py scores** (D-10):

1. For each service, engine (b) lists the origins whose best journeys use it,
   **plus a margin**: any origin whose best journey without the service is
   within 10 minutes of its best journey with it, and any origin within 800 m
   of one of the service's stops. The margin covers the tail above, where
   r5py's walking could find a use of the service that engine (b) does not.
2. r5py runs the baseline for every origin once, and each service's scenario
   only for its listed origins; every other origin keeps its baseline times.
3. Before any score is published, the filter is compared with full runs: on 20
   services, full r5py scenarios against the filtered ones. The filter is
   kept only if no origin it drops changes by more than a minute in r5py.


## What this does not yet show

- **Origins.** These searches start at stops. The real run starts at output
  area centroids, with walks to every stop within 1.2 km. That means more
  starting stops per search, but the same scan, so the cost should stay within
  a small factor. Measure it now the origins exist.
- **Walking.** Straight-line distances are not the street network. Engine (a)
  walks OpenStreetMap; the comparison on 20 services (D-10) shows how much
  that changes.
- **Rail.** There is none yet (D-11).
- **Fixed parameters.** The 90-minute scan horizon and the 400 m walking links
  are the spike's settings, not fixed decisions.

## Next

1. Engine (a): install r5py on a runner; time a baseline and three scenarios
   on the same day and origins.
2. Compare the two engines' travel times on 20 services (D-10). Engine (b) is
   used only if it agrees within a tolerance set here first.
3. A weekly workflow publishes the network as a release asset, with
   MobilityData's `gtfs-validator` run on it.
