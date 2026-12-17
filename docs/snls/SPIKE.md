# Bus Service Watch: the engine spike (W0.4, first half)

What it costs to answer "who loses what if this service goes", measured
before anything is built on it (`docs/plans/BUS_SERVICE_WATCH.md`, W0.4;
decision D-10 in `docs/snls/DECISIONS.md`).

## The network (W1.1, built 17 December 2026)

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
include Eastbourne. This settles the plan's open question (D4).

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

## What this does not yet show

- **Origins.** These searches start at stops. The real run starts at output
  area centroids, with walks to every stop within 1.2 km. That means more
  starting stops per search, but the same scan, so the cost should stay within
  a small factor. Measure it when the origins (W1.4) exist.
- **Walking.** Straight-line distances are not the street network. Engine (a)
  walks OpenStreetMap; the comparison on 20 services (D-10) shows how much
  that changes.
- **Rail.** There is none yet (D-11).
- **Engine (a), r5py,** is not yet timed. It needs Java 21, r5py and an
  OpenStreetMap extract for Sussex (Geofabrik, ODbL). This is the second half
  of W0.4, on a GitHub runner as the plan says.
- **Fixed parameters.** The 90-minute scan horizon and the 400 m walking links
  are the spike's settings, not fixed decisions.

## Next

1. Engine (a): install r5py on a runner; time a baseline and three scenarios
   on the same day and origins.
2. Compare the two engines' travel times on 20 services (D-10). Engine (b) is
   used only if it agrees within a tolerance set here first.
3. A weekly workflow publishes the network as a release asset (W1.1), with
   MobilityData's `gtfs-validator` run on it.
