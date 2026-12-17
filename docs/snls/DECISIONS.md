# Bus Service Watch: decisions (W0.2)

Every choice made while building Bus Service Watch, with its reason. Started on
17 December 2026 from `docs/plans/BUS_SERVICE_WATCH.md` (sections 1.3, 1.4 and
the amendments) and the transcription in `docs/snls/METHOD.md`.

Status values:
- **owner**: decided by the owner;
- **proposed**: an agent's recommendation, awaiting the owner;
- **spike**: decided by the W0.4 measurements;
- **default**: the plan's default, standing until the owner changes it.

| ID | Decision | Reason | Status | Date |
|---|---|---|---|---|
| D-01 | Built inside the WBB repository and site | One pipeline, one set of house rules, one audience | owner | 17 Dec 2026 |
| D-02 | First area: all of Sussex (West Sussex, East Sussex, Brighton & Hove) | The three LTAs whose lists matter to readers of the site | owner | 17 Dec 2026 |
| D-03 | Alerts as an Atom feed and a page; no email lists, no social posting, no personal data | Nothing to hold, nothing to leak | owner | 17 Dec 2026 |
| D-04 | Code MIT; written content and WBB's data CC BY 4.0; OpenStreetMap-derived outputs carry ODbL attribution | As WBB today | owner | 17 Dec 2026 |
| D-05 | Independent and checkable, not adversarial; results offered to councils as evidence | The posture the measure needs to be heard | owner | 17 Dec 2026 |
| D-06 | Runs in parallel with the comparison tool and Stop Report, on the plan's dates | Councils' lists are due by 31 March 2027 (guidance, confirmed in METHOD.md) | owner | 17 Dec 2026 |
| D-07 | A substantial variation is a permanent increase in a normal journey of **a minimum of one hour** (the guidance), not "more than one hour" (the manual, p. 48). Configurable per LTA | The guidance is statutory; the two documents differ at exactly one hour | proposed | 17 Dec 2026 |
| D-08 | **Scoring.** Compute both of the manual's readings: the weighted score (30/25/25/20%, renormalised without patronage) and the unweighted sum. Show both on every service page. Label a service "scores as likely" only where both clear their thresholds, and "marginal" where they disagree or the sensitivity runs flip it | The manual's weights and its worked example give different lists (A, B, F unweighted; B alone weighted). Showing both is the only reading nobody can call cherry-picked | **proposed: owner to decide** | 17 Dec 2026 |
| D-09 | **Patronage** is unavailable. Its weight is redistributed pro rata, the thresholds are rescaled to the metrics used, and both are shown. Concessionary boardings by service are requested by FOI (W0.5) and used, labelled, only where an LTA supplies them | Plan, section 6.7. Without rescaling, the example's 15 would demand the top score on every other metric | proposed | 17 Dec 2026 |
| D-10 | **Engine.** The W0.4 spike times (a) r5py, rebuilding the network for each scenario, against (b) a Connection Scan over the regional GTFS with walking legs worked out once from OSM. (b) is used only if it agrees with (a) on 20 services within the tolerance set in SPIKE.md. With (b), pruning is exact: only the origins whose best journeys use the service are re-run | r5py cannot remove one route from a built network; hundreds of rebuilds may not fit the job limit | spike | 17 Dec 2026 |
| D-11 | **Rail before coastal scores.** Services that run alongside rail (the 700 along the Coastway) have no published score until rail (D5) is in. Their metrics may appear in the preview, labelled "rail not yet included" | Leaving rail out overstates the loss from exactly the services this site measures. OWNER: register for a Rail Data Marketplace account | proposed | 17 Dec 2026 |
| D-12 | W1.1 is one Sussex network build, weekly, shared with the comparison tool and Stop Report | Three projects need the same Sussex-wide timetable; build it once | owner (plan amendment) | 17 Dec 2026 |
| D-13 | **Sensitivity.** The plan's runs (each weight ±25% and ±50%, each threshold moved by one band, a slower walking speed) plus the manual's tip: move the threshold up and down by 15% | Both test whether a label is fragile; the manual's is the one councils will recognise | proposed | 17 Dec 2026 |
| D-14 | **Journey purpose** (the manual's 30% metric) is derived, not judged. For each service, take the destination category where most people would lose access within the threshold. Map it to the manual's bands: healthcare or education 5; work 4 if most affected people live in rural output areas, 3 if urban; shopping 2 rural, 1 urban. Rural or urban by the ONS 2021 rural–urban classification | The manual scores a judgement; an open method needs a rule anyone can rerun | proposed | 17 Dec 2026 |
| D-15 | **Socio-economic need** (25%): IoD 2025 IMD decile and the Census share of households with no car, among the people who would lose access, banded so the manual's five descriptions map to ranges set in W1 and published | The manual's bands are descriptions, not numbers | proposed; edges set in W1 | 17 Dec 2026 |
| D-16 | **Alternatives** (25%), from the scenario: no public transport left within the threshold, 5; reachable only with a change, 3; only an alternative running less than hourly, 2; a direct alternative at least hourly, 1. Score 4 ("no direct alternative") where the trip remains possible but every alternative is indirect and adds over 30 minutes | Maps the manual's five descriptions to things the scenario measures | proposed | 17 Dec 2026 |
| D-17 | FOI requests go through WhatDoTheyKnow, as FOI/13765 did | Public replies anyone can check. OWNER: WhatDoTheyKnow publishes the requester's name | default | 17 Dec 2026 |
| D-18 | Out of v1: W7 (England-wide register) and D16 (Connectivity Tool spot check); kept as notes | Sussex first; the spot check proves little | owner (plan amendment) | 17 Dec 2026 |
| D-19 | The weekly watch's "shorter day" signal stays at 30 minutes, labelled an early warning, never a substantial variation | The manual's own example of a substantial change in timing is "more than 1h"; 30 minutes is a reason to look, not a finding | proposed | 17 Dec 2026 |
| D-20 | Name on the site: "Bus Service Watch" | Plan default | default | 17 Dec 2026 |
