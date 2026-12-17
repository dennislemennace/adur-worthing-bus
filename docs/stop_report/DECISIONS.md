# Stop Report: decisions (S0.3)

Started on 17 December 2026 from `docs/plans/STOP_REPORT.md` (sections 1.3, 1.4
and the amendments). The Android repository keeps the same table in its
`docs/DECISIONS.md`; this copy covers the parts built in WBB (A, shared data;
C, the web version).

Status: **owner** (decided by the owner), **default** (the plan's default,
standing until changed) or **proposed** (awaiting the owner).

| ID | Decision | Reason | Status | Date |
|---|---|---|---|---|
| R-01 | Android app in native Kotlin with Jetpack Compose; the web version in WBB's plain JavaScript | Plan, section 1.3 | owner | 17 Dec 2026 |
| R-02 | Reports go through the reporter's own email: one email per responsible body, sent by the reporter. WBB sends nothing and stores no reports | Plan, section 1.3 | owner | 17 Dec 2026 |
| R-03 | An optional step adds stop facts to OpenStreetMap under the reporter's own login, after the report, and never in its way | Plan, section 1.3 | owner | 17 Dec 2026 |
| R-04 | v1 report types: quick fault report, information errors, requests for a new stop or shelter. No accessibility audit in v1 | Plan, section 1.3 | owner | 17 Dec 2026 |
| R-05 | Distribution: GitHub releases (signed APKs, Obtainium-friendly) and F-Droid; not Google Play in v1 | Plan, section 1.3 | owner | 17 Dec 2026 |
| R-06 | A separate MIT repository, `dennislemennace/stop-report-android`, sharing data and schemas with WBB | Plan, section 1.3 | owner | 17 Dec 2026 |
| R-07 | **All of Sussex fully curated for v1** | Confirmed 17 December 2026 | owner | 17 Dec 2026 |
| R-08 | **Android first** (S2, 28 February 2027), then the web version (S3, 21 March 2027), as planned | Confirmed 17 December 2026 | owner | 17 Dec 2026 |
| R-09 | **The Android repository is public from 17 December 2026**, so F-Droid's "6 months in public" (Inclusion Policy, Quality Control item 6) runs from then: submission is possible from about 17 June 2027 unless F-Droid grants an exception. S5's 30 April 2027 date is for the GitHub release only | Confirmed 17 December 2026 | owner | 17 Dec 2026 |
| R-10 | Runs in parallel with Bus Service Watch and the comparison tool | Confirmed 17 December 2026 | owner | 17 Dec 2026 |
| R-11 | Application ID `uk.co.worthingbrightonbus.stopreport` | F-Droid advises an ID under a domain you own | default | 17 Dec 2026 |
| R-12 | English (UK) only in v1, with every string externalised | Plan, section 1.4 | default | 17 Dec 2026 |
| R-13 | Android 8.0 (API 26) minimum | Plan, section 1.4. It is also where Google's developer verification starts | default | 17 Dec 2026 |
| R-14 | WBB's "Report a problem with this stop" form is replaced by the new flow; WBB's inbox keeps only reports about WBB's own information | Plan, section 1.4 | default | 17 Dec 2026 |
| R-15 | Shelter owners: districts and boroughs are asked for their shelter schedules, rather than researching every parish; until one replies, its shelters route to it with the "please pass this on" line | Makes curating all of Sussex feasible by S0's date | proposed | 17 Dec 2026 |
| R-16 | `data/stop_report/test_vectors.json` holds the expected emails for given inputs, and the web and Kotlin implementations must both pass it | One rule set, two implementations, no drift | proposed | 17 Dec 2026 |
| R-17 | The 180-day staleness check runs monthly in its own workflow and warns. It is never in `tests/test_curated_data.py`, which gates the weekly timetable | A date passing must not stop the timetable | proposed | 17 Dec 2026 |
| R-18 | Sussex stops and their routes come from the shared Sussex network build (Bus Service Watch W1.1), split by ATCO area for the web | One build, three users | proposed | 17 Dec 2026 |
| R-19 | Developer verification: choose in S5 between a full account (the owner's identity tied to the package) and the open-source registry route; read that route's guide in S0 | Google's rollout reaches all countries "2027 and beyond"; limited distribution accounts (up to 50 devices, no ID) suit testing | proposed | 17 Dec 2026 |
| R-20 | Name: "Stop Report" (working name) | Plan, section 13, question 1 | default | 17 Dec 2026 |
