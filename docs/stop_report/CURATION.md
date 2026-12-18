# Stop Report: curation list

Every body that may be responsible for part of a Sussex bus stop, and what is
known so far. The owner decided on 17 December 2026 that all of Sussex is fully
curated for v1. Nothing ships with an unverified address.

**Method.** Don't research about 250 parish councils one by one:
- ask each district or borough for its **shelter schedule**: which shelters it
  owns, and which belong to parish councils or contractors (the emails are in
  `docs/requests/shelter-schedules.md`, for the owner to send);
- seed from Arun's published schedule;
- cross-check against OpenStreetMap (`shelter=yes` with `operator=*`).

Until a district replies, its shelters route to the district with the "please
pass this on" line.

Each address found goes in `data/stop_report/contacts.json` with its
`source_url` and `checked_on`.

**What reading council websites showed (17 December 2026).** Most Sussex
councils publish no route for reporting a bus-stop or shelter fault:
- Crawley, Mid Sussex, East Sussex, Brighton & Hove, Hastings, Rother and
  Wealden searched or browsed with no result;
- Chichester, Horsham and Lewes–Eastbourne refuse automated reading (HTTP 403)
  and need a person with a browser.

This is the problem Stop Report exists for, and it makes the district emails
the main route to the answers, not a fallback.

## Done (17 December 2026)

| Body | Covers | Contact | Source |
|---|---|---|---|
| West Sussex County Council | Stop poles and hard standings | busstops@westsussex.gov.uk | County's "Bus stops and shelters" page |
| West Sussex County Council | Real-time display faults | transporthub@westsussex.gov.uk | Its "Electronic information at bus stops" page |
| West Sussex County Council | Pavement and kerb damage | Online forms (footway, kerb) | Pavements and verges page (updated 12 Nov 2025) |
| West Sussex County Council | Overgrown vegetation, weeds | Online forms | Trees, hedges, weeds and grass page (15 Apr 2026) |
| West Sussex County Council | Faded road markings | Online form | Faded lines page (24 Jun 2024) |
| West Sussex County Council | Dangerous defects | 01243 642105 (8am–5pm weekdays; out-of-hours service otherwise); 999 if anyone is in immediate danger | Pavements, trees and pothole pages |
| Adur & Worthing Councils | Bus shelters in Adur and Worthing | engineers@adur-worthing.gov.uk, 01903 221373 | Their bus shelters page (last updated July 2024: confirm) |
| Arun District Council | Shelters it owns | 01903 737500 (no email or form) | Its "Damaged bus shelters" page |
| Clear Channel (Arun) | Shelters it owns in Arun | 0800 731 3699, 24 hours, quoting the shelter's 8-digit reference | Arun's page (not yet confirmed on Clear Channel's own) |

**Arun's shelter schedule.** An .xls linked from Arun's page lists 157
shelters, each with unit number, parish, street, owner and Ordnance Survey grid
reference:
- 52 parish councils, 45 Arun DC (plus 5 with a note), 44 Clear Channel;
- one row names Arundel Town Council.

The grid references mean each shelter can be matched to its NaPTAN stop by
position later (`shelter_owners.json`). Its licence is not stated: ask Arun
before publishing anything per shelter.

## To research

| Body | Area | What to find | How |
|---|---|---|---|
| West Sussex County Council | West Sussex | Street lights (it sends reports to its contractor, Enerveo; find Enerveo's route); cars parked in a bus stop (enforcement); who owns the real-time displays | Its pages; county email |
| Arun parish and town councils | West Sussex | The clerk for each parish whose shelters the schedule lists | Arun's parish clerk directory (linked from its page) |
| Chichester District Council | West Sussex | Shelters; litter | Site refuses automated reading: by hand, or the district email |
| Crawley Borough Council | West Sussex | Shelters; litter (its general "Report a local problem" form may cover it) | District email |
| Horsham District Council | West Sussex | Shelters; litter | Site refuses automated reading: by hand, or the district email |
| Mid Sussex District Council | West Sussex | Shelters; litter | District email |
| Adur & Worthing Councils | West Sussex | Litter and bins at stops; which Adur shelters are parish-owned (Sompting, Lancing and others) | District email |
| Brighton & Hove City Council | Brighton & Hove | Stops, shelters (and any advertising contractor), flags, real-time signs; highways; emergency line. Its site lists street furniture and street lighting requests but no stop or shelter route | Its form finder, by hand; council email |
| East Sussex County Council | East Sussex | Stops, poles, highways, real-time displays (the contract is shared with Brighton & Hove), emergency line. Its public transport pages have no reporting route | Its roads pages, by hand; county email |
| Eastbourne Borough and Lewes District (one website) | East Sussex | Shelters; litter | Site refuses automated reading: by hand, or the district email |
| Hastings Borough Council | East Sussex | Shelters (nothing on its bus pages); litter | District email |
| Rother District Council | East Sussex | Shelters (not in its "Report It" list); litter | District email |
| Wealden District Council | East Sussex | Shelters (nothing found; it says roads and footpaths are the county's) | District email |
| Bus operators in Sussex | All | A verified customer contact for flags and timetables, for each operator running local services. Take the list from the DVSA registrations for traffic area K (`scripts/build_registrations.py` reads them). Brighton & Hove Buses and Metrobus, Stagecoach South and Compass Travel first | Each operator's own contact page |
| NaPTAN | All | The local transport authority keeps each area's records (DfT's NaPTAN pages say so). Confirm each LTA's contact for wrong stop names or places | County and city emails |

## Found on 17 December 2026 (committee papers; not yet addresses)

Neither council publishes a "who looks after which part of a stop" page like
West Sussex's. Their committee papers say this much, which the emails in
`docs/requests/shelter-schedules.md` should confirm:

- **Brighton & Hove:** 508 bus shelters. The 204 with advertising are cleaned
  and maintained by Clear Channel under a concession that pays the council a
  fee; the other 304 are the council's. The council decides where new shelters
  go (ranked by boardings, exposure and distance to the next shelter) and
  says new real-time signs are usually paid for by developments.
  Sources: [Bus and taxi shelters concession agreement](https://democracy.brighton-hove.gov.uk/documents/s195286/Bus%20Taxi%20Shelters%20Concession%20agreement.html?CT=2);
  [Environment, Transport & Sustainability Committee, 14 January 2020, draft minutes](https://democracy.brighton-hove.gov.uk/documents/s82225/draft%20minutes%2020.01.14.pdf).
- **East Sussex:** the county council has been upgrading stops itself since
  2021, hard standings, poles, flags (255) and timetable cases (228), so
  unlike West Sussex the flag and timetable case look like the county's, not
  the operator's. It shares a shelter and hard-standing works contract with
  West Sussex (extended to 31 March 2028). Some town councils keep their own
  shelters: Hailsham Town Council maintains several (01323 841702).
  Sources: [ESCC Lead Member for Transport and Environment, Appendix 1](https://democracy.eastsussex.gov.uk/documents/s60114/Appendix%201.html?CT=2);
  [contract award notice](https://www.find-tender.service.gov.uk/Notice/002478-2023);
  [Hailsham Town Council](https://www.hailsham-tc.gov.uk/?p=18488).

Nothing here goes into `contacts.json` or `responsibility.json` until a
council's own page or reply confirms it.

## Questions to put to the owner

- **FixMyStreet.** Its public pages don't show which councils take bus-stop
  reports: the category list is visible only to council staff signed in with a
  .gov.uk address. Ask the councils in the district emails, or ask mySociety,
  whether bus stop and shelter categories exist for Sussex councils.
- **No email route.** A body that takes reports only by web form gets the
  "Open their form" fallback. West Sussex's highways forms
  are the first of these.
