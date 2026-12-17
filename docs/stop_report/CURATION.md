# Stop Report: curation list (S0.1)

Every body that may be responsible for part of a Sussex bus stop, and what is
known so far. The owner decided on 17 December 2026 that all of Sussex is fully
curated for v1. Gate S0: nothing ships with an unverified address.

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

## Done (17 December 2026)

| Body | Covers | Contact | Source |
|---|---|---|---|
| West Sussex County Council | Stop poles and hard standings | busstops@westsussex.gov.uk | County's "Bus stops and shelters" page |
| West Sussex County Council | Real-time display faults | transporthub@westsussex.gov.uk | Its "Electronic information at bus stops" page |
| Adur & Worthing Councils | Bus shelters in Adur and Worthing | engineers@adur-worthing.gov.uk, 01903 221373 | Their "Report a problem with a bus shelter" page (last updated July 2024: confirm) |

## To research

| Body | Area | What to find |
|---|---|---|
| West Sussex County Council | West Sussex | Pavements and kerbs, street lights (its contractor), vegetation (online form), road markings and clearways; the highways emergency line; who owns the real-time displays |
| Arun District Council | West Sussex | Its shelter schedule (three owners: Arun, Clear Channel, town and parish councils); the report address |
| Chichester District Council | West Sussex | Shelters; litter |
| Crawley Borough Council | West Sussex | Shelters; litter |
| Horsham District Council | West Sussex | Shelters; litter |
| Mid Sussex District Council | West Sussex | Shelters; litter |
| Adur & Worthing Councils | West Sussex | Litter and bins at stops; which Adur shelters are parish-owned (Sompting, Lancing and others) |
| Brighton & Hove City Council | Brighton & Hove | Stops, shelters, flags; real-time signs (it has told the local press it is responsible); highways; litter; emergency line. FixMyStreet routes some stop reports to it: check how |
| East Sussex County Council | East Sussex | Stops, poles, highways, real-time displays (contract shared with Brighton & Hove), emergency line |
| Eastbourne Borough Council | East Sussex | Shelters; litter |
| Hastings Borough Council | East Sussex | Shelters; litter |
| Lewes District Council | East Sussex | Shelters; litter |
| Rother District Council | East Sussex | Shelters; litter |
| Wealden District Council | East Sussex | Shelters; litter |
| Bus operators in Sussex | All | A verified customer contact for flags and timetables, for each operator running local services. Take the list from the DVSA registrations for traffic area K (`scripts/build_registrations.py` reads them). Brighton & Hove Buses and Metrobus, Stagecoach South and Compass Travel first |
| NaPTAN | All | The local transport authority keeps each area's records (DfT's NaPTAN pages say so). Confirm each LTA's contact for wrong stop names or places |
| Shelter contractors | All | Clear Channel and any others named in district schedules |

## Questions to put to the owner

- **FixMyStreet** (plan amendment 5). Do West Sussex and Adur & Worthing take
  bus-stop reports through it? If they do, should Stop Report also offer it for
  council-owned parts?
- **No email route.** A body that takes reports only by web form gets the
  "Open their form" fallback (plan, section 2.2). Confirm which bodies those
  are as they are found.
