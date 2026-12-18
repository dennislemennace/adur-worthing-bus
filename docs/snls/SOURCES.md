# Bus Service Watch: data sources and their licences

**The owner approved this list as it stands on 17 December 2026.** That approves the
approach, not the rows still marked "Not read" or "To check": each of those is
read, and its row completed, before the job that uses it is built.

Each source Bus Service Watch needs, with
its licence as read on the publisher's own page on 17 December 2026.

Entries go into `LIMITS.md` and `THIRD_PARTY_NOTICES.md` when the job that uses
them is built, so those files describe what actually runs, not
plans. **A source is not used until its row says "checked".**

| # | Source | Licence as read | Attribution | Restrictions | Status |
|---|---|---|---|---|---|
| D1, D2 | BODS timetables (GTFS, TransXChange) | Not read: bus-data.dft.gov.uk refused automated reading (HTTP 403). WBB already credits BODS under the Open Government Licence v3.0 (`THIRD_PARTY_NOTICES.md`, `docs/ASSET_RIGHTS.md`) | As WBB today | None known | **To check by hand** |
| D3 | DVSA bus registrations, traffic area K | Not read: the data.gov.uk page returned 404. WBB already reads these files (`scripts/build_registrations.py`) | As WBB today | None known | **To check by hand** |
| D4 | NaPTAN | Open Government Licence v3.0 (data.gov.uk dataset page) | © Crown copyright | None stated | Checked |
| D5 | National Rail timetable (CIF) via the Rail Data Marketplace | Not read: raildata.org.uk returned an empty page to automated reading | Unknown | Registration needed (OWNER); whether derived journey times may be published is unknown | **To check by hand: the main open question** |
| D6 | OpenStreetMap extracts (Geofabrik) | ODbL 1.0 | "Data processed by Geofabrik GmbH and created by OpenStreetMap Contributors"; OpenStreetMap's own credit on every page using results | ODbL share-alike for any database derived from it (the ODbL text itself not yet read) | Checked (licence); read the ODbL obligations before it is used |
| D7, D13 | Census 2021 and BRES on Nomis | Open Government Licence (Nomis copyright page) | "Source: Office for National Statistics" | Nothing may be used to identify a person, household or business. BRES "open access" goes down to LSOA level; the "safeguarded" datasets need a licence and are not used | Checked |
| D8 | ONS geography (output areas, lookups) | Open Government Licence v3.0 (as WBB today) | OS and ONS Crown copyright statements, as in `data/comparison_areas.json` | Maps derived from boundaries carry the OS statement | Checked (WBB already uses it) |
| D9 | English indices of deprivation 2025 | Open Government Licence v3.0 | Not specified; credit MHCLG | None stated | Checked |
| D10 | NHS Organisation Data Service | Open Government Licence | Not specified; credit NHS England | Bulk files come through TRUD, which needs an account (OWNER) | Checked |
| D11 | Get Information About Schools | Open Government Licence v3.0 | Not specified; credit DfE | Its terms of use and acceptable use pages are not yet read | Checked (licence); read the terms before it is used |
| D12 | Universities and HE campuses | Not yet read | | | To check |
| D14 | Supermarkets | Geolytix "Retail Points" no longer exists under that name; its retail pages are commercial products with no open licence. **Use OpenStreetMap `shop=supermarket` (ODbL), the fallback** | As D6 | As D6 | Decided: OpenStreetMap |
| D15 | Town centres; libraries, community centres, places of worship | Not yet read | | | To check |
| D16 | DfT Connectivity Tool | Out of v1 (DECISIONS.md D-18) | | | Not used |
| Tool | r5py | GPL-3.0-or-later **or** MIT, the user's choice (dual licence) | Academic users are asked to cite Fink et al. 2022 | None | Checked |
| Tool | Conveyal R5 (inside r5py) | MIT | Academic users are asked to cite Conway et al. | "No stable API" and no support for third-party deployments | Checked |
