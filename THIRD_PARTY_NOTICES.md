# Third-party notices

Software and assets this site includes or loads, with their licences. The
inline comment in `index.html` identified the icon set as MIT; this is the
notice that comment should have pointed at.

## Leaflet 1.9.4 — BSD 2-Clause

Served from `vendor/leaflet-1.9.4/`, copied from the npm registry tarball for
leaflet@1.9.4 after its sha512 matched the registry's published integrity value.
The licence file is kept beside it. Copyright (c) 2010-2023, Volodymyr Agafonkin;
Copyright (c) 2010-2011, CloudMade.

Redistribution and use in source and binary forms, with or without
modification, are permitted provided that the following conditions are met:

1. Redistributions of source code must retain the above copyright notice, this
   list of conditions and the following disclaimer.
2. Redistributions in binary form must reproduce the above copyright notice,
   this list of conditions and the following disclaimer in the documentation
   and/or other materials provided with the distribution.

THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
AND ANY EXPRESS OR IMPLIED WARRANTIES ARE DISCLAIMED. IN NO EVENT SHALL THE
COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT,
INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES HOWEVER CAUSED AND ON
ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
POSSIBILITY OF SUCH DAMAGE.

## Lucide icons — MIT

The SVG sprite embedded in `index.html`. Copyright (c) 2020 Lucide
Contributors; portions copyright (c) 2013-2022 Cole Bemis (Feather).

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE
OR OTHER DEALINGS IN THE SOFTWARE.

## Map tiles and data — Open Database Licence

© OpenStreetMap contributors. https://www.openstreetmap.org/copyright

Also `data/stop_osm.json` (stop shelter, seating, kerb, tactile paving and
wheelchair access), a derived database under the same licence:
https://opendatacommons.org/licenses/odbl/1-0/

## FlixBus timetables and live times: Open Database Licence

FlixBus's timetable (`gtfs_generic_eu.zip`) and its GTFS-RT trip updates and
vehicle positions, published by FlixBus France (FLIXBUS FRANCE SARL) on
France's national access point, dataset "Réseau européen FlixBus et
FlixTrain":
https://transport.data.gouv.fr/datasets/flixbus-horaires-theoriques-du-reseau-europeen-1

Under the Open Database Licence 1.0,
https://opendatacommons.org/licenses/odbl/1-0/, with the access point's
Conditions Particulières d'utilisation:
https://doc.transport.data.gouv.fr/presentation-et-mode-demploi-du-pan/conditions-dutilisation-des-donnees/licence-odbl

The FlixBus journeys in the weekly timetable database this project publishes
(`timetable.sqlite`, the `timetable-latest` release asset) are derived from it
and stay under the same licence.

## bustimes.org vehicle list

Each bus's livery, branding, fleet number, model and deck (`data/fleet.json`,
written weekly by `scripts/build_fleet.py`) come from the vehicle list kept by
bustimes.org (https://bustimes.org/), credited on the About page and in the
site footer.

## Bus Open Data Service: Open Government Licence v3.0

The Department for Transport's Bus Open Data Service: timetables
(the South East GTFS export, built weekly into `timetable.sqlite`), live bus positions
(SIRI-VM and GTFS-RT), disruptions (SIRI-SX) and fares (NeTEx, summarised in
`data/fare_tables.json`). National Express coaches come through it too. The
stop list in `data/stops.json` is built from the same timetable. Contains public sector information licensed under the
Open Government Licence v3.0:
https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/

## NaPTAN: Open Government Licence v3.0

Stop letters, streets and landmarks (`data/stop_details.json`), from the Department for Transport's National Public
Transport Access Nodes register. Contains public sector information licensed
under the Open Government Licence v3.0.

## Bus registrations: Open Government Licence v3.0

Each route's registration history (`data/registrations.json`, written by
`scripts/build_registrations.py`), from the Traffic Commissioners' register of
local bus services as DVSA publishes it on data.gov.uk
(https://www.data.gov.uk/dataset/bus-registrations-data-set). Contains public
sector information licensed under the Open Government Licence v3.0.

## DfT bus punctuality statistics: Open Government Licence v3.0

Table BUS09 (bus reliability and punctuality, by local authority) from the
Department for Transport's bus statistics data tables
(https://www.gov.uk/government/statistical-data-sets/bus-statistics-data-tables),
kept for England, Brighton and Hove, West Sussex and East Sussex in
`data/dft_bus09.json` by `scripts/fetch_dft_bus09.py`. Contains public sector
information licensed under the Open Government Licence v3.0. Source: Department
for Transport.

## Boundaries and postcodes: Open Government Licence v3.0

Council and electoral boundaries (`data/council_boundaries.json`, and the ward
boundaries in `data/localities.json`, from "Wards (May 2025) UK BGC V2") from
the ONS Open Geography Portal, and postcode lookups through postcodes.io
(https://postcodes.io/), which uses the ONS Postcode Directory. Source: Office
for National Statistics licensed under the Open Government Licence v3.0.
Contains OS data © Crown copyright and database right 2026. Contains Royal Mail
data © Royal Mail copyright and database right 2026.

## Census 2021: Open Government Licence v3.0

Households without a car or van and residents aged 65 and over by ward
(`data/ward_census.json`), from Census 2021 tables TS045 and TS007A through
Nomis, summed to wards with the ONS output area to ward lookup. Source: Office
for National Statistics licensed under the Open Government Licence v3.0.

## Discover photos: Wikimedia Commons

The place photos in Discover (`images/discover/`, credited in
`data/destinations.json` under each place's `photo`) come from Wikimedia
Commons: public domain, CC0, CC BY 2.0 or CC BY-SA 2.0, 3.0 or 4.0, never a
non-commercial or no-derivatives licence. Each is credited by author, licence
and file page under the photo and on the About page. They are scaled and
cropped by `scripts/fetch_destination_photos.py`, not otherwise changed; the
CC BY-SA ones stay under their own licence.

## TransportAPI

Live departure predictions, fetched by the API at request time and not
redistributed in this repository. Attribution as TransportAPI's terms ask:
"Source: http://transportapi.com/".

## Realtime Trains

Train times and platforms, fetched by the API at request time and not
redistributed in this repository, from Realtime Trains
(https://www.realtimetrains.co.uk/), with data from Network Rail and other
sources.

## Fraunces, Outfit and JetBrains Mono: SIL Open Font License 1.1

Served from `fonts/`, as Latin and Latin Extended subsets of the variable fonts
published through Google Fonts. Copyright 2018 The Fraunces Project Authors;
Copyright 2021 The Outfit Project Authors; Copyright 2020 The JetBrains Mono
Project Authors. Each font's full licence text is in `fonts/OFL-fraunces.txt`,
`fonts/OFL-outfit.txt` and `fonts/OFL-jetbrains-mono.txt`. The fonts are used
unmodified apart from subsetting by Google Fonts, and are not sold on their own.
