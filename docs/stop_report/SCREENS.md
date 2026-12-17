# Stop Report: screens (S0.6, text wireframes)

Every screen of the Android app (S2) in words, for the owner to approve. The
web version (S3) follows the same flow. Written 17 December 2026 from
`docs/plans/STOP_REPORT.md`, sections 3 to 6.

Throughout:
- 48 dp targets;
- text scales;
- nothing carried by colour alone;
- every screen has a Back that keeps what was entered.

## 1. Find the stop
- **Top:** "Which stop?", with a search box (name, street or stop code).
- **Body:** nearest stops from the phone's location. Each row gives the name,
  the letter or indicator, the direction ("buses heading north-west"), the
  routes ("2, 700") and the distance.
- **Accuracy:** if the location is worse than 50 m, say "Your location is
  rough (about 120 m), so check the stop", above the list.
- **Map:** a "Map" toggle shows the stops on OpenStreetMap tiles; tap one to
  choose it.
- **Offline:** works offline from the bundled stops.
- **Not covered:** an area outside Sussex goes to screen 15.

## 2. This stop
- Name, code, direction, routes and street, with a small map.
- Buttons: **Report a fault**, **Something's wrong with its information**,
  **Ask for something new**.

## 3. What's wrong (fault report)
- A checklist of the stop's parts, from `data/stop_report/elements.json`, each
  with its help line ("The pole: the post that holds the bus stop sign").
- Choose one or more.

## 4. The problem, for each part chosen
- One screen per part. Each problem is a single choice ("Leaning", "Damaged",
  "Missing"), plus an optional "Tell them more" box.

## 5. Details
- **When noticed:** defaults to now.
- **"Is it dangerous now?"** Yes or No; Yes goes to screen 6 first.
- **Photos:** "Add photos" opens the camera or the gallery. Thumbnails show the
  stamp, and each can be removed.
- **Name:** "Your name, to sign the emails" (optional; it can be remembered in
  Settings).

## 6. Danger now
- "If anyone is in immediate danger, call 999." Then the responsible body's
  emergency line from `contacts.json`, with a Call button.
- "Then continue": back to the report.

## 7. First photo (shown once)
- "Avoid faces and number plates. Your photos go to the council with your
  email, under your name. The app sends nothing itself."
- Button: "OK".

## 8. Who gets what
- The report grouped by body: "Adur & Worthing Councils: the broken shelter
  pane (2 photos)"; "Stagecoach South: the missing timetable"; "West Sussex
  County Council: the leaning pole".
- Where an owner is unknown: "We're not sure who owns this shelter, so we'll ask
  Adur & Worthing Councils to pass it on."
- Button: "Prepare the emails".

## 9. Send
- A checklist, one row per email: the body, what it covers, the address, and
  **Send**.
- Send opens the reporter's email app with everything filled in.
- A body with only a web form shows **Open their form** and copies the text.
- Rows can be done in any order, now or later, and each shows Sent or Not yet.

## 10. "Did you send it?"
- On return from the email app: **Yes, sent** or **Not yet**.

## 11. Help others plan their trip (optional)
- One card after the send screen: "Answer a few quick questions about this stop
  for OpenStreetMap."
- Buttons: **Answer**, **Not now**. "Don't ask again" is in Settings.

## 12. The OpenStreetMap questions
- One question at a time, only for facts OSM lacks or the report contradicts:
  shelter, seat, bin, lit, live display, raised kerb, tactile paving, wheelchair
  boarding.
- Each is a single tap, with **Not sure** always there.
- Sign in with OpenStreetMap at the first answer.
- Where an answer differs from what OSM has, show both and ask.

## 13. History
- Past reports on this phone: the stop, the date, the bodies, and sent or not.
- Open one to resend or follow up.
- "Delete all" is in Settings.

## 14. Settings
- Name to sign with.
- Photo stamp on or off.
- OpenStreetMap: signed in or out, and the queued edits.
- "Don't ask about OpenStreetMap".
- Delete all reports.
- Privacy notice, and about.

## 15. Not covered yet
- "Stop Report doesn't know who looks after stops here yet. It covers Sussex for
  now." Offer "Copy the stop's details" to send by hand.

## Open questions for the owner
1. Should screen 9 offer "also report on FixMyStreet" for council-owned parts,
   if the councils use it (`docs/stop_report/CURATION.md`)?
2. Final name and icon (plan, section 13, question 1).
