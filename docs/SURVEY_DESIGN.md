# Public survey: design (draft for review)

Drafted 29 November 2026. Nothing is built yet. This is the design to agree
before the page, the Worker route and the volunteer kit are made.

**Decided (29 November, by you)**

- **Length:** a 5-minute core that everyone answers, then optional short parts.
- **Personal details:** postcode district only, never the full postcode.
  Optional age band and disability question. No names. A separate, optional
  sign-up for updates, kept apart from the answers.
- **Storage:** the Worker emails each response to you, laid out so it is easy
  to search. You were wary of the limits, so they are worked through below.
- **Two ways to answer:** on the website, or in person with a volunteer and an
  iPad.

## 1. What the survey is for

The site measures what the timetable offers. The FOI reply (FOI/13765, 26
October; review requested as FOI/14224) showed what the council can't or won't
say. The survey asks the people who would know.

| Gap | What the council said | What the survey adds |
|---|---|---|
| Who relies on the Discovery ticket | It "holds no information" on Discovery sales or use | Who uses Discovery, and whether for work or for days out (T2) |
| Whether Adur got a fair share | Bus stop and bus priority spending "is not tracked by District or Borough". Display spending was £2.87 per resident in Adur, £5.84 in Worthing | Whether people's own stop has a live screen, by postcode district (I1) |
| Plans for buses across the boundary | Withheld as a "trade secret" | Journeys people would make across the boundary if a direct bus ran (P1, C3–C6) |
| The N700 | Funded by the council since April 2025 (£86,250) | Whether people know of it and use it, and why not (N3) |

Each objective in `data/objectives.json` has at least one question behind it.
The full list is in section 4.

## 2. Principles

- **Neutral wording.** The intro says who runs the survey and that we campaign
  for better buses, and the questions don't lead. The improvements question
  (C7) shows the eight objectives in a random order, with "Something else" and
  "None of these". No FOI figure is shown to anyone answering, because it
  would prime them.
- **Everyone, not only bus users.** People who rarely or never take the bus
  are the evidence that service is missing. They skip the questions about
  their bus journeys and answer the rest.
- **Ages 16 and over.** The first question checks this, and under-16s are
  thanked and stopped. Volunteers don't approach children.
- **Every question can be skipped.** Plain English, with a reading age of
  about 9. One question per screen in person; one page on the web.
- **As little personal data as will do.** The postcode district only. No IP
  address or browser details are kept. Submission times are rounded to the
  hour in published data.

## 3. Flow

1. **Welcome and consent** (30 seconds). Who we are, what happens to the
   answers, a link to the privacy notice. "I'm 16 or over and happy to take
   part."
2. **Core** (about 4 minutes): S2 and C1 to C12.
3. **"Have two more minutes?"** The respondent picks any of five short parts:
   N (late nights), T (tickets), A (getting on and off), I (information) and
   P (journeys across the boundary). Each part is 2 or 3 questions.
4. **About you** (optional): age band, car access, and the disability
   question with its own consent.
5. **Thank you.** It says when results will be published. Then the optional
   updates sign-up, sent separately and never joined to the answers.

## 4. Questions

`→` marks which objective (`data/objectives.json` id) or FOI gap a question
serves.

### Screening

| # | Question | Answers |
|---|---|---|
| S1 | Are you 16 or over? | Yes / No (thank and end) |
| S2 | What is the first part of your postcode? For example BN43. | Text, checked against the shape of a postcode district / I'm visiting the area / Prefer not to say |

### Core

| # | Question | Answers | → |
|---|---|---|---|
| C1 | How often do you use local buses? | Most days / 1–3 days a week / 1–3 times a month / Less often / Never or almost never | all; splits users from non-users |
| C2 | What do you use buses for? Choose all that apply. *(skipped if C1 is Never)* | Work or study / Shopping / Health appointments / Seeing friends or family / Leisure or nights out / Taking someone else / Other | extend-existing-routes, express-commuter-routes |
| C3 | How often do you travel between Adur or Worthing and Brighton & Hove, in either direction, by any means? | Weekly or more / Monthly / Less often / Never | integrated-sussex-plan; the boundary |
| C4 | How do you usually make that journey? *(if C3 is not Never)* | Bus / Train / Car, driving / Car, as a passenger / Bike / Taxi / Other | express-commuter-routes |
| C5 | In the last 12 months, has a bus journey you wanted to make not been possible or practical? | Yes, often / Yes, sometimes / No / Don't know | all |
| C6 | What got in the way? Choose all that apply. *(if C5 is Yes)* | No bus at that time / No bus that day / Not often enough / Too slow / Needed to change buses / Cost / My ticket wasn't valid on that bus / Unreliable / Couldn't find information / Access to the bus or stop / Didn't feel safe / Other | every objective, one answer each |
| C7 | Which of these would most improve buses for you? Choose up to three. *(random order)* | Buses earlier in the morning and later in the evening · Faster buses between Worthing and Brighton at busy times · One ticket that works on every company's buses along the coast · A cheaper day ticket covering both Worthing and Brighton · Late-night buses west from Brighton into Adur and Worthing · Announcements and screens on every bus saying the next stop · Live departure screens at stops, and one app for all the bus companies · Councils on both sides planning routes across the boundary together · Something else (say what) · None of these | the eight objectives, one each |
| C8 | Of those, which matters most to you? *(the C7 choices)* | One of them | ranking |
| C9 | Overall, how satisfied are you with the buses where you live? | Very satisfied / Fairly satisfied / Neither / Fairly dissatisfied / Very dissatisfied / Don't know | comparable with Transport Focus's five-point scale |
| C10 | If buses ran when and where you needed, would you use them more? | A lot more / A bit more / About the same / Don't know | latent demand |
| C11 | Which ticket do you use most? | Single or return / One company's day ticket / Discovery / Weekly, monthly or season / Older or disabled person's bus pass / Student or young person's ticket / Contactless, capped / Don't know / I don't use buses | fairer-ticketing-zones, cross-operator-tickets |
| C12 | Is there anything else you'd like to tell us about buses? Please don't include names or details about anyone. | Free text, up to 500 characters | quotes, after checking |

### Optional parts

**N, late nights** (→ night-service-west; the N700)

| # | Question | Answers |
|---|---|---|
| N1 | In the last year, has the time of the last bus home changed your plans for an evening in Brighton & Hove? | I left earlier than I wanted / I paid for a taxi / I didn't go / I walked / No / Doesn't apply |
| N2 | How late would the last bus home need to be for you? | Before 23:00 / 23:00 to midnight / Midnight to 01:00 / 01:00 to 02:00 / Later |
| N3 | Have you used the N700 night bus? | Yes / No, I didn't know about it / No, my ticket isn't valid on it / No, another reason |

**T, tickets** (→ fairer-ticketing-zones, cross-operator-tickets; the Discovery gap)

| # | Question | Answers |
|---|---|---|
| T1 | In the last month, have you paid for two tickets on one journey because one company doesn't accept the other's? | Yes, often / Yes, sometimes / No / Don't know |
| T2 | Have you used a Discovery ticket? What for? | For work or study / For days out / Both / Never used one / Never heard of it |
| T3 | What would be a fair price for a day of unlimited buses between Worthing and Brighton? | Up to £4 / £4 to £5 / £5 to £6 / £6 to £7 / More than £7 / Don't know |

**A, getting on and off** (→ accessible-buses-stops)

| # | Question | Answers |
|---|---|---|
| A1 | In the last year, have you missed your stop or been unsure where you were because the bus didn't announce or show the next stop? | Often / Sometimes / Never / Doesn't apply |
| A2 | What would make the stop you use most better? Choose all that apply. | A shelter / Seating / A live departure screen / Better lighting / Clearer timetable / Easier to get on (kerb, space) / Nothing |

**I, information** (→ real-time-info-everywhere; the per-district display spending)

| # | Question | Answers |
|---|---|---|
| I1 | Does the stop you use most have a live departure screen? | Yes / No / Don't know |
| I2 | How do you usually find out when the next bus is? Choose all that apply. | Screen at the stop / A bus company's app / Another app or website / Printed timetable / I don't, I just wait / Other |
| I3 | How often do you wait at a stop not knowing whether a bus is coming? | Often / Sometimes / Rarely / Never |

**P, across the boundary** (→ integrated-sussex-plan, express-commuter-routes; the withheld plans)

| # | Question | Answers |
|---|---|---|
| P1 | Is there a journey across the Adur and Brighton & Hove boundary that you would make by bus if a direct bus ran? | Yes, then from where to where (two short text boxes, place names only) / No |
| P2 | How often would you make it? *(if P1 is Yes)* | Most days / Weekly / Monthly / Less often |

### About you (optional)

| # | Question | Answers | Why |
|---|---|---|---|
| D1 | Your age | 16–24 / 25–34 / 35–44 / 45–54 / 55–64 / 65–74 / 75+ / Prefer not to say | concession pass users; the age skew of in-person answers |
| D2 | Is there a car in your household that you can use? | Yes, usually / Sometimes / No / Prefer not to say | the main confounder of bus use (`data/ward_census.json` has households without a car) |
| D3 | Do you have a disability or long-term condition that affects how you travel? | Yes / No / Prefer not to say | accessible-buses-stops. This is health data: section 7 |

## 5. Two ways to answer

One page, `survey.html`, with plain HTML, CSS and a small script in the site's
style, and no build step. The two modes share the questions and the record
format.

**On the website**

- One scrolling page, with the optional parts as expandable sections.
- Turnstile and the honeypot field, as the site's other forms have.
- An unsent draft is kept in this browser (`localStorage`) and cleared on
  sending.

**In person, with a volunteer and an iPad** (`survey.html?mode=volunteer`)

- **Start of a session:** the volunteer enters their volunteer code and where
  they are (for example "Shoreham High Street, weekday morning"). Both are
  kept for the session and added to each response, so answers can be split
  by place and time.
- **Layout:** one question per screen, with large text and buttons. C7 can
  be shown as a card with all eight options for the person to read or point
  at.
- **Read-aloud script:** the volunteer reads the welcome and consent from the
  briefing sheet, and the person can tap or tell the volunteer. The volunteer
  never types a name or contact details.
- **No signal:** responses wait on the iPad and send when it's back online.
  The screen shows how many are waiting ("3 waiting to send"). Each one is
  deleted from the iPad once the Worker confirms it.
- **After each response:** "Start the next one" clears everything. After two
  minutes untouched, an unfinished response is cleared and the page goes back
  to the start, so the next person never sees someone else's answers.
- **No Turnstile here,** because a check made at the stop expires before an
  offline response is sent. The volunteer code is the check instead: each
  volunteer gets their own, kept as a Worker secret, so one can be withdrawn.
- **The iPad itself:** use Guided Access to lock it to Safari on the survey
  page.

## 6. Storage, and the limits

What happens on sending (a new `/survey` route on the existing Worker):

1. **Check.** The Worker validates the response against the question list
   (known questions, known answers, lengths) and drops anything else.
2. **Back up.** It saves one JSON copy in R2, in a private `survey/` area that
   the 7-day pruning of the recorder's files never touches. This is the record
   the analysis reads, and it can't be lost if an email fails.
3. **Email.** It sends you one email per response, built for searching:

   ```
   Subject: [Survey] R-7F3K · web · BN43 Adur · 3 Dec 2026 · core, N, T

   tags: survey mode-web area-adur district-bn43 c7-night-west c7-one-ticket c1-weekly
   ---
   S2 postcode district: BN43
   C1 how often: 1–3 days a week
   C7 improvements: Late-night buses west · One ticket on every company's buses
   ...
   ---
   JSON {"schema":1,"id":"R-7F3K",...}
   ```

   Searching `subject:[Survey] area-adur` or `c7-night-west` finds every
   response with that answer. The JSON line lets `scripts/survey_export.py`
   rebuild a spreadsheet from a mailbox export, if R2 is ever unavailable.
4. **Sign-ups.** An updates sign-up is a separate email with no response id,
   so it can't be matched to anyone's answers.

**The limits, worked through** (checked 29 November 2026):

| Resource | Free allowance | Survey use | Verdict |
|---|---|---|---|
| Worker requests | 100,000 a day | 1 per response | Never a constraint |
| KV writes | 1,000 a day, shared, and the binding limit of today's forms | **None.** The survey uses Cloudflare's rate-limit binding instead of KV counters | Today's 200-a-day form cap doesn't apply |
| R2 writes (Class A) | 1 million a month, 17.6% used by the recorder | 1 per response: 1,000 responses is 0.1% | Never a constraint |
| R2 storage | 10 GB | About 2 KB per response: 1,000 responses is 2 MB | Never a constraint |
| Email from a Worker | Free plan: only to addresses verified in your Cloudflare account. Daily quota "conservative" for new accounts, number not published | 1 per response, plus sign-ups | **The only real limit.** If it's hit, the response is still saved in R2, and the email is skipped |

- **Rate limits:** about 5 a minute from one address, and approximate,
  because the binding counts per Cloudflare location. Turnstile carries the
  real weight against bots.
- **Your setup:** this needs your domain's email set up in Cloudflare (Email
  Routing or Email Sending) and your address verified as a destination. If
  the domain's DNS isn't on Cloudflare, that's the first step.

## 7. Privacy and UK GDPR

- **Lawful basis:** consent, given on the welcome screen. The privacy notice
  gets a "Survey" section. It covers what is asked, why, where it goes (R2
  and your mailbox, with each provider named), who sees it (you, and anyone
  you name to help with analysis), how long it's kept, and how to ask for
  removal.
- **D3, the disability question, is health data** (special category, Article
  9). It needs explicit consent of its own: "I'm happy to share this to help
  make buses more accessible". If you'd rather avoid special category data
  altogether, drop D3 and keep A1 and A2, which ask about experience, not
  about the person.
- **Retention:** proposed as two years after the survey closes, then deleted
  from R2 and from your mailbox. Deleting the email copies is a step you do
  yourself, so the runbook gets a dated reminder.
- **Removal on request:** each response has a short id (`R-7F3K`), shown on
  the thank-you screen, so someone can ask for theirs to be removed without
  saying who they are.
- **Publication:** totals only, never individual answers. Any count under 10
  in a published table is shown as "fewer than 10". Free-text quotes are used
  only after a person has checked them for names and details.

## 8. Analysis and publishing

- **By area:** Adur, Worthing, Brighton & Hove, elsewhere, from the postcode
  district.
  - BN41 (Portslade) is in Brighton & Hove, while BN42 (Southwick), BN43
    (Shoreham) and BN15 (Lancing and Sompting) are mostly in Adur.
  - Districts whose edges cross a council boundary are reported as mixed
    rather than guessed. Open question 4 would settle them.
  - The lookup table is published with the results.
- **Every published figure carries its evidence fields:** value with its
  denominator, method, data version (the survey's closing date and response
  count), as-of date, and caveats (the `evidence-provenance` rules). The
  caveats the results must state:
  - **A self-selected sample,** not a representative one. People who care
    about buses are more likely to answer, which overstates how strongly
    the public feels.
  - **In-person answers lean towards bus users** and the places and times
    volunteers stood. That's why mode and place are recorded.
  - **No weighting is attempted.** Counts by age band and car access are
    published so readers can judge.
- **Sample:** aim for 150 or more per area. At that size, a share of about
  half is within about 8 points either way. That's enough to compare Adur
  with Brighton & Hove, and not enough for single wards.

## 9. Build and timeline

| Step | Who | When |
|---|---|---|
| Agree this design, and the open questions below | You | Now |
| `survey.html` and its script, both modes, offline queue, accessibility checks | Developer | 1–2 sessions |
| Worker `/survey`: validation, R2, email, rate-limit binding, volunteer codes; tests | Developer | 1 session |
| Cloudflare: email set up, your address verified, R2 area, secrets, Worker deploy (manual) | You, with steps written out | After the build |
| Privacy notice "Survey" section; volunteer briefing sheet and C7 show card (PDF) | Developer | With the build |
| Pilot: five people, timed, wording fixed | You | Mid-December |
| Web launch | You | After the pilot. December's strike days (1, 10, 19) colour experiences, so note them as a caveat |
| In-person sessions alongside January's fieldwork | You and volunteers | January, in term time |
| `scripts/survey_export.py`, results page, Network Updates article | Developer | February, feeding Phase 4 (re-aiming the objectives at the combined authority) |

## 10. Decisions (30 November 2026, by you)

The open questions, settled. Each overrides anything earlier in this design.

1. **Name:** "Your buses, your say: the Sussex coast bus survey".
2. **Launch:** everything together in January, web and in person, in term time
   and after the December strikes and Christmas. The pilot runs in early January.
3. **D3 is dropped.** No disability question and no health data held; A1 and
   A2 (experience of step-free access and help boarding) stay. Section 7's
   explicit-consent arrangements for D3 are no longer needed.
4. **Council area only where the postcode straddles a boundary.** After D1, a
   respondent whose district straddles the Brighton & Hove / Adur line (BN41,
   BN42) is asked "Which council area do you live in?" (Brighton & Hove / Adur
   / not sure). Everyone else is placed by district alone.
5. **Retention:** two years after the survey closes, then deleted; only the
   published totals are kept.
6. **No prize draw.**
7. **English only.** Volunteers help people through it in person on the iPad.
