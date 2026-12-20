# Crisis replays across time horizons: pre-registration, 17 December 2026

Written before any of this was coded or replayed. The owner asked for more daily crisis replays and for other time horizons, to
tighten the flow from data to what the platform says, and to improve the richness, quality and kinds of signals.

Two new trial rules come with this work. Both are WATCH tier, `trial` and `ungraded`. The AI analyst skips them; they make no model
calls and place no trades. They describe a move beside an earlier move; they are not forecasts.

## What the current replay does not measure

`tests/test_daily_crises.py` replays 43 cases through the shipped rules and asks one question: did anything fire? Measured on
17 Dec, before this work:

1. **Which stock is named.** The replay never checks that an alert names a stock the case is about.
2. **When it is said.** It never checks whether the alert comes at the move, after the press, or not until the next day.
3. **What links across days.** Every shipped rule looks back 24 hours to 7 days. No case spans more than about two days, so
   nothing tests whether the platform links today's fall to last month's.
4. **Contagion.** The replay already shows these falls with no alert, because the cause names no company:
   - First Republic −17% the day after SVB's share sale.
   - Broadcom −17% and TSMC −13% on the DeepSeek day.
   - Apple −9% and Nike −14% on the tariff day.
5. **Escalation.** Every alert in every case is WATCH. SVB's −60% day produced five WATCH alerts; Wolfspeed's bankruptcy produced
   two.

## What is built

### A. Replays at three new horizons (tests/integration/horizon_crises.py)

- **Minutes:** a crypto flash crash on a tariff threat (10 Oct 2025), and a guidance cut during the earnings call (Snowflake,
  28 Feb 2024). Two hoaxes should stay quiet: the hacked AP account (23 Apr 2013) and the fake Pentagon blast image (22 May 2023).
- **Days:** the regional bank run (8–13 Mar 2023), Credit Suisse's last week (14–24 Mar 2023), the yen carry unwind
  (31 Jul – 5 Aug 2024), CrowdStrike's second day (19–22 Jul 2024) and the GameStop squeeze (22–27 Jan 2021).
- **Weeks:** First Republic (9 Mar – 1 May 2023), Super Micro (27 Aug – 30 Oct 2024), Silvergate (5 Jan – 8 Mar 2023) and Boeing
  (Jan–Mar 2024, a slow story with a single sharp fall).
- **Controls that should stay quiet:**
  - peers rising together
  - two unrelated stocks falling on one day
  - one fall reported by repeated candles
  - two falls more than six weeks apart

Each case runs through one store across its whole span, as the live correlator would. For every stock a case is about, the replay
records four things:

- whether any alert named it
- the hours from its first sharp move to the first alert naming it
- the oldest evidence any alert used
- the tiers

The test file pins the gaps by name, as `KNOWN_GAPS` does now, so a fix or a regression both show up.

### B. More same-day cases (tests/integration/daily_crises.py)

- **Real cases:**
  - Novo Nordisk cuts its outlook and names a new CEO (29 Jul 2025, −22%).
  - A short seller's report on Icahn Enterprises (2 May 2023, −20%).
  - Nvidia's $5.5B export charge (16 Apr 2025, −7%).
  - ASML's bookings miss pulling chip-equipment peers (15 Oct 2024: ASML −16%, LRCX and AMAT about −6%).
- **Everyday cases:**
  - An accounting restatement (8-K item 4.02).
  - A Nasdaq delisting notice (8-K item 3.01).
- **Noise:** two unrelated stocks falling on one day.

### C. Peer tags on stock moves (enrichment)

Finnhub's peer list is already stored for 962 stocks (`sentinel:peers:<T>`, refreshed weekly by the reference-data job). For
example, Zions lists Western Alliance and other regional banks, and Nvidia lists Broadcom, Micron and AMD. Live stock-move events
carry no link to their peers.

- The enricher adds up to 10 `peer:<ticker>` tags to every single-stock `market_anomaly` that carries a price move.
- Sources: radar, day move, after-hours move and watched-name candles.
- Reads are cached for 6 hours per ticker and batched per enrichment batch.
- A failed read is counted, and the event goes out without peer tags.
- Off with `PEER_TAGS=0`.
- The tags cannot join anything under `shared_tags`: a `peer:` token never equals an identity token.

### D. Two trial rules (services/correlation/main.py)

**D1. A peer fell first** (`rule_trial_peer_contagion`)

- **Trigger:** a stock event that falls 8% or more, with a score of 0.6 or more.
- **Evidence:** another stock's fall of 8% or more (score 0.6 or more) in the 72 hours before.
- **Link:** each stock is on the other's stored peer list (new shipped-only clause key `peer_of`).
- **Scope:** falls only, because contagion in a run is a fall. A rally across a group is the sector-wave event's job.
- **Base rate, measured on 30 days of live data before coding:** 34 firings over 6 of 30 days, 20 of them on the 7 Dec chip
  sell-off. Rising pairs would have added 260 more, which is why rises are left out.

**D2. A second sharp fall** (`rule_trial_second_leg`)

- **Trigger:** a stock event that falls 8% or more, with a score of 0.6 or more.
- **Evidence:** an earlier fall of 8% or more in the same stock, between 18 hours and 42 days (about 30 sessions) before.
- **Minimum age:** new shipped-only clause key `min_age_hours`, so a falling day's repeated candles cannot answer one another.
- **Base rate, measured before coding:** 27 firings over 9 of 30 days (one per stock-day). Stored stock moves only go back to
  30 Nov, so the live count can only grow as the 42-day look-back fills.

Neither key joins the rule-writing model's vocabulary (`CLAUSE_KEYS`): both are shipped-only, like `other_entity` and
`named_subjects`. The stress harness (tests/stress/round3_correlation.py) gains a flaw for each key: evidence from a non-peer, and
evidence inside the 18 hours.

## Pass marks

Both rules are judged at the trial-rule review on 29 December 2026, and again after 20 full US sessions, whichever is later. A
failing rule is switched off. It is not re-tuned and re-judged on the same sessions.

1. **Noise stays quiet.** Every quiet case in both replay files stays silent with the two rules on. This is checked before deploy.
2. **D1 precision.** In a hand check of 20 alerts (all of them if fewer), at least 14 must be days on which a public report ties the
   two falls to a shared cause: the same industry news, contagion, or one company's result moving its peers. A day already
   covered by a sector-wave event for the same sector counts against the rule, because it adds nothing.
3. **D1 load.** A median of at most 2 alerts a session after the dedupe (one per stock and rule a session).
4. **D2 precision.** In a hand check of 20 alerts, at least 14 must be a continuation of the same story, meaning a public report
   links the second fall to the first.
5. **D2 load.** A median of at most 3 alerts a session.
6. **Peer tags present.** In the first full session after deploy, at least 60% of single-stock moves of 8% or more with a stored
   peer list carry `peer:` tags. Below that, the tagging is broken, and the rules are judged on nothing until it is fixed.

## What the replay is expected to show

Written before the replay. If the replay shows otherwise, the result is reported as it is.

- **Bank run, days:**
  - D1 catches First Republic and Signature on 9 Mar, after SVB's fall.
  - D1 catches Western Alliance and PacWest on 13 Mar, after First Republic's fall that morning.
  - D2 catches First Republic on 13 Mar.
- **The existing "bank run" case:** D1 now catches First Republic. It leaves the list of silent stocks.
- **DeepSeek:** Broadcom stays silent. Its fall is in the same minute as Nvidia's, and D1 needs the peer's fall first.
- **First Republic, weeks:**
  - The 25 Apr fall is 43 days after 13 Mar, so D2 misses it by a day. The 42 days are not stretched to catch it.
  - The 28 Apr fall is linked to 25 Apr.
- **Super Micro:**
  - D2 links the 26 Sep fall to 28 Aug (29 days).
  - D2 links the 30 Oct fall to 26 Sep (34 days).
- **Silvergate:** D2 links the 8 Mar fall to 1 Mar. The 1 Mar fall is 55 days after 5 Jan and is not linked.
- **Credit Suisse:**
  - D2 catches the 20 Mar fall, linked to 15 Mar.
  - Deutsche Bank's 24 Mar fall stays silent. It is more than 72 hours after Credit Suisse's.
- **CrowdStrike:** D2 catches the 22 Jul fall.
- **GameStop:** neither new rule fires, because every move is up. Upside contagion is not covered, by design.
- **ASML and its peers:** the peers' moves are under 8%, so the case stays silent. It is listed as a gap, not tuned for.
- **Nvidia export charge:** −7% with no rating, stake or strike tag, so it is a known gap.
- **Hoaxes:** quiet.
- **No new rule fires on any existing quiet case.**
- **Escalation stays a known gap.** Raising tiers changes which alerts reach the AI analyst and the inference budget, so it is
  proposed here, not built.

## Replay results, 17 December 2026 (added after coding; the sections above are unchanged)

The replay now steps the event store's clock to each event's own time, so a case spanning weeks is judged as the live correlator
would judge it. 13 horizon cases and 4 controls are in `tests/integration/horizon_crises.py`, pinned in
`tests/test_horizon_crises.py`. Seven same-day cases were added to `tests/integration/daily_crises.py`.

**As expected**

- Bank run: D1 names First Republic and Signature on 9 Mar, and Western Alliance and PacWest on 13 Mar, inside the hour after First
  Republic's fall. D2 names First Republic on 13 Mar.
- The existing "bank run" case now names First Republic.
- Super Micro: D2 links 26 Sep to 28 Aug (29 days) and 30 Oct to 26 Sep (34 days).
- Credit Suisse: D2 links 20 Mar to 15 Mar. Deutsche Bank on 24 Mar stays silent.
- CrowdStrike: D2 names the 22 Jul fall.
- GameStop: neither rule fires.
- ASML: the peers (−5% to −6%) stay silent. Listed as a gap.
- Hoaxes and all four controls: silent. No new rule fires on any quiet case, old or new.
- Escalation: every alert is still WATCH.

**Different from the expectation, reported as they came out**

1. **Broadcom (DeepSeek) and MicroStrategy (exchange collapse) are named.** The same-day replay puts each at the same minute as its
   peer's fall, and "before the trigger" admits an equal time. The rule was not tightened to match the guess.
2. **First Republic's 25 Apr fall is named.** The case carries the real 17 Mar (−33%) and 20 Mar (−47%) falls, so 25 Apr is 39
   days after the last one. The expectation counted only from 13 Mar.
3. **More firings in the bank run:**
   - D1 also names First Republic on 10 Mar, 24 hours after SVB.
   - D1 also names Zions on 13 Mar (it is on Western Alliance's list).
   - D2 also names First Republic on 10 Mar.
4. **Credit Suisse's 17 Mar fall (−8%)** is also named by D2.
5. **Silvergate's real dates** are 2 Mar and 9 Mar, not 1 Mar and 8 Mar. The links are as expected: 9 Mar to 2 Mar, and 2 Mar not
   linked to 5 Jan (56 days).
6. **Nvidia's export charge is not a gap.** `rule_trial_story_then_move` (the 5–8% band) joins the story to the 7% fall, and the
   filing follow-through rule names it too.

**Found by the replay, not fixed here**

- **A crypto crash with only a liquidation burst behind it is not said** (the 10 Oct 2025 flash crash). The rule is
  `rule_crypto_sharp_move_cause`. It lists five kinds of cause in one clause, and the convergence gate holds a one-clause rule
  that matched one kind from one subject. Exempting "any one cause" rules would change what an ELEVATED rule sends to the AI
  analyst, so it needs a measured base rate and pass marks first.
- **A weekend story and a Monday fall are not joined.** The Boeing door plug blew out on Friday night, and the stock fell 58 hours
  later, past every 24-hour window. Windows counted in trading sessions would close this, but they change every rule's evidence,
  so they need pre-registration.
- **Test double:** the deep-window double did not know the coin-alias filter (`UPPER(primary_entity_id) IN (...)`). Before this,
  coin evidence older than 48 hours was untested. Taught on 17 Dec.
