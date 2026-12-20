# Four signal proposals: pre-registration, 18 December 2026

Written before any of this was coded, replayed or counted on stored data. On 18 Dec the owner asked for the four proposals from the
horizon replays (reports/Horizon crisis replays pre-registration - 17 Dec.md) to be built, with pass marks written down first.

Everything here is a trial. Nothing places a trade, changes sizing, caps, the kill switch or execution, or makes a model call.
Every new alert is `ungraded`, so the probation cap (shared/utils/rule_probation.py) publishes it at WATCH until the price grader
flags its family. The two trial rules already under review (peer contagion and second leg) are not changed: they are judged on
29 Dec as registered.

## What was found before writing this

- **Bitcoin flash crash (10 Oct 2025), unsaid.** The 8% Bitcoin candle triggers "Crypto Rip or Crash With a Cause". Its one
  clause lists five kinds of cause, and the only match is Bitcoin's own liquidation burst. That is one kind of evidence about one
  subject, so the single-clause convergence gate holds it back (`correlation_rule_held_single_type_total`). The tariff headline
  names no coin and never joins.
- **Boeing (Jan 2024), late.** The door-panel story lands at 23:00 ET on Friday 5 Jan. The fall comes at 09:36 ET on Monday 8 Jan,
  58.6 hours later. Every shipped rule that links a story to a move looks back 24 to 48 wall-clock hours, and a weekend uses most
  of that. BA is first named 17 days later.
- **No escalation.** SVB's −60% day produces five WATCH alerts from different rules. Nothing says that several independent
  findings landed on one name.
- **Smaller peer falls.** ASML −16% on its bookings miss pulled LRCX −6% and AMAT −5%. The peer rule asks 8% of both sides, so
  the case is silent.

## What is built

### C. A crypto move with one cause

- A new shipped-only clause key, `any_one`. On a single clause that lists several kinds of evidence, it says each kind alone is
  the finding: the rule promises "a cause", not a convergence. The single-clause gate is skipped for that clause only.
- Set on "Crypto Rip or Crash With a Cause" only. Every other rule keeps the gate.
- Not added to the rule-writing model's vocabulary (`CLAUSE_KEYS`), like `peer_of` and `other_entity`.
- **Fallback, decided now:** if mark C2 fails because liquidation bursts come with most sharp moves (the liquidation is the move,
  not its cause), the same coin's liquidation stops counting alone. Then C1 is reported as failed, not re-tuned.

### W. Weekend-aware look-back windows

- A pure helper in shared/utils/market_session.py: how many wall-clock hours cover a given number of hours of US trading days
  ending at a time. Days with no US session (weekends and the table's holidays) are skipped whole. The table covers 2025–27;
  earlier dates skip weekends only.
- Applied to a clause when all of these hold:
  - the trigger is a US stock: an equity, with a ticker that is not a coin and has no exchange suffix;
  - the clause's window is 72 hours or less (the six-week rule is written in calendar time and stays so);
  - the clause has no `within_minutes`. A tight timing link is a claim about minutes, not sessions.
- At most 96 extra hours (a four-day closure).
- Evidence that trades all week, such as crypto, is pulled in from the closed days too. That is stated, not filtered.

### E. Escalation

- When an alert is saved and published for a subject, the correlator records its rule family (shared/utils/producer_grades
  `rule_family`) with the time, per subject, for 24 hours.
- When the third distinct family lands on one subject inside 24 hours, one more alert is saved and published:
  "Trial: Escalation, N Independent Findings on X". It lists the families and links to their alerts. At most one a subject each
  24 hours.
- Its declared tier is ELEVATED. It is `ungraded` and `trial`, so the probation cap publishes it at WATCH until graded.
- Pure logic in shared/utils/escalation.py, Redis I/O in the correlator. A failed read or write is counted, and nothing escalates.

### P. A smaller fall after a peer's large one (`rule_trial_peer_follow`)

- **Trigger:** a stock falling 4% to under 8%, with a score of 0.6 or more (unusual for that stock).
- **Evidence:** a stock on its peer list (`peer_of`) falling 10% or more, score 0.6 or more, in the 72 hours before.
- WATCH, trial, ungraded, review 29 Dec. The 8%-and-over case stays with the peer contagion rule.

## Pass marks

Checked before deploy: C1, C3, W1, W2, E1, P1, P2. Counted on stored data before deploy: C2, E2, P3. Judged live: W3 and E3.

**C. Crypto move with one cause**

- **C1.** In the flash crash replay, BTCUSDT is named by "Crypto Rip or Crash With a Cause" within 1 hour of its 8% candle.
  ETHUSDT stays unsaid: the case holds no ETH-specific cause.
- **C2.** Counted on the stored events of the last 8 weeks: of the BTC and ETH candles tagged `crypto_sharp_move`, the rule would
  name at most 50%, and at most 10 a week on average. Above either, the fallback applies.
- **C3.** No quiet case in the daily, messy or horizon replays starts firing.

**W. Weekend-aware windows**

- **W1.** In the Boeing replay, BA is named on its 8 Jan fall, within 1 hour of it.
- **W2.** The only replay results that change are in cases where a weekend or holiday falls inside a window. Every change is
  listed in the results.
- **W3.** Live: on the two Mondays after deploy (21 and 28 Dec), alerts from rules with stock triggers are at most 1.5 times the
  average of the four Mondays before (23 Nov to 14 Dec). Judged 29 Dec.

**E. Escalation**

- **E1.** Run offline over each replay case's alerts with the same pure function: SIVB escalates on the SVB day. No quiet case or
  control escalates.
- **E2.** Counted on stored alerts of the last 4 weeks: on average at most 10 escalations a weekday, and at least 1 a week. Zero
  means it can never fire, and it is not shipped.
- **E3.** Judged after 30 escalations: escalated names make larger next-day moves than names with a single alert that day.
  Registered now, judged later.

**P. Smaller peer falls**

- **P1.** In the ASML case, LRCX and AMAT are both named by `rule_trial_peer_follow`.
- **P2.** The controls stay quiet: peers rising together, and two unrelated stocks falling on one day.
- **P3.** Counted on the stored events of the last 8 weeks, using the stored peer lists: at most 15 alerts a week on average.

A failing proposal is switched off or not shipped. It is not re-tuned and re-judged on the same data.

## What the replay is expected to show

Written before the replay. If the replay shows otherwise, the result is reported as it is.

- **Flash crash:** BTCUSDT named by the crypto rule, on the candle.
- **Boeing:** BA named on 8 Jan. The rule depends on the story's tags, so it is not named here.
- **SVB day:** escalates. Wolfspeed's bankruptcy (two alerts) does not.
- **ASML:** LRCX and AMAT named by the new peer rule. ASML itself is not, since nothing fell before it.
- **Controls and noise:** quiet.

## Results, 18 December 2026 (appended; the text above is unchanged)

| Mark | Result | What was seen |
|---|---|---|
| C1 | Passed, then withdrawn | BTCUSDT named by the crypto rule on its candle (lag 0, evidence 15 minutes old); ETHUSDT unsaid. Withdrawn with C (C2). |
| C2 | **Failed** | All 21 stored `crypto_sharp_move` candles in 8 weeks (ETHUSDT, 14 and 16 Dec) would be named: 100%, over the 50% bar. The average, 2.6 a week, is under 10. Every one has the coin's own liquidation burst, and also a loosely joined headline. So the fallback (drop the same coin's liquidation) would still name all 21. |
| C3 | Passed | No quiet case fired. |
| W1 | **Passed** | BA named on its Monday 8 Jan fall by "Trial: Sharp Move After Its Own News": lag 0, evidence the Friday-night story 58.6 hours earlier. |
| W2 | **Passed** | Of 69 replay cases run with the windows on and off, one changed: Boeing, +1 alert (the one above). |
| W3 | Judged 29 Dec | Baseline from the four Mondays 23 Nov–14 Dec: 0, 97, 21, 54 alerts on US stocks from the 17 rules with stock-move triggers. Average 43, bar 64.5. 23 Nov's zero is kept as registered. |
| E1 | Passed | SIVB escalates on the SVB day, in both the daily and the horizon bank run. Wolfspeed and every quiet case and control did not. Also escalated: VRNA, UNH, SAVE and PLAB, each with three different rules on a real single-stock crisis. |
| E2 | **Failed** | Run over the 14,866 stored alerts of the 4 weeks to 18 Dec: 932 escalations, about 44 a weekday (bar 10). The top subjects are BTC, NVDA, MSFT, AAPL, AMZN and META, carried by broad convergence rules ("Macro Release and Equity Spot Convergence", "Headline to Options Flow Convergence"). |
| E3 | Not reached | Not shipped. |
| P1 | **Failed** | LRCX (−6%) and AMAT (−5%) carry the radar score 0.54 in the replay, under the trigger's registered 0.6, so the rule names neither. |
| P2 | Passed | Controls quiet. |
| P3 | Passed | 31 (stock, day) matches in 8 weeks: 2, 23 and 6 in the three most recent weeks, none before. Average 3.9 a week, or 10.3 over the weeks with data. Approximate: the peer lists are today's. |

**What ships.** W only, behind `SESSION_WINDOWS` (on). C and P are taken out. E stays in the code, switched off
(`ESCALATION=1` to turn it on) and tested, so a narrower version can be pre-registered against fresh data. None is re-tuned on this data.

**Changes made to the replay, not to the rules:**
- Stock moves now carry `instrument_type="equity"`, as the live radar and candle enrichers set it.
- Horizon cases replay on their real calendar.
- Cases written in relative time end at a fixed Thursday, 17 Dec 2026 20:50 UTC, rather than "now", so a weekday run and a Monday run agree.
- The scenario store double learned the `exclude_tags` filter. A 24-hour story clause widened past 48 hours reached the deep window
  and hit it for the first time.

**Peer contagion** (under review 29 Dec) is marked `calendar_hours`, so the new windows do not change it mid-review.

**Found on the way, not explained:** the stored ETH candles of 14 and 16 Dec each had a liquidation burst and a headline joined by
the correlator's own subject test. That is two kinds of evidence, which passes the convergence gate, yet "Crypto Rip or Crash With a
Cause" stored no alert on any of them. Not investigated here.
