# Does a higher anomaly score pick events after which something tradable happens? (26 Nov 2026)

**Answer: no, not for any event type we can test, with one exception that is only the earnings calendar.** Registered before the run: "S-SEL" in `reports/Upgrade pre-registrations - 12 Nov.md`. Full tables: `reports/S-SEL raw tables - 26 Nov.md`. Code: `scripts/study_score_selection.py`, `shared/utils/score_selection.py` (tests `tests/test_score_selection.py`). Read-only; no flag, gate, score or service changed; no commit. No event or call dated 18 Nov or later was read, so the forward windows from 22 Nov are untouched, and the 28 Nov lineage re-run's metric was not computed.

## Method in brief

91,137 grouped (type, ticker, day) rows from events of 24 Aug to 17 Nov (59 entry sessions, 27 Aug to 18 Nov). 16,192 were dropped because the stock was under $5 or under $5m daily dollar volume that day. Entry is the first close you could trade after the event; horizons 1 and 5 sessions. Move = the stock's beta-adjusted return; "own units" divides it by the stock's usual daily wobble. Each row is compared with the average of all eligible stocks that day (about 4,100), and beside it with stocks of similar size and volatility. One number per day, Newey-West t, Benjamini-Hochberg q at most 0.10, same sign in both halves.

## 1. Does the score select? (top third of scores against bottom third, within each type)

**1 of 20 cells passes:** `earnings_report`, 1 session, +0.53 own units (t 4.7, q 0.002; matched control +0.50). It is not evidence that the score knows anything: this score is a function of days-to-report only, so the top third is "reports today". At 5 sessions it is +0.02.

The other 19 cells fail. Spread in own units (1 session / 5 sessions):

| Type | 1 session | 5 sessions |
|---|---|---|
| market_anomaly (32,000 rows) | +0.002 | +0.029 |
| headline | +0.050 | +0.052 |
| filing | +0.071 | -0.116 |
| options_flow | -0.039 | -0.016 |
| equity_block | -0.013 | -0.017 |
| insider_trade | +0.098 | +0.054 |
| earnings_reaction | -0.071 | +0.033 |
| earnings_surprise (382 rows) | +0.075 | +0.138 |
| social_signal (751 rows) | +0.236 | +0.082 |

How tight these zeros are differs. `market_anomaly` is tight: a spread above about 0.05 would have shown. `social_signal`, `filing` and `earnings_surprise` are wide: a spread of 0.15 to 0.3 could hide in them. No by-source cell passes T1 other than the same earnings one (34 cells). `trade_signal` has too few days for a spread. Not judgeable at all: `insider_cluster`, `ransomware`, `regulatory_event`, `thirteen_f`.

**Direction:** no score's top third beats its bottom third on signed return (0 of 20 cells).

## 2. Does the event itself matter, whatever its score?

| Result (all rows against random stocks) | Excess, own units | matched control |
|---|---|---|
| Bigger moves: `earnings_surprise`, next session | +0.297 | +0.304 |
| Smaller moves than random: `insider_trade`, 1 and 5 sessions | -0.090, -0.121 | -0.044, -0.057 |
| Smaller: `headline` 5 sessions | -0.045 | -0.009 |
| Smaller: `earnings_reaction` 5 sessions | -0.138 | -0.100 |
| Smaller, by source: `sec_13d` filings (1 and 5) | -0.117, -0.113 | -0.057, -0.051 |

Everything else (market anomalies, options flow, blocks, filings overall, social) moves like a random stock. "Smaller than random" mostly shrinks by half or more against matched stocks, so part of it is which stocks get events.

**Signed return of all rows** passes in three cells: `earnings_reaction` 5 sessions +1.31 pp (matched +1.27), `headline` 5 sessions +0.37 pp (matched +0.23), `market_anomaly` 5 sessions +0.22 pp (matched +0.008, so treat it as zero despite the registered pass). These are "buy every such stock" effects over one 3-month window with one earnings season and overlapping holdings. They are leads for a forward test, not a strategy, and none of them comes from the score.

## 3. Which events did agent calls come from, and do their scores relate to outcomes?

4,390 graded calls before 18 Nov. Only **254 carry a `correlation_id`** (240 resolve to stored events), and **218 of those 240 are the adversarial wargamer**; the main correlation agent has 2. Their triggers are mostly not stock events: vessel position 52, vessel ship-to-ship 28, flight anomaly 28, vessel gone dark 25, headline 19, equity block 16. So the lineage cannot say which stock events produced the stock calls.

| Linked-score third | calls | hit rate |
|---|---|---|
| Lineage (highest score in the cluster): bottom / middle / top | 80 / 81 / 79 | 67.5% / 70.4% / 64.6% |
| Proxy (highest same-ticker score in the prior 24 h): bottom / middle / top | 1,183 / 1,147 / 1,217 | 47.8% / 47.4% / 48.9% |

Flat both ways. The proxy's signed beta-adjusted excess is -1.29, +0.23 and -0.20 pp by third (t -1.58, +0.81, -0.71): nothing. The lineage rows have no signed excess, and their higher hit rate is the wargamer's own grading, not comparable with the proxy's. The proxy is not a link: it says only that a scored event on the ticker came before the call.

**A defect to fix:** the 14 Nov change that was meant to put `correlation_id` on the correlation agent's calls is not doing so. Between 14 and 21 Nov it is set on 10 of 686 baseline, 1 of 188 sympathy and 1 of 95 evidence calls. The 28 Nov re-run that needs 14 days of this lineage will likely again be unjudgeable. I did not trace the cause.

## 4. How the budget gate should rank events

**Today** (`agents/base.py`, `inference_budget.py`): the candidate's `anomaly_score` (else `confidence_score`, severity, conviction), times 0.5 for a demoted agent, must reach the 60th percentile (80th for routine domains) of the last 256 candidates of that model. It is bypassed when the local slot is idle (local route) or after 90 s without an admission. It ranks scores from different producers against each other, although each is on its own scale (a filing's score is a constant per form item).

**Finding that bears on it:** within a type, a higher score does not pick bigger or better-directed moves. So the percentile bar spends model calls on high-scoring producers, not on better events. Nothing here shows it picks worse ones either.

**Recommendation (each step needs the owner's approval; none is built):**
1. **First make it measurable.** Record every admission decision (admitted or shed, score, type, ticker, route) and fix the lineage above. Admit a fixed 15% of hosted calls at random from the shed candidates, marked as such. Without this the gate can never be graded.
2. **Filter on tradability before ranking:** the candidate resolves to an eligible US stock ($5, $5m a day), or it is explicitly a non-stock task. This is a requirement for any trade, not a claim about returns.
3. **Rank by facts, not the score, for stock work:** a report due this session or a fresh earnings surprise first (the only measured "something happens" cases, and both are calendar facts); then one candidate per ticker per day (first-seen), in arrival order. Do not use `insider_trade` or `sec_13d` presence as a reason to spend a call.
4. **Stop comparing raw scores across producers.** If the percentile bar stays meanwhile, compute it per producer.
5. **Test before switching:** register an A/B on the call outcomes (current bar against steps 2 to 4, with the random slice as the shared control), judged on signed beta-adjusted excess per call, day-clustered, over at least 30 sessions.

## Round-2 score candidates: where they stand

| Candidate | State on 22 Nov data | Judgeable now | Needs |
|---|---|---|---|
| A3 Kalshi cap | provisional pass (price-level effect: the odds term alone explains it) | nothing new | events from 22 Nov, about 21 Dec |
| A7 short volume, forms A and B | provisional pass, small effect | nothing new | same |
| A4 filings | fail by 5.9 points on the share bar | final as registered | a new registration |
| A5 crypto time of day | fail on parity | final as registered | a new registration |
| A2 earnings, second form | not run | no | about 20 Dec |
| Block rescore (R3b) | passed 21 Nov, reversed on the latest month; flag off | nothing new | same forward window |

I read no event from 22 Nov onward. These results lower the value of A3, A4 and the block rescore even if they pass: this study finds no filing or block score that selects moves today (equity_block spread -0.01, filing +0.07 and -0.12), so a pass on score shape would not by itself mean better selection.

## Limits and what is unverified

- One 3-month window, much of it seen in aggregate on 21 and 22 Nov. This measures current scores; it does not test a change on untouched data.
- The $5 / $5m filter drops the smaller names, where an event effect could be larger. Not tested.
- Daily closes only: an intraday reaction that ends before the first tradable close is invisible, on purpose.
- Returns are not clipped, and I did not check `daily_bars` for unadjusted splits.
- One row per type, ticker and day keeps the highest score; repeated events within a day are not studied.
- "Smaller than random" and the signed all-rows results are after the fact in the sense that no direction was predicted; do not trade them without a forward test.
- Database memory stayed between 1.23 and 1.29 GiB of its 1.5 GiB; the run used weekly event queries and 250-ticker bar batches with pauses.
