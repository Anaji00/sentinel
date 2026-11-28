# Anomaly scoring: bugs fixed, research, and a recommended design (26 Nov 2026)

## The recommendation in four lines

1. One number cannot be both "how unusual is this" and "will something tradable happen". Keep the anomaly score for the first and stop using it for the second.
2. For the second, predict the **size of the abnormal move** from facts known at the time, judged against random stocks on the same day.
3. Treat **direction** as a separate question, only from inputs with their own evidence.
4. Rank the model budget by (2), keep a random slice, and prove it beats a calendar-only baseline before it replaces anything.

## 1. Bugs found and fixed (code and tests only: nothing deployed, nothing committed)

| # | Bug | Evidence | Fix | Test |
|---|---|---|---|---|
| 1 | **Agent calls could not be traced.** Only a correlation message names a `correlation_id`; most calls start from a raw event. | 10 of 686 baseline calls traced (14 to 21 Nov); 0 of 66 pending correlation-agent calls carry one. | `SentinelAgent._dispatch` names every message (event id, type, score; for a correlation, its trigger and rule). New columns, migration `0104_agent_prediction_source`. | `tests/test_call_lineage_and_hosted_gate.py` |
| 2 | **The importance bar for hosted calls passed almost everything.** It used the local slot's "90 s with no claim" rail, which hosted calls never reset, and passed whenever the local slot was idle. | Read from the code; the new test fails on the old code. | The hosted route has its own clock and no local-idle rail. | same |
| 3 | **A refused candidate still used up the agent's hourly hosted share.** | Read from the code; test fails on the old code. | Look at the share first, count only after the bar passes. | same |
| 4 | **The "unusual for this issuer" earnings score has never run.** The first-sight path raises before the line that saves the history, and the history would expire in 4 weeks against quarterly reports. This is why the pre-announcement volatility term is zero. | No `surprise_ema` or `surprise_var` key was seen in Redis; the control flow cannot reach the write. | Reads the stored `earnings_surprises` table instead, **behind `EARNINGS_SURPRISE_HISTORY`, default off**: turning it on changes a live score and needs a registered replay. The old Redis branch is left in place and still unreachable. | `tests/test_surprise_history.py` |

My earlier statement that "the 14 Nov lineage fix is not working" was too narrow: the fix works for correlation messages. Most calls simply do not come from one.

**Fixes 2 and 3 are behind `HOSTED_GATE_FIX`, default off** (added at the coordinating session's request, because they change which events get model calls and the owner has not accepted that). Off, both behave as before. Fix 1 is unconditional.

**Update:** the owner approved the gate ("Yes, let it ship", 26 Nov). `docker-compose.yml` now sets `HOSTED_GATE_FIX=1` for `agents-fast` and `agents-heavy`; it takes effect when they are recreated, and `HOSTED_GATE_FIX=0` in `.env` turns it off. The code default stays off. The earnings flag stays off.

**What fix 2 changes when the flag is on:** fewer hosted calls. A candidate must now reach the 60th percentile (80th for routine domains) unless that agent has passed nothing on the hosted route for 90 s. It restores the documented intent. It does not make the ranking a good one (section 2).

**Not changed, because they are design choices awaiting a test rather than defects:** the Kalshi quiet cap, the constant per-item filing scores, `alpaca_news` fixed at 0.500, and the near-constant ship-to-ship and spoof scores.

## 2. What the score is today, and what we measured

- It mixes four things: a streaming detector percentile (random cut forest), z-score lifts, hand-set per-type constants, and multipliers for watchlists, repetition and cross-domain bursts. "0.8" means something different for each producer.
- The platform already fits each stock producer's score to the probability of a large next-session move (`shared/utils/score_calibration.py`, refit by the grader) and caps producers whose top decile does not lift it by 15%. This is the right idea. Three weaknesses, read from the code: it has **no same-day control**, so a volatile week can look like score skill; its "informative" flag has **no uncertainty test**; and its type list **omits `earnings_surprise`**, the one type where we measured bigger moves.
- S-SEL (26 Nov, `reports/Does the anomaly score pick tradable events - 26 Nov.md`): within a type, a higher score selected bigger moves in 1 of 20 cells, and that one is the earnings calendar. No score selected direction.

## 3. Outside research

These are from search-result summaries. I did not open the full papers, so treat sizes and sample periods as unchecked.

| Finding | What it means here |
|---|---|
| Conformal p-values turn any detector score into "how rare is this, for this stream", with a controllable false-alarm rate; online false-discovery control exists but is hard and often assumes independent data ([online FDR](https://www.arxiv.org/pdf/2312.01969), [calibrating pre-trained scores](https://arxiv.org/abs/2505.01783)). | The honest meaning for the unusualness score: 0.99 = rarer than 99% of that producer's recent events. Thresholds become comparable and alert volume predictable. It says nothing about returns. |
| Time-series anomaly benchmarks have been misleading, and simple baselines often match deep models ([TSB-AD](https://neurips.cc/virtual/2024/poster/97690), [flawed benchmarks](https://arxiv.org/pdf/2009.13807)). | Do not spend effort on a fancier detector. Always compare against a trivial baseline. |
| Abnormal (not raw) volume preceded higher returns over the following weeks ([Gervais, Kaniel, Mingelgrin 2001](https://econpapers.repec.org/RePEc:bla:jfinan:v:56:y:2001:i:3:p:877-919)). | We tested 1 and 5 sessions only; the published effect is over a longer window (up to 50 days in the summary). A 20-session test of `market_anomaly` is worth registering. |
| Insider trades split into routine (no abnormal return) and opportunistic (the informative ones) ([Cohen, Malloy, Pomorski 2012](https://www.nber.org/papers/w16454)). | Enrichment **already tags** routine and opportunistic. S-SEL did not split on the tag. This is the cheapest next test. |
| Stale news moves prices less, and the move on stale news tends to reverse ([Tetlock 2011](https://econpapers.repec.org/RePEc:oup:rfinst:v:24:y:2011:i:5:p:1481-1512)). | Novelty against the same company's recent stories should be a feature, with the sign flipped for stale ones. |
| Post-earnings drift has largely disappeared outside very small stocks ([Martineau](https://cfr.ivo-welch.info/published/papers/martineau2021rest.pdf)). | Fits our large-stock universe: expect earnings events to predict **size** of move near the report, not later direction. |
| Option-volume signals predicted returns on signed, buyer-opening data that is not public; the sample ends in 2001 ([Pan, Poteshman](https://www.nber.org/papers/w10925)). | Our public options flow cannot reproduce it. Our null result there is unsurprising. |
| Daily short flows predicted returns on exchange order data from 2000 to 2004; whether public FINRA volume still does is disputed ([Boehmer, Jones, Zhang](https://econpapers.repec.org/RePEc:bla:jfinan:v:63:y:2008:i:2:p:491-527)). | Keep short volume as a candidate feature, expect little. |
| Company news improved single-stock volatility forecasts over a plain HAR model (past-volatility regression) on 23 Nasdaq stocks ([study](https://arxiv.org/html/2108.00480v6)). | Supports the design below: past volatility is the baseline to beat, news adds to it. |
| Studies of 8-K filings disagree on how much individual items move prices ([item-level study](https://www.doi.org/10.1007/S11142-009-9114-7)). | Do not hand-set a constant per item. Estimate it from our own filings, out of sample. |

## 4. Recommended design

**A. Unusualness (what the dashboard and dedup use).** Per producer, replace the mixed scale with a rank against that producer's trailing window (a conformal-style p-value). Keep the raw detector output beside it. Moving cuts to this scale changes every gate, so it is a migration with a replay, not a switch.

**B. Expected move (what the model budget and alert priority use).**
- Target: log of (absolute beta-adjusted move ÷ the stock's own usual move), next session and 5 sessions, minus the same-day random-stock mean.
- Features known at event time, in this order: report due or surprise size; trailing volatility and its recent change; liquidity and size; abnormal volume against the same time of day; event type and filing item; news novelty and count; insider routine or opportunistic; the old anomaly score (so it must earn its place).
- Models, simplest first: (0) past volatility and calendar only; (1) ridge regression; (2) gradient-boosted trees with the libraries already installed. A more complex step is adopted only if it beats the one before out of sample.
- Training: walk forward by date, with a gap at least as long as the horizon.

**C. Direction.** No direction score until an input passes on its own: surprise sign, opportunistic insider buys, fresh-news tone. S-SEL found nothing in the current scores.

**D. The gate.** Eligible stock first; rank by B; at most one candidate per ticker per day; admit a fixed random 15% of the refused and record it.

**How to judge it (register before running):** each day take the top K by the new rank, K = the real hosted budget. Compare the mean excess own-units move of that top K with (i) the current bar, (ii) random, (iii) calendar plus past volatility. Day-clustered with Newey-West, same sign in both halves, false-discovery control across variants, and count every variant tried.

**What would make me drop it:** if (B) does not beat (0), then "calendar plus volatility" is the whole answer, and that is the cheapest gate to run.

## 5. Next experiments, in order (none registered or run yet)

| Order | Experiment | Why first | Data ready |
|---|---|---|---|
| 1 | Insider routine against opportunistic, 5 and 20 sessions | tags exist; strongest outside evidence | from when the tags began |
| 2 | Baseline (0): calendar plus past volatility as a ranker | every later claim must beat it | yes |
| 3 | Add features to (1) and (2), walk-forward | the main design | about 3 months of events: thin |
| 4 | `market_anomaly` over 20 sessions | the published volume effect is slow | partly |
| 5 | Same-day control and `earnings_surprise` in the producer calibration | removes a known confound; changes a live cap, so approval needed | yes |
| 6 | Replay for the earnings surprise-history score (bug 4) | needed before its flag goes on | thin per ticker |

Three months of events is one market regime. Anything that passes should repeat on later data before it touches a live gate; the events from 22 Nov already reserved for the round-2 score tests must not be reused to design B.

## 6. Checks and what is not verified

- Full test suite: 6,570 passed, 37 skipped, 1 failed. The failure was a silent `except` in my new code, caught by the guard test. It is fixed, and the guard plus the files covering these fixes then passed (101 tests). Ruff F,E9 is clean on my lines; `base.py` has 18 older findings I left alone.
- None of the four fixes had run in the live services when this was written. The coordinating session was preparing its own deploy of the agents containers, which would load fixes 1 to 3.
- `0104` **is applied** (three empty nullable columns). It went in ahead of any restart on purpose: the code is bind-mounted, so a reboot or crash restart would load the new insert, and without the columns resolved calls would fail to save.
- Outside findings rest on search summaries.
- I did not audit every producer's scorer for further bugs; the four above are the ones this work ran into.

## Deploy note

Nothing was deployed. `services/agents/prediction_scoring.py` and about 150 other files hold uncommitted work from other sessions, and the agents containers run older code (`agents-fast` since 20 Nov). Restarting them would switch all of that on together. Because the code is bind-mounted, any restart of those containers, including one after a host reboot, will load these fixes. When the owner or the coordinating session is ready: recreate `agents-fast`, `agents-heavy` and the factor-model service outside 22:00 to 06:00 UTC and not around the trader run, then check that new `agent_predictions` rows carry `source_event_id`.

## 7. 27 Nov: earnings fix on, and a score accuracy audit

**Earnings fix.** The upcoming-report half is live (`EARNINGS_SURPRISE_HISTORY=1`): replay R-EARN passed it (+0.059, interval +0.023 to +0.127), though the score still ranks later moves no better than chance. The surprise half showed no gain and put 35% of scores on a 0.3 floor, so it is off (`EARNINGS_SURPRISE_Z`). Each changed event stores a `surprise_history` adjustment, so the score without it can be rebuilt for the A2 test.

**Audit of 37,822 events from the last 7 days.** No missing, NaN or out-of-range scores.

| Finding | State |
|---|---|
| Threat and sanctions headline floors added 0.35 or 0.40, then cut off at 0.995: 3 to 6% of four feeds (31% of al_monitor in an earlier window) tied there | **Fixed**: `shared/utils/soft_ceiling.py`. Unchanged below 0.9, never above the old value, no cut crossed. Needs new events to confirm live. |
| Options sweeps: 9.6% tied at 0.995, on trades of about 66k to 270k dollars. The cause is dividing the size score by session depth (as low as a tenth), so a small after-hours trade ties with a 5m one | **Not fixed.** The soft ceiling barely separates values that far over. The sound change is to apply the depth to the premium inside the log scale; it moves events across cuts both ways, so it needs a replay and approval. |
| The threat list matches the bare word "nuclear": of 431 headline and social events at 0.8+, 98 matched the list, 65 on "nuclear" alone, at least 12 plainly civil-energy business stories | **Not fixed**: changes which headlines alert; needs approval. Proposal: require a conflict word beside "nuclear". |
| 13D amendments with no earlier stake on file all score 0.45 | Missing data, listed as known |
| The database keeps the higher score when an event is written twice (`db_writer.py`), so a lower rescore of a stored event is ignored | By design as far as the code shows; remember it when replaying |
| The producer calibration has no same-day control and omits `earnings_surprise` | Proposal (section 5, item 5) |

An earlier lead, that block adjustment trails do not add up, was not a bug: the explain page derives the base from the final score.

**New guard against silent decay:** `scripts/check_score_health.py` flags constant, piled-up, ceiling-tied and out-of-range producers, with known design choices listed and their reasons. It is not scheduled yet.

**My mistake:** a check of mine ran a second copy of the enrichment service inside its 1 GB container and restarted it once at 01:27:37 UTC on 27 Nov. It came back healthy.
