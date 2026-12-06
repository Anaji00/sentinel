# Upgrade pre-registrations (12 Nov 2026)

Registered before any code for phases 2, 3, 4 and 5 of the seven-phase brief changes behaviour. Decisions taken on 12 Nov: cyber stays
dormant (phase 1, no work); shrinkage runs in shadow after a registered test (phase 2); regime labels annotate alerts only (phase 4);
trader changes are tested as paper variants of B1 (phase 5). Bars below are fixed now; a result that misses a bar is reported as a miss.

## Phase 3: time-of-day baselines for market anomalies

**Measured today** (14 days to 12 Nov, weekdays, `market_anomaly` events, Eastern time, score of 0.8 or more; scripts/baseline_anomaly_rates.py):

| Bucket | Events | Score 0.8+ | Share | Mean score |
|---|---|---|---|---|
| Before the open | 7,441 | 33 | 0.4% | 0.275 |
| Opening 09:30-10:00 | 1,445 | 8 | 0.6% | 0.359 |
| Morning 10:00-11:30 | 3,478 | 133 | 3.8% | 0.412 |
| Midday 11:30-14:00 | 4,701 | 1 | 0.0% | 0.341 |
| Afternoon 14:00-15:30 | 3,185 | 3 | 0.1% | 0.336 |
| Closing 15:30-16:00 | 1,741 | 1 | 0.1% | 0.320 |
| After the close | 7,219 | 208 | 2.9% | 0.315 |

The opening is not the hot spot the brief assumed; the morning and after-hours are, and midday and the close almost never reach the cut.
The normaliser is one exponentially weighted baseline per (ticker, feature) with no time of day (`_dynamic_normalize_batch`).

**Hypothesis.** A same-time-of-day baseline (the seven buckets above) evens out the share of high scores across the regular-session
buckets without losing the events that precede large moves.

**Design.** Shadow only. Compute the bucketed score beside the live one from stored raw features where they exist, else write a 5%
sample of (live score, bucketed score, ticker, time) to a capped Redis list. The live score and every threshold stay as they are.
A robust variant (median and MAD of the same bucket, excluding the current value) is computed in the same shadow.

**Bars (fixed now).**
1. Parity: in the five regular-session buckets, each bucket's share of events at or above the cut lies between 0.5 and 2 times the
   five-bucket mean, over at least 10 weekdays.
2. Information kept: of the top 1% of events by score, the share followed within 30 minutes by a move of at least 2 ATR (from
   `tradfi_bars_5m`) is no more than 10% lower (relative) than the live score's top 1%.
3. Volume guard: the daily count above the cut changes by no more than 30% against the live score's.
All three must hold to switch the live score; a switch is a separate approval.

**Hawkes timestamps.** Before any change, measure the share of Hawkes inputs stamped from `collected_at` rather than `occurred_at`, and
the bulk-flush bursts (more than 20 events with one timestamp). The fit changes only if that share exceeds 10%.

**Supply-chain contagion.** Emit second-order signals in shadow with their provenance path. Bar: at least 100 episodes (an upstream
move of 2 sigma or more, the downstream name not yet moved), and the downstream name's excess return over the next 5 sessions agrees in
sign in at least 55% of them, tested with the same false-discovery step as every other signal cell.

## Phase 2: hierarchical shrinkage and the interaction meta-model (shadow)

**Today.** Cells are signal family by horizon. There is no market-cap or regime dimension, so the hierarchy is built in two steps.

**Step 1: add a cap dimension to the study in shadow.** Cells become family x horizon x cap band (under $1bn, $1bn to $10bn, $10bn and
over; from the cap table). The live study and gate are untouched.

**Step 2: shrinkage.** Level 0 is 0 excess return. Level 1 is the family at that horizon across cap bands. Level 2 is the cap-band cell,
shrunk toward the level 1 posterior mean. Prior strengths are estimated from the data by method of moments (between-cell variance
against within-cell variance), not set by hand; the effective sample size is the cell's N plus its parent's N scaled by the
between-to-within variance ratio.

**Release rule (fixed now).** A cell may leave shadow only if its shrunk posterior mean excess return after costs is positive with
posterior probability 0.95 or more, it passes the existing false-discovery step across all cells, and its effective N is at least 30.
Meeting the rule makes it a candidate; moving the gate is a separate approval, and the five approved cells stay as they are.

**Meta-model.** Features: peer residual x (1 - catalyst presence); signed surprise x residual x catalyst; options flow x gamma regime;
insider cluster x drawdown; supply-chain score. Outcomes are triple-barrier (profit at +1 sigma of the horizon, stop at -1 sigma,
vertical barrier at the horizon), with purged folds (purge = the horizon, embargo = one horizon). Bars: out-of-fold AUC of at least 0.55
and a net-of-cost Sharpe above the unfiltered signal on at least 6 of 8 offset calendars. A miss on either closes the meta-model.

## Phase 4: regime labels as alert annotations

**Labels** (UNEXPLAINED_DISLOCATION, CONFIRMED_CATALYST_DRIFT, FUNDAMENTAL_IMPAIRMENT_TRAP, CROWDED_NO_EDGE) come from a rule-based
classifier over the numbers packet (peer residual, filing and insider changes, options positioning, valuation and short interest). The
classifier uses no tokens. No label changes an order.

**Model call, if any.** Trigger: a candidate enters the day's top 10 by expected value. Dedupe: one call per ticker per day. Admission:
market cap of $10bn or more and a non-empty packet. Cap: 30 calls a day, on gpt-oss-20b (not the 120b, whose 200,000-token day is used by
news scoring). Output: the label, three numbers and one sentence. Consumer: the dashboard's alert card.

**Grading.** Each label is scored by the 5-session excess return of the stock, kept per label from the day it ships. A label is shown as
informative only after 100 graded alerts and a result above chance on the false-discovery step.

## Phase 5: lifecycle exits and covariance-aware sizing as paper variants of B1

**Variants.** V0: B1 as it is. V1: V0 plus a time-decay exit at 1.5 half-lives of the signal's information coefficient. V2: V0 plus an
exit on thesis invalidation (the hard-veto events already in the live book, extended to a direction flip). V3: V0 with shrinkage-covariance
weights in place of equal weights. V4: V0 plus a volatility-trailing stop once the position is up 1.5 sigma of its horizon.

**Harness.** A daily-path simulation on the eight offset calendars used for RB1, costs of 44 bps a month plus the variant's extra
turnover at the same per-trade rate. Built as `scripts/run_b1_variants.py`; the walk-forward in `shared/utils/factor_model.py` steps
monthly and cannot represent daily exits.

**Bar (fixed now).** A variant is a candidate only if it beats V0's net Sharpe on at least 6 of the 8 calendars and by at least 0.10 on
average. B1 beat the plain rule by 0.68 on this protocol, so 0.10 is a modest bar. Nothing changes in the live book until a variant clears
it and the sizing and execution change is approved.

## Phase 6: event-loop blocking (measurement)

Switch on `LOOP_SLOW_CALLBACK_MS=50` in the agents containers (done 12 Nov 02:48 UTC). After 30 minutes of normal operation, rank jobs by
total time holding the loop. A job is moved to a worker thread if it holds the loop over 50 ms more than once an hour. The change
must not alter any result; each moved job gets a test that its output is identical.

## Days-to-cover trial on the short signal cells (registered 12 Nov, before it was run)

**Question.** Do crowded shorts (high days to cover) earn less than uncrowded ones on the tradable short signals, as a squeeze would predict?
**Cells.** 8-K delisting notice, 8-K dilution, insider opportunistic sell, 8-K auditor change, earnings reaction down and stock news negative,
at 5 and 30 days. **Design.** Each family-horizon-week is one unit (the mean of its episodes), aligned so a positive return is the signal
being right. Days to cover is the latest FINRA figure published at least 14 days before the signal. Crowded is 8 or more days to cover.
**Bar.** A cell shows a crowding effect only if the crowded units earn at least 50 bps less than the uncrowded ones with a Welch t of at least
2 in magnitude, in the same direction in both halves of the sample. Fewer than 30 crowded units in a cell: not judged. **If met,** a crowding
filter becomes a candidate for the gate review; **if not,** the finding stands that the B1 leg trial's +0.05 Sharpe was not enough either.


## Top-of-ranking calibration test (registered 13 Nov, before it is run)

**Question.** Is the flat-to-negative top of the monthly alpha calibration (raw alpha of +55 bps and above realised about -11 bps; the isotonic pooling then gives
every such stock one forecast, +32.5 bps) a property of the model, or sample size and volatility? The measured map has about 35 non-overlapping monthly dates, so
a 976-pair top knot has a standard error near 250 bps (assumed monthly sd of about 15%, not stored in the lab) against a spread of 47 bps across the top three knots.
**Design.** Own container, after 06:00 UTC, no other heavy job running. Per date: mean realised excess of the top decile by alpha minus the mean of deciles 4 to 7;
one-sided t over the dates with a date-level bootstrap (10,000 resamples). Second contrast per date: top decile by rank-z alone minus top decile by alpha (alpha = IC x
sigma x z, so the alpha top is as much high-volatility as high-rank). **Bar.** The top decile is judged below the middle only if the bootstrap one-sided p is under 0.05
for the first contrast; it is judged a volatility effect if the second contrast is positive at p under 0.05. Neither: not judged. **If met,** the calibration stops
extrapolating a rising forecast past the last supported knot and the card shows the forecast with its standard error; no change to sizing or the book without approval.
**Note.** The live monthly ideas are one episode (112 graded ideas on 6 dates, 8 to 14 Oct, 50 names, longs concentrated in AI hardware and semiconductor equipment):
effective n is about 1, so their -831 bps against a +88 bps forecast is not evidence about the map either way.


## Analyst on a hosted model (registered 13 Nov, before the shadow has data)

**Question.** Does the analyst do better on a hosted model than on the local CPU model? The local analyst's Brier score is 0.251 (chance is 0.25) and it spends
about 17 minutes of model time a day, while the Gemini free quota is almost unused (5 of 250 a day). **Design.** The existing shadow analyst (`analyst_shadow`)
moves from Groq's 120b (out of token budget most of the day) to `gemini/gemini-3.5-flash-lite`; the main analyst keeps its local model and its graded record.
Both are graded by the same rule on the same alerts. **Bar.** After at least 50 resolved calls on both, the shadow's Brier score is lower than the local analyst's by
at least 0.01 with a paired bootstrap p under 0.05 over the alerts both graded. **If met,** routing the main analyst to the hosted model is a separate step; if not,
the local analyst keeps running unchanged. The shadow's own earlier series (Groq) ends here and is not mixed with the Gemini one.


## Score resolution, macro fan-out rules and new free datasets (registered 13 Nov, before any is built or run)

**Saturated or constant scores.** `finra_short_volume`: 21% of 442 events sit on the 0.95 cap; the z-score and jump are now stored on each new event (tags
`short_vol_z`, `short_vol_jump`) so a replay is possible; the score itself is unchanged. Proposed score: `min(old, 0.55 + 0.40 * (1 - exp(-(z - 2) / 3)))`. Bars for
switching: the share on the cap falls below 5%; rank correlation with the old score at least 0.9; the top 1% by the new score keeps at least the old top 1%'s
mean absolute 5-session move; no event crosses an existing alert cut that it did not cross before. `alpaca_news` (constant 0.50 on 1,433 events): proposed
`0.5 + 0.25 * min(1, max(0, z) / 4)` with z the 6-hour article count against the name's 20-day baseline, range 0.50 to 0.75, so no floor or cut changes; needs the
count stored on the event first. Bars: at least 10 distinct values over 1,000 events, and no change in any count above a cut. `vessel_spoof` (constant 0.82) and
`alpaca_extended_hours` (61% at 0.8 or more) get the same treatment after the first two; nothing is switched without its replay.

**Generic macro fan-out rules** (US2Y Yield Drop 2,301 events in 7 days on 1,084 names at confidence 0.10; Macro Energy Price Headline 952; Cross-Asset Yield 582;
US10Y-Nike 217). Hypothesis: they add volume and no information. Test: retire them in shadow for 14 days. Bars: tier-1 correlations fall by at least 50%; the loss
of confirmed scenarios is under 5%; the 5-session move ratio of the remaining alerts does not fall. Retirement is a separate approval.

**Market-neutral grading of agent predictions.** Store the excess return against SPY (and the sector ETF where one exists) beside each resolved prediction. Raw
direction hit rates are 28 to 36% for down calls against 53 to 64% for up calls, which a falling or rising market alone would produce. Report only: the hit rate on
excess return by direction, with a day-clustered t. No gate changes.

**Datasets with no live collector** (CFTC Commitments of Traders, Treasury auctions, Reg SHO threshold list). Each is collected at release from its free public
source with its publication time recorded. Test per dataset: event study of the next-5-session excess return of the related instruments. Bar: at least 100 events,
t of at least 2 in magnitude, same sign in both halves, and a Benjamini-Hochberg q under 0.10 together with every other cell. Nothing feeds an alert before it passes.

**SEC filing timestamps.** Form 8-K and Form 4 events record collection time as `occurred_at`, so SEC latency cannot be measured (the 13D path already uses the
acceptance time). Bar: at least 95% of new 8-K and Form 4 events carry the acceptance time, and the median collection delay is reported.


### Result of the top-of-ranking calibration test (run 13 Nov, 06:22 UTC, own container, `scripts/research_calibration_top.py`)

101 dates, 20,000 date-level bootstrap resamples. Mean realised excess return per date: top decile by alpha -73.8 bps, middle deciles 4 to 7 -68.5 bps, top decile by
rank z alone -36.9 bps.

- **First contrast (top alpha minus middle):** mean -0.5 bps, t -0.10, one-sided p 0.536. **Bar (p under 0.05 for "below the middle"): not met.** The top of the
  ranking is not shown to earn less than the middle, and not shown to earn more: it is indistinguishable from it.
- **Second contrast (top by rank z minus top by alpha):** mean +36.9 bps, t 1.40, one-sided p 0.083. **Registered bar was p under 0.05: not met**, although the
  script's own flag uses 0.10 and reads true. Direction is consistent with the volatility multiplier hurting (alpha = IC x sigma x z puts high-volatility names in
  the top bucket); not established.
- **Verdict: not judged.** The flat top of the calibration map is neither confirmed as a property of the model nor explained away. The monthly forecast stays
  flagged (`calibration_flat`) and the card does not present it as a forecast; the calibration is not changed. A longer sample (the 101 dates are overlapping
  21-day windows, so the effective number is far smaller) or a second registered test on rank z alone would be needed to move either way.


## Book strategy trial (registered 13 Nov 2026, before it was run)

**Hypothesis.** B1 (equal weight, bottom tenth short if borrowable, 90th to 99th percentile long, rebuilt every 21 sessions) is a strong baseline: the 12 Nov
trial of four lifecycle and sizing variants found none that beat it on 6 of 8 calendars by 0.10. This trial asks whether a different way of building the book from
the same scores does better net of costs. Expected result, stated first: most variants will not clear the bar; B1 stays unless one does. Simulation only: no
trader, sizing, cap, kill-switch or execution code or order changes; a variant that passes is a candidate for the owner's approval and nothing more.

**Scores and calendars.** One purged walk-forward per model (`lgbm_rank`, the live model, and `gbm` for S9), the same monthly-horizon training as B1 (labels 21
sessions ahead, folds of 63 sessions, embargo 21, training dates every 21 sessions), but scoring every session instead of every 21st (`HorizonSpec` with
`test_every=1`), so that weekly, biweekly and staggered books have a score on each rebalance day. The model used on a date is the one the fold fixes, independent of the
calendar, so the eight calendars (offsets 0, 5, 10, 15, 2, 7, 12, 17 sessions; monthly rebalance rows `260 + offset + 21k`) are exactly the ones the B1 trials used.
The panel is `FactorEngine._panel()` cut by `tradable_subset`, as in `run_b1_variants.py`. Names without a finite forward 21-session return on the date are not in its
cross-section (as in every earlier trial), so survivorship is as the earlier trials had it.

**Simulator (new, daily path, `shared/utils/book_strategies.py`).** Simple daily returns of the stocks (missing day = 0). Positions are dollars in units of NAV and
drift between rebalances. A strategy rebalances at the close of its rebalance rows, to target weights of NAV from the scores of that row, with each leg 0.5 of NAV
(dollar-neutral, as `target_weights(leg=0.5)`). Costs, charged identically to every variant including S0: 10 bps per side on every unit of traded notional
(`COST_BPS_PER_SIDE`, the walk-forward's rate; the B1 variants trial charged no rebalance cost because its variants had the same one, which does not hold here) and the
short fee of 44 bps a month on short notional, accrued daily (22 bps a month at a 0.5 short leg, as in `b1_variants`). No interest on cash or proceeds. Because
`run_b1_variants.py` priced exits at 5 bps, the 5 bps rate is reported beside the 10 as a sensitivity for any variant that is a candidate; the bar is judged at 10.
Each calendar's evaluation window starts 21 sessions after its first rebalance (so S7's ramp-up is outside every variant's window) and is cut into non-overlapping
21-session blocks. Net Sharpe is the mean over the standard deviation of block returns times the square root of 252/21 (the convention of the earlier trials); mean net
return is per block; turnover is traded notional per 21 sessions as a multiple of NAV; max drawdown is on the daily NAV.

**Variants (every cell is one test).**
- S0 control: B1 exactly (`auto_trade.b1_book` rule on percentile = rank/(n-1), borrowable names only, equal weights). A test checks it reproduces `b1_book` and
  `target_weights`. No cap filter (the earlier trials had none; the live trader's $1bn rule is a different, snapshot-dated filter).
- S1 industry-neutral: percentile within the two-digit SIC group (`industry_relative`'s rule: groups under 5 names and names without a SIC pooled into one group), B1's bands
  applied within each group, then each group's long and short counts equalised to the smaller by dropping the worse-ranked.
- S2 size-neutral: the same within market-cap terciles, using the best-known cap table (`sentinel:marketcap:best`); only names with a known cap of $1bn or more
  (the trader's rule) enter. **Adaptation:** the table is today's snapshot, so a historical name's tercile and eligibility use today's cap (a look-ahead on size); and S2
  also removes sub-$1bn names that S0 keeps, so its difference to S0 mixes neutrality with that exclusion. A pass would need that separated before it counts.
- S3a decile: long p >= 0.90 (no exclusion of the top 1%), short p <= 0.10 borrowable. S3b quintile: long p >= 0.80, short p <= 0.20 borrowable. S3c: twice B1's
  count in each leg, longs taken downward from the 0.99 cut, shorts upward among the borrowable.
- S4 inverse-volatility weights within each leg (trailing 63-session daily volatility; a name's weight limited to 3 times the equal share, once, then renormalised).
- S5 conviction weights: weight proportional to clip(1 + 0.5 z, 0.5, 1.5), z being the name's score extremity (p for longs, 1-p for shorts) standardised within its leg.
- S6 cadence, five cells: biweekly (10 sessions) and weekly (5 sessions) without a band; monthly (21), biweekly and weekly with a no-trade band. Band: an
  existing position is left alone if its weight is within 25% of the new target weight; entries and exits always trade.
- S7 staggered tranches: four books each of a quarter of NAV, each rebuilt every 21 sessions, offset 0, 5, 10 and 15 sessions from the calendar's first row.
- S8 beta-neutral overlay: the book's beta (trailing 126-session beta of each name to SPY, 1.0 if unknown) hedged to zero with an SPY position inside the simulation,
  reset at each rebalance, 10 bps per side on the hedge's trades, no fee. SPY is never in a selected book and the live trader is not changed.
- S9 blend: percentile of the mean of the `gbm` and `lgbm_rank` percentiles, B1 rule, against `lgbm_rank` alone (S0).
- S10 short filter: drop shorts whose latest FINRA days to cover (the panel's, visible 14 days after settlement) exceeds 8; a short with no figure is kept and the
  share is reported; the leg is not refilled. **Adaptation:** S0 already requires the borrowable list (`borrowable`, easy to borrow, today's list), so "or without
  easy-to-borrow" cannot be tested separately and is part of the control.
- S11 liquidity cap: a name's weight limited to 2% of its trailing 21-session average daily dollar volume at the reference account of $100,000 (the figure the
  trader's documentation uses; the live paper equity was not read); excess stays in cash; a name with no volume is dropped. **Adaptation:** at that size the cap is expected
  never to bind (about $1,100 a name against $3m or more of daily volume), so the primary cell will probably equal S0. Capacity cells at $25m and $250m are reported
  as descriptive only and are not tests.
That is 17 test cells (S1, S2, S3a-c, S4, S5, S6 x5, S7, S8, S9, S10, S11) against S0. No variant is added after seeing results.

**Bar (fixed now).** A cell is a candidate only if (1) its net Sharpe beats S0's on at least 6 of the 8 calendars, (2) the mean over the 8 calendars of the paired
Sharpe difference is at least +0.10, and (3) the date-cluster bootstrap one-sided p that the mean paired Sharpe difference is above 0 is below 0.05: blocks are
grouped by calendar time (21-session bins) and bins are resampled with replacement (10,000 draws, seed 20261113), the statistic being recomputed per draw, p being the
share of draws whose deviation from the observed value reaches the observed value. **Multiple testing:** Benjamini-Hochberg at q < 0.10 over the 17 cells' p-values
(stricter than over 11 variants); a cell that clears (1) to (3) but not BH is reported as not surviving. The report also gives a deflated-Sharpe caution
(`factor_model.deflated_sharpe`, 18 trials including S0) for the best cell. A miss is a miss: no cell is re-run with other parameters, bands or thresholds.

**What each pass would change (stated now).** Selection or weights (S1-S5, S9, S10, S11) change `b1_book`/`target_weights` or the stored book; cadence (S6, S7) changes
`REBALANCE_SESSIONS` and the rebuild logic; S8 would require holding an index fund, which the trader never does, so it could only be approximated with the book's own
names. Every one is a sizing or execution change needing the owner's explicit approval.

**Not measurable here (stated now).** Real borrow availability and fees by date (today's list, flat fee); market impact beyond the flat 10 bps; historical market caps;
delisted names; a historical short-interest list for names with no FINRA figure.

**Amendment BST-1 (13 Nov 2026, written before any run of this trial).** The S4 weight limit above said "limited once, then renormalised". The unit test written for it showed
that does not hold the limit (a very quiet name came back at 94% of its leg). S4 now redistributes capped excess among the uncapped names until no name is above 3 times the
equal share. Nothing else changes; no run has used the earlier wording.


### Result of the days-to-cover trial (run 13 Nov, own container, 2,842 s, 114,468 episodes on 8,819 instruments)

Crowded = 8 or more days to cover, FINRA figure published at least 14 days before the signal. Units are family-horizon-weeks; the signed return is aligned so a
positive number means the signal was right. Registered bar per cell: crowded units earn at least 50 bps less, Welch t of at least 2 in magnitude, same direction in both halves,
at least 30 crowded units.

| Cell | Crowded / uncrowded units | Mean crowded | Mean uncrowded | Difference | Welch t | Halves agree | Verdict |
|---|---|---|---|---|---|---|---|
| 8-K auditor change 5d | 45 / 228 | -155 | +16 | -171 | -1.45 | yes | no effect shown |
| 8-K auditor change 30d | 45 / 224 | -129 | +115 | -243 | -0.86 | yes | no effect shown |
| 8-K delisting notice 5d | 87 / 314 | -449 | +157 | -606 | -2.44 | no | no effect shown |
| 8-K delisting notice 30d | 85 / 309 | -279 | +594 | -873 | -2.43 | no | no effect shown |
| 8-K dilution 5d | 238 / 446 | +54 | +119 | -65 | -0.97 | no | no effect shown |
| **8-K dilution 30d** | **233 / 443** | **+75** | **+537** | **-462** | **-3.40** | **yes** | **CROWDING EFFECT** |
| Earnings reaction down 5d | 205 / 261 | +62 | +16 | +47 | +1.36 | yes | no effect shown |
| Earnings reaction down 30d | 201 / 258 | +211 | +152 | +59 | +0.74 | no | no effect shown |
| Insider opportunistic sell 5d | 388 / 459 | +27 | +6 | +21 | +1.05 | yes | no effect shown |
| Insider opportunistic sell 30d | 385 / 456 | +18 | +82 | -64 | -1.08 | yes | no effect shown |
| Stock news negative 5d | 150 / 171 | +54 | +11 | +42 | +1.06 | no | no effect shown |
| Stock news negative 30d | 146 / 168 | +157 | +100 | +57 | +0.58 | no | no effect shown |

**Verdict.** One of twelve cells meets the bar: crowded 8-K dilution shorts earn 462 bps less than uncrowded ones over 30 days (t -3.40, p about 0.0007, still about 0.008
after a Bonferroni factor of 12; both halves agree). The delisting-notice cells point the same way (t -2.4) but the halves disagree, so they are not judged. No other cell
shows an effect. **Per the registration,** a crowding filter on the 8-K dilution short is a candidate for the gate review (a filter on that one cell, not the book): moving
the gate is a separate approval and nothing was changed. The book-strategy trial's short-leg filter (days to cover above 8) tests the same idea on the whole book.


## Free-dataset event studies: signal definitions (registered 13 Nov, before any of the three studies is run)

The three collectors store data only (`reports/Free datasets - 13 Nov.md`). The signal definitions below were fixed by the builder in the study scripts before any run and are
registered here unchanged; the bars are the ones registered on 13 Nov for the new datasets (at least 100 events per cell, |t| at least 2, same sign in both halves, Benjamini-Hochberg
q under 0.10 jointly across every cell of all three studies). A cell under 100 events fails by definition. Return in every study: log return of the related instrument minus SPY over five
sessions, measured from the close of the first session after the publication date; t clustered by date.

- **CFTC Commitments of Traders** (disaggregated, futures only; commodities only, so no rates, FX or equity index). Managed-money net position over open interest, ranked against its own previous 156
  weeks (at least 104 needed, current week excluded). Event `crowded_long` at rank >= 0.90, `crowded_short` at <= 0.10. Cells: group (energy, metals, grains) x side; instrument: the mapped ETF.
  Published_at is the scheduled Friday 15:30 ET, so entry is Monday.
- **Treasury auctions** (notes and bonds only). Bid-to-cover and the indirect bidder share, each as a z against the previous 12 auctions of the same type and term (at least 8). `weak` at z <= -1,
  `strong` at z >= +1. Cells: bucket (short 2-, 3-, 5-year -> IEI; mid 7-, 10-year -> IEF; long 20-, 30-year -> TLT) x metric x side. The tail against the when-issued yield is not in the free feed and is not tested.
- **Reg SHO threshold list** (Nasdaq's list only). `entry`: a symbol on a list date that was not on the previous list date; `exit`: on the previous and not on this one; the previous list must be at most
  5 calendar days earlier. Cells: Nasdaq category (Q, G, S) x entry or exit. The list is created about 23:00 ET, so entry is the next session.

Nothing from these studies reaches an alert, a gate or the recommendation engine unless a cell passes, and a pass is a candidate for its own approval.


### Results of the free-dataset event studies (run 13 Nov, own containers; raw output in `reports/study_cftc_cot.json`, `study_treasury_auctions.json`, `study_reg_sho.json`)

**Treasury auctions** (476 events from 1,126 note and bond auctions). No cell passes: every |t| is under 2 (largest: short-bucket strong bid-to-cover, -47.7 bps, t -1.95, q 0.46), most cells
have 7 to 88 events, and four of the twelve have halves that disagree. Verdict: no signal shown.

**CFTC Commitments of Traders** (2,291 events, 8 commodity contracts). By the registered bar alone four cells pass: energy crowded long (n 227, -558 bps, t -14.2), energy crowded short
(n 295, -400 bps, t -12.4), metals crowded long (n 413, -54 bps, t -3.3) and metals crowded short (n 418, -60 bps, t -4.2); grains are large and positive on both sides but their halves
disagree. **These are not accepted as signals.** Crowded long and crowded short move the SAME way in each group, which is the signature of the instrument's own drift against SPY (oil and gas
ETFs lose to roll decay; gold and silver trailed SPY), not of positioning information. The registered design compared each event to SPY only and had no baseline: a design flaw found
on reading the result, not a hidden choice. **Amendment DS-1 (registered before any re-run):** each cell's event return is measured against the same instrument's unconditional average
5-session excess return over all weeks (the baseline), and a positioning signal is accepted only if crowded_long minus crowded_short is positive with |t| >= 2, same sign in both halves, BH
q under 0.10. Not yet re-run.

**Regulation SHO threshold list** (2,954 events, 1,017 symbols, Nasdaq only). By the registered bar three cells pass: capital-market entries (n 991, -1,305 bps, t -9.9), capital-market exits
(n 982, -748 bps, t -6.8) and global-market exits (n 416, -313 bps, t -2.6); global-market entries just miss (t -1.98); the select-market cells have under 100 events. Entries and exits are BOTH strongly
negative, so what is measured is that stocks on the threshold list are speculative small caps that trail SPY, not that entering or leaving the list predicts anything. **Not accepted
as a signal, and not tradable by this book's own rules:** threshold securities have persistent fails to deliver, are mostly hard to borrow, and fail the shortable-and-easy-to-borrow and $140.8M
a day liquidity conditions of the tradability gate; symbols without daily bars (delisted) were dropped, which flatters the result. **Amendment DS-2 (registered before any re-run):** compare
entries with a matched control (same Nasdaq category, same quarter, similar market cap and volume, not on the list) and report how many events pass the tradability gate; accept nothing that does not
survive both.


### Amendment DTC-1 to the days-to-cover trial (registered 13 Nov, before the re-run)

A review of the first run found that its 30-day units are single weeks, and a 30-day window spans about 4.3 weeks, so consecutive weekly units share about four of their 4.3
weeks of returns; the Welch t on the 30-day cells is overstated (about -3.4 becomes about -1.6 once adjusted for the overlap, by the reviewer's estimate), and the 8-K dilution 30d cell
that passed probably does not. **Change:** a 30-day unit is a block of 35 calendar days (non-overlapping); 5-day units stay as one week. Everything else in the registration is unchanged
(crowded = 8 or more days to cover, published 14 or more days before the signal, at least 30 crowded units, crowded earn at least 50 bps less, |Welch t| at least 2, same direction in both
halves of the sample). The result of the first run (one cell met the bar) is superseded by this one for the 30-day cells. Also reported, not part of the bar: a paired test over blocks that
contain both crowded and uncrowded episodes. Not changed: no gate or book is touched by this trial.


### Result of the days-to-cover re-run under amendment DTC-1 (13 Nov, own container, 2,315 s; 30-day units are non-overlapping 35-day blocks)

| Cell | Crowded / uncrowded units | Mean crowded | Mean uncrowded | Difference | Welch t | Halves agree | Paired t (n) | Verdict |
|---|---|---|---|---|---|---|---|---|
| 8-K auditor change 5d | 45 / 228 | -155 | +16 | -171 | -1.45 | yes | -1.35 (21) | no effect shown |
| 8-K auditor change 30d | 36 / 87 | -5 | +27 | -32 | -0.10 | no | +0.33 (35) | no effect shown |
| 8-K delisting notice 5d | 87 / 314 | -449 | +157 | -606 | -2.44 | no | -2.33 (64) | no effect shown |
| 8-K delisting notice 30d | 51 / 90 | -385 | +403 | -788 | -2.13 | no | -2.44 (50) | no effect shown |
| 8-K dilution 5d | 238 / 446 | +54 | +119 | -65 | -0.97 | no | -1.37 (231) | no effect shown |
| **8-K dilution 30d** | **90 / 93** | **+13** | **+607** | **-594** | **-3.50** | **yes** | **-3.92 (90)** | **CROWDING EFFECT** |
| Earnings reaction down 5d | 205 / 261 | +62 | +16 | +47 | +1.36 | yes | +1.35 (203) | no effect shown |
| Earnings reaction down 30d | 52 / 54 | +143 | +110 | +33 | +0.35 | no | -0.01 (52) | no effect shown |
| Insider opportunistic sell 5d | 388 / 459 | +27 | +6 | +21 | +1.05 | yes | +0.73 (388) | no effect shown |
| Insider opportunistic sell 30d | 92 / 92 | -4 | +83 | -87 | -1.32 | yes | -1.52 (92) | no effect shown |
| Stock news negative 5d | 150 / 171 | +54 | +12 | +42 | +1.05 | no | +1.02 (150) | no effect shown |
| Stock news negative 30d | 33 / 38 | +146 | +111 | +35 | +0.33 | no | +0.61 (33) | no effect shown |

**Verdict.** The 8-K dilution 30-day cell still meets the registered bar with non-overlapping units: crowded shorts earn +13 bps, uncrowded +607 bps, a difference of -594 bps (Welch t -3.50,
both halves agree, paired t -3.92 over 90 blocks that hold both kinds). The reviewer's estimate that the overlap correction would take the t to about -1.6 did not hold: the weekly units
overlapped, but the effect is large and the 90 blocks are independent. No other cell shows an effect; the delisting-notice cells point the same way (Welch t -2.1 to -2.4, paired t -2.3 to -2.4) but
their halves disagree. **Caveats that keep this a candidate and not a change:** 90 units a side; a mean of unit means dominated by a few large uncrowded winners (uncrowded +607 bps is the unusual number,
crowded is about zero); the sample includes micro and small names the book's liquidity gate refuses. **Amendment DTC-2 (registered before it is run):** repeat the dilution 30d cell on the names that pass the
tradability gate (shortable, easy to borrow, $140.8M a day average dollar volume), report units and the same statistics, and report the median alongside the mean. Only a pass there makes a crowding filter on
that signal a candidate for the gate review; moving the gate remains a separate approval, and nothing was changed.


### Result of the CFTC study under amendment DS-1 (13 Nov; `scripts/study_cftc_cot.py --adjusted`, raw output `reports/study_cftc_cot_ds1.json`)

Unconditional baselines (mean 5-session excess over SPY across every week, bps): grains +184, energy -436, metals -60 (confirming the instrument-drift reading). After subtracting them no cell passes the
registered bar: energy crowded long -123 bps (t -3.13) fails on halves (-297 then +50), energy crowded short +35 (t 1.09), grains and metals cells |t| under 1.6. The registered contrast (crowded_long minus
crowded_short must be POSITIVE, |t| at least 2, same sign in both halves): energy -158 bps (t -3.2, both halves negative) is the wrong sign for the registered direction and is not accepted; grains -57 (t -2.3,
halves disagree); metals +6 (t 0.4). **Verdict: no accepted signal.** The energy result (crowded longs trailing crowded shorts, consistently in both halves) is a pattern in the opposite direction to the one
registered. It is recorded as an observation only: reading it as a signal now would be choosing the direction after seeing the data; testing it needs its own registration and fresh data (the CFTC feed adds one week at a
time, so a crowded week in the two energy contracts arrives only occasionally). Reg SHO amendment DS-2 is not yet run.


### Result of the Reg SHO tradability check under amendment DS-2, first half (13 Nov; `scripts/study_reg_sho.py --tradable`, raw output `reports/study_reg_sho_ds2.json`)

Gate applied per event: average dollar volume of at least $140.8M over the 30 sessions before the list date, and (for the short side) shortable and easy to borrow in the asset list today.
**38 of 2,954 events pass (1.3%)**: G entry 8 of 452, G exit 10 of 416, Q entry 4 of 57, Q exit 3 of 56, S entry 5 of 991, S exit 8 of 982. Every cell has far fewer than the 100 events the registered bar needs, so none can
be judged (the largest, S entry on 5 events, shows -895 bps with t -3.7 on 5 clusters, which is not a result). **Verdict: the Reg SHO threshold list is not tradable by this book's own rules;** the
statistically significant cells of the first run describe names the book cannot trade. **Second half (the matched control) is not run:** non-listed names carry no Nasdaq category in the data held here, and with the
tradable share this small it could not change the verdict; the Reg SHO dataset stays stored as research data only and feeds nothing.


## Revised score bars and a single forward test of conviction weights (registered 13 Nov, before either is run)

**Why revised.** The 13 Nov replays failed `finra_short_volume` on rank correlation with the old score (0.25 against 0.9). That bar fails by construction: the old score is 0.55 + 1.5 x the size of the
jump, the proposal ranks on the jump relative to the name's own spread, and the two are different orderings. The `alpaca_news` bar assumed a 0.50 to 0.75 range crosses no cut, which was false (the
0.6, 0.65, 0.7 and 0.75 cuts exist in code). `alpaca_extended_hours` is a re-order, for which rank correlation with the old score is the wrong test.

**Outcome test for `finra_short_volume` and `alpaca_extended_hours` (replaces the rank-correlation bar; the cap, top-1% and no-newly-above-cut bars stay).** On events that have a 5-session outcome (at least 300; 349
exist for finra), Spearman correlation of the score with the 5-session absolute move (the producer grader's move ratio is reported beside it): the new score's Spearman must be at least the old score's. A new score
that ranks outcomes no better than the old one is not adopted. For finra, the proposal `min(old, 0.55 + 0.40 x (1 - exp(-(z - 2) / 3)))` has a known cost, registered here so it is a decision and not a surprise: **59%
of events fall below 0.6 and 92% below 0.7**; an alternative that keeps the median at or above 0.7 is `0.70 + 0.25 x (1 - exp(-(z - 2) / 3))`. Either form is tested; which one (if any) is adopted is an owner decision
about the cut loss.

**`alpaca_news`.** First trace which cuts (0.6 to 0.75) apply to the event type `headline` in the code that consumes these events; then register a range that stays under the lowest applicable cut (for example
`0.5 + 0.09 x min(1, z / 4)`), z as registered (6-hour article count against the 20-day baseline, stored on new events by the correlation scorer once it is restarted: that was done 13 Nov). No score is
changed before the trace is written down and the bars below pass: at least 10 distinct values over 1,000 events, and no count above any applicable cut changes.

**`vessel_spoof`.** Dropped: a vessel has no price outcome, so no rescoring can be tested until one exists.

**Macro fan-out rules.** The four rules show no information gain (0 confirmed scenarios lost, move ratio not worse) but retiring them removes 39.7% of tier-1 correlations, not 50%, and the move ratio rests on 51
gradable rule-stock-days. Re-run the shadow after about two weeks (about 27 Nov); retirement stays an owner decision. A broader family can be registered if volume reduction is the goal.

**Conviction weights (S5), one forward test.** From the 13 Nov book trial (`reports/Book strategy trials - 13 Nov.md`): S5 won 7 of 8 calendars (p 0.013) but gained +0.0995 against 0.10 and failed
Benjamini-Hochberg over 17 cells (q 0.22, deflated Sharpe 0.16). **Single hypothesis, registered as written there (same slope and bounds: 0.5, clip 0.5 to 1.5; same control S0; same 10 bps a side and fee accounting),
no tuning:** on data NOT used in that trial, S5 beats B1 on at least 6 of 8 calendars with a mean Sharpe gain of at least 0.10 and a one-sided date-bootstrap p under 0.05. No multiple-testing correction because it is one
test. The fresh data are the sessions after 12 Nov, so it needs months to accumulate; a pre-1 Nov holdout would count only if the 13 Nov run provably did not touch it (not checked). As a paper shadow book beside B1
(same names, only the weights argument differs, turnover 1.44x against 1.40x), never replacing it; **running the shadow, and any live use, needs the owner's approval (a sizing change).**


### Results of the revised score tests (13 Nov; `scripts/outcome_test_scores.py`; full output at the end of `reports/Grading and score replays - 13 Nov.md`)

- **Cut trace for `alpaca_news` headlines.** The lowest cut that applies to type `headline` is 0.65 (`services/agents/base.py:2262`, world-state top anomalies, any type), not 0.6. The 0.60 cuts do not apply to
  headlines (`dossier_engine.py:50` and `collector-tradfi/main.py:1245` use type lists without headline; `correlation/main.py:602` and `:617` are flight anomalies only). 0.70 is display only
  (`api_gateway/routes/explain.py:281`) and 0.8 is signal attribution (`reasoning/signal_attribution.py:65`); correlation rules that take headlines use floors of 0.20 to 0.30. A news range under 0.65 is `0.5 + 0.14 x min(1, z/4)`
  (maximum 0.64); the registered 0.09 form (maximum 0.59) is also under it. **Neither has been replayed, so `alpaca_news` is unchanged.**
- **`finra_short_volume`, outcome test (Spearman of score against the 5-session absolute move, 349 events).** Form A (0.55 + 0.40 x ...): PASS on all four bars, Spearman +0.063 against the old score's -0.234; 59.3% of events fall below
  0.6 and 91.7% below 0.7. Form B (0.70 + 0.25 x ..., capped at the old score): PASS on all four bars, Spearman +0.049, and **no cut cost** (0% below 0.6 or 0.7). The pass is weak: the old score is negatively related to the next move and the new
  ones are about zero; the standard error is about 0.054 on 349 events clustered over about 30 days, and against the grader's move ratio both old and new are about 0. Form B is the only candidate without a cut cost; it is an owner decision
  and not recommended on this evidence alone.
- **`alpaca_extended_hours` (2,780 events).** FAIL on the outcome bar (Spearman -0.054 new against -0.038 old); the other bars pass. **Not adopted.** Below 0.6 would go from 36.2% to 50.0% of events and below 0.7 from 44.1% to 71.7%.
- `SCORE_RESOLUTION_V2` stays off; no score changed.


### Result of the days-to-cover trial on tradable names (amendment DTC-2; 13 Nov, `scripts/shadow_crowding.py --tradable`, 2,853 s)

Only instruments that pass the book's gate at the signal (average dollar volume of at least $140.8M over the prior 30 sessions; shortable and easy to borrow today) are kept; non-overlapping 35-day units for 30 days.
**8-K dilution 30d: 30 crowded / 87 uncrowded units, crowded +139 bps, uncrowded +98 bps, difference +41 bps, Welch t +0.21, halves disagree, paired t +0.43 (n 28): no effect.** The 5-day dilution cell is +122 bps (t +1.50, no
effect). Auditor-change and delisting-notice cells have 2 to 5 crowded units: not judged. Insider opportunistic sell 30d points the registered way (-177 bps, t -1.82, halves agree) but misses |t| of 2. Earnings-reaction-down and
stock-news-negative show no effect.
**Verdict: the crowding effect found in the full sample (-594 bps, t -3.50) does not survive the book's tradability gate.** It lived in micro and small names the book already refuses; among tradable names crowded dilution
shorts did not earn less. Per the registration, only a pass on tradable names would have made a crowding filter a candidate for the gate review, so **no crowding filter is a candidate and nothing is changed.** The
book-strategy trial's S10 (short-leg filter) found nothing to act on for the same reason.


**S5 shadow recorder, started 13 Nov (`services/agents/book_shadow.py`).** It records S0 and S5 weights when the trader's stored book changes, weighted by the model's percentiles at the time it records. Its first row
(rebalance of 29 Oct, 184 names) was recorded on 13 Nov with the model's 12 Nov scores, so its S5 weights use scores dated after the rebalance: **that row is look-ahead and is excluded from the test** (the report script flags it).
The valid record starts at the next rebalance (about 26 Nov, 21 sessions after 29 Oct); the registered bar is judged only on rows whose scores are dated within 3 days of their rebalance.


## Registrations from the signals, AI-output and agent-structure research, area A (registered 13 Nov, before any is run; interim A of the research session, `scripts/research_family_cluster.py`)

**A1. Family grades are clustered and controlled (published, not yet used to act).** One unit per (family, ticker, detection date); each unit's 1- and 5-session move ratio is compared with the mean ratio of up to 120
random stocks on the same date; the statistic is the mean of per-date mean differences with a t over DATES. Published as the extra `clustered` key of `/predictions/producer-grades` (daily job `services/agents/grades_v2_job.py`);
`uninformative_rules`, retirement and every gate are unchanged. **Rule to register for acting on it (not applied):** a correlation family is uninformative if, over at least 8 detection dates, the mean per-date excess over the
same-date control has a one-sided t over dates below 1.65; it is retired only if the excess is also below 0 in both halves of the dates. No family is re-run with other parameters; the 90-day window and the seed are fixed.
First reading (90 days, 19,749 units): only Quantitative Equity Peer Cointegration & Decoupling beats the control at one session (+0.43, t 3.16 over 11 days, 54% of units on 3 days) and Company News & Trading marginally (t 1.97, 9 days);
Semantic Convergence +0.01 (t 0.15), Equity Block & Options -0.10 (t -1.95), Hawkes -0.09 (t -2.0), Geopolitical Cascade -0.01; Crypto Venue Stress (-0.59, t -4.5), Insider Sale Into Options (-0.53, t -6.8),
Market Anomaly Cluster 5d (-0.26, t -4.2) and Informed Trading Sequence (-0.43, t -3.4) are significantly below control. Retirement of any of them is a separate approval.

**A2. Agent output stays an alert source only if it shows skill.** Rule: an agent's output is kept as an alert source only if its per-date-clustered Heidke skill score over at least 20 independent days has a lower 90% bound above 0;
`quant_trading_engine` is evaluated first (stored: hit 0.448 on 402 calls, z -2.43, mean -136 bps over 374 calls, t -3.6; macro engine hit 0.608 against chance 0.605; analyst 0.526 against 0.518; `analyst_shadow` 0.500);
`stock_correlation_agent`'s `.baseline` (hit 0.59, +50 bps, t 6.3 on 824 rows, but 808 ticker-days) is re-graded clustered by date. Four `stock_correlation_agent` variants emit on the same ticker-days (161 ticker-days with 2 or more agents),
which is double counting within the layer. Demoting or gating the quant engine's calls from alerts is the owner's decision; nothing is changed by this registration. **Correction 14 Nov:** the stored figures above count calls as independent. Clustered by date the engine is not distinguishable from chance (357 calls, 29 dates, mean -155.6 bps, t -1.37; 24-hour calls +8.6 bps, t 0.36), and nothing in the alert manager reads it. Keep it; A2 decides. The same flaw applies to the other agent_skill and agent_calls rows: re-grade clustered by date before any agent decision. **Clustered re-grade, all agents (14 Nov, `scripts/research_agent_cluster.py`, 90 days, `agent_predictions.excess_spy`, one observation per detection date, t over dates):** macro_intelligence_engine 24h +84.2 bps, t 2.03, 24 dates (94% of calls are "down"; does not survive a correction for 8 agents tested); stock_correlation_agent.baseline +105.4, t 1.87, 7 dates, 71% of calls on 3 dates (stored t was 6.3); .sympathy +14.2, t 0.45, 8 dates; stock_correlation_agent +22.9, t 0.43, 4 dates; .evidence -18.3, t -0.73, 5 dates; analyst_shadow 168h +383.5, t 0.93, 5 dates; analyst_agent 168h -426.3, t -1.31, 6 dates; quant_trading_engine all -189.0, t -1.65, 30 dates (24h +8.6, t 0.36, 27 dates; 720h -1,467.8, t -3.74, 5 dates, one week). Reading: no agent has demonstrated skill. The correlation-agent variants and both analysts have 4 to 8 dates and are not judged under the 20-independent-days rule, which is different from no skill. **Beta-adjusted (18 Nov, migration 0099, `excess_beta` = stock return minus 126-session beta to SPY times SPY's return, beta from bars before the call day; stored beside `excess_spy`, which is kept; the daily grader fills it and the grades v2 job grades both bases, `basis` on each row).** The SPY-only excess credits high-beta shorts in a falling market. 3,274 of 3,277 graded rows filled. Live, date-clustered: macro_intelligence_engine +82.1 bps t 2.14 on excess_spy, +46.3 bps t 1.68 beta-adjusted (26 dates; the 94% 'down' calls on beta-2.3 names were most of the edge); stock_correlation_agent.baseline +71.4 t 1.80 becomes +7.2 t 0.46 (11 dates); quant_trading_engine -192.1 t -1.82 becomes -119.1 t -1.65 (33 dates). No agent has a clustered, beta-adjusted edge; none meets the 20-date rule with a t over 2.5.

**A3. 13F ownership breadth (the one free-data candidate testable now).** Feature: quarter-on-quarter percentage change in the number of reporting positions per ticker (`fund_holdings_monthly`, 28 quarters, 2019q4 to 2026q3), visible only from
`first_public`. Per rebalance date, rank within the tradable set; statistic: mean spread of the top against the bottom quintile's 21-session excess return, date-clustered bootstrap with 10,000 draws; bar: |t| >= 2 in both halves with the same sign as
the full sample, TWO-SIDED (Chen, Hong and Stein 2002 find falling breadth precedes low returns; Choi, Jin and Yan 2013 find the sign depends on weighting). Entered into the model only through the existing walk-forward as one extra feature, never by hand.
Not testable yet, registered for a run at about 12 months of data: Form 144 (21 days of notices), analyst estimate revisions (31 daily snapshots since 9 Oct) and borrow-fee changes (32 days).

**A5. Calibrated score design (to be written in the research session's final report):** hierarchical shrinkage (existing `hier_bayes`) for the posterior mean plus date-blocked split-conformal half-widths per cell; output the conservative bound and flag a plateau
(Barber et al. 2023; Gibbs and Candes 2021). Registered when the design is final.


## Registrations from the AI-output research, area B (registered 13 Nov, before any is run; interim B, rubric fixed first, `scripts/research_llm_rubric.py`)

**B1. Deterministic scoring of analyst price-target headlines.** 3,317 of 14,356 scored headlines (23%) are analyst price-target notices; the model scores 59% of "Raises price target" as 0 (666 of 1,128, 22 as -1)
while "Lowers" averages -0.36 and "Raises" +0.37, so it is inconsistent where a rule is exact; 17% of rows carry the `#stale` tag with no event type. **Registered change:** replace the model's score on headlines matching
`(Raises|Lifts|Boosts) ... Price Target`, `(Lowers|Cuts) ... Price Target`, `Upgrades`, `Downgrades` by +1, -1, +1, -1. **Test (offline, before adoption):** recompute `llm_news_30` under both scorers over the window of the stored 14,356 scores;
(a) agreement on non-price-target headlines must be unchanged by construction; (b) the walk-forward net Sharpe and rank IC with each feature version across the eight offset calendars. **Bar:** adopt only if the deterministic version is not worse by more than
0.02 Sharpe on at least 6 of 8 calendars AND it cuts model calls by at least 20%. No other change. (The feature series is kept on one model for grading, so the switch is a feature-series change and needs this test first.)

**B2. Deterministic self-consistency checks on scenarios (built, count only).** `shared/utils/llm_output_checks.py`, called from the scenario generator after a scenario is built: counts (site `reasoning.scenario_confidence_mismatch`) a narrative that states a
different 'Overall confidence N%' than the stored field (22% of 63 scenarios; for example text 60, field 85), counts round probability templates (variant `60/30/10`, `65/25/10`, `60/25/15`: repeated 8, 7 and 5 times), and counts scenarios that call their own
correlation an artifact or noise (22%). It rejects, rewrites and gates nothing. A later registration may use the counts (for example lowering confidence to the narrative's figure); that is not part of this one.

**Findings that are the owner's to decide (no change made):** `analyst_agent` on the local model spends a median 61 s per output, 91% of its 141 `p_beat` values sit inside 0.47 to 0.53, its consumer is a dashboard list only and its skill is none (Heidke 0.017);
`analyst_shadow` is better formed but also at chance. The adversarial wargamer (v2) made 96 moves in 7 days with templated `disruption_potential_percent` (85 x31, 70 x26, 40 x17), role-play content with no falsifiable claim, one dashboard consumer, and entity-claim skill below its
placebo (hit 0.585 against 0.737 on 171). Both are candidates to retire. Best-formed output: the deterministic divergence briefs (all numbers present, no model call).


## Registrations from the structure research, area C (registered 13 Nov, before any is run; interim C of the research session)

**Funnel, last 7 days:** 66,867 events -> 9,953 correlations (tier 1: 7,413, tier 2: 2,531, tier 3: 9) -> alert-manager decisions since 5 Nov: 1,209 ALERT against 8,630 WATCH (12% reach alert; 70% of alerts, 848, are Peer Cointegration &
Decoupling, the one family that survives day-clustering) -> 55 scenarios (0.55% of correlations; 7 confirmed, 1 denied) -> 858 agent predictions and 234 recommendation ideas -> 12 human notifications. Hosted tokens 2.19M in 7 days; local model time 13,001 s.

**C1. Agents read only alert-tier correlations.** `sentinel.correlations` has 11 consumer groups and 14,866 messages retained over 3 days, about 163,000 handler invocations, yet 74% of correlations (7,413 of 9,953 in 7 days) are the WATCH tier (database alert_tier 1; 2 = ALERT, 3 = ELEVATED, 4 = INTELLIGENCE, 5 = CRITICAL; the gate that stops a WATCH cluster is `services/alert_manager/main.py:172-174`; the earlier 88% came from log lines and is superseded), and the generic macro and block rules (US2Y Yield Drop 2,301, Equity Block & Options 1,661, Macro Energy
Price Headline 952, Cross-Asset Yield 762, Headline to Equity Block 387) only ever reach WATCH with no excess move in the day-clustered grade. **Registered change (not applied):** the agents (`stock_correlation_agent`, both analysts, consensus, macro, quant, wargamer, `rule_synthesizer`, radar) read only
correlations whose database `alert_tier` is 2 (ALERT) or higher, or that a rule marks `agent_input`. **Offline replay on the last 14 days of correlations; fail if (a) is not met:** (a) every graded agent prediction that exists today is also produced under the restricted input (at least 90% overlap by ticker-day); (b) no alert-tier correlation is dropped;
(c) handler invocations fall by at least 50%.

**C2. Dead or no-consumer structure.** Measure first (built: the correlation funnel route below); deleting is the owner's decision. Found: `alerts.outbound` (no producer or consumer in code; 143,745 lifetime offsets, none retained), `agents.ontology.updates` and `agents.ontology.unknown_entities` (no consumer group; `knowledge_graph_engine`
is disabled), `agents.intel.briefs` (no producer), `agents.consensus.reports` (read only by the consensus engine itself), analyst views and wargamer predictions (read only by dashboard routes), and `sentinel.ontology.proposals` (201,544 messages in 3 days, mostly vessel-to-region LOCATED_IN edges, into Neo4j with no measured reader). Five voices on one peer-divergence idea: rule ->
`stock_correlation_agent` (4 variants) -> scenario -> two analysts -> divergence watch -> recommendation.

**C3. Ablate the two biggest hosted spenders.** 7-day hosted tokens: llm_news 976k (45%), comment_letter 276k (13%), stock_correlation_agent 256k (12%), scenario_generator 240k (11%, 4.4k per scenario and 34k per confirmed one), analyst_shadow 136k, rule_synthesizer 124k, 13D 88k, wargamer 59k. Local: `analyst_agent` 11,733 of 13,001 model-seconds (90%) for about 86 distinct outputs.
The two largest hosted spenders only feed model features (`llm_news_30`, `ev_comment_letter`) and were never ablated. **Test:** remove `llm_news_30` (run 1) and `ev_comment_letter` (run 2) from the monthly feature set; walk-forward on the 8 offset calendars used for B1; **keep the calls only if removal costs at least 0.03 net Sharpe on at least 6 of 8 calendars (paired); otherwise stop the calls**
(saves 45% and 13% of hosted tokens). Not run.
**C3 amendment (14 Nov, before any run of the new form; from the research session's check that neither feature is in the live model's 29 names):** removal cannot cost anything, so the ablation form above is vacuous (see the results below, which ran it as written). The test is add-or-stop: **add `llm_news_30` (run 1) and `ev_comment_letter` (run 2) to the monthly walk-forward on the same 8 offset calendars; keep paying for the calls only if adding the feature gains at least 0.03 net Sharpe (paired) on at least 6 of 8 calendars; otherwise stop the calls.** `llm_news_30` has 16 days of history, so run 1 cannot be scored until about 260 sessions exist; until then it is not judgeable and the calls continue only as a cost, to be reviewed by the owner. `ev_comment_letter` has no rows since 11 Jun, so run 2 uses its 2023 to 2026 history. Not run.


**C4. Scenario admission gate (registered 13 Nov from the final research report, not applied).** 22% of scenarios label their own correlation an artifact or noise (for example "Algorithmic Spurious Cointegration Artifact (70%)"), and non-company subjects ("AI") and unrelated pairs (MSFT against TLT) reach the
generator. Registered change: do not build a scenario for a cointegration pair whose members share no sector, supply-chain or peer link, or whose subject is a non-company term (`shared/utils/subjects.py`). **Test (offline replay on the stored scenarios):** the confirmed-scenario count is unchanged and total scenario calls fall by at least 20%.
No change until it passes.


### Result of the agent-input replay C1 (14 Nov; `scripts/replay_agent_input_gate.py`, last 14 days: 2,009 predictions on 1,689 ticker-days, 15,286 correlations)

- **(c) Handler invocations fall by the WATCH share: 10,197 of 15,286 correlations (66.7%): PASS (bar 50%).**
- **(b) No alert-tier correlation is dropped:** true by construction (5,089 of 15,286 kept).
- **(a) Share of graded predictions still produced: NOT JUDGEABLE as registered.** `agent_predictions.correlation_id` is empty for 2,009 of 2,021 rows (99%): the resolver writes those rows from a stored prediction that carried no correlation id, so no
  prediction can be joined to the correlation that produced it. Linked by the same ticker in the 24 hours before the prediction, only 341 of 1,689 ticker-days (20%) have any correlation, because the sympathy agents predict peers of the trigger and not its
  primary entity; of those 341, 318 (93.3%) have an ALERT-tier or `agent_input` correlation. That 93.3% is a proxy over a fifth of the sample, not the registered measurement. By agent (predictions / linked / linked to tier 2 or higher):
  `stock_correlation_agent.baseline` 984 / 213 / 198, `.sympathy` 633 / 47 / 44, `stock_correlation_agent` 130 / 22 / 21, `.evidence` 110 / 28 / 26, `macro_intelligence_engine` 70 / 51 / 45, `analyst_shadow` 39 / 39 / 39, `quant_trading_engine` 24 / 9 / 9.
- **Fix (14 Nov):** predictions now carry their source: the correlation agent's message handler sets `CURRENT_CORRELATION_ID` (a context variable); `record_prediction` stores it in the prediction's features; the resolved-prediction insert writes it to the existing `correlation_id` column (`services/agents/prediction_scoring.py`).
  Coverage is the correlation agent's four variants (92% of predictions); the macro, analyst and quant paths are not yet covered. **Re-run (a) when about 14 days of lineage exist (about 28 Nov)** with the registered join. No agent input is gated until it passes.


### Results of the feature ablation (C3) and the price-target scoring test (B1) (14 Nov, 06:00 UTC, own container; `reports/Feature ablation and price-target trials - 13 Nov.md`, `scripts/run_feature_trials.py`)

**What decided both: neither `llm_news_30` nor `ev_comment_letter` is a model input.** `factor_model.FEATURES` (the live monthly `lgbm_rank` list) contains neither; they are written to `stock_features_daily` for the weekly researcher screen and for pre-registered trials. `llm_news_30` has 16 days of history
(29 Oct to 14 Nov, forward-only); `ev_comment_letter` has 660 rows over 397 tickers from 6 Nov 2023 to 11 Jun 2026 and **none since 11 Jun**. The earlier research statement that these two jobs "feed model features" is corrected: they feed nothing the live book reads.

- **C3 ablation: the literal bar gives 'the calls can stop' (removal costs 0.000 Sharpe on 8 of 8 calendars), but this is vacuous, not a measurement:** removing a column the model does not have returns the same model. Together the two jobs are 58% of 7-day hosted tokens (45% and 13%) and buy nothing for the live book today. What the test cannot show is whether the
  features would help a model; `llm_news_30` has far too little history (260 or more sessions are needed before a first score).
- **B1 price-target scorer: FAIL.** The regexes (fixed before the run) match 11.1% of scored headlines, not the 23% in the registration (that count included notices the regexes exclude, such as 'maintains' and 'reiterates'). Under the job's admission rule, 1,773 of 18,729 headlines that would be scored match: **9.5% against the 20% bar.** The registration's '59% of Raises scored 0'
  does not hold for this model and window: 3.6% do. The stored scores already agree with the regex sign on about 94% (Raises 94.0%, Lowers 92.4%, Upgrades 88.2%, Downgrades 97.9%; 30,455 headlines, 28 Oct to 14 Nov). The rule would change 4.0% of stock-day values (rank correlation between versions 0.993) and save about 9% of news calls, about 4% of all hosted tokens. **Not adopted.**
- **Corrected claim:** I told you about 78% of hosted tokens feed a model feature, the rules or the alert path. At least 58% (news scoring and comment letters) feed no input of the live model; they feed a research screen, trial features and case files.
- **Comment-letter job, new observation:** it reads SEC comment-letter replies every 30 minutes and calls a hosted model per reply (276k tokens in 7 days), but writes a feature row only when a letter is non-procedural and its quote is grounded; none has been written since 11 Jun. It either reads only procedural or ungrounded letters, or something upstream is broken. **Owner decision: stop or throttle it** (recommended: it has produced no stored output in five months).

### Quant registered trials, results (20 Nov 2026; `reports/Quant trial results - 19 Nov.md`, `scripts/trial_quant_*.py`, 29 trials counted)

T1 (re-price borrow, descriptive): S0 mean net Sharpe 0.403 at 0.5% a year, 0.325 at 2.0%, 0.153 at 5.3%; at 2% positive on 8 of 8 calendars (minimum +0.05). The registered reading (at least 0.30 at 2% and positive on all eight) is met: **B1 stands at a fee supported by quoted data.** **Amendment (20 Nov, written after this result, applies to future trials only):** short borrow in book trials is charged at 2.0% a year on short notional, with 0.5% and 5.3% reported beside it; the old flat 44 bps a month stays in force for comparison with trials already run. T10: probability of backtest overfitting 0.62 mean across calendars on the 18 stored cells (0.47 on all 28): the S5 shadow bar is unchanged. Minimum track record for B1: 9.4 years at 2%, 20.5 at 5.3%. No model or veto cell met its bar: T2 (train every 7: -0.09, every 3: -0.06), T6 (multi-horizon -0.16, vol-scaled -0.02), five-session score average -0.01, divergence veto -0.01, 8-K long-only veto 0.00; five-seed rank average +0.095 (7 of 8, q 0.21) and the flat-bar exclusion +0.26 (8 of 8, q 0.19) fail the Benjamini-Hochberg bar (the flat-bar gain is fit noise: 0.03% of name-days flagged, 0 of 998 live candidates and 186 picks with a flat bar). T7 drawdown rule (0.5 gross after a 15% drawdown): max drawdown -30.0% to -22.8%, worst month -15.0% to -9.5%, Sharpe change -0.054 against the -0.05 limit: **missed by 0.004, not adopted**. T8 staggered tranches: variance of Sharpe across 16 start offsets -84%, mean +0.02: meets its bar, but whole-share rounding on a $100k account makes it worse (W3): **not adopted at the current account size**. Deflated Sharpe at 29 trials: S0 0.06, best new cell 0.20. None of these changes sizing, caps, kill switch or execution; no change is made to any.



## Anomaly-score saturation: four registrations (21 Nov 2026, written before any outcome replay is run)

**Measured today** (stored events, 14 days to 21 Nov; `scripts/measure_event_score_distributions.py`, plus per-hour and per-source tables from the same stored rows). These replace the figures in the owner's note.

| Event type / source | n | distinct | mode (share) | at or above 0.8 |
|---|---|---|---|---|
| earnings_report | 247 | 8 | 0.450 (60%) | 0% |
| prediction_market_trade, all | 36,382 | 785 | 0.300 (45%) | 8.3% |
| prediction_market_trade, kalshi | 29,737 | n/a | 0.300 (55.4%) | 5.5% |
| prediction_market_trade, polymarket | 6,648 | n/a | none at 0.300 | 20.9% |
| filing, all | 7,272 | 40 | 0.200 (32%) | 24.2% |
| filing, sec_edgar | 5,053 | n/a | n/a | 34.0% |
| filing, sec_13d | 2,151 | n/a | n/a | 1.9% |
| equity_block, all | 5,380 | 638 | 0.500 (29%) | 21.5% |
| equity_block, alpaca_extended_hours | 571 | n/a | n/a | 55.5% |
| equity_block, finnhub_equities | 4,809 | n/a | 0.500 (30.9%) | 17.4% |

**Where each score comes from (traced in code).**
- *earnings_report* (`tradfi.py::_pre_announcement_score`): 0.20 + 0.25 x proximity + 0.20 x volatility. Proximity is a function of days to the report; the volatility term reads `sentinel:earnings:surprise_var:<ticker>`, which expires after four weeks and is empty for nearly every issuer. So the score is a function of days-out alone: 148 of 247 events are report-day (days-out 0) and carry exactly 0.45; days-out 7 carries 0.23.
- *prediction, 0.300*: not a floor. It is `KALSHI_QUIET_SCORE_CAP` (`prediction.py::kalshi_floor`): a Kalshi trade under $5,000 with under 3 points of probability change is capped at 0.3, and the information below the cap is discarded. 16,583 of 29,737 Kalshi events sit on it.
- *filing*, sec_edgar: the score is a constant per 8-K item (2.02 -> 0.82, 1.01 -> 0.84, 5.02 -> 0.86, 3.01 -> 0.92, 4.02 -> 0.96). Item 2.02 (the earnings release, which the earnings events already cover) alone is 860 of the roughly 1,720 sec_edgar events at 0.8 or more.
- *equity_block*: alpaca_extended_hours holds the saturation (55.5% at 0.8+); finnhub_equities has 31% of events on the 0.50 `uninformative_producer_cap`. The 13 Nov extended-hours proposal (size only, `extended_hours_score`) failed its outcome bar and is not reused.
- *market_anomaly time of day*: the "10:00-11:30 and after the close" clusters are two sources, not the US session. `coinbase_candles` (BTCUSDT and ETHUSDT, all candle timeframes, 24 hours a day) is 30,123 of the 40,663 events; its 0.8+ share by UTC hour runs from 0% to 6.4% on weekdays (hours 03, 13, 15, 19 at 4.3, 3.8, 6.4, 4.1%) and up to 12% on weekends. The 17:00 ET spike (20.5% at 0.8+) is `finra_short_volume`, a once-a-day batch (313 events, 82% at 0.8+) with its own 13 Nov registration; it is excluded here. `alpaca_quant_radar` (equities, 10,233 events) has 0.19% at 0.8+ and no bucket above 0.4%: no cluster to fix. Weekday 0.8+ share by ET bucket, all sources: before the open 0.66%, opening 0.90%, morning 3.40%, midday 0.49%, afternoon 1.78%, close 0.19%, after the close 2.98%.

**Outcome measure used by every stock test below (fixed now).** For an event on day d: |close 5 sessions after the last close on or before d / that close - 1|, divided by (sd of the 60 daily log returns before d x sqrt(5)). It is volatility-normalised on purpose: the raw 5-session move used on 13 Nov rewards any feature that merely tracks size or volatility. Source: `daily_bars` (point in time). The raw move is reported beside it, not judged. Statistic: Spearman of score with outcome, new minus old, with a 95% interval from 2,000 resamples of event DATES (a date is one unit). "Not worse" means the difference is at least 0 and the interval's lower end is at least -0.02. Rank correlation with the old score is reported, not a bar (13 Nov lesson: re-ordering is the purpose). Cuts: `ALERT_CUTS` (0.3 ... 0.9), as on 13 Nov; "newly above a cut" counts events that cross one upward.

### R1. earnings_report (pre-announcement): jumpiness replaces the empty volatility term
**Change.** `new = round(old - 0.20 x (1 - J), 4)`, J = clip((r - 2.5) / 4, 0, 1), r = (mean of the 4 largest absolute daily close-to-close returns in the 252 sessions before the report date) / (sd of those 252 returns). A name that jumps on events keeps its score; a name that never does falls by up to 0.20. Unknown r (fewer than 120 sessions): old score. Never above old, so no cut is crossed upward.
**Outcome:** |close 2 sessions after the last close before the report date / that close - 1| / (sd60 x sqrt(2)); one row per stored event whose report date is past; at least 500 rows with an outcome.
**Bars (all must hold):** (1) at least 30 distinct values over at least 1,000 events (90 days); (2) no single value holds more than 15% of events; (3) outcome Spearman, new not worse than old as defined above; (4) no event newly above a cut.

### R2. prediction_market_trade: spread the Kalshi quiet cap
**Change.** For a Kalshi event whose stored score equals the quiet cap (0.300) and whose notional is under $5,000: `new = round(0.30 + 0.09 x s, 3)`, s = clip(log10(max(notional, 1)) / log10(5000), 0, 1) x 4p(1-p), p the YES probability (0.5 if absent). The range is 0.30 to 0.39, which moves no event across any cut in `ALERT_CUTS` (the next is 0.4). Everything else, Polymarket included, keeps its score.
**Outcome:** |YES probability of the last stored event of the same market within the next 6 hours - YES probability now|, for events that have a later event; Kalshi only (Polymarket stores the traded outcome's price, not YES).
**Bars (all must hold):** (1) the share of Kalshi events on one value under 15% (55% now); (2) within the capped group, Spearman of the new score with the outcome at least +0.05, 95% date-cluster interval lower end above 0, at least 1,000 events with an outcome (the old score is constant in the group, so "old" is 0); (3) no count above any cut changes.

### R3. filings and equity blocks: liquidity-normalised
Both are divided by how much the name normally trades: ADV = mean of close x volume over the 20 sessions before the event day (`daily_bars`); unknown ADV keeps the old score.
**Filings (source sec_edgar only):** `new = round(old x (1 - 0.25 x s), 3)`, s = clip(log10(ADV / 1e7) / 3, 0, 1) (ADV of $10M or less: s = 0; $10bn or more: s = 1). Order within a size class is kept; large names fall furthest.
**Blocks (every equity_block with a notional):** `new = min(old, round(0.35 + 0.60 x clip(log10((notional / ADV) / 1e-4) / 2, 0, 1), 3))`: 0.35 at 0.01% of a day's volume, 0.95 at 1%.
**Bars, per family, each judged and wired alone:** (1) the share at 0.8 or more falls below 15% for sec_edgar filings (34% today) and below 10% for blocks (21.5%); (2) outcome Spearman, new not worse than old, at least 500 events with an outcome (filings) and 1,000 (blocks); (3) no event newly above a cut (by construction); (4) for filings, the top 1% by new score keeps at least the old top 1%'s mean normalised outcome (`top_share_mean`, ties at the cutoff take their group mean).

### R4. market_anomaly time of day: slot-quantile mapping (replaces the 12 Nov phase-3 design for these two sources)
**Change.** `new = Q_pooled(F_slot(old))`: the score's rank among the same slot's scores over the 14 days before the event day, read back through the source's pooled score distribution of the same 14 days. The marginal distribution is kept (the count above any cut is unchanged by construction); only which events carry the high ranks changes. Slots: `coinbase_candles`: (candle timeframe from `crypto_data.trade_type`, UTC hour, weekend flag), falling back to (timeframe, weekend) when the slot has fewer than 50 prior events, and to the old score when that has fewer than 50; `alpaca_quant_radar`: the seven ET buckets of 12 Nov, weekdays only. `finra_short_volume` is excluded.
**Outcome (coinbase only; no crypto bar table exists):** the pair's absolute price move between the event and the first stored coinbase event of the same pair 30 to 90 minutes later (prices are `crypto_data.price`), divided by the median of the same measure over events in the same slot in the prior 14 days (slot-neutral). Equities (0.19% at 0.8+) are judged on parity and volume only; their information bar is not judgeable here.
**Bars (all must hold):** (1) parity: for slots with at least 200 events in the test window, the share at 0.8 or more lies between 0.5 and 2 times the source mean for at least 80% of slots; (2) information kept: outcome Spearman, new not worse than old (interval as above), over at least 5,000 coinbase events; (3) the count at or above 0.8 changes by no more than 30% over the test window.
Test window: events from 21 Oct to 20 Nov (30 days), each scored from the 14 days before its own day (walk-forward, nothing from the future).

### Wiring rule (all four)
A change is wired only if every bar of its registration passes, and only behind `SCORE_CALIBRATION_V2` (default 0; new flag in `shared/utils/score_rescale.py`, separate from `SCORE_RESOLUTION_V2`). A miss is reported as a miss; no bar is relaxed afterwards. No sizing, cap, kill-switch or execution code is touched, and nothing is switched on live.

### Results of R1 to R4 (21 Nov 2026; `reports/Anomaly score calibration - 21 Nov.md`)

R1 FAIL (outcome interval lower end -0.0214 against -0.02). R2 FAIL (one value at 21.8% against 15%; ranking bar met at +0.0516). R3 filings FAIL (share at 0.8+ 18.7% against 15%; outcome and top-1% bars pass). **R3 blocks PASS all four bars** (35.1% to 2.7% at 0.8+; outcome +0.156 better, interval [+0.022, +0.275]); wired behind SCORE_CALIBRATION_V2, default off, not switched on. R4 FAIL (count at 0.8+ +252% against 30%; parity and outcome pass). No bar was changed after a run.

## P6 scenario probabilities (registered 21 Nov 2026)

Phase 1 grading (M1, M2, M3) and the Phase 2 decision rule are registered in `reports/P6 scenario probabilities design - 21 Nov.md` before any initial-state data exists. No run before 200 resolved scenarios carry `initial_state`.

## Phase 5 execution calibrations (registered 21 Nov 2026, before any is fitted or gates anything)

The Phase 5 modules (`shared/utils/trading_costs.py` shortfall gate, `shared/utils/execution_guards.py`, `shared/utils/champion_gate.py` DSR gate; design in `reports/Phase 5 execution design - 21 Nov.md`) carry stated defaults, not fitted values. Each default below is a trial: it is registered here with its bar and the sample it needs, and counted in the deflated-Sharpe trial total. **Trial count: 29 at the 19 Nov report (`reports/Quant trial results - 19 Nov.md`) + 6 registered here = 35.** Each later cell run adds to it; the DSR gate reads this recorded count and the recorded variance (C4), never a default. Until its bar is met a default stays record-only: it may be logged and replayed, and it vetoes, sizes or exits nothing in the paper account. Fixed now for all six: simple returns, 10 bps a side, borrow charged, BH q below 0.10 across these cells plus the 29 already run, date-cluster bootstrap with 10,000 draws, fit on the earlier two thirds of dates and judged on the last third, a missing input skips the row (never zero).

**C1. eta (impact coefficient, default `IMPACT_Y` = 1.0).** Sample: the trader's filled orders with arrival price, fill price, quantity, ADV20 and Yang-Zhang sigma all known; at least 300 fills over at least 60 names and 20 sessions. Fit: realised shortfall in bps (side-signed fill vs arrival price, minus half the spread) on sigma x sqrt(Q/ADV20), through the origin. Bar (both): (1) the fitted eta's 95% interval excludes 0; (2) on the held-out third, predicted mean cost within 25% of realised. Not met: 1.0 stays an unfitted default and the shortfall gate stays record-only (`shared/utils/shortfall_shadow.py`).

**C2. VPIN impact coefficient (default `VPIN_IMPACT_COEF` = 0.5, floor 0.5).** Sample: the C1 fills that have a VPIN reading, at least 100 of them with VPIN above 0.5. Fit: add `coef x max(0, VPIN - 0.5) x sigma x 1e4` to the C1 model. Bar (both): (1) the coefficient interval excludes 0; (2) held-out mean squared error improves at least 5% over the model without the term. Not met: the Impact_VPIN term is left out of any veto.

**C3. Crumbling-quote thresholds (defaults skew -0.5, ofi_z -1.5, VPIN 0.7).** Needs resting passive limits with live L1 quotes, which B1 does not place today (11 Nov decision: no passive-first orders), so this cannot be run until passive-first is revisited and recorded. Sample then: at least 200 passive-order episodes over at least 20 sessions with quote and flow readings. Bar (both): (1) orders the guard would have cancelled show a mean adverse shortfall at least 2 bps worse than orders it would have kept, paired date-cluster interval excluding 0; (2) the guard would have cancelled no more than 50% of orders that later filled at or inside their limit. Until then: not wired, replay only.

**C4. DSR trial variance and trial count.** Record, in each trial report from now on, the number of cells tried (35 now) and the variance of their per-observation (monthly) Sharpe ratios; the gate (`promotion_allowed(deflated_sharpe_ratio(...))`) reads those recorded values. Sample: at least 30 cells with a monthly Sharpe series in the trial results files (`reports/Quant trial results - 19 Nov.md` has 29). Bar: the variance is computed from the recorded cells, and `n_trials` equals the running total in this file; DSR above 0.95 is the promotion threshold already in `champion_gate.DSR_MIN`. Not met (variance or count unrecorded): the gate returns "unknown", which is a no, and promotes nothing.

**C5. Passive replay haircut (defaults through-fraction 0.25, adverse 2.0 bps).** Needs real passive limit orders to compare with, which do not exist for B1 (see C3). Sample then: at least 100 real passive limit orders with bar data for their window. Bar (both): replay fill rate within 10 percentage points of the real fill rate, and mean adverse bps within 1 bp of realised. Until then `SENTINEL_REPLAY_PASSIVE_HAIRCUT` stays off and no promotion decision rests on a haircut replay.

**S1. Shock catch-up ledger grading (`shock_catch_up` rows in `book_shadow_ledger`, recorded daily from 21 Nov 2026).** Record-only; the defaults (5-session window, shock at 5% and z 3, gamma 0.5, 3 hops) are in `shared/utils/shock_ledger.py`. Grade only once at least 200 recorded signals over at least 30 recording days exist. Outcome: the share of a signal's gap closed over the next 5 sessions (own move after the record date, same direction as the implied move). Each recorded signal carries `same_direction` (the name's own 5-session move has the implied move's sign) and `overshoot_opposite` (opposite sign and larger than the implied size), recorded from 21 Nov 2026 (amended before any grading). **The primary grading cell is same-direction signals only**; opposite-direction signals (overshoot or not) are reported separately and never pooled into the bar. Bar (all): (1) mean closure above 0 with the 95% date-cluster interval excluding 0; (2) the top gap quintile closes at least as much as the bottom quintile; (3) peer_of and customer_link signals each judged alone. Not met: the ledger stays record-only and no alert or trader reads it.


### A1: tier effect of SCORE_CALIBRATION_V2 on equity blocks (registered 22 Nov 2026, before the replay is built or run; read-only, nothing switched on)

**Question.** The R3 block rescore passed its score bars (cuts, share over 0.8, outcome Spearman) but those do not say what happens at the gates that read a block's score. This replay applies the rescore to every stored `equity_block` event of the last 30 days (ADV from the 20 `daily_bars` sessions before the event day, as in R3) and counts what each gate would have done with the old and the new score.
**Gates measured (all from the stored tree):** (a) correlation trigger admission: a rule whose `trigger_event_type` includes `equity_block` fires only if the block's score is at least the rule's `conditions.min_anomaly` (`services/correlation/main.py`, shipped rules; rules not in `SHIPPED_RULES` are read at 0.25, the modal gate); (b) partner admission: a supporting block counts only at or above the rule's `correlations[].min_anomaly`; (c) the alert tier and agent input that follow: a stored correlation whose trigger block falls under its rule's gate is counted as lost, together with its stored `alert_tier` (agents read tier 2 or higher, C1 of 13 Nov); (d) the generic cuts in `ALERT_CUTS`.
**What cannot be measured:** the correlation engine is not re-run, so a correlation's confidence and tier after losing supporters, and the rate-limit and dedup interplay, are not recomputed. A correlation is "lost" only when its trigger falls under the gate, and "thinned" when supporting blocks fall under the partner gate.
**Outcome used for the precision side:** a block "preceded a move" when the R3 normalised 5-session outcome is at least 2.0.
**Bars (all must hold, fixed now):**
1. Block retention: of blocks that preceded a move and had an old score at or above 0.25, at least 90% keep a new score at or above 0.25.
2. Alert-tier retention: of stored correlations with tier 2 or higher whose trigger is an `equity_block`, at least 90% keep their trigger at or above the rule's `min_anomaly`.
3. Agent-input retention: of all stored tier 2 or higher correlations (any trigger), at least 95% are not lost under (c).
4. Selection (not worse): among blocks at or above 0.25 under the old score, the share that preceded a move is at least as high among those that stay at or above 0.25 under the new score as among those that drop below it.
A miss on any bar means the flag stays off and the report says which gate loses what. A pass does not turn the flag on; that is an owner decision.


## Tier-1 build items 3, 4 and 7 (registered 22 Nov 2026, before any of the three was run)

Scripts: `scripts/research_direction_grading.py` (item 3), `scripts/research_peer_set_replay.py` (item 4), `scripts/research_stop_width.py` (item 7). All read-only; no inference; nothing live changes. Pure cores are in `shared/utils/` with tests.

### Item 3: direction grading of divergence labels and peer residual sign (S4)

**Question.** After an alert that a stock has moved against its peers, does the gap close (reversion), continue, or neither, and does the regime label add anything?
**Units.** One unit per (group, ticker, detection date), the first alert that date. Groups: (a) each regime label on divergence alerts (`correlations` with tag `divergence`, label in `metrics_summary.regime.label`); (b) all divergence alerts regardless of label, split by horizon (`1d`/`5d` in `metrics_summary.horizon`); (c) the family "Quantitative Equity Peer Cointegration & Decoupling", whose alerts carry no direction (description: "This does not say the stock is moving against them"), so its sign is computed: peers parsed from the description, residual = the stock's trigger-session log return minus beta times the peers' mean log return, beta from the 126 sessions before the session (clipped to 0..2), reversion sign d = -sign(residual).
**Direction of a divergence alert** is d = -sign(stored z) (z below 0 = stock below its peers, so reversion is up).
**Outcome.** Beta-adjusted forward return from the first open after detection over k = 1 and k = 5 sessions: stock return minus 126-session beta to SPY times SPY's return over the same window (as migration 0099), signed by d: positive means the gap closed.
**Statistic.** Mean over dates of the per-date mean signed return; t over dates (one observation per date); halves by date (first half of dates, second half).
**Bar.** A cell is judged only with at least 20 dates and 20 units; fewer is reported as "not judged" with its numbers. A cell shows REVERSION if mean signed return >= +10 bps (k = 1) or >= +20 bps (k = 5), t >= 2, and both halves positive; CONTINUATION is the mirror (mean <= -10 / -20 bps, t <= -2, both halves negative); else NO DIRECTION. Benjamini-Hochberg at q = 0.10 across all judged cells; a cell that clears the bar but not BH is reported as not surviving. No cell is re-run with other parameters.
**Known limit.** Regime labels exist only from 12 Nov (about 8 dates), so label cells will mostly be "not judged"; the script is re-run as dates accrue and reports the same bars each time.

### Item 4: peer-set shadow replay (S3)

**Question.** Do alerts built on market-neutral stable-pair peer sets show a larger controlled forward move than alerts built on the live sympathy peer sets, with the same detector?
**Design.** Universe: the 600 stocks with the highest 60-session average dollar volume among those with at least 400 sessions of `daily_bars`. Evaluation: the most recent 330 sessions (needs a forward session). Peer sets are rebuilt every 21 sessions from data before the block they are used in. Set A (live rule): `shared.utils.sympathy.top_peers` on 120-session returns net of SPY (min correlation 0.35, 80 sessions overlap, 8 peers). Set B: `shared.utils.residual_corr.stable_pairs` on the 250 sessions before the block (q = 0.05, |r| >= 0.35, half floor 0.25), peers = stable partners by |r|, up to 8, positive and negative links both kept for the gap measure (a negative link enters with its sign). Market-beta anchors excluded from both.
**Detector (identical for A and B).** For stock s on session t with at least 3 peers: gap = r_s - beta * mean(r_peers); beta by OLS on the 60 sessions before t (clipped 0..2); sigma = standard deviation of the same residual over those 60 sessions; z = gap / sigma; an event if |z| >= 2.5 and |gap| >= 2% (the live session rule).
**Outcome.** Producer-grade move ratio (`producer_grades.move_ratio`: |abnormal move net of SPY| / usual size) over 1 session from the first open after the event, minus the mean ratio of 120 random stocks the same day (same-day control).
**Statistic.** Per set: mean over dates of the per-date mean excess; t over dates; halves by date. Paired difference B - A on dates where both have events: mean and t.
**Bar.** B passes only if (1) B's t >= 2 in the whole sample and in both halves, and (2) the paired difference B - A is positive with t >= 1.65. A passes the same (1) as the reference. If A fails (1) the question is moot (reported). Fewer than 100 events per set: not judged. No parameter is changed after seeing results.

### Item 7: idea-list stop-width backtest on the stored paper ledger (S5)

**Question.** For the ideas ledger (`paper_trades`, ideas only, not B1), would a different stop width have produced a better net excess?
**Design.** For every closed or open trade with an entry day and at least the full holding window of daily bars after it (horizon sessions: daily 1, weekly 5, events 5, monthly 21), re-simulate with the ledger's own rules (`paper_ledger.simulate`: stop on the daily low or high, gap fills at the open, exit at the horizon close, same costs) on `daily_bars`. Stop distance = max(m x ATR14 x sqrt(h) , 2% of price) with m in {none, 0.6, 1.2 (the live setting `HORIZON_STOP_K`), 1.8, 2.4, 3.0}; ATR from the 14 sessions before entry. Validation first: the m = 1.2 simulation must reproduce the stored exit reason for at least 90% of trades with a stop and the stored net excess within 25 bps for 90% of closed trades; if not, the backtest is not run and the gap is reported.
**Statistic.** Per m: mean net excess over SPY (bps) over trades with complete windows, with one observation per idea date per horizon (mean of that date's trades), t over dates for the difference to m = 1.2, and a date bootstrap (10,000 draws, seed 20261122).
**Bar.** A width m is a candidate replacement only if its mean net excess exceeds m = 1.2 by at least 100 bps with a one-sided bootstrap p < 0.05 AND the same sign in both halves of the dates, AND the median holding time does not fall by more than 25%. Monthly and other horizons are judged separately. **Power note.** The ledger spans 41 idea dates (8 Oct to 21 Nov), much of it one drawdown episode; with fewer than 15 dates in a horizon the cell is "not judged". A candidate is only a proposal; any stop change on ideas still goes through the owner.

### Results of A1 (22 Nov 2026; `scripts/replay_block_tier_effect.py`, 10,779 equity blocks and 25,792 stored correlations, 30 days)

Bar 1 PASS (100% of 1,946 blocks that preceded a 2-sigma move keep a score of 0.25 or more). Bar 2 PASS (99.6% of 1,561 tier 2+ correlations with a block trigger keep it above the rule gate; 99.0% of 573 excluding QUANT_ and HAWKES_ rules). Bar 3 PASS (6 of 9,023 tier 2+ correlations lost, all `rule_informed_trading_sequence`). **Bar 4 FAIL as written, not judgeable:** the dropped group is empty because the rescore's floor is 0.35, so no block falls under the 0.25 gate; the three passing bars are weak for the same reason.
What the rescore does move are the cuts of 0.4 and up: blocks at or above 0.5 fall from 8,466 to 1,281, at 0.6 from 3,988 to 759, at 0.8 from 2,143 to 169. Not registered (information): at those cuts, the blocks the rescore keeps had a *lower* move rate than those it drops in the latest 30 days (c=0.5: 13.2% kept vs 26.2% dropped; c=0.6: 10.7% vs 30.7%). By half-month the sign flips: kept beat dropped in Aug-Oct 1H and lose in 1-15 Nov (kept 10.3% vs dropped 33.6%), so the 21 Nov R3 outcome pass rests on the earlier two months. The flag stays off; no gate is touched.

### Results of tier-1 items 3, 4 and 7 (run 22 Nov 2026, against the bars registered above; nothing was changed after seeing results)

**Item 3, direction grading (`scripts/research_direction_grading.py`, tests `tests/test_direction_grading.py`).** Peer family (descriptions parsed in both formats; 4,909 first-per-date units): 1 session, 4,462 units on 20 dates, mean +2.8 bps, t 0.20, halves +24.5 / -18.9 bps: **NO DIRECTION** (not surviving BH). 5 sessions: 3,623 units on 16 dates (+20.6 bps, t 0.76): **not judged** (under 20 dates). Divergence alerts (stored z gives the direction): all 157 units on 7 dates at 1 session (-15.9 bps, t -0.73) and 86 on 4 dates at 5 sessions (-194 bps, t -1.21); every regime-label cell has 1 to 6 dates: **not judged**. Descriptive only (not judged): UNEXPLAINED_DISLOCATION at 5 sessions -416 bps on 3 dates (the gap continued), CROWDED_NO_EDGE at 1 session -114 bps (t -2.08, 6 dates). The 'fade_buy' action stays unsupported. Re-run as dates accrue (labels from 12 Nov reach 20 dates about 11 Dec).

**Item 4, peer-set replay (`scripts/research_peer_set_replay.py`, `shared/utils/peer_replay.py`, tests; full output `reports/peer_set_replay_22nov.out`).** 600 stocks, 330 sessions, 16 blocks, 1,467 s. Set A (live sympathy peers): 5,760 events on 328 dates, mean excess move ratio +0.206 over the same-day control, t 11.29, halves t 8.56 / 7.39. Set B (market-neutral stable pairs): 4,392 events on 327 dates, +0.200, t 8.82, halves t 7.13 / 5.33. Bar (1) is met by BOTH sets; bar (2), B better than A, is **NOT met**: paired B - A on 327 dates -0.006, t -0.33. **FAIL: the stable-pair peer sets add nothing over the live sympathy peers.** Caveat on reading the large t: the same-day control removes market regime but not a stock's own volatility clustering (a stock with a 2.5-sigma, 2% gap has higher volatility the next day whatever the peers), so "moves more" here is not evidence of information; a control matched on the stock's own same-day absolute move would be the stricter test and was not registered.

**Item 7, stop-width backtest (`scripts/research_stop_width.py`, `shared/utils/stop_width.py`, tests).** 1,469 ledger trades, 1,301 with a complete window. Validation **FAILED** the registered gate: the recomputed live stop is within 1% of the stored stop on 653 of 1,469 (44%; the ledger's earlier trades used the pre-22-Oct rule, which widened the stop with the hold on that date), although the stored exit reason is reproduced on 1,295 of 1,301 (99.5%) and the stored net excess within 25 bps on 1,121 (86%). Per the registration the grid is therefore reported, not judged. Descriptive: monthly (254 trades, 15 idea dates) mean net -974 bps at the live width, -934 bps with NO stop, i.e. stops cost 39 bps and the loss is the ideas themselves in the 8-14 Oct rotation week, not the stops; the 0.6 width stops 83% of monthly trades. Weekly -250 live, -243 no stop; events +12 live, -8 no stop; daily +31 whatever the width (no stop is ever hit). No width is a candidate.


## Second round of score registrations: A3, A4, A5, A7, A2 (22 Nov 2026, written before any of these is built or run)

**Standing facts.** `SCORE_CALIBRATION_V2` (the block rescore) stays off: in the latest 30 days the blocks it keeps at or above 0.5 moved less than the ones it drops (13.2% against 26.2% followed by a 2-sigma move; 10.7% against 30.7% at 0.6). No change below is wired by this registration; a pass makes a change a candidate for forward confirmation, never a live score.
**Honesty about held-out data.** Every date up to 21 Nov was seen in aggregate in the 21 Nov results, and the four forms below are the minimum change that arithmetic says could meet the bar the first form missed, not parameters fitted to rows. No dates are therefore untouched except those from 22 Nov onward. To limit leakage each test is run only on its latest sub-window (named per item), which the 21 Nov registration did not fit to, and its verdict is labelled **provisional until the same bars pass on events from 22 Nov onward** (forward confirmation, run when about 20 sessions exist, about 21 Dec). Nothing is wired before that.
**Statistic and conventions** are those of the 21 Nov section: volatility-normalised 5-session outcome from `daily_bars` (2-session for earnings), Spearman new minus old, 95% interval from 2,000 resamples of dates, "not worse" = difference at least 0 and lower end at least -0.02, `ALERT_CUTS`, a fail is reported with its margin and never retuned.

### A3. Kalshi quiet cap, second form (R2b)
**Change.** For a Kalshi event on the quiet cap (score 0.300, notional under $5,000): `new = round(0.30 + 0.09 x s, 3)`, s = clip(0.5 x log10(1 + notional) / log10(5001) + 0.5 x 4p(1-p), 0, 1), p the YES probability (0.5 if absent). Size and odds are added, not multiplied, so a $1 trade at 50% is no longer stuck on 0.300. Range 0.30 to 0.39: no cut in `ALERT_CUTS` is crossed.
**Sub-window:** Kalshi events dated 8 to 21 Nov. **Outcome:** as R2 (change in the market's YES probability to the last stored event within 6 hours).
**Bars (all must hold):** (1) no single value above 15% of Kalshi events; (2) within the capped group, Spearman of the new score with the outcome at least +0.05 with a 95% interval lower end above 0, at least 1,000 events with an outcome; (3) no count above any cut changes.

### A4. sec_edgar filings, stronger size discount (R3a-b)
**Change.** `new = round(old x (1 - 0.45 x s), 3)`, s as R3 (ADV $10M or less: 0; $10bn or more: 1; ADV from the 20 sessions before the event day). Source sec_edgar only; unknown ADV keeps the old score.
**Sub-window:** filings dated 16 Oct to 13 Nov (the 5-session outcome needs sessions after the event).
**Bars (all must hold):** (1) the share at 0.8 or more below 15% (28.3% before, 18.7% under the 0.25 form); (2) outcome Spearman not worse than old, at least 500 events with an outcome; (3) the top 1% by new keeps at least the old top 1%'s mean outcome; (4) no event newly above a cut.

### A5. crypto candles, demote-only slot map (R4b)
**Change.** `new = min(old, Q_pooled(F_slot(old)))`, with the slot and pooled histories both taken from the 28 days before the event day, slots as R4 (timeframe, UTC hour, weekend; fall back to timeframe and weekend; then unchanged). The map can only lower a score, so the count at or above 0.8 cannot rise as it did in R4 (+252%).
**Sub-window:** `coinbase_candles` events dated 7 to 20 Nov, each scored from the prior 28 days.
**Bars (all must hold):** (1) parity: at least 50% of slots with 200 or more events in the sub-window have a share at 0.8 or more within 0.5 to 2 times the source mean (R4 old: 21%; the bar is lower than R4's 80% because a map that cannot raise a score cannot lift a cold slot); (2) outcome (slot-neutral 30 to 90 minute move, as R4) Spearman not worse than old, at least 5,000 events; (3) the count at or above 0.8 does not rise and falls by no more than 50%.

### A7. finra_short_volume, the 13 Nov forms on later events
**Change.** None new: forms A (`min(old, 0.55 + 0.40 x (1 - exp(-(z-2)/3)))`) and B (`0.70 + 0.25 x ...`, capped at old), z recomputed as on 13 Nov. This re-tests the 13 Nov registration on events dated after the 349 it used (after 5 Nov).
**Bars:** the four registered on 13 Nov, with the minimum events lowered from 300 to 150 for the held-out set (stated now, because later events are few): (1) share on the 0.95 cap below 5%; (2) outcome Spearman (raw 5-session move, as registered then) new at least old; (3) top 1% by new keeps the old top 1% mean move; (4) no event newly above a cut. A set under 150 is "not judgeable", reported with its count, and the test waits. The 17:00 ET clustering (82% at 0.8 or more in the batch) is the cap saturation these forms address; no time-of-day mapping is applied to this source.

### A2. earnings pre-announcement, second form (R1b): registered, cannot run yet
**Change.** `new = round(old - 0.20 x (1 - J2), 4)`, J2 = clip((m - 0.5) / 2, 0, 1), m = mean of the normalised 2-session absolute move around up to the 8 most recent reports of that ticker before the event (report dates from `earnings_estimates` rows with an actual; normalised by 60-day volatility times sqrt(2)); at least 3 prior reports, otherwise old score.
**Run only on** events whose report date is 22 Nov or later, and only once at least 4 weeks of such events exist (about 20 Dec). **Bars:** those of R1 (at least 30 distinct values over at least 1,000 events, no value above 15%, outcome Spearman not worse than old with at least 500 events with an outcome, no event newly above a cut).

## Neo4j tier 2: replays that would justify N1, N2, N3 (registered 22 Nov 2026, before any run)

Scripts: `scripts/research_neo4j_n1_macro.py`, `scripts/research_neo4j_n2_centrality.py`, `scripts/research_neo4j_n3_seeding.py`. Read-only; no scored output changes and nothing is switched on. Heavy reads run in batches of 25 tickers with a pause between batches (the 07:29 UTC Postgres out-of-memory came from one 500-ticker job). Each statistic is computed once; nothing is changed after seeing results. Facts measured before registering (not bars): all 897 commodity exposure edges to companies (POSITIVE_EXPOSURE_TO, INVERSE_EXPOSURE_TO) have confidence 0.55 and none reaches the 0.6 floor the macro read applies (`MIN_EXPOSURE_EDGE_CONFIDENCE`); futures bars in `tradfi_bars_1d` start 15 Oct 2026, so long history comes from `commodity_prices` (Yahoo, 2015 on).

### N1: macro pairing (`macro_intelligence_engine.py:901`)

**Question.** If the exposure read worked, would the companies the graph pairs with a commodity move the expected way the next session more often than random companies of the same sector?
**Units.** One per (commodity, date) where the commodity's close-to-close move is at least 2% in absolute value (series CL=F, BZ=F, NG=F, GC=F, SI=F, HG=F, ZC=F, ZW=F, KC=F, SB=F with at least 1,000 sessions). Exposed set = companies with a POSITIVE_EXPOSURE_TO (expected sign +) or INVERSE_EXPOSURE_TO (expected sign -) edge to that commodity, at confidence 0.55 or more (the registered departure from the live 0.6 floor, because 0.6 returns nothing), and at least 400 sessions of `daily_bars`.
**Outcome.** Stock return from close t to close t+1 minus its 126-session beta to SPY times SPY's return. A hit is outcome sign equal to expected sign times sign of the commodity move.
**Control.** For each exposed company, a random company of the same sector (`OPERATES_IN`), same expected sign, 500 draws per unit; the control hit rate is the mean over draws.
**Statistic.** Per date, average over that date's commodity units of (graph hit rate - control hit rate); mean over dates; t over dates; halves by date. Primary sample 2016 to 20 Nov 2026 (the exposure sets are asserted priors created 18 Sep 2026, not fitted to prices; the look-ahead on the edge set is stated, not removed). Secondary, information only: events from 19 Sep 2026.
**Bar.** PASS if mean excess hit rate is at least +2.0 points, t at least 2, same sign in both halves, and at least 300 units. Otherwise the macro read stays off. Not registered as a bar, reported: next-session |return| of the graph set divided by the control's, and the hit rate by commodity.
**Owner decision attached.** Passing would justify two changes together: matching companies instead of `:Entity`, and lowering the confidence floor to 0.55; either alone changes nothing.

### N2: centrality (`correlation/main.py:2965`)

**Question.** Do alerts about well-connected companies grade better, as the 1 + ln(1 + degree) multiplier assumes?
**Units.** Resolved rows of `agent_predictions` with `excess_beta` not null, one per (ticker, date, agent_name), occurred 11 Aug to 21 Nov 2026. Centrality = number of edges of the ticker's node (instrument label preferred, position edges LOCATED_IN and REGISTERED_IN excluded) with `created_at` at or before the alert time, so the degree is point in time. Terciles are cut on all units pooled.
**Outcome.** `outcome_correct` (graded hit); information: mean of excess_beta signed by direction.
**Statistic.** Per date, hit rate per tercile; difference top minus bottom tercile averaged over dates; 95% interval by resampling dates 2,000 times; halves by date; also by agent.
**Bar.** PASS if the top-minus-bottom difference is at least +3 points, the interval's lower end is above 0, the sign is the same in both halves, and each tercile has at least 300 units. Otherwise the multiplier stays at 1.0 (as now).
**Known limit.** About 15 weeks of grades, clustered in time; a pass would be provisional. The edge `created_at` is first creation, not first observation.

### N3: discovery seeding (`statistical_discovery.py:181`)

**Question.** Would seeding discovery from graph structure across all labels (about 26,900 structural edges instead of 30) feed it pairs that replicate better than random pairs?
**Counts (before/after).** Before = pairs the `:Entity` query returns; after = pairs from the same predicates on instrument-labelled nodes, after the engine's own gates (symbol of at most 10 characters, a known asset class, no market-beta pair).
**Test.** A deterministic sample of up to 300 after-pairs (ordered by SHA-1 of the pair string, fixed) and 300 random instrument pairs from the same tickers. Daily simple returns from `daily_bars`; discovery window = sessions -250 to -100, holdout = -100 to 0, at least 120 and 60 overlapping observations. Discovery passes at |r| at least 0.65 (the engine's `min_correlation_coef`) and Benjamini-Hochberg q below 0.05 over each sample. Survival uses the live tracker's rule: holdout |r| at least 0.20, p at most 0.05, same sign.
**Statistic.** Survival rate of discovery-passing pairs in each sample, and the difference structural minus random.
**Bar.** PASS if at least 20 structural pairs pass discovery, their survival is at least 58% (the live Pearson rate) and exceeds the random sample's by at least 10 points. Fewer than 20 passing is "not judged". Seeding stays off unless it passes, and a pass still needs an owner decision because it enlarges the tested family (more multiple-testing).

## T1 amendment: quoted per-name borrow fees (registered 22 Nov 2026, before any quote-based number exists; `scripts/trial_quant_t1_pername.py`)

**Change.** The T1 re-score moves its short-fee basis from a flat `SHORT_FEE_BPS` (44 bps a block, 5.3% a year; 16.67 for 2.0%) to each short name's own quoted fee. `shared/utils/b1_variants.py` is not edited; the cell is an offline re-simulation with a per-name fee vector in the trial simulator only.
**Fee per name.** The median `borrow_rates.fee_rate` (percent a year) over every stored snapshot on or before the rebuild day of the book being checked (snapshots run from 9 Oct 2026), converted as the trials do (bps a block = percent a year x 100 / 12), applied at every historical rebuild (a persistence assumption: quotes do not reach back 7 years; the blocks after 9 Oct, where the quote is point in time, are reported separately and descriptively). A name without a quote is charged the 2.0% fallback, never zero; the share of short positions on the fallback is reported.
**Readiness.** Run only when at least 95% of the short names of the rebuild book have a snapshot on or before the rebuild day. Checked on 22 Nov for the 29 Oct book: 95 of 95 shorts quoted, 18 snapshots (ready). The 30 Nov rebuild book is checked the same way and the cell re-run once; it is the same trial, not a new one.
**Fits and statistic.** The five noise-floor fits (`base`, seeds 8 to 11, one panel); S0, simple returns, 10 bps a side, borrow charged per name, eight calendars; mean over fits then calendars.
**Bar (fixed now).** (1) The five-fit mean net Sharpe is at least 0.30; (2) the five-fit mean is above 0 on each of the eight calendars. A result within 2 x 0.047 = 0.094 of 0.30 (0.206 to 0.394) is reported as within noise of the bar, inconclusive either way, not rounded to pass or fail (single-fit sd 0.047, `reports/Quant trial results - 19 Nov.md`). Meeting the bar changes nothing live; it supports the recommendation that B1's fee-adjusted edge is about 0.33 rather than 0.15 to 0.19.
**Trial count:** 37 (36 after the five-seed retest, 22 Nov).

### Results of the second round (22 Nov 2026, 13:06 UTC; `scripts/replay_score_rescale_b.py`; all provisional until repeated on events from 22 Nov)

- **A3 Kalshi cap, form b: all three bars PASS** (largest single value 2.5% against 15%; Spearman +0.395 within the capped group, n 15,760, interval of the gain [+0.362, +0.425]; no count above any cut changes). **Caveat that limits the pass:** the correlation comes from the odds term. 4p(1-p) alone has Spearman +0.50 with the later change in the market's price; the trade-size term alone has -0.06. A mid-priced market moves more than one at 2% or 98%, which is a fact about price level, not about the quiet trade. The score is therefore a price-level ranking, not evidence that small trades carry information.
- **A4 filings, 0.45 discount: FAIL on bar 1 by 5.9 points** (20.9% at 0.8 or more against the bar below 15%; old 36.9%). Bars 2 to 4 pass: outcome +0.0974 against +0.0247 (difference +0.073, interval [+0.032, +0.123], n 9,792 on 16 dates), top 1% 1.236 against 1.223, no event newly above a cut. A multiplier large enough for bar 1 (about 0.6) is a new registration and would put 60% of filings under 0.6.
- **A5 crypto demote-only map: FAIL on bar 1** (7 of 35 slots within 0.5 to 2 times the mean, 20% against the 50% bar; old also 7 of 35). Bars 2 and 3 pass: outcome difference +0.016, interval [-0.006, +0.041], n 25,783; the count at 0.8 or more falls 577 to 388 (-32.8%) and never rises. A map that only demotes does not move the cold slots up, which is why parity does not improve.
- **A7 finra short volume (forms A and B), 205 events with an outcome after 5 Nov: all four bars PASS for both forms.** Spearman new +0.084 (A) and +0.063 (B) against old -0.034; the 0.95 cap falls from 25.1% to 0%; the top 1% by new moved 0.090 against 0.048; no event newly above a cut. Form A drops 1,483 event-cut crossings, B 609. Standing 13 Nov caveat unchanged: the new Spearman values are small, the old score is slightly negative, 205 events over about 6 weeks. The choice of form and the cut loss remain the owner's.
- A2 not run (needs 4 weeks of events from 22 Nov).

### Results of the Neo4j tier 2 replays (run 22 Nov 2026 against the bars registered above; nothing was changed after seeing results)

**N1, macro pairing: FAIL.** 6,573 units over 2,364 dates (894 exposure edges, 426 companies with 400+ sessions, 10 commodities). Graph-paired names hit the expected direction 0.10 points less often than random same-sector names (mean excess -0.0010, t -2.50; first half -0.0018, t -2.86; second half -0.0002, t -0.40). The bar needed +2.0 points and t of 2 or more. Since 19 Sep 2026 (43 dates, information only): -0.0027, t -1.22. Next-session |return| ratio graph over control 0.99. By commodity the excess is within +/-0.3 points everywhere (ZW=F -0.31). Matching `:Company` instead of `:Entity` would therefore add nothing, and the 0.55 confidence of every exposure edge already keeps the live read empty at its 0.6 floor; leave both as they are. Limits: the edge set is a stated prior (created 18 Sep) applied to 2016 on; direction hit rate on beta-adjusted next-day returns, not tradable P&L.
**N2, centrality: FAIL (inconclusive).** 3,984 graded units (842 tickers, 48 dates; terciles of point-in-time degree cut at 31 and 49 edges; 1,353, 1,374 and 1,257 units). Hit rate bottom 45.8%, middle 47.3%, top 51.2%. Top minus bottom averaged over the 37 dates with both: +8.9 points, 95% interval -2.0 to +19.0 (needed lower end above 0); first half +16.4, second half +1.8. By agent the difference is +0.8 to +4.1 points except `stock_correlation_agent.evidence` (-1.5). The direction favours hubs but 15 weeks cannot show it; the multiplier stays at 1.0 and the replay is rerun as dates accrue.
**N3, discovery seeding: PASS on survival, comparison undefined.** Before: the `:Entity` query returns 30 raw pairs and **0** survive the engine's own gates (symbol length, asset class, no market-beta pair), so structural seeding contributes nothing today. After (instrument labels): 23,006 raw, 17,557 distinct pairs through the gates. Sample of 300 structural pairs (281 with enough data): 22 pass discovery (|r| 0.65 or more, BH q below 0.05) and all 22 survive the holdout (100%, bar 58%). The random sample (289 tested) produced **0** discovery passes, so the registered "exceeds random by 10 points" clause has no rate to compare; the contrast is in discovery rate (22 of 281 against 0 of 289) and mean |r| (0.30 against 0.13). Caveats: the structural pairs are mostly Finnhub peer links (same industry), so many are the same relationship PEER_OF already records; 22 pairs is a small base; the multiple-testing family would grow from about 200 to 17,557 candidate pairs, and the engine takes 200 per cycle without an ORDER BY. A pass therefore justifies an owner decision on seeding, not enabling it.


## S-SEL: does a higher anomaly score pick events after which something tradable happens? (registered 26 Nov 2026, before any run)

**Data and what is reserved.** Stored events dated 24 Aug to 17 Nov 2026 (UTC) only, so every 5-session outcome ends by 25 Nov. No event dated 18 Nov or later is read, so nothing reserved by the forward tests registered for events from 22 Nov (A2, A3, A4, A5, A7) is touched; the 28 Nov lineage re-run (C1 a) metric is not computed. These dates were already seen in aggregate on 21-22 Nov, so this is a measurement of the current scores, not an untouched-data test of any change. No score, flag or gate changes whatever the result.
**Unit.** One row per (event type, ticker, entry session): the highest score that day. A ticker is the event's `financial_data.ticker`, else `filing_data.ticker`, else the primary entity, and must be eligible on the entry day. Crypto event types are excluded.
**Entry (tradable, no look-ahead).** The close of the event's New York date if that is a session and the event is stamped before 15:45 New York time; otherwise the close of the next session. Horizons: 1 and 5 sessions after the entry close. Sessions are the days `daily_bars` has SPY.
**Eligible stock, and the control.** Close of $5 or more and 20-day mean dollar volume of $5m or more, both from the sessions before the entry day. Control for a day = the mean over ALL eligible stocks that day (the expected value of a random stock, so no sampling noise). Second control, reported beside it: eligible stocks in the same cell of dollar-volume tercile by residual-volatility tercile. ETFs are not separated out.
**Outcomes.** beta from the 120 daily returns ending at the entry day (at least 60), clipped to [-0.5, 3.5]; abnormal return a = stock return - beta x SPY return. (1) |a| / (residual daily sd x sqrt(h)), "move in the stock's own units"; (2) |a| in percent; (3) signed a in percent. Excess = row value - that day's control mean.
**Statistics.** Day-clustered: one number per entry day, then the mean over days with a Newey-West t (lag h - 1, so overlapping 5-session windows are not counted as independent). A type is judged only with at least 300 rows on at least 15 entry days. Score thirds are cut within the type over the whole window (mid-rank percentile above 2/3 is top, below 1/3 is bottom; ties can leave a group empty, then "not judgeable").
**Tests, each its own Benjamini-Hochberg family over types x 2 horizons, q at most 0.10, two-sided p from the t with days - 1 degrees of freedom:**
- T1 (the question): daily spread, top third minus bottom third, of excess own-units move. A type's score "selects" only if the spread is positive, passes BH, has the same sign in both halves of the date range, and the matched-control version has the same sign.
- T2 (does the event itself matter, whatever its score): daily mean excess own-units move of all rows of the type. Same conditions.
- T3 (direction): daily top-minus-bottom spread of signed a, and the daily mean excess signed a of all rows (a second family), two-sided; same conditions. A signed effect is called tradable only if it also exceeds 0.20 percentage points (10 bp a side).
Fixed score buckets (below 0.3, 0.3 to 0.5, 0.5 to 0.65, 0.65 to 0.8, 0.8 and up) are reported descriptively, with no bar. Failing and unjudgeable types are listed.
**Agent calls (descriptive, no bar).** Graded `agent_predictions` dated before 18 Nov: through `correlation_id` where present, the trigger and supporting events' types and scores; and, as a labelled proxy where it is absent, the highest-scored event on the same ticker in the 24 hours before the call. Reported: hit rate and signed beta-adjusted excess by linked-score third, day-clustered.

### Results of S-SEL (26 Nov 2026; `reports/Does the anomaly score pick tradable events - 26 Nov.md`)

T1: 1 of 20 cells passes (earnings_report, 1 session, +0.529 own units; that score is days-to-report only). T2: earnings_surprise next session moves more (+0.297); insider_trade (1 and 5 sessions), headline (5) and earnings_reaction (5) move less than random. T3a: 0 of 20. T3b: earnings_reaction 5 sessions +1.31 pp, headline 5 +0.37 pp, market_anomaly 5 +0.22 pp (matched control +0.008). No score, flag or gate changed.


## R-EARN: earnings scores from the issuer's stored surprise history (registered 27 Nov 2026, before the replay is run)

**Context.** The owner asked for this fix to be turned on. This replay is run first so the effect is known; it reads only events dated before 22 Nov, which leaves the forward windows reserved from 22 Nov untouched.
**Change (flag `EARNINGS_SURPRISE_HISTORY`).** History = up to 8 stored `earnings_surprises` rows of the ticker with a period ending at least 120 days before the report date; at least 3 needed, otherwise the score is unchanged.
(a) `earnings_surprise`: base score = min(1, max(0.3, |z| / 4)), z = (|surprise| - mean past |surprise|) / max(sd of past |surprise|, 5 points), replacing the size-only base score.
(b) `earnings_report` (upcoming): the volatility term becomes 0.20 x min(1, sd of past signed surprise / 10), replacing a term that has always been 0.
**Compared:** the base scores (before watchlist and repetition lifts, which are the same for both).
**Outcome:** (a) |close one session after the first close at or after the event - that close| / (60-day daily sd). (b) |close two sessions after the last close before the report date - that close| / (60-day daily sd x sqrt(2)). From `daily_bars`.
**Bars, each part judged alone:** not worse: Spearman(new, outcome) - Spearman(old, outcome) at least 0 with the 95% date-resampled interval's lower end at least -0.02. Also reported, without a bar: share of events covered by the history, and counts crossing each cut upward and downward (part (b) can only raise a score, by up to 0.20).
**Decision rule:** "worse" means the interval lies wholly below 0; then the part is not turned on and the owner is told. Any other result is reported as it is, pass or miss, and the owner's instruction stands.
**Effect on a reserved test:** A2 compares against the upcoming-report score. Every change this fix makes is stored on the event as a `surprise_history` score adjustment, so the old score can be rebuilt as score minus that delta.

### Results of R-EARN (27 Nov 2026; `scripts/replay_earnings_history.py`; events before 22 Nov)

- **Upcoming reports: PASS.** 5,984 events (history covers 14% of the whole window; about 60% of the last 60 days' events have enough history). Spearman old -0.108, new -0.049, difference +0.059, interval [+0.023, +0.127] on 53 dates, 5,537 with an outcome. Both remain at or below zero: the new score ranks less badly. 1,007 cut crossings upward, none downward; events at 0.5 or more go from 0 to 194. **Turned on** (`EARNINGS_SURPRISE_HISTORY=1`, enrichment).
- **Surprises: MISS (neither better nor worse).** 477 events, history covers 46%. Difference +0.008, interval [-0.050, +0.049]; on covered rows alone -0.047 [-0.249, +0.152]. 35% of new scores sit on the 0.3 floor. The registered rule would have allowed it; it was **left off** anyway (split to `EARNINGS_SURPRISE_Z`, default off), a more cautious choice than the rule, made after seeing the result.


## Wave 2 offline tests (registered 27 Nov 2026, about 06:40 UTC, before any outcome is computed; no live use whatever the result)

Common: no event or filing dated 18 Nov or later is read, so the windows reserved from 22 Nov are untouched. Read-only. Newey-West t with lag h - 1 on one number per day; Benjamini-Hochberg q at most 0.10 within each family; a pass also needs the same sign in both halves of the days.

### W7. Insider trades: routine against one-off (opportunistic)
**Data:** `insider_transactions`, codes P (buy) and S (sale), `planned` rows excluded, `insider_class` routine or opportunistic, filed 1 Jan 2023 to 16 Oct 2026. Source table, not the event tags (those start 17 Oct 2026, too short). One unit per (ticker, filed date, side); opportunistic if any row in it is.
**Entry:** the close of the first session AFTER the filed date. **Horizons:** 5 and 20 sessions. **Eligible:** close at least $5 and 20-day mean dollar volume at least $5m before entry. **Return:** beta-adjusted against SPY (120-day beta, as S-SEL), minus the mean of the same quantity over a fixed random sample of 500 tickers present in `daily_bars` on 3 Jan 2023 (seed 20261127; the same eligibility; all-name control would be too heavy for the database). Signed by direction: buy +1, sale -1.
**Family A (the question):** daily mean of opportunistic minus daily mean of routine, for buys, for sales, and pooled, at both horizons (6 cells). A cell passes if the difference is positive and meets the common conditions.
**Family B:** opportunistic buys alone and opportunistic sales alone against zero (4 cells), two-sided, same conditions.
**Tradable** only if the passing mean also exceeds 0.20 percentage points.

### W8. market_anomaly over 20 sessions
**Data:** S-SEL's rows for type `market_anomaly` (crypto sources excluded), events 24 Aug to 17 Nov whose 20-session outcome is complete. Same entry, eligibility, control and thirds as S-SEL.
**Cells (4):** all rows' excess own-units move; all rows' excess signed beta-adjusted return; top-third minus bottom-third of each. One family.
**Stated in advance:** at most about 45 overlapping entry days, close to two independent 20-day periods. A pass here is a lead only and a miss does not rule the published effect out.

### W6. Expected abnormal move (offline model)
**Rows:** one per (stock, entry session) with at least one S-SEL event row that day, types pooled. **Target:** log(0.05 + own-units move) minus the same day's mean of that quantity over all eligible stocks; horizons 1 and 5 sessions.
**Features known by the entry close.** Baseline B0: report due within the entry or next session; absolute earnings surprise (0 if none); log of residual daily sd; recent volatility (mean absolute return of the last 5 sessions over that of the last 60); no event information beyond these two calendar facts. M1 (ridge) and M2 (gradient-boosted trees, lightgbm, 150 trees, depth 3, learning rate 0.03, minimum leaf 200, fixed before the run): B0 features plus log dollar volume, yesterday's volume over its 20-day mean, one flag and the highest score for each event type present, and the number of types.
**Walk-forward:** for each test day, fit on rows whose outcome had ended before that day (a gap of h sessions), refit every 5 sessions, first fit after 20 entry days.
**Measure:** each test day take the 50 highest-ranked candidates; the day's number is their mean excess own-units move (the raw excess, not the log target).
**Bars:** a model passes at a horizon if its daily top-50 mean beats B0's (B0 as ridge) by a paired difference with t at least 2 after Benjamini-Hochberg over 4 cells (2 models, 2 horizons) and the same sign in both halves. Also reported, without bars: top-50 by the current highest anomaly score, all candidates (the random pick), and each ranking's daily rank correlation.


## R4: family grades against a control matched on the stock's own move (registered 27 Nov 2026, before any run)

**Why.** The same-day random-stock control (grades v2, research of 13 Nov) removes the market's volatility regime but not a stock's own volatility clustering: a stock that has just moved a lot is likely to move more again, whatever the alert. The peer-set replay (22 Nov) showed large t values on both peer sets for that reason.
**Design.** Units as grades v2: one per (family, ticker, detection date), last 90 days of correlations. A unit's own move = |stock return minus SPY return| of the last completed session before the entry session (close over previous close). Its matched control = up to 20 randomly chosen stocks (seed 20261127) whose own move, measured the same way at the same detection time, lies within max(25% of the unit's own move, 0.005) of it, excluding the unit's ticker; a unit with fewer than 5 matches is dropped and counted. Excess = the unit's 1- and 5-session move ratio (`producer_grades.move_ratio`) minus the mean ratio of its matched controls. One observation per date; t over dates; halves by date.
**Bar.** A family's information survives this control only if, at 1 session (primary), mean excess >= +0.05, t >= 2 and both halves positive, on at least 20 dates; fewer dates: not judged. "Below its own-move peers" is the mirror (<= -0.05, t <= -2, both halves negative). 5 sessions is reported, not a gate. Benjamini-Hochberg q = 0.10 across judged families at 1 session. No parameter (band, number of controls, window) changes after results are seen. The run grades nothing live: no rule is retired or gated by it.

### R4 result (run 27 Nov 2026, against the bar above; output `reports/family_matched_control_27nov.out`)

23,927 units (90 days), 3,806 stocks with bars; 986 units dropped at 1 session and 2,344 at 5 (no bars, no ratio or fewer than 5 matches). **One family survives: Quantitative Equity Peer Cointegration & Decoupling, 1 session: 4,847 units on 24 dates, mean excess over the own-move-matched control +0.291, t 5.39, halves +0.402 / +0.179, survives BH.** So its result is not only the volatility clustering of stocks that had just moved. At 5 sessions it has 19 dates (-0.003): not judged. Judged at 1 session with no difference: Corporate Filing & Options Positioning, Market Anomaly Cluster, Dark Pool & Options Flow, Geopolitical Cascade, Semantic Convergence, Headline Market Impact, Insider Form 4 & Microstructure, Crypto Venue Stress, Informed Trading Sequence. Below own-move peers: Reporting Cluster (-0.263, t -2.65, survives BH) and Equity Block & Options Convergence (-0.062, t -2.12, not surviving BH). Families with under 20 dates are not judged (Company News & Trading +0.283 on 16 dates among them). Nothing is retired or gated by this run.

### Results of the wave 2 tests (27 Nov 2026; `reports/Wave 2 offline tests - 27 Nov.md`)

W6: all 4 model-minus-baseline cells FAIL (ridge -0.031 and -0.050, trees -0.011 and +0.004); information only: the calendar-and-volatility baseline's top 50 beats random by +0.22 / +0.38 and today's score by +0.26 / +0.41 (1 / 5 sessions). W7: family A (one-off minus routine) all 6 FAIL; family B: one-off buys at 20 sessions -1.34 pp PASS (negative, two-sided; composition not controlled), 5 sessions fails on halves, sales nothing. W8: all 4 cells pass as written on 37 overlapping days (under two independent periods): lead only. Nothing live changed.

## T7 on five fits, and grading of the covariance-weight shadow (registered 27 Nov 2026, before either is run or graded)

**T7 five-fit re-run (trial 38; `scripts/trial_quant_t7_five.py`).** Same rule as 18 Nov (S0 at 0.5x gross after -15% from the trailing peak, 1.0x once half the fall is recovered). Fits: `base` and seeds 8 to 11 on one panel; each fit compared with itself without the rule; eight calendars, 10 bps a side, borrow 5.3% a year (2.0% descriptive). **Bar (all three, on the mean over fits and calendars):** maximum drawdown at least 20% smaller; worst block at least 20% smaller; Sharpe difference no worse than -0.05. Reported, not part of the bar: sd of the Sharpe difference across fits, fits passing alone. Meeting it adopts nothing: sizing and kill switch are the owner's decision.

**S2. Covariance-weight shadow (trial 39; `book_shadow_ledger` kind `cov_weights`, definitions in `shared/utils/cov_weight_shadow.py`).** Grade only once at least 60 recorded sessions exist. For each recorded session, the next session's return of the book at the equal weights and at the covariance weights (same names, `daily_bars`, borrow charged equally, 10 bps a side on the weight change from one record to the next for each). **Bar (all):** (1) realised daily volatility of the covariance weights at least 10% lower than equal, with the 95% date-cluster bootstrap interval of the ratio below 1; (2) mean daily net return not lower than equal by more than 1 bp; (3) maximum drawdown over the graded span no larger. Not met: the shadow stays record-only and the trader keeps equal weights. The recorded ex-ante volatility is in-sample (184 names on 126 sessions) and counts for nothing in the grade. Wiring the weights live is a sizing change and needs the owner's approval even if the bar is met. **Trial count after these two: 39.**


## Two approved score fixes (registered 27 Nov 2026, about 16:45 UTC, before either replay is run)

Both are built behind flags that default off. Stored events dated before 22 Nov only.

### OPT. After-hours option ties (`OPTIONS_DEPTH_IN_SCALE`)
**Change.** Today, outside regular hours: score = soft_ceiling(size_score(premium) / depth), depth 0.15, 0.10 or 0.05. New: min(that, size_score(premium / depth)), so the session depth scales the premium inside the log scale instead of multiplying the score. The min means no event can rise; a premium at or under the $50k floor stays at 0.
**Replay:** stored `options_flow` / `alpaca_options` events stamped outside regular hours, last 90 days, base scores recomputed from `premium_usd` for both (watchlist and repetition lifts are the same for both and left out; where the live score used extrinsic premium the stored premium overstates it).
**Bars (all):** (1) share of replayed events at 0.99 or more under 3%; (2) no event higher than today; (3) among replayed events, a larger premium in the same session never scores lower; (4) Spearman with the 5-session volatility-normalised move not worse than today's (difference at least 0, 95% date-resampled lower end at least -0.02), at least 300 events with an outcome. Also reported: counts at each cut, old and new.

### NUC. Civil nuclear-energy news (`THREAT_CIVIL_NUCLEAR_FIX`)
**Change.** The threat floor is skipped only when the ONLY threat-list match is the bare word "nuclear", the text has civil-energy wording (power, energy, reactor, plant, utility, uranium, SMR, data centre, grid, megawatt), and it has no conflict or hazard word (weapon, warhead, missile, strike, war, attack, bomb, military, arms, deterrence, sanction, test, meltdown, radiation, leak, explosion, accident, threat, drone, invasion, IAEA, Iran, North Korea, Russia, Ukraine, Israel, Pakistan, Zaporizhzhia). Every other threat pattern is unchanged.
**Replay:** stored headline and social events of the last 30 days. **Bars:** (1) every headline in a fixed conflict-and-hazard test list keeps its floor and every one in a fixed civil list loses it (golden test); (2) of up to 25 randomly drawn stored events the rule would release (seed 20261127), none reads as a conflict or safety incident on a read-through, which I report line by line count. Also reported: how many events match only "nuclear" and how many the rule releases. A stored score cannot be recomputed (the pre-floor score is not kept), so no score distribution is claimed.

### Results of OPT and NUC (27 Nov 2026; `scripts/replay_two_score_fixes.py`)
OPT: bars 1 to 3 PASS (0.99 or more: 38.5% to 0.5% of 11,176 after-hours events; none higher; ordering holds). **Bar 4 FAIL by 0.0016** (outcome Spearman old -0.0170, new -0.0186, interval [-0.0064, +0.0147]); neither ranks the move. 13,490 cut crossings downward, none upward; at 0.9 or more 5,160 to 1,376.
NUC: 419 events matched only "nuclear", 57 would be released. **Bar 2 FAIL:** of 25 sampled, 4 read as safety or military stories (incidents at a flagship plant; two on a three-power summit about nuclear risk; nuclear-powered submarines).

### NUC-b (registered 27 Nov, after the NUC result, before its replay)
**Change.** NUC's hazard list gains: incident, risk, submarine, summit, scrutiny, safety, Putin, Kim Jong, proliferation, disarmament, treaty, navy, defence/defense. Nothing else changes.
**Held-out data:** events from 23 Aug to 22 Oct 2026 only (NUC used 23 Oct to 21 Nov, which chose the new words). **Bars:** the golden lists (now including the four failed headlines as must-keep); and a fresh sample of up to 25 released events (seed 20261128) with none reading as a conflict or safety incident. One attempt: a miss leaves the fix off and ends the work.

### Result of NUC-b (27 Nov 2026, held-out 23 Aug to 22 Oct)
**FAIL.** 495 events matched only "nuclear"; 109 would be released. Of the 25 sampled, line 24 ("Jellyfish force partial shutdown of French nuclear plant") is an operating incident at a nuclear plant. Two more are borderline (an army microreactor contract; a wildfire story that only mentions nuclear). The golden lists pass. By the one-attempt rule `THREAT_CIVIL_NUCLEAR_FIX` stays off and this approach ends: a word list does not separate civil stories from incidents reliably.

## G-AB: calendar-and-volatility ranking against today's score (registered 27 Nov 2026, about 17:15 UTC, on the owner's "Yes, register it"; no forward data has been read)

**Why.** W6: a four-input baseline (B0) ranked candidates better than today's highest anomaly score on 24 Aug to 17 Nov. **Disclosed before registering:** B0's largest weight is NEGATIVE on the stock's long-run residual volatility, and the outcome is measured in units of that volatility, so part of its edge is how the measure is built. Re-measured on the same already-seen days against stocks in the same volatility-and-dollar-volume cell (not a test, it chose this design): B0's top 50 keeps +0.139 (1 session) and +0.245 (5) over random and +0.171 and +0.262 over today's score. The primary outcome below is therefore the MATCHED excess.

**Frozen model.** B0 coefficients fitted once on every row with entry before 18 Nov: `reports/b0-baseline-frozen-27nov.json` (SHA-256 begins 2bb75932b14aba9c). Never refitted. Inputs, in order: report due in the entry or next session (0/1); log(1 + largest absolute earnings surprise attached to the entry session, else 0); log residual daily sd (120-day market model); mean absolute return of the last 5 sessions over that of the last 60. Prediction = intercept + sum of weight x (input - mean) / sd. Feature and candidate code: `scripts/study_wave2.py` as of today (`w6`).

### Stage 1: forward shadow. Nothing live changes.
**Window:** entry sessions from 30 Nov 2026, the first 30 sessions with outcomes (about 13 Jan 2027, plus 5 sessions for the secondary horizon). Events from 28 Nov on. Evaluated ONCE, after the 30th session's outcomes exist; if the pipeline was down, evaluate on what exists only if at least 20 sessions qualify (a session qualifies with at least 200 candidates), else wait.
**Candidates:** every eligible stock-session with at least one S-SEL event row that day (types pooled). **Rankings:** B0 (frozen); today's rule, the highest anomaly score of the stock's rows; random (all candidates' mean). Top 50 a day, ties sharing places.
**Primary outcome:** next-session move in the stock's own units minus the mean of eligible stocks in the same residual-volatility tercile by dollar-volume tercile cell that day.
**Bars (both must hold; Benjamini-Hochberg over the two, q at most 0.05):** (1) B0 minus today's rule, daily top-50 difference: mean at least +0.07 own units, Newey-West t at least 2, same sign in both halves of the window; (2) B0 minus random: the same three conditions.
**Reported without bars:** 5-session version; the same against all eligible stocks; absolute move in percentage points; calendar inputs alone and volatility inputs alone; K equal to that day's admitted stock candidates in `inference_gate_log` when at least 5; the share of gate-admitted stock candidates that sit in B0's top 50; the gate log's refusal rate.
**A miss** ends the proposal. No second form on the same window.

### Stage 2: live comparison. Only if stage 1 passes, and only with the owner's separate approval.
B0 would order stock candidates where selection actually happens (the candidate buffer ahead of the gate), on alternate sessions drawn once from seed 20261127; today's order on the others; same call limits; the approved random 15% runs on both. Outcome: signed beta-adjusted excess return per recorded call, one number per day, B0 sessions minus today's sessions, plus calls made per session. Bar: difference above 0 with t at least 2 after at least 30 sessions of each arm, same sign in both halves. **Power, stated now:** a few dozen calls a day detect only a large difference in direction; a miss will not show there is none. Stage 1 says nothing about direction.
**Practical limit seen at registration:** the gate log held 16 decisions from 27 Nov 11:30 to 16:35 UTC, all admitted (a holiday week). If the gate rarely refuses, reordering the gate changes nothing; stage 2 is defined at the buffer for that reason, and should not start if the log shows no shortage of calls.

## P-A and P-B: forward-price filter and entry lag in the B1 backtest (registered 28 Nov 2026, 03:41 UTC, before any run; offline only)

**Source.** `reports/Frontier bot benchmark and system gaps.md`, section 1.2 (F2, F3) and 2.1. Both read again in the code before registering: `factor_model.design` keeps a test-date name only if its
target (close 21 sessions later against close now) is finite, `score_latest` has no such rule; `book_strategies.simulate` rebalances at the close of the row whose scores it uses, `auto_trader` trades the next
session from 09:40 New York. **Seen before registering:** data coverage only (when tickers' last bars fall, share of flat bars among liquid names, date range of the archived 8-Ks). No score, return or Sharpe of any arm.

**Common (fixed).** Model `lgbm_rank` (B1's), spec `monthly_daily` (horizon 21, every session scored, train every 21, 12 minimum training dates, embargo 21, fold 63), panel `FactorEngine._panel()` cut by
`tradable_subset`, current stored data. One walk-forward, one fit per fold. Each test date is predicted once on the live eligibility rule (eligible and every required feature present) and saved **without** the
forward-price filter; the old backtest's cross-section is the subset with a finite 21-session forward excess return (a tree predicts each row on its own, so these are the predictions the old code makes; the run
checks on every test date that the subset's names and features equal `design`'s, and stops if not). Training rows are unchanged in every arm: a name with no label cannot be trained on.
Book S0 = B1 (`strategy_book`), calendars 0, 5, 10, 15, 2, 7, 12, 17, every calendar and arm on the same decision rows and the same 21-session evaluation blocks. 10 bps a side; short fee 44 bps per 21 sessions
(primary, the S0 convention) and 16.67 bps (2.0% a year, T1) beside it. Net Sharpe as `book_strategies.sharpe`.
**Return matrix.** The stored S0 convention sets a day with no return to 0, which also loses the move across a short hole in the bars. Here a hole of at most 21 sessions is bridged (the first bar after it carries the
move from the last print); after a longer hole or the last print the return is 0, so a held name is closed at its last print (it leaves at the next rebuild, cost charged). The old-convention control is reported too.
**Legs.** A leg's daily figure is its positions' profit, less the cost of its own trades (and, for shorts, the fee), over the day's opening NAV; the two add to the day's return. A leg's block return is the sum of
its days. Leg Sharpe differences do not add up to the total's; leg mean returns do. Legs are not market-hedged.

**P-A arms.** A0: old cross-section (control). A1: live cross-section. A2: A1, and a performance delisting loses a further 30% on the first session after the last print. A3 (bound only, no reading): A2's 30% on every
terminal name. **Terminal:** the last bar is at least 10 sessions before the panel's last session (otherwise treated as late data). **Performance delisting:** terminal and any of: an archived 8-K Item 1.03 of that
ticker from 365 days before to 60 days after the last print; last close under $3; last close under half the highest close of the 252 sessions ending at the last print. Every other terminal name (takeover, merger,
rename, data stop) leaves at the last print. The -30% is a convention from the delisting-return literature, recalled and not re-read.
**P-A reading.** Primary: paired net-Sharpe differences A1 - A0 and A2 - A0, both on the bridged returns, mean over the 8 calendars, with each calendar's figure, the range and the number below 0, long and short legs
separately. If either mean is 0.05 or more in size, every B1 backtest figure has to be restated. Also reported: the same against A0 on the old return convention; names dropped by the old filter per rebuild, split into
terminal-performance, terminal-other and hole, and how many of each enter B1's legs.

**P-B arms.** Same scores, decision row T. E0: trade at close T (control). E1: trade at the open of T+1 (old weights earn close T to that open, new weights that open to close T+1). E2: trade at close T+1. A name with no
bar on the execution day is not entered; a held one keeps its weight if the new target is on the same side, and is otherwise closed at its last print, as the control closes it (wording fixed
03:42 UTC, before any code was written: the first form would have held a delisted name for ever). In E1 a bar with no usable open trades at the previous close (counted). Run on the old cross-section (primary: entry lag alone) and on the live
cross-section (secondary).
**P-B reading.** Descriptive: paired differences E1 - E0 and E2 - E0 as above, long and short legs. A mean of 0.05 or more in size is flagged as one that restating B1 figures must include. No trading change follows.

**Limits stated now.** The eight calendars share nearly all their days, so their spread is not a standard error and no p-value is claimed. The panel holds only the delisted names the stored bars hold, so P-A measures
the filter's effect on this data, not full survivorship. The short leg uses today's borrowable list, which holds no delisted name (filter P-D, not run). The daily open is not a 09:40 price, and a flat 10 bps does not
price the wider spread at the open or the closing auction. One walk-forward on today's stored data, so levels will differ from earlier reports; only the paired differences are the result. These are measurements:
they add no cell to the deflated-Sharpe trial count and adopt nothing.


## M-1: which daily-bar spread estimate is closest to the quoted spread (registered 28 Nov 2026, 04:02 UTC, before any estimate is compared with a quote)

Roadmap rank 14 of the Frontier bot report; owner: "build what's open". Read-only. Seen before registering: the quote coverage counts only (230 names with quotes since 23 Oct; 40 with 5 or more regular-hours days), and the earlier finding that unscaled Corwin-Schultz reads about 3x the IEX quote spread.

**Unit:** a name-day with at least 50 stored regular-hours (09:30-16:00 New York) quotes, for names with 5 or more such days. Weekends and quotes with bid <= 0, ask <= bid or a spread of 5% or more are dropped.
**Target:** the median of (ask - bid) / mid that day. It is the IEX top of book, an upper bound on the consolidated spread, so the test says which estimate tracks IEX, not the true cost.
**Estimators, each on the 21 daily bars strictly before the day (at least 15):** CS (today's `microstructure.corwin_schultz`, the current one); CS-gap (the same after the overnight adjustment: a day whose low is above the previous close is shifted down by that gap, one whose high is below it is shifted up); EDGE (Ardia, Guidotti and Kroencke 2024).
**Missing and zero:** an estimate under 1 bp is set to 1 bp. A unit where any estimator is not computable is dropped for all three and counted; an estimator not computable on more than 10% of units cannot pass.
**Scale:** the system uses CS multiplied by a quote/bar ratio, so every estimator gets one constant, the median of target/estimate. For each half it is fitted on the OTHER half.
**Halves:** units split by date at the median unit's date.
**Bar:** CS-gap or EDGE passes if its median absolute log error after scaling is below scaled CS's in both halves. If both pass, the lower pooled error is named.
**Reported without a bar:** unscaled errors, the fitted constants, the rank correlation with the target across units, and the share of names (5 or more units) on which each beats CS.
**Limits stated now:** units of one name share most of their 21 bars, so there is no p-value; about five weeks and 40 names; the names are the ones chosen for quote streaming, not a random sample. A pass changes nothing live: using a new estimator in the cost record needs its own note.

### Result of M-1 (28 Nov 2026 04:03 UTC; `scripts/run_spread_test.py`, raw output `reports/spread_test_m1.json`)
**Neither passes; Corwin-Schultz stays.** 221 name-days over 31 names (fewer than the 40 seen in the coverage count, because a day needs 50 quotes); split at 2026-11-11; median quoted spread 26.75 bps. Median absolute log error after scaling, first / second half: CS 0.795 / 0.658; CS-gap 0.763 / 0.759; EDGE 0.763 / 0.787. Each candidate was better in the first half and worse in the second. Rank correlation with the quoted spread across name-days: CS 0.31, CS-gap 0.29, EDGE 0.14. None tracks the quote well: after scaling, the typical CS miss is about a factor of 2.0.

### Result of P-A and P-B (29 Nov 2026; run 11:37-12:07 UTC; full report `reports/P-A and P-B results - 29 Nov.md`)

Run as registered. Mean paired net-Sharpe differences over the 8 calendars, 5.3% short fee: A1 - A0 -0.005, A2 - A0 -0.005 (long leg -0.001, short leg +0.000 for both): **under the 0.05 line, so P-A requires no restatement**. E1 - E0 -0.008 (long +0.003, short -0.006), E2 - E0 -0.020 (long +0.008, short -0.018): **neither is flagged**.
**A2 tested nothing beyond A1:** the extra -30% never fell on a held position. 1 of 636 terminal names and 0 of 153 performance delistings are borrowable today; only 2 classifications used an 8-K Item 1.03. A3 applied it to one long position across the 8 calendars. Delisting returns and short-leg survivorship remain untested.
**E1 fills without a usable open:** none on a bar lacking one; 0.001% of the live arm's exits had no bar. **Found after the run:** E1 and E2 have one more rebalance in the evaluation window than E0 on each calendar; by scaling, about 0.004 of E1's difference and 0.003 of E2's is that cost. No reading changes.
**Added before the run, no rule changed:** counts of borrowable terminal names, imposed-loss weights and E1 fills. **Deviation:** another session ran host tests during about 11:34-11:43 and 12:01-12:05 UTC and recreated services, so the no-other-heavy-job condition was not fully met.


## CB: stock price-bar score v2 (registered 5 Dec 2026, before any v2 event count or outcome was computed)

Seen before registering: the current producer's counts, score spread, repeats and its rank correlation with the bar's own move (report
"Anomaly expansion and accuracy - 5 Dec"), and how many stocks have stored SIP minute bars per day. No forward outcome of any bar event.

**Score (one variant, fixed here).** Per stock and bar width (1, 5, 15, 30, 60, 240 min), on the block still forming:
move = |close/open - 1|; usual = median of |c[i]/c[i-1] - 1| over the closes of the last up to 64 completed blocks (at least 20 returns,
else no score), floored at 0.0005; r = move/usual; score = r/(r + 8/3), capped at 0.995. So 0.6 is a move 4 times the usual, 0.7 about
6.2 times, 0.8 10.7 times, 0.9 24 times. Publishing gate unchanged (score >= 0.6 and the existing move and dollar floors). No watch-list,
frequency or cross-domain lift. One event per stock, width and block; another only when the score enters a higher band (0.6, 0.7, 0.8,
0.9). "Significant" means score >= 0.7. Switch `CANDLE_SCORE_V2`, default off. Crypto bars are not touched.

**Replay.** `alpaca_sip` minute bars, regular session only. Names: every stock with a stored bar event 30 Nov to 4 Dec. Long window: sessions
26 Oct to 4 Dec, history built from 12 Oct. Same-days window: 30 Nov to 4 Dec, where each day's v2 names are the names with a stored
current event that day.

**Outcome.** For an event at minute t between 09:30 and 15:00 New York: |price 60 minutes later / price at t - 1|, using the last close at
or before each time. Own units: divided by the stock's median absolute non-overlapping 60-minute regular-session move over the 20 sessions
before that day (at least 60 returns). Control: the mean of the same quantity over all replay names at the same minute in the same cell
(tercile of usual move by tercile of usual dollar volume, both from those 20 sessions; at least 5 names). Excess = outcome - control, in own
units and, separately, in percent. Only the first event per stock, width and block counts, for both scores.

**Bars (all four needed to recommend switching on).**
- Q1 no pile-up: on the long window, under 5% of v2 events share one score (3 places) and under 3% score 0.99 or more.
- Q2 load: on the same-days window, v2 events per distinct stock-width-block are at most 1.5, and v2 events are at most 50% of the stored
  current events (both counted in the 09:30-16:00 session).
- Q3 the score orders size: long window, mean own-units excess of the top third of v2 events by score (within each day) minus the bottom
  third is above 0 with a 95% date-cluster bootstrap interval above 0, and above 0 in each half of the sessions.
- Q4 better than today: same-days window, mean excess of v2 events exceeds that of current events on at least 4 of 5 sessions, in own units
  and also in percent.

**Reported without a bar:** mean excess of each set; the current top-N by score per day (N = v2 count) against v2; results by bar width;
the rank correlation of each score with the excess.

**Limits stated now.** Five same-days sessions; no p-value is claimed for Q4. Replay bars are the consolidated tape, live bars come from a
partial feed, so dollar floors pass more often in replay. Extended hours are left out of replay history. The replay names were watched in
the later window (selection common to events and controls). The outcome is the size of the next move, never its direction. A pass changes
nothing live: the switch stays off until the owner says so.
### Result of CB (6 Dec 2026, run about 04:30 UTC; `scripts/replay_candle_score.py`, 695 names, 50 session dates in the cache, scored 26 Oct to 4 Dec)

**All four bars pass; nothing is switched on.** Parity: the live function and the replay's block builder produced the same 1,346 events on 4 names over 14 sessions, 0 differing.
- Q1: 454,303 v2 events; the most common single score holds 1.75%; none at 0.99 or more. Pass.
- Q2: same days, v2 43,097 against 98,203 current stored (43.9%); v2 1.13 events per stock-width-block against 2.98 now. Pass.
- Q3: top third minus bottom third by score within each session, own-units excess +0.139, interval +0.098 to +0.184 over 29 sessions; halves +0.172 and +0.108; above 0 on 28 of 29. Pass.
- Q4: v2 above current on 4 of 5 sessions in own units (30 Nov to 3 Dec; 4 Dec lower, +0.202 against +0.213) and on 4 of 5 in percent (4 Dec lower, +0.097 against +0.173). Pass.

**Reading it fairly.** Mean excess in own units: v2 +0.291 on the same days against +0.162 for current events (percent +0.163 against +0.111).
The size of the effect is modest, about a sixth of a usual hour's move above the matched control, and the rank correlation of score with excess
across all events is about 0 (+0.008). Q3's gap comes largely from bar width: wider bars score higher and are followed by larger moves (width 240
own +0.42, width 1 +0.15); this was not separated by width and is not tested here. The "current top-N" line in the output is not informative
(N equalled the whole current set). 48,187 long-window and 5,591 same-day v2 events had no outcome (after 15:00, or no matched cell) and are
left out. Five same-days sessions, so no p-value for Q4. Replay uses consolidated bars and regular session only, and four sessions
(26-27 Oct, 2-3 Nov) hold about 150,000 rows against about 240,000 on a normal day, so they are thinner.
**Not done:** a within-width version of Q3, a live trial. The switch stays off until the owner decides; turning it on changes event
counts and scores (and with them correlations and model load) from the next restart of the enrichment service.
