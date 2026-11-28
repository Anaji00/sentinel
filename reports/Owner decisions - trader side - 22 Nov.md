# Owner decisions: trader side (22 November 2026)

Written by the quant-research session. Nothing here is built or live, and no code changed. Every item that touches sizing, caps, the kill switch or execution needs your explicit yes (CLAUDE.md). The account is Alpaca paper only. System-research writes the non-trader side in another file.

## The honest evidence position

- **No strategy cell has passed.** B1's deflated Sharpe (the Sharpe after correcting for how many strategies we tried) is **0.057 against the 0.95 gate**, at trial count 36. The best new cell reached 0.20; S5 sits at 0.095.
- **B1 may still be real but is unproven.** Net Sharpe is 0.15 to 0.30 at the trials' 5.3% a year borrow fee and 0.33 to 0.44 at 2% a year (quoted fees average 0.47%). Confirming a Sharpe of about 0.4 against zero takes 9 to 20 years of track record; a 24-month paper record cannot do it.
- **Noise floor.** Refitting the same model with a different random seed moves mean net Sharpe with a standard deviation of **0.047** (five fits: 0.188 to 0.304 at 5.3%). A single-fit difference below about **0.10** cannot be told from a refit. This is why several earlier "wins" (the flat-bar cell +0.26) and "losses" (denser training -0.09) mean nothing.
- **Selection risk.** Across the stored cells the in-sample best does worse out of sample (PBO, the chance the chosen cell underperforms the median out of sample, averages 0.62). So no trader change below is justified by its backtest edge. The case for each rests on safety, cost measurement or variance reduction.

## Summary of recommendations

| # | Item | Needs approval | Recommendation |
|---|---|---|---|
| 1 | L6 flip-open timing | Yes (execution) | **Yes** |
| 2 | Extra F1 guard (empty held, fills on record) | Yes (trader guard) | **Yes** |
| 3 | G4: shortfall shadow after the send loop | Yes (reorders code near submission) | **Yes, with 1 and 2 in one deploy** |
| 4 | Shortfall gate going live | Yes (execution) | **No for now** |
| 5 | Covariance-aware within-leg weights | Yes (sizing) | **No** |
| 6 | Slippage kill switch | Yes (kill switch) | **Later, designed with the kill switch** |
| 7 | DSR promotion gate | Yes (gate) | **Yes as record-only; blocking later** |
| 8 | Five-seed model live | Yes (model, 5x fit CPU) | **Later** |
| 9 | Drawdown de-gross variant | Yes (kill switch, sizing) | **Later, after one registered trial** |
| 10 | Staggered tranches | Yes (sizing) | **Later (capital)** |
| 11 | Rebuild-day start time and limit offset A/B | Yes (execution) | **Later, after the 30 Nov measurement** |

Items 1 to 3 are cheap safety fixes that leave sizing and B1's picks untouched. Items 4 to 11 are about returns or risk policy and none has met a registered bar.

## 1. L6: flip-open timing

- **What.** When a position flips side (close the long, open the short), `auto_trader._await_fill` gives up silently after 30 seconds and the opening order is sent anyway. If the venue still holds the shares for the unfilled close, it refuses the open (counted as failed). The change returns a flag and skips the open that day.
- **Evidence and quality.** Code reading from the senior review (18 Nov). I have not measured how often it happens, so the benefit is unknown. Cost of the bug is small: a refused order is counted and no worse than skipping.
- **Recommendation: yes.** Condition that changes it: if the failed-flip count from `auto_trade_orders` is zero across the last 20 sessions, defer, because there is nothing to fix.
- **Risk.** A flip is delayed a day, so the position is flat for that day. **Undo.** Revert one function.
- **Registered test.** Unit tests: unfilled close means no open sent and a counted skip; filled close means the open is sent as today. Replay one rebuild day against recorded fills.

## 2. The extra F1 guard

- **What.** F1 (fixed): a failed positions call made the trader think it held nothing and reopen the whole book; it now raises on a non-200 answer. The extra guard also refuses to trade when the positions call succeeds but returns empty while fills are on record for the account.
- **Evidence and quality.** Incident class from the senior review, not a measured rate. It protects against a failure that would double the book, which is the worst one.
- **Recommendation: yes.** Condition that changes it: none needed unless the account is deliberately liquidated, in which case the existing hand-cleared halts apply.
- **Risk.** A false stop if the account is genuinely flat (after a liquidation); the trader then waits for a human. **Undo.** Remove the guard.
- **Registered test.** Held empty with fills on record: no orders and a counted refusal. Genuinely empty, no fills ever: trades as today.

## 3. G4: move the shortfall shadow after the send loop

- **What.** The shortfall shadow is a record-only job inside the trader's run. Moving it after the orders are sent means it cannot delay or break order submission. It reorders code around submission, which is why it was held.
- **Evidence and quality.** From the build list; I have not read this code. The case is structural, not a return claim.
- **Recommendation: yes, in the same deploy as 1 and 2** so the trader is touched once. Condition that changes it: if the shadow has never raised or slowed a run, it can wait.
- **Risk.** A reorder mistake in the send path. **Undo.** Revert the diff.
- **Registered test.** The shadow raising an exception leaves every order sent and the failure counted; the order list is identical with and without the shadow.

## 4. Shortfall gate going live

- **What.** Before an order is built, estimate its cost (half the spread, plus impact, plus a volatility-and-volume term) and veto the name unless the expected edge is at least 1.5 times the cost.
- **Evidence and quality.** Weak. The shadow over 481 ordered names: 37% would be vetoed on bar-estimated spreads, but only 11 of 481 (2%) with live quote spreads, and median cost 12.7 bps. The edge used is a **66 bps whole-book placeholder, not a per-name edge**. The impact coefficients are defaults, not fitted.
- **Recommendation: no for now.** What it needs first: the realised shortfall from the 30 Nov rebuild, a per-name edge, fitted coefficients, and your answer on whether the edge is counted before or after cost. A veto also removes picks from B1 and so changes the book the trials validated.
- **Risk.** Drops names unevenly, mostly illiquid ones, which are part of the short leg's return. **Undo.** Switch the gate off.
- **Registered test.** Replay the 19 Nov calendars with the gate and compare against ungated B1 at the five-seed comparator: keep only if it beats it by 0.10 on at least 6 of 8 calendars.

## 5. Covariance-aware within-leg weights

- **What.** Keep the same picks and the same leg totals but split each leg by a risk model instead of equally, bounded to between half and twice the equal share.
- **Evidence and quality.** Against it. Shrinkage-covariance weights (V3) lost 0.49 Sharpe on 0 of 8 calendars, and inverse-volatility weights (S4) were 0.06 worse at the stored fee: most of the short leg's return sits in its most volatile names. The bounded version is milder but untested.
- **Recommendation: no.** Condition that changes it: a replay that beats equal weight by 0.10 on at least 6 of 8 calendars against the five-seed comparator.
- **Risk.** Shifts return away from where the edge is. **Undo.** Return to equal weights.
- **Registered test.** The replay above, registered before it runs, shadow weights recorded nightly first.

## 6. Slippage kill switch

- **What.** Stop trading if realised slippage runs at 2 times the modelled cost over at least 5 fills.
- **Evidence and quality.** None yet. The modelled cost is uncalibrated, and 5 fills on a $100k account are too few to separate noise from a problem.
- **Recommendation: later.** Today's halts (5% day loss, 15% drawdown, 8% drift) stop new orders and sell nothing, and are cleared by hand. Design this together with a real kill switch, not as a stand-alone input. Condition that changes it: three rebuilds of measured shortfall (from 30 Nov) showing realised cost stable and the model calibrated.
- **Risk.** False triggers halt trading on noise. **Undo.** Remove the input.
- **Registered test.** Replay recorded fills: how many false stops per 100 sessions, and one planted worsening caught within 5 fills.

## 7. DSR promotion gate

- **What.** Require a deflated Sharpe above 0.95 before a challenger replaces the champion, next to the existing rule.
- **Evidence and quality.** The function exists and is tested. Its inputs (strategies tried, variance of their Sharpe ratios) are not recorded yet, so a blocking gate would invent them. **By this same gate B1 itself fails (0.057).**
- **Recommendation: yes as record-only** (log the number beside every promotion decision); **blocking later**, once `n_trials` and per-trial Sharpe series are recorded in every trial result.
- **Risk.** If blocking, it freezes the champion and also blocks genuine improvements. **Undo.** Drop the call.
- **Registered test.** Replay past promotions: the gate would have blocked X of Y; every blocked one must be inspected.

## 8. Five-seed model live

- **What.** Fit five versions of the monthly model with different random seeds and average their rank scores, so a lucky or unlucky single fit matters less.
- **Evidence and quality.** Two independent draws, same size: +0.095 (7 of 8 calendars, q 0.21) and, on a fresh draw (trial 36), **+0.077, 6 of 8, q 0.53: not met** against a bar of +0.094. Against the five-single mean the gain is +0.071. Direction consistent, size 0.07 to 0.10, not significant. Cost: about 5 times the fit CPU on a shared host.
- **Recommendation: later.** Condition that changes it: the pooled ten-seed comparison clears q below 0.10, or you decide that variance reduction is worth the CPU on principle (averaging seeds should not hurt in expectation). The model-switch margin rule applies.
- **Risk.** CPU and memory in the factor-model container. **Undo.** Back to one seed.
- **Registered test.** Third fresh draw of five seeds against the mean of five singles, bar +0.05 on at least 6 of 8 calendars.

## 9. Drawdown de-gross variant

- **What.** After a drawdown threshold, cut gross exposure (for example to 0.5 or 0.75 times) instead of only halting.
- **Evidence and quality.** Simulation: max drawdown -30.0% to -22.8%, worst block -15.0% to -9.5%, Sharpe 0.054 lower (bar -0.05, **missed by 0.004**). A risk gain bought with return. The live 15% halt sits **inside B1's normal drawdown range** (five fits: -22.9% to -25.8%), so it is likely to fire in ordinary operation and then sells nothing.
- **Recommendation: later.** Run one registered 0.5x/0.75x variant first. Your call among freeze, de-gross or review trigger. Condition that changes it: the variant keeps Sharpe within -0.05 and cuts drawdown by 20%.
- **Risk.** Sells low after a drop and misses the rebound. **Undo.** Set the threshold to never.
- **Registered test.** T7 bars as registered (worst block and max drawdown each 20% smaller, Sharpe no worse than -0.05), trial 37.

## 10. Staggered tranches

- **What.** Split the book into overlapping sub-books rebuilt on different days instead of one day in 21.
- **Evidence and quality.** Bar met in simulation: variance across start days 84% lower, Sharpe +0.019. The start date matters a lot: single-book Sharpe ranges from -0.09 to +0.38 across start offsets.
- **Recommendation: later.** At about $100k, 20-name tranches break on whole shares. Condition that changes it: capital large enough that a tranche's positions round cleanly.
- **Risk.** Rounding error, more orders, and the 21-session rebuild rule changes. **Undo.** Back to a single rebuild.
- **Registered test.** Already met in simulation; add a whole-share replay at the actual account size.

## 11. Rebuild-day start time and limit offset A/B

- **What.** Compare today's 09:40 ET start and marketable limit of 0.5% against another start time or tighter offset on a rebuild day.
- **Evidence and quality.** None yet. The trials assume 10 bps a side; the live cost is unmeasured. `scripts/record_shortfall.py` is built and will record the 30 Nov rebuild against prior close, the 09:40 and 10:30 prices and VWAP.
- **Recommendation: later**, after at least three rebuilds are measured (rebuilds are 21 sessions apart, so this is about two months). Condition that changes it: a measured shortfall well above 10 bps a side.
- **Risk.** A live paper-money experiment on rare days; one bad rebuild day is a large share of the sample. **Undo.** Restore the setting.
- **Registered test (proposed).** Paired shortfall across at least 3 rebuilds, change only if mean shortfall is at least 10 bps lower.

## Not verified

I have not run any trial for this brief. I read the code for items 1 and 3 only through the senior review and build list, not the source. Items 4 and 6 rely on the Phase 5 design shadow numbers. All trial figures are from `reports/Quant trial results - 19 Nov.md`.
