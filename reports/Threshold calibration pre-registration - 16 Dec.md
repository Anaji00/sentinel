# Threshold calibration: pre-registration, 16 December 2026

Written before any code change. On 16 December 2026 the owner said "Fix it, pre-register first" about the correlator's threshold calibration (`services/reasoning/calibration_harness.py`).

## What is wrong

- Every 30 minutes the correlator runs the calibration. Its query joins the 500 newest graded scenarios to their correlations and then to the trigger event in `events`, with no time bound. The query runs past the pool's 60-second limit and is cancelled. That happened all 7 times it ran on 16 December before 19:33 UTC.
- The failure is logged as `DB calibration fetch failed: ` with an empty message and is not counted. The harness then reports "no empirical outcome history" and writes the default thresholds. That breaks the project rule that failures are counted, never silent. It also ties up a database connection for a minute every half hour.
- Nothing writes the Redis list `sentinel:calibration:outcomes_history` that the harness reads first, so every run falls through to the database.

## Dry run on real outcomes (read-only, 16 December)

A two-step fetch was used: scenarios and their correlations first (0.03 s), then the trigger events by id with a fixed time window (0.85 s). The results:

- 500 outcomes (scenarios created 21 September to 15 December): 83 confirmed, 417 denied, a 16.6% base rate. All 500 have a similarity (the correlation's confidence); 486 have their trigger event's anomaly score.
- The harness's 5 × 5 grid (anomaly cut × similarity cut):

| z \ similarity | 0.65 | 0.70 | 0.72 | 0.75 | 0.80 |
|---|---|---|---|---|---|
| 1.00 | P 0.17, R 0.35, F1 0.225 | 0.223 | 0.224 | 0.231 | 0.226 |
| 1.25 | 0.227 | 0.223 | 0.224 | 0.231 | 0.226 |
| 1.50 | 0.226 | 0.218 | 0.218 | 0.225 | 0.219 |
| 1.75 | **0.231** | 0.221 | 0.221 | 0.227 | 0.220 |
| 2.00 | 0.187 | 0.182 | 0.182 | 0.188 | 0.176 |

- Precision is 0.16 to 0.18 in every cell, which is the base rate. No cell separates confirmed from denied scenarios.
- The best F1 (0.231) is below the F1 of calling every scenario confirmed (0.285).
- Confirmed and denied scenarios have the same similarity distribution: median 0.479 for both, upper quartile 0.90 for both. The anomaly score medians are 0.71 for confirmed and 0.75 for denied.
- The two halves disagree. The newest 250 (70 confirmed) pick z 1.75 and similarity 0.65. The oldest 250 (13 confirmed) find no cell with any F1.
- If the query simply worked, the harness would pick similarity 0.65 and set the discovery engine's minimum correlation to 0.59, down from 0.65. That loosening is the same one a past fix removed (comment in `evaluate_threshold_combination`). It would let more statistical price-pair links through to graph proposals on no evidence.
- A separate concern, not changed here: the calibrated value is a scenario-level similarity cut multiplied by 0.9 and used as a Pearson correlation cutoff for price pairs. Those are different quantities. The other discovery thresholds (p-value, Granger F, Hawkes ratio, cointegration) are never calibrated; they are always the defaults.

The number of discovery proposals that would change at 0.59 was not measured, because the guard below keeps 0.65.

## Changes

1. **The fetch is two steps with a time bound.** Scenarios and correlations come first. Then trigger events are looked up by id, with `occurred_at` between 7 days before the earliest correlation and 1 hour after the latest (the longest lag in the dry run was 66 minutes). A scenario whose trigger event is not found keeps the existing stand-in anomaly score of 0.5.
2. **A failed fetch is counted** with `swallowed("reasoning.calibration.fetch", ...)`. The status written to Redis says `fetch_failed`, not "no history".
3. **A guard before any calibrated value is used.** The calibrated thresholds are written only if both of these hold:
   - the best cell's F1 is at least 0.05 above the F1 of calling every scoreable outcome confirmed;
   - the newest half and the oldest half of the outcomes choose the same cell.

   Otherwise the defaults are written with `calibration_status` set to `no_lift_over_base_rate` or `unstable_across_halves`, along with the best F1, the baseline F1 and the sample count, so the reason can be read. On today's data the guard keeps the defaults (0.231 against 0.285).

No threshold changes today. Discovery keeps min correlation 0.65, p-value 0.05, Granger F 3.84 and Hawkes ratio 0.25.

## Pass marks

Judged after 2 days of the correlator running (about 96 runs). Host-off time is not counted.

1. **The fetch finishes.** No `reasoning.calibration.fetch` failures, and no run takes longer than 5 seconds to fetch.
2. **The status is honest.** Every run logs one of `measured`, `no_lift_over_base_rate`, `unstable_across_halves`, `no_separating_threshold` or `fetch_failed`. None says "no empirical outcome history" while graded scenarios exist.
3. **No loosening without evidence.** `min_correlation_coef` in Redis stays 0.65 unless a run logs `measured`. If one does, the cell, F1 and baseline are reported to the owner before the value is relied on, and the discovery proposal count for the next 24 hours is compared with the previous 24 hours.

If pass mark 1 fails, the fetch is fixed again. Pass marks 2 and 3 fail only through a bug, and a bug is fixed, not re-judged.

## Not in scope

- Whether a scenario-level similarity should set a Pearson cutoff at all. That needs its own test and the owner's yes.
- Calibrating the other discovery thresholds.
- Writing `sentinel:calibration:outcomes_history`.
