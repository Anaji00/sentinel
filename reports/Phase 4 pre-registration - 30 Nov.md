# Phase 4 challengers: pre-registration

Written 30 November 2026, about 02:00 UTC, **before any of these challengers was run on any data**. Nothing here changes live B1: each challenger is
a replay and a record-only forward ledger. Promotion is the owner's decision.

## Data and accounting (the same for every row)

- Scores: one walk-forward of B1's monthly model (`lgbm_rank`), scored on the live eligibility rule, as built by `scripts/research_pa_pb.py`.
- Eight rebalance calendars (offsets 0, 5, 10, 15, 2, 7, 12, 17), evaluated in 21-session blocks over the same sessions for every row.
- Trades at the decision session's close. Cost 10 bps per side on every unit traded; the book simulator's short fee, charged daily.
- Net Sharpe from the 21-session block returns (`book_strategies.sharpe`); turnover is traded notional per block as a multiple of NAV; maximum
  drawdown is from the daily NAV.
- The baseline B0 is current single-cliff B1. A check requires the new simulator to reproduce the existing one for B0 before any row is read.

## Challengers and their fixed settings

| Row | What changes from B0 | Fixed settings |
|---|---|---|
| T1 tranches | 4 cohorts, 25% of capital each | cohort starts 0, 5, 10 and 16 sessions after the calendar's; each held 21 sessions |
| T2 rank buffer | entry as B0, longer holding | long enter [90th, 99th), keep while at or above the 80th; short enter at or below the 10th and borrowable, keep while at or below the 20th |
| T3 tracking-error buffer | trade part of the way | buffer 1.25% a year; scale = max((TE - buffer) / TE, 0); covariance: the MENS estimate below |
| T4 KKT deadband | trade a name only if its marginal score favours the trade | expected 21-session return = 0.03 x stock vol x rank z-score; lambda 1; kappa 1; cost 10 bps |
| T5 combined | T1 + T2 + T3 + T4 | as above |
| C1 MENS + NCO | within-leg weights only; same names | 126 sessions; normal-score ranks, analytical nonlinear shrinkage; long leg clustered on residual (first component removed) angular distance, average linkage; clusters = max(2, min(10, round(sqrt(n / 2)))); net beta within 0.05; net weight of each SIC sector within 0.05 |
| R1 spread-vol scaling | gross scaled each session when the book rebalances | min(1, target / 21-session spread vol); target = median of the baseline spread's own 21-session vol over all earlier sessions (at least 252) |
| R2 jump-model regime | gross halved in the stressed state | 2 states; features: SPY 21-session return, SPY 21-session vol, HYG less LQD 21-session return; standardized on past data; jump penalty 50; refit every 21 sessions on past data only; stressed = the state with the higher vol centre |
| A1 asymmetric crowding | short-leg names with high days-to-cover at half weight | days-to-cover above the 80th percentile of that day's scored names, from FINRA short interest published by that day (settlement date + 12 days); momentum longs untouched |

Not trading rules, so reported only: the standardized adaptive conformal interval on B0's daily spread (target coverage 90%, gamma 0.005), as
realised coverage; the dissimilarity index, as the share of sessions flagged (DI above 2).

If A1's short-interest history is too short to cover at least 36 blocks on every calendar, A1 is reported as not testable, not as a result.

## What would support promotion

Nine rows are tried, so one looking good by chance is likely. A row **supports** a promotion discussion only if all hold:

1. mean net Sharpe over the 8 calendars is higher than B0's by at least **0.10**;
2. the difference is above zero on at least **7 of 8** calendars;
3. maximum drawdown (mean over calendars) is no worse than B0's by more than 1 point;
4. a paired moving-block bootstrap of the block-return differences (calendar-averaged, 6-block blocks, 10,000 draws, seed 7) has a lower bound
   above zero at 99.44% one-sided (0.05 / 9).

For the turnover rows T1-T5 only, a second, separate reading: **turnover relief** = turnover at least 30% lower than B0, mean net Sharpe no more
than 0.02 below B0, and drawdown no more than 1 point worse. Relief says the trade saving does not cost return in this replay; it is not evidence
of higher return.

Even a row that passes is not promoted by this replay. It would need at least 60 sessions in its forward shadow ledger and the owner's yes.

## Known limits, stated before the run

- History is the same as every earlier B1 backtest: many vanished companies are missing, and today's borrowable list is used for all dates (P-A
  measured one of these effects as small).
- The 8 calendars share most days; they are not 8 independent tests.
- One flat trading cost: it cannot show the saving from smaller orders (impact), only from trading less.

## Added before any run (same day): earlier results, and two details

Already known from this project's own trials (`Book strategy trials - 13 Nov.md`, and the days-to-cover amendment of 13 November), so these are
not first tries and a pass here would sit against them:

- **S7, four staggered tranches:** mean Sharpe +0.011 against B0, ahead on 5 of 8 calendars; did not pass. T1 here uses almost the same stagger.
- **S10, drop shorts above 8 days to cover:** +0.013, 6 of 8; did not pass. A crowding test restricted to tradable names found no effect
  (+41 bps, t +0.21), and no crowding filter became a candidate. The Phase 4 brief's figure of 1.65x-1.84x higher crash risk for such shorts was
  not measured on this book.

Details that the table above left open:

- R1 and R2 change the gross **at the book's rebalance sessions only**, using information up to that session's close; they do not trade between.
- In T5 the order is: each cohort selects with the rank buffer; the cohorts are netted; the marginal-score deadband is applied to the netted
  trade; then the tracking-error buffer. T3 to T5 use only names with a full 126-session window for the covariance; any other name trades in full.
