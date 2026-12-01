# Phase 5 challengers: pre-registration

Written 30 November 2026, about 04:05 UTC, **before any of these was run on any data**. Everything here is a replay or a record; nothing sizes,
blocks or places an order, and no live model is replaced. Adoption is the owner's decision.

## R1. A tree ranker trained directly on rank IC

- **Challenger:** LightGBM with a custom pairwise objective weighted by the change in Spearman rank IC from swapping two names,
  `12 x (rank_hat_j - rank_hat_i) x (y_i - y_j) / (n (n^2 - 1))`. Fixed: 200 trees, learning rate 0.05, 31 leaves, at least 200 rows a leaf,
  sigma 1, 30 sampled partners per name per date, seed 7. No setting is tuned.
- **Comparators:** the project's ridge model, and the current monthly model (`lgbm_rank`), through the same code.
- **Data:** the monthly walk-forward's own folds, purge and embargo; each test date scored on the live eligibility rule.
- **Measure:** equal-weight top tenth long and bottom tenth short, each leg 0.5, held 21 sessions from every 21st scored date, 10 bps a side on
  traded weight; net Sharpe of those 21-session returns, and mean rank IC. Short borrow fees are left out of all three alike.
- **Supports replacing the current model only if** the challenger's net Sharpe is at least 0.10 above the current model's, its mean rank IC is not
  lower, it is ahead in both halves of the test period, and a paired moving-block bootstrap (6-month blocks, 10,000 draws, seed 7) of the monthly
  return differences has a one-sided 97.5% lower bound above zero. One challenger against the current model: one test.
- **Known limits:** as for every earlier backtest here (missing vanished companies). A 21-session sampling on one calendar; if it passes, it is
  re-run on the eight calendars before anything is discussed.

## R2. Options-surface classifier (not run now)

A gradient-boosted classifier of the next 5 sessions' return and of a crash (a 5-session fall beyond two of the stock's own 5-session standard
deviations) from the options-surface features, with positive net gamma routed to reversion and negative to continuation. **It is not trained
until there are at least 60 distinct sessions of the new features and 5,000 labelled rows**; the stored surface history is too short and the new
fields start empty. Its bar will be written when the history exists, before it is first trained.

## R3. Interaction terms on triple-barrier labels (not run now)

Labels: first touch of +2 or -2 daily standard deviations (scaled by the square root of the holding days) within 10 sessions, else the sign at
10 sessions. A logistic model of the label on the four interaction terms is fitted only with at least 500 labelled rows over 30 distinct dates.

## Recorded, with no pass rule

Transfer-entropy and lead-lag scores beside peer correlations; commodity links in the shock ledger; strategy-family weights updated from graded
term returns; the new option fields.
