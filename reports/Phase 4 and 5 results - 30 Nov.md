# Phase 4 and 5 results, 30 November 2026

**In one line: no challenger earned promotion. Live B1 is unchanged.**

Rules were written before each run (`Phase 4 pre-registration - 30 Nov.md`, `Phase 5 pre-registration - 30 Nov.md`). Everything here is a replay of
past prices; nothing placed an order.

## Phase 4: challengers against current B1

Eight rebalance calendars, 101 blocks of 21 sessions, 10 bps a side, short fee charged daily. The new simulator reproduced the existing one for
current B1 to ten decimal places on every calendar before any other row was read.

| Row | Net Sharpe | vs B1 | Calendars ahead | Turnover per 21 sessions | Change | Max drawdown | Bootstrap lower bound | Supports promotion |
|---|---|---|---|---|---|---|---|---|
| B0 current B1 | 0.344 | | | 1.41x | | -21.0% | | |
| T1 four weekly tranches | 0.309 | -0.035 | 2 of 8 | 1.48x | +5% | -16.8% | -0.00115 | no |
| T2 rank buffer | 0.413 | +0.070 | 6 of 8 | 1.03x | -27% | -16.7% | -0.00053 | no |
| T3 tracking-error buffer * | 0.392 | +0.048 | 7 of 8 | 1.14x | -19% | -19.3% | -0.00026 | no |
| T4 marginal-score deadband * | 0.451 | +0.107 | 6 of 8 | 0.96x | -32% | -32.7% | -0.00124 | no |
| T5 T1-T4 combined * | 0.701 | +0.358 | 8 of 8 | 0.57x | -60% | -19.6% | -0.00044 | no |
| C1 MENS + clustered weights, neutralized | 0.196 | -0.147 | 1 of 8 | 1.60x | +14% | -22.1% | -0.00530 | no |
| R1 spread-volatility scaling | 0.332 | -0.011 | 3 of 8 | 1.22x | -13% | -17.1% | -0.00233 | no |
| R2 jump-model regime scaling | 0.371 | +0.028 | 5 of 8 | 1.35x | -4% | -19.8% | -0.00030 | no |
| A1 crowded-short cut | 0.381 | +0.038 | 8 of 8 | 1.37x | -2% | -20.2% | -0.00012 | no |

### * T3, T4 and T5 are not the same kind of book: do not read them as B1 traded less

Looked at **after** the table, to explain it (calendar 0, not part of the registration):

| Row | Held long | Held short | Names long / short | Annual return | Annual volatility |
|---|---|---|---|---|---|
| B0 | 0.50 | 0.50 | 87 / 73 | 3.2% | 9.4% |
| T2 | 0.50 | 0.50 | 114 / 88 | 3.3% | 8.8% |
| T3 | 0.50 | 0.50 | 400 / 341 | 3.3% | 8.9% |
| T4 | 0.87 | 0.78 | 145 / 109 | 5.8% | 11.5% |
| T5 | 0.88 | 0.70 | 547 / 440 | 6.3% | 8.9% |

- T4 and T5 hold about **1.6 times B1's gross** and lean **net long** (+9% and +18% of the account). The deadband blocks exits, and my
  implementation never scales a leg back to 0.5. Their extra return can come from borrowing more and from owning the market, not from better
  picking or cheaper trading.
- T3 and T5 hold **700 to 1,000 names** against B1's 160: partial trades leave many small positions that never close.
- T5's "turnover relief: yes" in the raw output should therefore be ignored. It is also the combination the brief expected to win, so the temptation
  to accept it is the reason to write this down.
- A fair re-test would hold each leg at 0.5 and drop positions below a minimum size. That is a **new trial**, to be registered before it is run; it
  was not done here.

### The fair repeat (same day, about 15:20 UTC)

Rules written first (`Phase 4 fair repeat pre-registration - 30 Nov.md`), after the first results had been seen. The same three ideas, with each
side held to 0.50 at every trading session, crumbs closed and at most twice B1's names. All three pass the comparability check (0.50 / 0.50 held).

| Row | Net Sharpe | vs B1 | Calendars ahead | Turnover | Change | Max drawdown | Bootstrap lower bound (99.58%) | Supports promotion | Turnover relief |
|---|---|---|---|---|---|---|---|---|---|
| B0 current B1 | 0.344 | | | 1.41x | | -21.0% | | | |
| F3 trade only part of each change | 0.374 | +0.030 | 6 of 8 | 1.19x | -16% | -20.4% | -0.00028 | no | no |
| F4 skip trades not worth their cost | 0.424 | +0.080 | 5 of 8 | 0.83x | -41% | -16.6% | -0.00123 | no | **yes** |
| F5 all four together | 0.561 | +0.217 | 8 of 8 | 0.61x | -57% | -15.1% | -0.00162 | **no** | **yes** |

- **F5 does not earn promotion.** It meets three of the four bars (Sharpe up 0.217, ahead on all 8 calendars, smaller drawdown) and fails the
  chance test: the bootstrap cannot rule out that its monthly returns are no better than B1's.
- **F4 and F5 meet the turnover-relief bar:** much less trading without a worse result in this replay. Relief is not evidence of higher return.
- Against the unfair first run, F5's Sharpe fell from 0.70 to 0.56: part of the first figure came with the extra size. F4's drawdown went from
  -32.7% to -16.6%.
- Not a blind test, one history, one flat cost. Anything here needs new data: a forward record of F5 does not exist yet (the daily ledger records
  the unlimited T rows).

### What can be said

- **T2, the rank buffer,** is the cleanest turnover result: same size book, 27% less trading, 0.07 higher Sharpe, smaller drawdown. It misses both
  bars (0.10 for promotion; 30% less trading for relief) and its bootstrap lower bound is below zero.
- **T1** repeats the earlier S7 result: staggering did not raise Sharpe. It lowered drawdown.
- **C1** was worse on 7 of 8 calendars.
- **A1** was ahead on all 8 calendars but by only 0.038, and does not clear the bar. Earlier S10 and the tradable-names crowding test also failed.
- Even B1 itself is weak here: Sharpe 0.34.

### Readings that are not trading rules

- **Conformal band:** realised coverage 89.9% against a 90% target. The band does what it says.
- **Dissimilarity flag:** raised on **60% of sessions**. A flag that is on most days carries little information, so "today is unusual" from it
  (including the 27 November ledger row, 3.6) should not be acted on. The threshold of 2 does not suit this market-state summary.

## Phase 5, R1: a ranker trained directly on rank IC

103 monthly holdings, top against bottom tenth, 10 bps a side, no borrow fee. **These Sharpe figures are not comparable with B1's above**: different
book, no short fee.

| Model | Net Sharpe | Mean rank IC | First half | Second half |
|---|---|---|---|---|
| ridge | 0.93 | 0.0176 | 0.04 | 2.01 |
| current monthly (lgbm_rank) | 1.70 | 0.0333 | 0.99 | 2.44 |
| rank-IC challenger | 1.53 | 0.0319 | 0.69 | 2.36 |

**Does not support replacing the current model:** lower Sharpe, lower rank IC, behind in both halves; bootstrap lower bound -0.0032.

## Other Phase 5 checks

- **Hierarchical hit rates** (already built) ranked held-out results **slightly worse** than the current method: 0.179 against 0.204 over 132 cells.
- **Options classifier:** not trained. 17 stored sessions against the 60 required, and the new fields start empty.
- **Interaction terms on triple-barrier labels:** not fitted; not enough graded days. Nothing builds the labels automatically yet.

## Feature history stored (for later trials; no live model reads it)

About 20 million rows, 3.3 GB. Price and fundamental features run 2017 to 27 November 2026. Shorter histories: borrow-fee features from 30 October;
buyback blackout from 9 October; session-window returns from 21 August; ETF features from July 2024; 13F changes from November 2024;
peer momentum from February 2024 (161 companies); 10b5-1 flags 68 companies so far (filings are still being read).

## Faults found in the run, and fixed

- **The first replay crashed** after its first stage: two separate event loops sharing one database pool. Now one loop, with a test.
- **It would not have finished before trading:** the covariance estimate decomposed matrices of over 1,000 names the long way. Past 250 names it now
  uses an equivalent short route (agreement about 1e-9); at or below 250 the code path is unchanged. The final run was on the host from the saved
  inputs.
- **A second copy of the overnight job had survived** an attempt to stop it. It ran the Rank-IC test (result above) while the visible copy reported
  a container-name conflict. The backfills in the visible copy completed with exit 0.

## Limits

As registered: many vanished companies are missing from history; today's borrowable list is used for all dates; the eight calendars share most days;
one flat trading cost.
