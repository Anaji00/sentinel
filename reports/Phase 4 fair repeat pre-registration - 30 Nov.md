# Phase 4 fair repeat: pre-registration

Written 30 November 2026, **before the repeat was run**, and approved by the owner. It follows the first Phase 4 run, whose T3, T4 and T5 rows were
not comparable with B1: their buffers never scaled the legs back, so they carried up to 1.6 times B1's gross, leaned net long and held 700 to
1,000 names (`Phase 4 and 5 results - 30 Nov.md`). **Those first results have been seen**, so this is not a blind test: a pass here would still need new
data before it meant anything. Replay only; live B1 does not change.

## Rows

| Row | Rule (unchanged from the first run) |
|---|---|
| F3 | tracking-error buffer (T3) |
| F4 | marginal-score deadband (T4) |
| F5 | all four together (T5) |

No setting of the four ideas is changed or tuned.

## Limits added to each, applied to the target on every session on which the version trades

In this order, each side (long, short) separately, against current B1's book computed for the same session:

1. **No leftovers:** a position smaller than one tenth of B1's usual position that day (0.50 / B1's number of names on that side) is closed.
2. **Similar breadth:** at most twice B1's number of names on that side; the largest positions are kept.
3. **Same size:** the side is scaled to exactly 0.50 of the account.
4. If the first two steps leave a side with no position, that side takes B1's own for the session.

Between trading sessions positions drift with prices, as B1's do; nothing is rescaled on a day without trades. (In plain words I had said
"returned to 50% after every trading day": this is what it means here, every day the version trades.) The trades the limits cause pay the same
10 bps as any other.

## Data, accounting and bars

Same saved walk-forward scores, eight calendars, 101 blocks, costs and short fee as the first run, with current B1 checked against the existing
simulator on every calendar first.

A row **supports** a promotion discussion only if all hold:

1. mean net Sharpe at least **0.10** above B1's;
2. above B1 on at least **7 of 8** calendars;
3. mean maximum drawdown no worse than B1's by more than 1 point;
4. the paired block bootstrap's lower bound is above zero at **99.58%** one-sided (0.05 / 12: the nine rows of the first run and these three).

Separately, **turnover relief:** at least 30% less turnover than B1, Sharpe no more than 0.02 below, drawdown no more than 1 point worse.

**Comparability is checked and reported first:** on every calendar, mean gross held on each side within 0.45 to 0.55 over all sessions, and never
more than twice B1's names on a side at a trading session. A row that fails this is reported as not comparable, whatever its Sharpe.

## Forward record of F5 (added 30 November, after the repeat, before any forward row; owner: "record it")

Ledger kind `fair_combined`, one row per completed session, record only. It holds F5's weights, live B1's stored weights and what F5 would have
traded that day. Differences from the replay: weights are targets and their drift with prices between rows is not tracked; B1 here is the live
stored book (monthly), and the limits are measured against B1 as selected from that day's scores, as in the replay.

**How it will be judged, fixed now.** Each row's weights earn the next session's close-to-close returns; both books pay 10 bps on every change in
recorded weights (B1 when its stored book changes) and the same short fee. A day with a missing row or price is left out of both books.
- **At 60 sessions:** a description only (return, volatility, turnover, largest fall, side sizes). Sixty days cannot separate two Sharpe ratios.
- **At 126 sessions, one reading:** F5 supports a promotion discussion only if its turnover is at least 30% lower than B1's, its net return over
  the period is not lower, its largest fall is no worse by more than 1 point, and each side stayed between 0.45 and 0.55 on every row. This tests
  whether trading less held up; it still cannot prove a higher Sharpe. Promotion stays the owner's decision.
The grading script is not written yet; the rules above are what it must implement.
