# Decision: 100% buys, 40% shorts in the practice account (1 December 2026)

**Owner's decision**, made after the buy-side study (`Buy side study results - 1 Dec.md`): "Build 100/40". Paper account only.

## What changed

- Two new settings, `AUTO_TRADE_LONG_FRACTION` and `AUTO_TRADE_SHORT_FRACTION`. Set to 1.0 and 0.4. Unset, each is the old equal size. If either
  is unusable, both go back to the equal size and the event is counted.
- `balance_legs` now keeps the designed short-to-long ratio. Before, it trimmed the larger side to match the smaller, which would have undone this.
  At a ratio of 1 it behaves as before. The 25% limit on one run's cut is unchanged.
- The order replay, the exposure report and the borrow-cost estimate use the same two sizes.
- **Unchanged:** which stocks are picked (B1), the 3% cap per stock, the 1% volume cap, vetoes, alert weights, and every stop and its limit.
- Research records that compare books at 50/50 (including the F5 daily record and its B1 comparison) stay at 50/50.

## What to expect

By the study's own rule this is **not** shown to be better than 50/50. It earned more in the replay mainly by holding more of a rising market.

| Replay, 2018 to November 2026 | 50 / 50 | 100 / 40 |
|---|---|---|
| Yearly return | +2.5% | +11.9% |
| Largest fall | -21.0% | -28.7% |
| Beta to SPY (fitted) | -0.01 | +0.72 |
| Return left after SPY (t) | +3.0% (0.9) | +2.0% (0.4) |

## The stops will fire more often

Counted after the decision, on the same replay (not part of the registered study). Each firing is counted once and then treated as cleared.

| Stop, firings per 10 years | 50 / 50 | 100 / 40 |
|---|---|---|
| One day's loss beyond 5% | 0.0 | 6.5 |
| Fall of 15% from the peak | 1.9 | 7.3 |
| Trailing the benchmark by 8% over 21 sessions | 1.8 | 7.4 |
| Worst single day in the replay | -3.6% | -9.2% |

The three counts overlap, so they cannot be added. A stop halts all new orders until cleared by hand and sells nothing, so a halted account keeps
holding the 100/40 book. The limits were not changed with the sizes; the owner changed them afterwards (last section).

- The drift stop compares with the book's net dollar exposure (about 0.6), a little under the fitted beta (0.72).
- For 21 sessions after the switch it compares days earned at 50/50 with a 0.6 benchmark. That makes it stricter if SPY rises and looser if it falls.
- The exposure report will now flag the market line: a 5% fall in SPY is more than its 1% limit.

## Preview before turning on

Planning only, nothing sent, from the 27 November scores and a $100,493 account: target $97,564 long and $39,026 short (the shortfall from 100/40
is what the per-order volume cap and share rounding leave out), 183 names, largest 1.1%, 305 orders worth about $185,000, none left without a
position. The same book at 50/50 would have been 298 orders worth about $144,000. Real orders will differ: the monthly reshuffle uses the newest
scores.

## To undo

Remove the two lines from `.env` and run `bash scripts/redeploy.sh auto-trader` outside weekdays 14:00-21:15 UTC. The next session's orders then
move the book back to equal sides.

## Other limits, shown 1 December at the owner's request

Chosen after seeing the replay, so this describes the past and is not a test. Firings per 10 years at 100/40; a firing is counted once and then
treated as cleared. In the sets, one halt is counted once even if two limits are crossed. The replay checks once a day at the close; the trader
checks at its morning run. It does not show whether halting would have helped.

| One limit alone | Firings |
|---|---|
| Day loss 5 / 6 / 7 / 8 / 10% | 6.5 / 3.3 / 1.3 / 0.6 / 0.0 |
| Fall from peak 15 / 18 / 20 / 25 / 30% | 7.3 / 4.5 / 3.4 / 1.6 / 0.3 |
| Trailing over 21 sessions 8 / 10 / 12 / 15% | 7.4 / 4.2 / 1.3 / 0.6 |

| Set (day / fall / trailing) | Any stop, per 10 years |
|---|---|
| 50/50 at today's 5 / 15 / 8 (for comparison) | 3.4 |
| 100/40 at 5 / 15 / 8 | 18.0 |
| 100/40 at 6 / 20 / 10 (chosen) | 9.4 |
| 100/40 at 7 / 20 / 12 | 5.5 |
| 100/40 at 7 / 25 / 12 | 3.3 |
| 100/40 at 8 / 30 / 15 | 1.5 |

Days worse than -3%: 0.1 a year at 50/50, 3.6 a year at 100/40. The 1-in-100 day: -1.6% against -3.3%.

## Limits chosen: 6 / 20 / 10 (owner, 1 December, "Use 6/20/10")

Set in `.env` and read by the restarted trader at 01:52 UTC, with no halt active: `AUTO_TRADE_MAX_DAY_LOSS=0.06`, `AUTO_TRADE_MAX_DRAWDOWN=0.20`,
`AUTO_TRADE_MAX_UNDERPERF_21=0.10`. The code defaults (0.05, 0.15, 0.08) are unchanged. Against the recorded peak of $103,047, the drawdown stop
now fires below about $82,400. The failed-orders stop (25% of a day's orders) and the realised-cost stop are unchanged. To undo: set the first two
back to 0.05 and 0.15, remove the third, and restart the trader outside weekdays 14:00-21:15 UTC.
