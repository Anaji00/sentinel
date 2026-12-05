# Applying the steady-beta rule (H2): plan (5 December 2026)

**Status: a plan only. Nothing is built or changed.** Every step that touches sizing, the stops or the trader needs your explicit yes (paper account).
Evidence: `Theory tests results - 5 Dec.md`.

## What it would do
At each monthly rebuild, keep buys at 100% and set the short side so the book's estimated market sensitivity (beta) is 0.6:
`short = (buys' average beta - 0.6) / shorts' average beta`, held between 20% and 80%. Betas use the 126 sessions up to the rebuild. The size is then
fixed until the next rebuild.

## What it would do today: nothing
On the current book (rebuilt 1 December) the rule gives a short side of **40.2%** (buys' beta 1.08, shorts' 1.18), against the 40% you run.
At the 4 December close it gives 39.8%. It would first matter at the **next rebuild, around the turn of the year**. There is no cost to waiting until then.
For comparison, the 29 October picks (buys 1.66, shorts 1.10 as measured on 1 December) would have asked for about 96% and been held at the 80% limit.

## The case for and against
- **For:** in replay, Sharpe 0.83 against 0.69, largest fall -26.6% against -31.6%, fewer stop firings, and better than a fixed short of the same average
  size on 8 of 8 rebuild schedules.
- **Against:** all of the extra return after the market came from the first half of the history, none from the second. The history has carried about 40
  earlier tests. Borrow for a bigger short, margin interest and whole shares were not modelled. Total positions can reach 1.8 times the account.

## My recommendation
**Build it switched off now; decide at the next rebuild whether to switch it on; do not switch it on without the conditions below.**
If you prefer the strictest reading of the evidence, wait for the forward record's single reading (about June 2027) and build nothing until then.

## Changes needed

| # | Change | Where | Needs your yes |
|---|---|---|---|
| 1 | Pure function: short size from the picks' betas, with the limits | `shared/utils/auto_trade.py`, tests | sizing |
| 2 | At a rebuild, compute it once and store it in the book (`short_size`, both betas, names without enough history) | `services/agents/auto_trader.py` (`_book`, `_commit_book`) | sizing |
| 3 | Switch `AUTO_TRADE_BETA_TARGET` (unset = exactly today's behaviour); when set, sizes and the leg-balance ratio come from the stored book | `auto_trader.py` (`side_fractions`, `target_weights`, `balance_legs`) | sizing |
| 4 | **The trailing stop's benchmark.** It now uses net dollars held (long minus short). Under this rule net dollars would swing from 20% to 80% while beta stays near 0.6, so the stop would misread the market. Use the beta target (0.6) instead when the switch is on | `auto_trader.run_once`, `auto_trade.benchmark_series` callers | **stop logic** |
| 5 | Readers of the fixed sizes read the book's size instead | `exposure_lens_job.py`, `shadow_ledger.py`, `order_replay.py`, `routes/portfolio.py` (the fixed 0.6x line), dashboard wording | no (display and records) |
| 6 | If a beta cannot be computed (missing SPY, too few names measured): use the configured 40%, never a larger short, and count it | step 2 | included in 1-3 |

Unchanged: which stocks are picked, buys at 100%, the 3% per-name and 1% volume caps, vetoes, loss limits 6 / 20 / 10.

## Checks before it may be switched on
1. Tests: with the switch unset, orders are identical to today's on recorded days (replayed through `order_replay`). With it set, the short size follows
   the formula and its limits; a failed beta read falls back to 40%.
2. A dry run against the live account at the rebuild, nothing sent: planned long, short, gross, number of orders, any name above a cap.
3. **Margin:** confirm the practice account's buying power and maintenance margin cover 1.8 times the account with room for a bad day. I have not read this.
4. **Borrow:** list shorts whose quoted fee or availability makes a larger position doubtful.
5. Independent code review (the code-review chat), then the full test suite.

## Switching on, watching, undoing
- **When:** only at a rebuild; set the switch and redeploy the trader outside weekdays 14:00-21:15 UTC.
- **Stop rules for the change itself, agreed in advance:** switch it off at the next rebuild if realised 21-session beta is farther from 0.6 than the
  fixed book's would have been on two rebuilds running; if any order is refused for margin or borrow because of the larger short; or if my forward record
  fails its reading.
- **Undo:** unset the switch and redeploy; the next session's orders return the short side to 40%.
- **Forward record:** `scripts/grade_steady_beta.py` keeps comparing both rules whichever one is live.

## Dates (estimates)
| When | Step |
|---|---|
| after your yes | build steps 1-6 switched off; review; test suite |
| about 21 December | build ready; margin and borrow checks |
| next rebuild, about 31 December to 4 January | dry run; you decide to switch on or not |
| about June 2027 | the forward record's single reading |

## Decisions for you
1. Build it switched off now, or wait for June.
2. If built: the trailing stop uses the 0.6 target while the switch is on (step 4).
3. At the rebuild: switch on or not, after seeing the dry run.
4. Who builds it: the trader files have had one writer at a time (the code-review or coordinating chat); I would supply the rule, tests and replay.

## Not checked
The 80% limit's frequency in the replay; the account's margin terms; whether `order_replay` covers every path the switch touches.
