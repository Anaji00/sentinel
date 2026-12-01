# Buy-side study: pre-registration

Written 1 December 2026, **before it was run**. The owner asked to focus more on buys, keep shorts but cut them back a little, put about 100% of the
account into buys, and to see the buys, their holding periods and the rest. This is a replay and a description. **It changes nothing live**: any
change to the traded book's sizes needs the owner's yes after seeing this.

Data: the same saved monthly-model walk-forward scores as the Phase 4 replays (one score per name per session), adjusted closes, the same
borrowable list. Selection is B1's: buys at the 90th to 99th percentile, shorts in the bottom tenth that can be borrowed.

## Part 1: how long the picks work, by rank

For holding periods of 1, 5, 10, 21, 42 and 63 sessions: the equal-weighted return of each group after its score date, less the equal-weighted
return of every scored name over the same sessions ("excess"). Score dates are stepped by the holding period so returns do not overlap; every
starting offset is used and the figures averaged, with the t-statistic reported for the average offset (mean / standard error across that
offset's periods). No trading costs in this part.

Groups: ranks 80-90, 90-95, 95-99, 99-100; B1's buys (90-99); B1's shorts (bottom tenth, borrowable), shown as the return of the names
themselves (negative excess is good for a short).

A holding period is called **supported** for the buys only if the mean excess is above zero with t of at least 2 and is above zero in both halves
of the dates. With six periods and several groups, one passing by chance is likely: this is description.

## Part 2: mixes with more in buys

Same picks, rebuilt every 21 sessions, eight calendars, 10 bps a side, short fee charged daily, current simulator (checked against B1 first).
Sizes as shares of the account (buys / shorts):

| Row | Buys | Shorts | Note |
|---|---|---|---|
| M0 | 50% | 50% | B1 today |
| M1 | 100% | 50% | double the buys, same shorts |
| M2 | 100% | 40% | shorts cut a little |
| M3 | 100% | 30% | shorts cut more |
| M4 | 100% | 0% | buys only, for scale |
| M5 | 70% | 30% | same total size as M0, tilted to buys |

Reported for each: yearly return, yearly volatility, Sharpe, largest fall, turnover, sensitivity to SPY (beta), the yearly return **left after
removing that SPY sensitivity** (alpha, from daily returns regressed on SPY's, with its t-statistic), and SPY itself over the same sessions.

**How it will be read, fixed now.** More in buys means more of the stock market, so a higher raw return or Sharpe from M1 to M4 is expected in a
rising period and is not evidence of better picking. A mix is called **better than today's** only if its alpha is not lower than M0's, its Sharpe
is higher than SPY's own, and its largest fall is stated beside M0's and SPY's. No cost of borrowing cash is modelled: with buys of 100% and
shorts up to 50%, short-sale proceeds cover any purchase above the account's value, and interest earned or paid on cash is ignored.

## Limits, known before the run

Many vanished companies are missing from history, which flatters buys more than shorts less predictably; today's borrowable list is used for all
dates; the eight calendars share most days; the period is mostly a rising market; one flat trading cost.
