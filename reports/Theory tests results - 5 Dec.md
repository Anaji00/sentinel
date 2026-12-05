# Theory tests: results (5 December 2026, about 01:25 UTC)

Registered first in `Theory tests pre-registration - 5 Dec.md`. Offline on saved inputs and five model fits; no database, no order, nothing live changed.
Run inside the 22:00-06:00 window: two light single-CPU, 2 GB, no-network jobs of about five minutes each, beside the nightly model run.
Raw figures: `theory_tests_5dec.json`, `theory_controls_5dec.json`. The simulator reproduced the library's S0 book on every fit and calendar first.

## In one line
Rebuilding less often did not pass. **Steering the short side to keep the book's market sensitivity near 0.6 passed its registered bar**, but all of its
extra return came from the first half of the history, the history is heavily re-used, and nothing is proven forward.

## Registered results (100% buys, mean over five fits and eight calendars)

| | Fixed 100/40, 21 sessions | H1: rebuild every 42 | H2: steady beta |
|---|---|---|---|
| Net Sharpe | 0.69 | 0.73 | **0.83** |
| Yearly return | 11.2% | 11.3% | 12.4% |
| Return left after SPY, a year | 1.5% | 1.7% | **4.2%** |
| Beta to SPY | 0.72 | 0.70 | 0.58 |
| Spread of 21-session beta | 0.47 | 0.45 | 0.31 |
| Largest fall | -31.6% | -27.2% | **-26.6%** |
| Turnover per 21 sessions | 1.96x | 1.06x | 2.14x |
| Average short side | 0.40 | 0.40 | 0.51 |
| Stop firings per 10 years: day 6% / fall 20% / trail 10% | 3.3 / 3.7 / 4.1 | 2.6 / 3.6 / 3.6 | 1.7 / 2.1 / 3.1 |

- **H1 not met.** Sharpe up 0.037 on average blocks (bar 0.05), p 0.34 (bar 0.025). It halves trading and cut the largest fall by 4 points, which is
  worth remembering, but it did not pass.
- **H2 met all three bars:** largest fall 16% smaller (bar 10%), return after SPY higher (bar: not lower by 0.5 point), fall no worse on at least 6 of 8.

## Checks on H2 added after seeing it pass (not registered; read as diagnosis)

| | Sharpe | After SPY | First half | Second half | Beta | Largest fall |
|---|---|---|---|---|---|---|
| Fixed 100/40 | 0.69 | 1.5% | -6.8% | 9.9% | 0.72 | -31.6% |
| H2 | 0.83 | 4.2% | -1.9% | 9.8% | 0.58 | -26.6% |
| Fixed short 0.51 (H2's average) | 0.65 | 2.2% | -7.4% | 12.0% | 0.57 | -31.7% |
| Fixed short 0.60 | 0.60 | 2.7% | -7.9% | 13.6% | 0.47 | -32.8% |

- **It is the timing, not the extra shorting:** against a fixed short of the same average size, H2's Sharpe is 0.19 higher on 8 of 8 calendars
  (date bootstrap p 0.012); against fixed 100/40, +0.15 on 8 of 8 (p 0.03).
- **All of the gain is in the first half of the history.** In the second half H2 added nothing over fixed 100/40 (9.8% against 9.9%) and trailed a fixed
  larger short. It helped when fixed sizes lost heavily, which is what steady risk would do, but one episode can produce this.
- After about 40 trials on this history, p values of 0.01 to 0.03 would not survive a correction for the number tried.
- Not modelled: margin interest and short rebate (H2's total size is larger on average, 1.51 against 1.40), the borrow cost of a bigger short in
  hard-to-borrow names, and whole shares.

## What I recommend
**Do not change the live sizes now.** H2 changes sizing, so it is your decision, and the evidence is one re-used history with the gain in one half.
I built a forward record instead: `scripts/grade_steady_beta.py` rebuilds both books from the live stored picks from 7 December, adds nothing to any
service, and gives one reading at 126 sessions (about June 2027): beta nearer 0.6, return after SPY not more than 1 point lower, largest fall no more
than 1 point worse. If you would rather apply H2 sooner, that needs your explicit yes and a change in the trader.
