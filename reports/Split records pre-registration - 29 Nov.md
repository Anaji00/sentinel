# Share splits from records instead of guesses: rules, written before any run (29 Nov 2026)

Recommendation 14 of `Code review verification and recommendations - 29 Nov.md`. **Nothing here is built or run.** The model still guesses splits.

## The fault
`split_adjusted_shares` (`services/agents/factor_engine.py`) reads any share-count change within 8% of 2, 3, 4, 5, 10, 20 or their inverses as a split.
Reproduced on 29 Nov: a real doubling of shares from 100m to 200m is treated as a split, and the earlier count is doubled. It feeds market value,
earnings yield and share issuance, which the monthly model uses.

## What will be compared
- **A (now):** the guessing rule, unchanged.
- **B:** split factors only from a recorded corporate action (Alpaca's corporate-actions data, free). A count change with no recorded split is left as filed.

## Before any return is looked at
1. Fetch the recorded splits for every ticker in the panel, with their effective dates, and report coverage by year.
2. Report how many guessed splits have no record (A adjusts, B does not), how many recorded splits A missed, and how many tickers differ.
3. Stop here if recorded coverage is missing for more than 5% of the guessed splits in any year since 2018: B would then be wrong in a new way.

## Reading (fixed now)
One walk-forward each, same folds, same fits, same eight calendars as P-A. Report the paired difference in mean net Sharpe, B minus A, total and per leg.
- This is a **correction of an input**, so B replaces A if step 3 passes, whatever the sign of the difference.
- If the mean difference is 0.05 or more in size, either way, every published B1 backtest figure is restated on B.
- It adds one trial to the model's trial count.

## Limits
Recorded actions may be incomplete for delisted names. Dates in filings and effective dates differ; the rule for a split falling between a period end
and its filing date must be written down at step 1, before step 3 is judged.

## Result of steps 1 to 3 (29 Nov 2026, ~18:15 UTC, read-only): STOPPED by the rule above
Records: Alpaca corporate actions from 2015 (986 forward, 5,785 reverse, 313 stock dividends; 5,149 tickers with filed share counts compared).
A guessed split counted as recorded if a record with a ratio within 10% fell between 130 days before the earlier filing and 10 days after the later one.

| Year | Guessed | With a record | Without a record |
|---|---|---|---|
| 2018 | 104 | 23 | 77.9% |
| 2019 | 99 | 17 | 82.8% |
| 2020 | 111 | 17 | 84.7% |
| 2021 | 124 | 27 | 78.2% |
| 2022 | 95 | 24 | 74.7% |
| 2023 | 198 | 44 | 77.8% |
| 2024 | 246 | 55 | 77.6% |
| 2025 | 293 | 48 | 83.6% |
| 2026 | 327 | 68 | 79.2% |

The limit was 5% in any year since 2018. Recorded large splits the guess missed: 21 to 324 a year. The two rules differ for 1,160 tickers.
**No walk-forward was run and the model still uses the guess (A).**

What a random 25 unmatched cases show (read after the verdict; it changes nothing above): several are warrants or preferred shares that share their
company's filings, several have a real record with a different cumulative ratio, and many have no corporate action nearby. So "without a record"
mixes missing coverage with wrong guesses, and the 5% limit could not separate them. A new rule would need coverage measured on something other than
the guesses (for example, common stocks only, against split days visible in unadjusted prices). That is a new registration, not an edit of this one.
