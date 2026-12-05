# Quant, returns and risk: what to do next (4 December 2026, UTC)

Quant-research session, at the coordinating chat's request. Research and reading only: no code change, deploy, restart, commit or new test. Light read-only queries (book names' bars, equity, orders, ledger counts, the nightly report). Nothing here is approved.

## What I read today

| Item | Value | Note |
|---|---|---|
| New book (rebuilt 1 Dec, scores 30 Nov) | 89 long, 97 short | |
| Ex-ante beta to SPY | longs 1.09, shorts 1.20, net **0.61** at 100/40 | `book_exposure`, bars to 3 Dec. The 29 Oct picks would have been 1.22 |
| Orders, 1 Dec rebuild | 312 orders, 311 filled, $197k, **9.2 bps** worse than the price at submission | Not the full shortfall: excludes the move from the open to submission |
| Daily upkeep orders | 96 to 111 orders a day, $4.1k to $5.6k, 6.5 to 7.9 bps | 27 Nov to 3 Dec; only 2 and 3 Dec are upkeep days at 100/40 |
| Nightly model report | monthly: net Sharpe 0.56, deflated Sharpe 0.48 on 12 trials, **not validated** | The new `promotion_record` is present for all three horizons. The research count (39 or more trials) gives a far lower figure (0.057 on 19 Nov) |
| Halt flag | none | |
| Shadow records | 12 kinds in `book_shadow_ledger`, 3 to 8 rows each | `fair_combined` has 4 rows and no grading script |

## Recommendations

### 1. Judge risk against the book's own beta, every day (record only)
- **Do:** add a third yardstick line, the previous day's ex-ante beta times SPY, beside 0.6x and 0.72x; keep the beta each day; show it after each rebuild. The next rebuild falls around the turn of the year.
- **Evidence:** beta moved from 1.22 (29 Oct picks) to 0.61 on the same sizes. A fixed 0.6 yardstick then credits or blames market exposure to picking. Conditional (time-varying beta) evaluation is standard practice ([Ferson and Schadt, summary only](https://rpc.cfainstitute.org/research/foundation/2004/conditional-performance-evaluation-revisited)). The 8% drift stop uses dollar-net exposure, so a high-beta book in a falling market can trip it for market reasons.
- **Effort:** small. **Risk:** none to orders; beta estimates are noisy. Changing the stop's benchmark would need the owner's approval.

### 2. Agree now what happens when a stop fires
- **Do:** one page: who looks, within one session, and the allowed answers (hold and clear; go back to 50/50; stay halted).
- **Evidence:** at 100/40 and 6/20/10 the replay shows about 9.4 halts per 10 years; a halt sells nothing, so the 100/40 book keeps running unmanaged, including its exits. I advise against adding automatic selling: the drawdown rule failed on five model fits, and stop rules lower expected return when returns do not trend ([Kaminski and Lo, summary only](https://dspace.mit.edu/handle/1721.1/114876)).
- **Effort:** small. **Risk:** none; it is the owner's decision. The risk of not doing it is deciding in the middle of a loss.

### 3. Collect the two measurements already owed on the 1 December rebuild
- **Do:** run `scripts/record_shortfall.py` for 1 Dec and the registered repeat of the per-name borrow-fee re-score on the new book. I found no result for either.
- **Evidence:** the trials assume 10 bps a side; the first reference-price reading is 9.2. The fee re-score of 22 Nov passed (five-fit net Sharpe 0.53) but assumed fees persisted back in time.
- **Effort:** small. **Risk:** `scripts/` is not mounted and live containers are small; use a separate capped container, outside 22:00 to 06:00 UTC. Needs a go-ahead to run.

### 4. Write the graders before the forward records fill up
- **Do:** implement the fixed rules for `fair_combined` now; list every shadow kind with its rule, judging date and owner; stop reading the dissimilarity flag.
- **Evidence:** the fair combined version cut turnover 57% and was ahead on 8 of 8 calendars (+0.22 Sharpe) but failed the bootstrap and was not blind. Its one reading is at 126 sessions, about early June 2027. The dissimilarity flag fired on 60% of replay sessions. Twelve shadow kinds with uneven grading invite choosing whichever looks good.
- **Effort:** medium (needs a builder). **Risk:** low.

### 5. Do not open new return trials this month; revisit trading cost about 30 December
- **Evidence:** no challenger was promoted, all nine alternative-data tests failed, and the model is still "not validated". Upkeep trading of about $4k to $5k a day at about 7 bps is roughly 0.8% of the account a year (arithmetic on very few days), against a 100/40 replay return after market of +2.0% (t 0.4). The registered no-trade-rule review needs 30 sessions of fills; my own drift-band test missed its bar, so decide on measured fills, not on this estimate.
- **Effort:** none now. **Risk:** waiting costs up to that upkeep amount.

## Not verified
- The 2 and 3 Dec equity moves are too short to read, and I draw nothing from them.
- I did not check whether either owed measurement was run without leaving a report.
- Outside papers are from search summaries.
