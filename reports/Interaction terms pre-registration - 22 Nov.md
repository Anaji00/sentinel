# Interaction terms: pre-registered bar (22 November 2026)

Registered before any graded day exists. The four terms (`shared/utils/regime_alpha.py`) are recorded nightly for the stored B1 book's names by `services/agents/interaction_shadow.py` as `interaction_terms` in `book_shadow_ledger`, and graded by the same job as `interaction_ic` once five sessions have passed. Nothing reads either row: no gate, alert, order or size.

**Terms:** liquidity_dislocation, catalyst_drift, insider_contrarian, supply_chain_lag. Direction is fixed in advance: a positive term means long, a negative term short, and the forward return is the log return of the close five sessions after the signal day over the signal-day close.

**Unit of evidence:** one graded day. The forward return is the five-session log return of the name minus SPY's over the same window, and the term is ranked against it WITHIN each side of the book (longs among longs, shorts among shorts), each side counted only if at least 8 of its names have a value (`MIN_NAMES_FOR_IC`). The day's statistic is the mean of the sides that qualify. If SPY has no forward window the day is not graded.

**Amendment, 22 Nov 2026 (before any graded day existed):** the first version of this note pooled longs and shorts on raw forward returns. The book is built so that longs are expected to rise and shorts to fall, so a term that merely tracks the side would have scored as skill. Grading within side on market-adjusted returns removes that; a term equal to the side indicator now scores about zero (tested). Nothing had been graded, so no result was affected.

**Bar for a term to be considered for any use:** at least 20 graded days, mean daily rank IC of 0.03 or more, and a t-statistic of the daily ICs of 2 or more, with the four terms jointly passing a Benjamini-Hochberg step at q = 0.05. A term below the bar stays record-only. Passing the bar earns a registered replay on the 19 Nov calendars, not a live use: sizing, gating or selection changes still need the owner's approval.

**Known limits, stated now:** the book is a few dozen names, so one day's IC is noisy, and the five-day windows of consecutive days overlap, so the t-statistic overstates independence; the replay must use non-overlapping days. Missing inputs give a missing term, never zero; a name with no flagged peer divergence is recorded as a zero residual, which is a modelling choice and is listed here as one. supply_chain_lag is recorded only for names the shock ledger flagged that day, so its coverage is small and its IC is the least reliable.
