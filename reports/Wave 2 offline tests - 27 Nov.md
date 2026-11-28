# Wave 2 offline tests: expected move, insider type, slow market anomalies (27 Nov 2026)

Registered before any outcome was computed ("Wave 2 offline tests" in `reports/Upgrade pre-registrations - 12 Nov.md`). Code: `scripts/study_wave2.py`, `shared/utils/expected_move.py` (tests `tests/test_expected_move.py`). Read-only; nothing dated 18 Nov or later was read; nothing live uses any of it. Full printed output is reproduced in the tables below.

## W6. What should rank the model budget? Calendar and volatility, not today's score and not a bigger model.

Each test day: take the 50 highest-ranked of about 950 candidate stocks; measure their move in the stock's own units, minus the average eligible stock. 39 test days, about 33,000 rows.

| Ranking of the top 50 | next session | 5 sessions |
|---|---|---|
| **Baseline: earnings calendar, surprise size, volatility (4 inputs)** | **+0.202** | **+0.348** |
| Ridge, 37 inputs | +0.171 | +0.298 |
| Boosted trees, 37 inputs | +0.191 | +0.352 |
| Random candidates | -0.018 | -0.035 |
| Today's highest anomaly score | -0.060 | -0.057 |

- **Registered bar (a model must beat the baseline): all 4 cells FAIL.** The ridge is significantly worse at 5 sessions (-0.050, q 0.011). Event types, event scores, liquidity and volume added nothing to the four-input baseline.
- Not registered, reported as information: the baseline beats random by +0.22 and +0.38 (t 5.0 and 6.2) and beats today's score by +0.26 and +0.41 (t 4.9 and 6.7), same sign in both halves.
- By the drop rule written in the design: **calendar plus volatility is the whole answer for ranking by size of move.**
- **Correction (27 Nov, after freezing the coefficients).** I first wrote that most of this is likely recently busy stocks staying busy. That was wrong: the recent-volatility input has little weight. The largest weight is NEGATIVE on long-run volatility, and the move is measured in units of that volatility, so part of the edge comes from how the measure is built. Against stocks of similar volatility and dollar volume (same days, so not a new test) the baseline's top 50 keeps +0.139 and +0.245 over random and +0.171 and +0.262 over today's score, about two thirds of the 1-session edge over random. Its 5-session rank correlation there is about zero.
- **What this is not.** It predicts size relative to a stock's usual swing, not direction, and not a large move in percent. Scheduled reports are likely part of it. Options prices generally allow for both, so this is not evidence of a return you can trade. It is a way to spend model calls on stocks where something is more likely to happen. I did not separate the volatility part from the calendar part.

## W7. Insider trades, routine against one-off (2023 to Oct 2026, about 19,000 stock-days)

- **The question (one-off minus routine, 6 cells): all FAIL.** No difference passes, and 4 of the 6 point the opposite way from the published finding.
- **One-off buys alone: negative.** 20 sessions: **-1.34 percentage points, passes** (q 0.049, both halves). 5 sessions: -0.75 pp, significant but its halves disagree, so it fails. One-off sales: nothing.
- Read the negative buy result with caution. Direction was not predicted. The comparison is a fixed random sample of 500 stocks, adjusted only for market sensitivity, while insider buying often follows a fall in smaller or troubled companies, so part or all of it may be which companies these are. It is a lead for a matched-control test, not a short signal.
- This does not reproduce Cohen, Malloy and Pomorski. Their sample ends in 2007; our labels, filters and benchmark differ. I did not check that our routine and one-off labels follow their definition.

## W8. `market_anomaly` over 20 sessions

All 4 cells pass as registered, and **I would not act on any of them.** There are 37 overlapping entry days (27 Aug to 28 Oct), under two independent 20-day periods, so the t values (2.1 to 4.2) are not reliable at that overlap. Stated before the run.

| Cell | Value |
|---|---|
| all rows, excess move in own units | -0.037 (quieter than random stocks) |
| top third minus bottom third, move | +0.083 |
| all rows, excess signed return | +1.13 pp |
| top third minus bottom third, signed return | -1.45 pp (higher scores did worse) |

## Other wave 2 items

- **Health check schedule: built.** It runs inside enrichment's hourly score-diversity loop (`_report_score_health` in `services/enrichment/main.py`), warns for each new problem feed and counts its own failures. It starts at the next enrichment restart.
- **Headline subjects ("layer-audit R9"): not built.** I found no item with that number about headline subjects. The headline-subject fix with a golden file already exists and is on (`NEWS_PRIMARY_V2`); its test passes the 90% bar. If R9 meant something else, I need its text.

## Next steps these suggest (none built; each needs registration, and live use needs the owner)

1. Use the four-input baseline as the first ranker for stock work in the budget gate, as an A/B against today's gate with a random slice.
2. Split the baseline into calendar and volatility to see which carries it, and repeat on events from 22 Nov once enough exist.
3. Re-test one-off insider buys against controls matched on size, past return and volatility.
