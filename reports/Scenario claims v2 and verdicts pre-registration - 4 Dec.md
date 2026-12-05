# Scenario claims version 2, and hypothesis verdicts: rules written before any result (4 Dec 2026)

Record only. Nothing here changes a scenario's status or confidence, an alert or a trade. No model call is added.

## 1. Claims restart as version 2
- Why: 15 of the first 44 settled claims (7 met, 8 not met) were settled by the session under way, or its pre-market, when the scenario was
  written. Model-labelled claims also included minute horizons and price levels that daily closes cannot settle.
- Change: measurement starts at the first session that closes after the writing time. Written before or during a session: that day's close.
  After the close or on a non-trading day: the next session's close. Minute and price-level sentences are refused, also with a model's label.
- The count starts again at zero. The read in section 1 of the 30 Nov registration (after 200 settled claims, and its 60-claim faithfulness
  check) applies to `version = 2` rows only. Version 1 rows are kept and not counted.

## 2. Hypothesis verdicts (new series, `scenario_verdicts`)
- A hypothesis is judged once none of its claims is open. Both sides need a measurable claim; otherwise `one_sided` or `unmeasurable`.
- With both sides: any missing data gives `no_data`; a confirming and a ruling-out claim both met gives `mixed`; only confirming met gives
  `confirmed`; only ruling-out met gives `ruled_out`; none met gives `neither`.
- It does not replace the scenario tracker's statuses and is not compared with earlier ones: different rules, new series.
- **Read once, at 100 hypotheses with both sides measured (not `no_data`).** Report the five shares. The series is called usable if at least
  30% end `confirmed` or `ruled_out`, and a person reading 30 random ones finds no more than 3 where the claims do not stand for the
  hypothesis. Otherwise it stays a record and the writer's signals are the thing to fix. No claim of forecasting skill follows either way:
  no baseline is registered here.
- Expectation, stated now: most signals have been unmeasurable (190 of 248 under version 1), so hypotheses with both sides may be few and
  100 may take months.
