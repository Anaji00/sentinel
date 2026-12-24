# Scenario probabilities and predictions outside stocks: rules written before any result (24 Dec 2026)

Record only. Nothing here changes a scenario, its confidence, an alert or a trade. Both readings come from `scripts/scenario_shadow_report.py`,
which prints counts until the sizes below are reached.

## 1. Are the first written probabilities worth anything? (P6 again)
The first version was graded on the tracker's labels, which were keyword matches, and is void.

- **Row:** one hypothesis whose verdict in `scenario_verdicts` (version 2) is `confirmed` or `ruled_out`. Its forecast is the probability in
  `scenarios.initial_state`, as first written.
- **When:** once, at 200 such hypotheses over at least 20 writing days, and only after the verdict series has had its own read at 100
  hypotheses measured on both sides. If that read calls the series unusable, this one is not made.
- **Measures:** AUC of the probability for confirmed against ruled out, and Brier score minus the Brier score of always giving the base rate.
  95% intervals come from resampling days. The base rate is taken from the same rows, which favours the base rate.
- **Verdict:** `usable as chances` if AUC is at least 0.55 with its interval above 0.5 and the Brier difference is below zero with its interval.
  `right order, wrong size` if only the first holds. Otherwise `no information shown`.
- **Limit, stated now:** a verdict depends on how hard the writer's own signals were to meet. This measures whether the probabilities agree
  with those signals, not whether money can be made.

## 2. Predictions about oil, other futures, yields, the dollar, VIX and coins (`scenario_macro_claims`, version 1)
- **What:** signals `scenario_claims` refuses because they name no stock, when they name a series with a stored daily close. A move, or a level.
  They are never counted with claims version 2 or in the verdicts.
- **Start:** the first close not known at writing: the same day before 13:00 New York time, otherwise the next one. Coins: the UTC day under way.
- **Kept apart:** a level already passed at the start (`already_true`). A yield moves in basis points; a percentage change of a yield is refused.
- **Chance:** the share of the past 252 windows of the same length, all ending before the start, that would have met it, scaled to the size the
  instrument has moved lately.
- **When:** once, at 200 settled predictions with a chance over 20 starting days, read as in "Scenario move chance and evidence trail
  pre-registration - 24 Dec.md": supporting and ruling-out predictions apart, 90% interval by starting day. A gap whose interval includes zero
  is reported as no skill shown.

## 3. Expired signals looked up in headlines (`scenario_signal_readings`)
Off unless `SCENARIO_HEADLINE_SETTLE_DAILY_CAP` is set. An answer counts only with words copied from the headline. Headlines that say nothing
prove nothing, so no share of these is an accuracy figure. A person reads 30 answers before any use is proposed; more than 2 wrong fails it.
