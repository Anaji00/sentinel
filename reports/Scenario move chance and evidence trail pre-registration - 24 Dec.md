# Scenario move chance and evidence trail: rules written before any result (24 Dec 2026)

Record only. Nothing here changes a scenario's text, status or confidence, an alert or a trade. No model call is added.

## 1. Move chance (`scenario_claims.move_chance`)
- Each price or volume claim is replayed over the same stock's past year with the judge that settles it. The share of windows in which it
  would have been met is how often the stock does this by itself. SEC forms are left out: stored filings do not reach back a year.
- A price bound is replayed in units of the stock's recent daily move, because a stock in the news already moves more than its year does.
  The plain rate is kept beside it. Fewer than 120 past windows gives no rate.
- It is about one stock's move. `rule_rarity` (how rare a rule's match is) is a separate record of the correlation layer.
- **Read once, at 200 settled claims with a rate, starting on at least 20 different days**, with `scripts/scenario_move_chance_report.py`,
  which prints counts only before that. Claims version 2, from scenarios written after 24 December 2026, 07:00 UTC. None of those can have
  settled when this was written: the first session they count is 28 December.
- Reported for supporting and ruling-out claims apart: the share met, the share chance expects, the gap and its 90% interval, resampled by
  starting day.
- **Supporting claims carry information only if the interval of their gap lies above zero.** Otherwise the statement is that they come true
  about as often as those stocks move anyway. No conclusion is drawn about ruling-out claims alone, about a rule, or about the future.
- Claims settled before that time also get a rate, for display. They are not in the reading.

## 2. Evidence trail (`scenario_trails`)
- Every sentence is matched to the prompt lines that state its figures (same unit, at the precision written) and its names.
  `traced`: all figures found. `named`: no figure, its names found. `projected`: a figure in a sentence about what would happen.
  `unsupported`: a figure or name no line holds. `general`: neither.
- **Check:** a person reads 60 statements drawn by `scripts/scenario_hand_check.py trail`. More than 3 matched to the wrong line means the
  matching is fixed and the count restarts under a new version. The share of each status is reported with it.
- A match says where a figure came from. It does not say the reasoning is right.

## 3. What a reader sees
`GET /api/v1/scenarios/{id}/record` shows each prediction by itself with its outcome and chance rate. No total, hit rate or hypothesis
verdict is shown until the 60-claim faithfulness check of 30 November has passed (`scripts/scenario_hand_check.py claims` draws them).
Showing single outcomes does not change either registered reading: their sizes and rules are fixed above and in the 4 December registration.
