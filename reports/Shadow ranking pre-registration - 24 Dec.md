# Pre-registration: does a score built from rarity, separate evidence and timing pick bigger moves than confidence? (registered 24 December 2026, before any alert was scored)

**Why.** An alert's confidence is built from the trigger's own oddness, the number of sources and the number of domains. None of these says whether the
match is unusual for the stock, whether five supporting events are one story, or whether they were minutes or a day apart. Those three are now recorded.

**The score (version 1, fixed).** 0.5 x rarity + 0.3 x separate events + 0.2 x closeness, from 0 to 1.
- Rarity: 1 minus the share of the four earlier weeks in which the rule matched the same trigger.
- Separate events: events left after copies of one story are merged and the trigger's own story is removed, complete at four.
- Closeness: 1 at the trigger's own minute, 0 at 24 hours or more; 0.5 when only dates are known.

An alert that could not be checked against all four earlier weeks has no score and is not used.

**Unit.** The first scored alert of each rule family, stock and UTC date.

**Measure.** The size of the move from the first open after the alert to that session's close, net of SPY, divided by the stock's usual size of that move
(`producer_grades.move_ratio`, one session). On each date with at least six such alerts, the mean of the top third by the score minus the mean of the
top third by confidence. Each date is one observation. Ties are broken by the alert's id.

**Pass mark.** Mean above 0 and t of at least 1.65 over the first 20 such dates. Read once, at 20 dates. `scripts/alert_shadow_rank_report.py` prints counts
only before that. If 60 sessions after the first scored alert there are not 20 such dates, the result is "too few" and the trial ends.

**What follows.** A pass is a proposal to the owner to order alerts by it; it changes nothing by itself. A fail means it is not used to rank, filter or size
anything, and the weights are not changed and tried again on the same alerts.

**Not independent of the rarity trial.** Half the score is the measure tested in "Rule rarity pre-registration - 24 Dec.md", on the same alerts and moves.
If both pass, that is one finding and not two.

**Known limits.** The size of a move is measured, never its direction. Alerts on ships, regions and other subjects without a price are not covered. A change
in a feed's stored volume restarts this trial together with the rarity trial. `code_version` on each row says which matching code produced it.
