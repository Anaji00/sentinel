# Pre-registration: should a second independent source raise an alert's confidence? (registered 24 December 2026, before any was recorded)

**Why.** Correlation multiplies a headline-triggered alert's confidence by 0.75. `NEWS_CORROBORATION_WEIGHT=1` would instead multiply it by up to
1.15 when a second independent outlet reported the same thing. It is off because the raise has no record: before 24 December nearly every story
was counted as single-sourced. The planned judge, scenario attribution, is switched off, so nothing was going to grade it.

**What is recorded.** The moment a story first has two independent sources, `events.corroboration.confirmed_at`. The count of sources on a
stored headline is brought up to date later, so without the time an alert could be credited with a source that came after it.

**Groups.** Second source: `confirmed_at` at or before the alert. Single source: none, or later. Only alerts triggered by an event that carries
an assessment, and only from the first recorded `confirmed_at` on.

**Unit.** The first alert of each rule family, stock and UTC date.

**Measure.** As in the rule rarity trial: the size of the move from the first open after the alert to that session's close, net of SPY, divided by
the stock's usual size of that move (`producer_grades.move_ratio`, one session). Second minus single, only between alerts of one rule family on
one date, averaged to one number a date.

**Pass mark.** Mean above 0 and t of at least 1.65 over the first 20 dates that have both groups, read once by
`scripts/second_source_report.py`, which prints counts only before that. If 60 sessions after the first recorded `confirmed_at` there are not 20
such dates, the result is "too few" and the trial ends.

**What follows.** A pass is a proposal to Alessio to set the switch; more alerts would then reach higher tiers. A fail means it stays off, and the
threshold is not moved and tried again on the same alerts.

**Known limits.** A bigger move means the news mattered, not that it was true. Large companies have both more outlets and calmer shares; dividing
by the stock's usual move removes the second part only. A change in the number of news feeds changes how often a second source is found, and
restarts this trial.
