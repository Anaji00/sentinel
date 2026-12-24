# Pre-registration: do alerts that are unusual for their stock precede bigger moves? (registered 24 December 2026, before any was recorded)

**Why.** A rule that joins a price move to a headline matches a stock that always has headlines every week. Such an alert says the stock is busy, not
that something happened. If that is right, an alert whose rule would not have matched the stock in any recent week should precede bigger moves.

**What is recorded.** For each stored rule alert, the same rule is asked about the same trigger with the evidence of the same weekday and hour one to four
steps earlier. A step is one week, or longer where the rule's own window is longer than a week, so that no earlier window overlaps the real one. A step is judged only when the clause's feeds were
storing events in at least half as many hours as now, and only when its window starts on or after 25 December 2026, because the layers deployed on
24 December changed how much is stored. A replay that does not find the alert's own match is stored and not used.

**Groups.** Rare: matched in 0 of 4 earlier weeks. Routine: 3 or 4 of 4. One or two is neither. Fewer than 4 judged weeks is not used.

**Unit.** The first alert of each rule family, stock and UTC date.

**Measure.** The size of the move from the first open after the alert to that session's close, net of SPY, divided by the stock's usual size of that move
(`producer_grades.move_ratio`, one session). Rare minus routine, taken only between alerts of the same rule family on the same date, averaged to one number a date.

**Pass mark.** Mean above 0 and t of at least 1.65 over the first 20 dates that have both groups. Read once, at 20 dates. `scripts/rule_rarity_report.py`
prints counts only before that. If 60 sessions after the first usable alert there are not 20 such dates, the result is "too few" and the trial ends.

**What follows.** A pass is a proposal to the owner to use rarity when alerts are ranked; it changes nothing by itself. A fail means it is not used to rank,
filter or size anything, and the thresholds are not moved and tried again on the same alerts. Either way it may stay on the alert as a plain count.

**Not a chance of a move.** The figure is how often a rule matches. It is shown and prompted as context only until this is read.

**Known limits.** The replay reads the events table and the live engine reads memory, so a few matches differ. An outage shorter than half a window still lowers
an earlier week's chance of matching. A later change in a feed's volume needs `SERIES_START` moved, and restarts this trial.
