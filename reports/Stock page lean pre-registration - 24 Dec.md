# Pre-registration: does the stock page's lean say anything about the next week? (registered 24 December 2026, before any was stored)

**Why.** The stock page says a stock "leans positive" or "leans negative". The lean is a sum of hand-set votes: price trend, short squeeze, options
hedging, insider clusters, sanctions, company pressure and physical disruption. It was worked out when the page was opened and never kept, so there is
no evidence that it has ever been right.

**What is recorded.** Once per session, the lean of the 150 most traded operating companies (funds left out), through the page's own route, in
`stock_lean_log`. The list is fixed by dollar volume, not by what people open. A stock whose prices could not be read is not stored as neutral.

**Measure.** The stock's return less SPY's from the first close after the lean was stored, over five sessions. Each positive or negative lean is
compared with the average recorded stock of the same day, and the sign is turned for a negative lean. One number a day, Newey-West over five days.
One and twenty sessions are stored too and are described, not judged.

**Pass mark.** A mean above 0 and t of at least 2.0 over the first 60 usable days (at least 50 graded stocks and one lean). Read once, by the code
(`shared/utils/lean_record.reading`), on those 60 days only. Before that the page shows how many days are stored and no result.

**What follows.** A pass lets the page say so, with the size, and nothing else changes: no alert, score, rank or trade reads the lean. A fail is shown on
the page in the same place. A t of -2.0 or lower is shown as "has pointed the wrong way", and the lean's wording goes to the owner.

**A change to the votes** raises `LEAN_VERSION` and starts the 60 days again. Tests hold the current votes to version 1.

**Known limits.** The costs of trading are not taken off. The 150 most traded stocks say little about small ones. The lean uses whatever feeds are working
that day, so an outage weakens it, as it does for a reader.

## Version 2 (25 Dec 2026)

The votes, weights and pass mark are unchanged. The policy vote now also counts House members' trades read from their PDF reports (`HOUSE_TRADES_LIVE`), which it had never seen. The 60 days start again from the first row stored with version 2, and no result of version 1 was read. Turning `HOUSE_TRADES_LIVE` off or on later changes the input again and needs a new version.

## Version 3 (25 Dec 2026)

The votes, weights and pass mark are unchanged. Two faults in the House trades they count are fixed: a ticker taken from the note of another trade, and a corrected trade counted a second time. The 60 days start again from the first row stored with version 3, and no result of version 2 was read.

## Version 4 (25 Dec 2026)

The votes, weights and pass mark are unchanged. An option that a member files under the share's own code, and names as an option only in the note, no longer counts as a trade in the share. The 60 days start again from the first row stored with version 4, and no result of version 3 was read.

## A second set of votes, recorded beside the first (registered 26 December 2026, before any row was stored)

**Why.** Counted on 11 years of the platform's own prices ("Price pattern base rates pre-registration - 26 Dec.md"), six of the seven trend and insider votes
matched nothing over the next 20 sessions. The seventh, an overextended stock, earned 3.0% less than equally volatile stocks (t -6.5), and had the smallest vote.

**The measured votes** (`LEAN_MEASURED_VOTES`, off). Breakout, breakdown, steady trends, insider groups and the squeeze lose their vote. Overextended goes from -8 to
-16, the size of the other single bearish votes, so that it can lean negative alone. Options, sanctions, company pressure and disruption keep their votes: nobody has
measured them. The insider buying vote rests on 2,007 cases, too few to rule out a useful effect; it is left out because it is unproven, not because it is disproven.
The rare-event warnings and the short-squeeze gate stay. Scenario prompts keep the hand-set votes.

**Why the history cannot be the test.** The votes were chosen by looking at those prices, so they fit them by construction. Only days after this was written count.

**The fair test.** From the first session after the build is live, both leans of the 150 stocks are stored from the same page at the same moment, as versions of their
own (the measured one is 400 higher). Only stocks on which the two disagree are read. For each: the measured side less the hand-set side (positive 1, neutral 0,
negative -1), times the stock's five-session return over the average of that day's list. One number a day, Newey-West over five days, days with at least 50 graded stocks and
one disagreement (`shared/utils/lean_record.compare`).

- After 60 days, one look for harm: t of -2.0 or lower means the measured votes lost, and the switch stays off.
- After 250 days, the answer: t of 2.0 or more, the measured votes were better; -2.0 or lower, worse; anything between, no difference shown.
- In between, only the number of days is given.

**What it can show.** 60 days can expose a large mistake and no more. If today's votes carry no information, the likely answer after 250 days is "no difference",
and that is a reason to prefer the simpler set, not proof of an edge. Turning the switch on is the owner's choice at any time. Both records go on whichever set is
shown, so turning it on does not start the measured votes' 60 days again.
