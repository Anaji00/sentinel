# "Not moved yet": pre-registration (5 December 2026, about 15:10 UTC, before any finding or any return of this rule was counted)

**Rule** (`shared/patterns/agent_laggard.py`, version 1): on the last closed session, for a news alert (`ripple.alerts_for`), a stock in the trading-with ring that
moved less than 0.5 times its own median move against the S&P 500 (60 sessions) while the alert's other stocks averaged more than 1.5 times. One per story.

**Claim tested: size only.** Over the next session its move against the S&P 500 exceeds its own usual (the median of its last 60 such moves) more often than not.
An ordinary day is about 50%.

**Bar:** at 40 findings on at least 20 distinct sessions, the share "larger" at or above 0.65, and a day-clustered t of the per-session share minus 0.5 of at least
2.0, in both halves for the sign. Fewer than 40 findings by 30 June 2027: not judgeable. Nothing is read before that count.

**Not claimed:** direction, or any return. A direction test would be a new registration. Counts as one registered trial. Changing a threshold starts version 2.

**Added the same day, before any finding was stored** (the pattern runner had not run): only stocks the model ranks count as the news name's links or its
trading-with group; a first dry run had let index and sector funds in. The corrected dry run printed one finding (ANET, session 4 December). It is not stored,
its next session had not happened, and it does not count toward the 40.

**Added 5 December 2026, about 20:10 UTC.** The pattern runner went live at about 19:33 UTC and stored that same ANET finding at 19:34. It is excluded
from the 40: the news rules behind it were tuned after seeing 4 December, and the finding had been printed by the dry runs before it was stored. No outcome
for it had been seen: its follow-up was unchecked, and no daily bar after 4 December was stored.
