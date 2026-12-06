# Pre-registration: do connected companies catch up after one moves?

Registered 5 December 2026, before the first session in the sample (7 December). No result of this test has been computed.

**Question.** When a company moves far outside its habit, does a connected company that has not moved follow in the same direction afterwards?

| Item | Rule (fixed) |
|---|---|
| Links | the file `shared/data/connected_links_2026_12_05.csv`, exported 5 December: 113 customer links (10-K), 4,839 price-correlation peers, 3,582 business-text peers; a link counts both ways. SHA-256 `59198355a546e05bdf06de5ab94ff77278cefdb8bfe4aeccc049711e8fb055ec` |
| Companies | the 800 or fewer with a filing profile and over $200m traded on the last session before 7 December |
| Mover | on session D, return minus SPY's at least 2.0 times its root-mean-square over the prior 252 sessions (120 needed) and at least 4% |
| Connected and quiet | linked to a mover, own gap under 1.0 times its usual on D. Linked to movers in both directions: left out |
| Outcome | return minus SPY's, from the open of D+1 to the close of D+1, signed by the mover's direction |
| Control | the same figure, same session and sign, averaged over every quiet company linked to no mover that day (50 needed) |
| Unit and statistic | excess over control, averaged per session; t over sessions |
| Sample | the first 60 sessions from 7 December with at least one unit (about early March 2027) |
| Pass | mean above 0, t at least 2.0, and both 30-session halves above 0 |
| Reported only | the 5-session figure |
| Looks | none before 60 sessions; the script prints counts until then |

**Runner:** `scripts/connected_catchup_test.py`; rules in `shared/utils/connected_catchup.py`. All three files entered the working tree
on 5 December (uncommitted); a run that day returned 544 companies, 0 sessions, "not judged".

**If it passes:** nothing trades on it. It becomes a candidate for a trial feature and for a line on alerts, each needing the owner's yes.
**If it fails:** it is closed; a new link set, threshold or horizon needs a new registration on later sessions.

**Known limits.** Price-correlation peers already move together by construction, so a quiet one on D is unusual in itself. News-mention links are
not in this file. Costs and borrow are not modelled. One test, one primary horizon: no search over link types.
