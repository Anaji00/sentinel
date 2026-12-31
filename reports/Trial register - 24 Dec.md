# Rule trials are judged on evidence, not on a date (registered 24 December 2026)

Approved by the owner on 24 December 2026. This replaces the 29 December review date, and the 10 and 20 session windows, for the 28 correlation rules
listed in `shared/utils/trial_register.py`. That file holds each rule's mark, start and restarts. No result under these marks had been looked at when this
was written. Nothing here changes a trade or a position size, and nothing switches a rule off by itself.

## When a trial ends

| Kind | Rules | Read when it has | Passes if |
|---|---|---|---|
| Links two events | 15 | 20 checked alerts, the first after the count began, at most 2 from one New York day (10 for the large-block rule, as registered) | the accuracy and load marks are met |
| Two events meet too often for chance | 3 | 10 nightly counts and 20 matches on one side only | they meet at least 1.5 times as often as a week earlier, at three standard errors (the 1 December mark) |
| Releases and market days | 1 | 20 sessions with 4 market days, else 60 sessions | the registered 1.5 times |
| The stock then moves more | 4 | 50 graded alerts on 10 separate days | over the next session it beats the stock's own headline days, and moves more when each day counts once |
| Rare alarm | 5 | every alert as it happens | fewer than 2 false alarms; no deadline |

- **A trial can fail at any time and pass only at the end.** Load is judged on the first 20 full sessions.
- **After 60 sessions a trial still short of evidence is too rare to judge.** Alarms have no cap.
- **No public report found means wrong.** The mark asks for the report.
- **A result is stored once** (`trial_results`) and is not read again. Hand checks (`trial_checks`) are not overwritten.

## Marks written today, before their counts

These rules had no accuracy mark in any earlier file:

| Rules | Mark | Why this level |
|---|---|---|
| Commodity or country move with news, with ships, with odds; sector wave; whales onto exchanges; crypto sharp move; development with activity | 14 of 20: a public report ties the two events to one cause | the level registered for the peer and second-fall rules, which also claim a cause |
| Insider sale and fall | 17 of 20: the sale is this company's insider's, inside the rule's window | the level registered for the story-then-move rule, which also claims the right subject |
| Unusual day in a fund, development turn, trading halt, sanctioned wallet | 2 false alarms fail it | one can be a feed error |

Load: 10 alerts in a median session, 3 for the sector wave (its registered figure). The three stock-shock rules keep 18 of 20 on the right stock and 25 a session
between them. Their registered check was of 20 named-company alerts for all three together; here each rule is checked on its own first 20 alerts.
The 1 December rules keep 150 a week, read as 30 a session. The price rules are read at one session only, so there is one chance to pass, not two.

## When something changes

Fixes never wait for a trial. Before each deploy, one question is answered for every trial, without looking at its results: does this change which alerts the rule
raises, or the evidence attached to them?

- **Yes:** add a `Restart` with the time it went live. The count begins again at zero.
- **No:** the count goes on.
- **A rule changed because it was failing** is a new trial under a new rule id. The old result stands.
- **At three restarts** the page says the inputs are not settled, and the owner decides.

Every alert now stores the version of the code and rule text that raised it, and the correlation switches that were on. Two things follow without anyone remembering:

- A test fails when a trial rule's own text changes and the register does not say so.
- When stored alerts show a different rule text, or a switch named for that trial turned on or off, the count starts again from the first alert after the change, and the
  page says the restart has not been recorded.

What still depends on a person: a change to a feed, to enrichment, or to the matching code. The code half of the version changes on a comment-only edit, so it is
shown and does not restart anything.

## Starting points

- **27 December 2026, 12:00 UTC:** 22 rules. The fixes of 24 December, the four correlation switches and `RED_FLAGS_LIVE` went live over several restarts, the last one
  with this tracking. One count begins after all of them, so its first session is Monday 28 December. If that last restart comes later than this, the time moves with it. The fund rule is one of them: with `CORRELATION_SEPARATE_LABELS` on, its label is no longer hidden behind a higher-scored event.
- **25 December 2026, before any count began:** the remaining switches are to be turned on before the same time, so the 22 keep their start. One rule joins
  them: "False position, then a ship-to-ship transfer", because `VESSEL_FACTS_FROM_GRAPH` lets more transfers be reported. No mark changes.
- **24 December 2026, 05:57 UTC:** "Ship goes dark, then reports a false position". Its alerts did not change, but the nightly counts that judge it began then.
- **From when they were added:** insider buying cluster, stablecoin off its peg, trading halt, sanctioned wallet.

## Checking

`scripts/trial_checks.py list` shows the alerts to check and what each check must confirm; `record` stores the answer with its link. The daily grader makes the price,
timing and release readings and stores a decided trial. A failed rule stays on until a person switches it off.

## Not covered

- The late-December agent read, the peer tier test, the stock-facts comparison and the shadow records keep their own registrations.
- The price grades that decide which alerts halve a paper position still pool 90 days across code versions. Changing that changes sizes and is a separate decision.

## Ship trials paused, 25 December 2026

The ship feed delivered nothing after 23 December, 07:56 UTC, and 152 false "went dark" events were stored before that was noticed. The owner paused the three trials
that read ship events: "Ship goes dark, then reports a false position", "False position, then a ship-to-ship transfer" and "Commodity or country move, with ships".
None of their results had been looked at. While paused they gather nothing and nothing about them is decided.

When a new ship source is live, clear `paused` on the three and add a `Restart` ten days after its first message. The nightly counts compare each event with the week
before, plus the rules' 72 hours, so that stretch has to hold real ship data as well.

## Longer price trials, approved 26 December 2026, before their count begins

Approved by the owner on 26 December 2026, 09:26 UTC. It holds only if it is live before Sunday 27 December, 12:00 UTC, when these counts begin. Three rules: opportunistic insider buy, opening call
buying, activist stake filing. "Insider buying cluster" keeps its mark, because its count began earlier. No result of any of the four was looked at.

- **Days:** 40 separate days of graded alerts instead of 10. Still at least 50 alerts, still ended by the 60-session cap.
- **Test:** the comparison with the same stock's headline days must also hold when each day counts once.

Why, from simulated trials (250 per cell, 10 alerts a day, alerts of one day correlated at 0.1 to 0.4; invented data, run through `price_reading`):

| True effect | Passes at 10 days | Passes at 40 days, each day counted once |
|---|---|---|
| None beyond a headline | 4 to 12% | 1 to 3% |
| Moves 25% more than on headline days | 15 to 50% | 21 to 89% |
| Moves 50% more | 34 to 91% | 64 to 100% |

At ten days a failed trial says little about the rule. The cost is time: about two months, and a rule with alerts on fewer than 40 of 60 sessions is read
as too rare to judge.

## The switches of the second log check, written 31 December 2026 before they went on

The owner approved eleven switches on 31 December, 23:30 UTC. They go on together, and their time is one value, `LOG_CHECK_2` in `trial_register.py`: Sunday 3 January,
12:00 UTC, the time of the New Year restart. No result was looked at in choosing it.

| Count | Switch | Begins again |
|---|---|---|
| Commodity or country move, with betting odds | `BIG_BETS_NEED_MONEY` | 3 January, 12:00 UTC |
| New or changed development, with activity | `STOCK_MOVES_NEED_TRADING` | Already does, with the New Year restart. No second entry |
| The eight trials that read headlines (the one above among them) | `INDEX_AND_VISA_NEED_CONTEXT` | Already do, with the New Year restart |
| Price move before a company filing | `STOCK_MOVES_NEED_TRADING` | 13 January, 12:00 UTC |
| Stock facts and pack-fed scenario comparisons | the six prompt switches, `BET_HEADLINES_NAME_SIDE`, `PEER_MOVES_SAME_SPAN` | 3 January, 12:00 UTC (their own registrations) |
| Written probabilities | `SCENARIO_ODDS_LAST` | With the switch: only scenarios written with it count |

"Price move before a company filing" is judged by the nightly counts, which compare each filing with the moves of a week earlier. For nine days after the switch that
earlier week still holds the thin and repeated moves, about a fifth of them, and the rule would look worse than it is. So it begins ten days later.

The trials that need a move of 5% or 8% can lose a false or repeated move too, rarely. They are judged by hand checks of the alerts they raise, so they go on.

**If the switches go on later than 3 January, 12:00 UTC:** move `LOG_CHECK_2` to a time after they are on. The odds, filing and scenario counts follow it. Then the
trials in `LOG_CHECK_2_READS` need `LOG_CHECK_2` as well, and a test fails until they have it. For most of them that is a third restart, at which the page calls the
inputs unsettled and the owner decides. `INDEX_AND_VISA_NEED_CONTEXT` alone going on in time avoids that for all but the development rule.
