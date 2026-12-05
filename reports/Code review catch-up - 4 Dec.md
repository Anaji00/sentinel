# Code review catch-up, 4 Dec 2026 (about 03:35 to 03:50 UTC)

Read only. Nothing was edited, deployed, restarted or committed. Queries were small and recent. One read of the practice account (GET only)
for two orders and holdings.

## Findings, most serious first

### 1. A close order the venue rejects is counted as sent, and the position stays
- 3 Dec: risk-off closes for CPRT (24.0482 shares) and DG (5.5046) went at 14:42 UTC. The venue now shows both as **rejected**, 0 filled.
- At 15:18 the routine run resent them under the same client id. The venue refused it as a duplicate; `_submit` (services/agents/auto_trader.py,
  the `duplicate` branch, about line 1317) tries the next id only when the earlier order is CANCELLED. A REJECTED one falls through, is
  stored as `duplicate`, and returns True: "already sent earlier today". The run record counts no failure.
- At 03:36 UTC on 4 Dec the account still held both, in full.
- These are the only two `duplicate` rows on record. Why the venue rejected the first orders is not stored.
- Same path for a flip-close: it is only added to `_unfilled_closes`, which does block the flip-open.
- Suggested: treat an earlier REJECTED order with nothing filled like CANCELLED (next suffix, at most three), count it as failed if all are
  refused, and store the venue's status. **Execution logic: needs the owner's yes.**

### 2. Scenario claims can be settled by what was already known (my code, 30 Nov)
- A claim starts at the last *finished* session. For a scenario written in pre-market or during the session, that day's move counts.
- Of 44 settled claims, **15** (7 met, 8 not met) were settled by the session under way, or its pre-market, when the scenario was written.
  The pre-registration says claims never count what the scenario was written from. That is not true as built.
- Claims a model labelled include "price rebound 30m", "price swing 5m", "price change 1m", "trade volume percent change 1m" and
  "price breach of support level $X" (given the usual-range bound). The rules refuse intraday and unknown words; the model path only
  refuses a shorter list that misses these forms.
- 9 of 37 price claims need a move under 1%.
- Suggested: start at the first session that closes after the writing day's session, require the model path to pass the same
  word test (or refuse minute and level forms), raise the claim version, and restart the count. No result has been read against its bar
  (200 settled), so nothing is lost but 44 rows. Record only; no trading effect.

### 3. Graph updates are dropped for good in a short DNS outage
- 2 Dec 16:22 to 3 Dec 13:18: 37 ontology proposals ended permanently failed ("Couldn't connect to neo4j", "Cannot resolve address").
- The queue retries 3 times after 2, 4 and 8 seconds (`_republish_after_backoff`, cap 30 s). This host's DNS failures come in longer bursts.
- Suggested: longer waits for temporary errors (for example 30 s, 2 min, 10 min) and add "cannot resolve" to the temporary list.

### 4. The day-one share limits on research calls and scenarios work; two features say little so far
- Scenarios: 12, 11, 12 a day (1 to 3 Dec); all carry a research pack and a stock. No single alert type took more than a third.
- Claims: 190 unmeasurable, 58 compiled (44 settled, 14 open). 109 unmeasurable compare stocks or need other data.
- Pack-fed second draft, 10 pairs of the 40 needed (no reading yet): causes named without evidence 16 against 16; signals checkable 26 of 73
  written against 33 of 67; price bounds inside noise 11 of 20 against 5 of 22.
- Cause finder: nothing recorded. Only 2 of 37 packs showed an unusual move (one had no headline, one was SPY). The trigger is very narrow.

### 5. Sizing and rules since 1 Dec
- The running trader has long 1.0, short 0.4, day loss 6%, drawdown 20%, 21-day underperformance 10%, name cap 3%: as recorded.
- Known and unchanged: the drift check uses the dollar net (0.6) while the book's measured market sensitivity moved between 0.6 and 1.22.
- All eight 1 Dec rules have fired (62 activist stake, 37 move-before-filing, 30 filing then news, 17, 12, 8, 7, 6). All stay unproven; review 29 Dec.
- Trader: one restart, 2 Dec 16:07 UTC, after the laptop gap: it found its lease expired, exited, restarted and ran at 16:09. As designed.
- 767 orders from 30 Nov to 3 Dec; the 2 above are the only error rows.

## Uncommitted work (29 changed, 46 new files)
- Alternative data: events typed `alt_data_reading` are dropped at the correlation consumer and before any agent dispatch; the analyst's case
  facts leave out their `context` lines. No alert rested on one in two days. Requested scenarios can quote up to two such lines, marked as
  not predictive.
- Macro source switch: releases are deduplicated per series by observation date, which the change keeps. One `macro_release` in four days, from
  the old source, so the new publishers have not been seen to publish; another chat is still deploying them.
- Not reviewed line by line: the alternative-data collectors and screens, the new publisher parsers, the platform-health section, migration additions.
- The correlation memory limit is 3.5 GB; it used 2.4 GB when read. The cause of its three restarts was not isolated.

## Tests
Full suite, finished later on 4 Dec while other builders were editing the same tree: 7746 passed, 26 skipped, 3 failed
(`test_manual_percent_arithmetic_is_gone_from_components`, `test_figures_do_not_inherit_the_readers_locale`,
`test_the_allowance_is_counted_across_restarts`: frontend and macro publishers, not this chat's files).
