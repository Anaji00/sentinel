# Pattern expansion plan, 5 December 2026

Asked by the owner: "we need to do more than spot patterns and we need more patterns", then "build all" and "expand what sentinel does".

## Built (5 Dec; uncommitted, not deployed when written)
- Base: `shared/patterns/` contract, `services/pattern-runner`, follow-up table (migration 0127), "what usually followed" on alerts.
- 24 patterns from six sessions. A read-only trial on live data at about 19:20 UTC ran all 24 without a failure: 64 findings inside the
  daily caps, peak memory 373 MB of the 768 MB limit. Follow-up checks could not run there: the table does not exist until the rebuild.
- Not done: the theme follow-up was not moved onto the new table. The alternative-data and agent sessions hit their usage limit; their
  pattern files and tests are in, their build notes are not.
- Only the lagging-stock, category-revenue and dispersion patterns have a newly written test. Write the pass bar for any other before
  reading its record.

## The plan as first written
Sources: notes from the layer audit, quant, agent, anomaly-score, alternative-data and senior engineering sessions (about 27 proposals,
several overlapping). Their counts are theirs unless marked; none of the new patterns has been tested.

## The gap
In the last 14 days the system stored 7,318 alerts on 2,039 subjects (counted by the layer audit). None carried a record of what happened next.
Only five rule types get a follow-up, added today with the theme alerts. Five of the six sessions independently asked for the same thing:
one place to say "check this on that date, and record whether it held".

## What every pattern should do
Spot it, give the cause lines it can cite (or say none was found), say what usually followed with the number of cases and dates (or "too few"),
name up to three things to check and when, then come back and record whether they held.

## Build order
### Stage 1: the shared base (engineering estimate about 3 days)
- One small contract per pattern: trigger, evidence, history, checks, grade, a daily alert budget, and model calls (default none).
- One runner in a small service of its own, because correlation has already peaked at 3.29 of its 3.5 GiB. The machine's limits are already
  over-committed, so measure the new service's memory before fixing its limit.
- One follow-up table keyed on the alert. The agent session would rather extend the scenario verdict tables; this plan takes a new table
  and reuses their verdict wording.
- Port the theme follow-up onto it as the proof.

### Stage 2: first patterns (no model calls, no direction or return claim)
| Pattern | From | What it adds after spotting |
|---|---|---|
| Did it hold, at 1 and 5 sessions, starting with peer-decoupling alerts (42% of alerts) | layer, quant, agents | verdict per alert and a running count |
| What usually followed, on the alert itself | layer | cases and dates, or "too few" |
| Strait episodes: opened, followed weekly, closed | alternative data | past episodes and how long they lasted |
| A feed changes character, a detector goes quiet, one family floods | anomaly, engineering | names the likely fault, rechecks next day |
| Two detectors citing the same evidence count as one | engineering | stops false agreement |
| Old story told again; story disputed | agents | quotes the first telling or the denial (disputed: kept only if 50 hand checks reach 0.8 precision) |
| Nightly check of the stored "chance of a big move" figures | anomaly | says whether the stated chances came true |
| Company's own filing arrives after an alert | agents | quoted confirmation or contradiction |

### Stage 3: new patterns that need a test registered before anyone looks
Large move with no stored cause; several signals but a flat price; options or after-hours block before any news; a quiet stock before a big
move; a tied stock that has not moved yet (the connected-company test already counts from 7 December); readership with no headline or filing;
related alerts joined into one case; usual cross-asset relationships breaking.

### Stage 4: long waits
Borrow stress on held shorts (most of a year); satellite heat after a reported terminal strike (late January at the earliest); retail
categories against later company revenue (about a year); book sensitivity drifting from what was sized (about two months of record);
a return-dispersion state (needs registration, close to ideas that failed).

## Model use
Stages 1 and 2 need none. The only new call proposed anywhere is one hosted write-up when a case reaches three kinds of evidence, capped daily.

## Not to be rebuilt (already failed)
Nine alternative-data tests against returns; a higher anomaly score as a selector; linked-company drift after a shock (7 Nov);
model price calls and the model filing reader; news tone as a model input; debate or self-correction steps.

## Found on the way
- The 14:45 UTC rebuild was recorded as an unexplained correlation stop; cause not established.
- The news-ripple job's first pass held the event loop for 1.8 seconds (reported by its author, not fixed).

## Decisions for the owner
1. Build stages 1 and 2 (recommended).
2. Whether a pattern runner may be added as a new service.
3. Nothing here changes position sizing, caps, the kill switch or execution.
