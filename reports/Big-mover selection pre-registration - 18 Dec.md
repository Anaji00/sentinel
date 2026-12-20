# Choosing which big movers the analyst looks at: pre-registration, 18 December 2026

Written before the code. Owner's request, 18 Dec: spread the 8 big-mover slots through the day, make it dynamic, and have a background
model call choose the stocks that belong, on company quality and on the other movers that emerge.

## Why

The 8 slots went to the first alerts to arrive. In dry runs they were gone by 14:33 UTC on 17 December, three minutes after the open, with
about 45 stocks qualifying that day, and by 11:05 UTC on 18 December, before the open. Nothing compared one stock with another.

A second fault was found while designing this. The model budget refuses work under an importance bar, and it reads the alert's own
confidence. Trial alerts score low there (0.21 to 0.37 on 18 December; refused alerts averaged 0.36), so a big mover could use a slot and
then be refused its model call.

## What is built

1. **A waiting pool.** A big-mover alert that passes the existing checks ($1B or more, ranked by the stock model, not analysed today) waits
   in a pool for its session. One that arrives after the close waits for the next session.
2. **Slots that open through the day.** Every 30 minutes, from 30 minutes after the open to 30 minutes before the close, a round runs. The
   slots open evenly over those rounds (12 on a full day, 6 on a half day). A slot not used stays open for later rounds.
3. **A score.** The mean of two numbers from 0 to 100, with no tuned weights:
   - company quality: the mean of the stored quality and balance-sheet percentiles. Unknown counts as 25, not as a pass.
   - how unusual the move is now: the day's move so far over the stock's normal daily range, full marks at 4 times.
   Each stock already chosen today from the same sector takes 15 points off, so one sector's wave does not take the day.
4. **A model call.** The 12 best by score go to the analyst's own hosted model with their figures, their latest headline, how many other big
   movers share their sector, and what was already chosen today. It may pick up to the open slots, or none.
5. **Fallback.** If the model is refused, fails, or names nothing valid, the score's own order fills the open slots and the round says so.
6. **A record.** Every stock offered in every round is stored with its figures, whether it was chosen, by whom, and whether the score alone
   would have chosen it.

**Cost.** At most one call a round, so 12 a day. No call when no slot is open, when nothing waits, or when the last round held and nothing
new has arrived. A chosen stock's analysis is not put to the importance bar again: it was ranked here, and at most 8 a day are.

The total stays 24 a day: 8 for big movers, 16 for ordinary alerts. `ANALYST_SHOCK_SELECT=0` restores first come, first served.

## Pass marks

**Replay, before it ships** (17 December, the only full day of alerts; score order only, prices as of each round). Alert arrival times were
already known when this was written; quality and the picks were not.

- R1. The day's picks fall in at least 5 different rounds.
- R2. At least one pick first alerted after 11:00 New York time.
- R3. The median quality of the picks is at least the median of all stocks offered.
- R4. Never more than 8 picks, never the same stock twice, and no round picks more than its open slots.

**Live, read after the 28 December close** (five sessions from 21 December; the 24th is a half day).

- S1. In at least 3 of the 5 sessions a stock that first alerted after 11:00 New York time is chosen. A session with no such stock waiting
  is left out of the count.
- S2. The median quality of chosen stocks is at least the median of all offered.
- S3. The model gives a valid answer in at least 80% of the rounds in which it is asked. Under that, the score chooses alone.
- S4. At most 12 selection calls and 24 analyses a day.

**Whether the calls are any good** is still mark 7 of the everyday coverage pre-registration, unchanged: after 60 graded calls, right at
five sessions over SPY at least 52% of the time, or the route is withdrawn. No call was made before this change, so it is one series.

Report only, not a mark: how calls the model and the score agreed on did against calls only the model chose.

No re-tuning of the weights, the 25, the 15 or the 4 on these same days if a mark fails.

## Result of the first replay, and the change made after it (18 December, before anything went live)

17 December, score order: R1 passed (8 rounds), R3 passed (median quality 71 chosen, 56 offered), R4 passed. **R2 failed: no pick first alerted
after 11:00.** The 38 stocks waiting at the first round stayed in the pool and outranked every later mover.

The weights are untouched. One structural change: **every second slot of the day is a new-arrivals turn**, open only to stocks first alerted
since the last such turn (or since the first round). With no new arrival it is open to all. It makes R2 likely by design, so on
17 December it proves nothing. It is judged on a day not used to design it:

- **18 December session, replayed after its close, score order, R1 to R4 as written.** Alerts up to 15:15 UTC that day had been listed when
  this was written; their quality, scores and the rest of the session had not. If any of R1 to R4 fails, the selector is switched off before
  Monday's open and slots go back to first come, first served. Until then it cannot act: 18 December's 24 slots are already used.
- R2 is left out of the count only if no qualifying stock first alerts after 11:00 that day.

## Trial of the model, 17 December, same day as designed on (18 December, 15:30 UTC)

Not a mark. The first run got no answer at all: the hosted model was overloaded (HTTP 503) and the score chose all 8. The second got 3 valid
answers in 8 rounds. The replay runs a day in seconds, so one refusal (30 seconds' rest for the provider) also fails the next rounds; live
rounds are 30 minutes apart. S3 is therefore read only from live rounds.

The three answers kept to the list and the open slots. One agreed with the score (AVGO), two did not: CarMax over Rambus at 10:00 New York
time, for a larger move with a specific cause, and Rambus over Moderna at 11:30, for quality. No inference about quality of judgement is made
from three answers.

## Result on 18 December: failed, switched off (18 December, after the close)

Score order, 29 stocks in the pool, 8 picks (BB, CRWD, KMX, ETN, CORZ, RDDT, ASTS, STRL).

- R1 passed: 8 different rounds.
- R2 passed: ETN and RDDT first alerted after 11:00.
- **R3 failed: median quality 43.25 for the picks, 47.5 for all offered** (8 and 26 stocks with a figure).
- R4 passed.

As registered, the selector is off from before Monday's open (`ANALYST_SHOCK_SELECT` now defaults to 0) and the slots go back to first come,
first served. Nothing is re-tuned on 17 or 18 December. S1 to S4 are not read, since it does not run. The code, the table and the tests stay. A
new try needs a changed design, new marks, and sessions from 21 December on.
