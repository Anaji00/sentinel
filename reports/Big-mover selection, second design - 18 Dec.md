# Choosing the analyst's big movers, second design: pre-registration, 18 December 2026

Written before the code. The first design (reports/Big-mover selection pre-registration - 18 Dec.md) failed: on 18 December the stocks it
picked had a median quality of 43.25 against 47.5 for everything offered. Until this one passes, slots go to the first to arrive.

## What was wrong

The score averaged company quality with the size of the move, so a large move could buy a weak company in. The slots kept for new movers made it worse:
with one to three new stocks to choose from, whatever was there was taken.

## What changes

1. **Quality is an entry requirement, not a term in a sum.** A stock is eligible only if its company quality (mean of the stored quality and
   balance-sheet percentiles) is at least 50, the middle of all scored stocks, **and** at least the median of that session's pool so far.
   No figures, no entry. The same for a stock with no live price or no normal daily range.
2. **Among eligible stocks, the most unusual move goes first**: today's move over the stock's normal daily range, divided by one plus the number
   of stocks already chosen today from its sector. The old weights (the average, the 25, the 4 and the 15) are gone, and none replaces them.
3. **A slot is not spent for the sake of it.** Every second slot still goes to stocks that have emerged since, but if none is eligible it is
   open to all eligible stocks, and if there is none of those either it waits for a later round.
4. **The model only ever sees eligible stocks** (12 at most), so it cannot pick a weak one. It may still hold.

Unchanged: the pool, rounds every 30 minutes from 10:00 to 15:30 New York time, slots opening evenly, at most one model call a round, the score's
order when the model gives no valid answer, 8 of 24 slots.

## How it is tested

In test mode, from 21 December. Each round runs on the real clock with live prices and the real model, and its picks are **recorded and nothing
else**: no analysis, no slot used. The real slots stay first come, first served. Every waiting stock is stored with its figures, eligible or not.
Cost: at most 12 short hosted calls a day. Test mode stops by itself after 31 December.

Sessions: 21, 22, 23, 24 (half day) and 28 December, read after the close on the 28th. A session that loses more than two rounds to the host being off is
replaced by the next one, up to 31 December. Fewer than five sessions is no result, not a pass.

## Pass marks

- T1, spread: picks fall in at least 5 different rounds (3 on the half day) in at least 4 of the 5 sessions.
- T2, later movers: in at least 3 sessions, one pick or more first alerted after 11:00 New York time. If fewer than 3 sessions have an eligible
  stock like that, T2 is not judged and the test is extended rather than passed.
- T3, not starved: at least 6 of the 8 slots used in at least 4 of the 5 sessions. This is the likely way for a strict entry rule to fail.
- T4, the move is not traded away for quality: over all sessions, the median move of the picks, in normal daily ranges when picked, is at least
  the median of all stocks waiting in the same rounds, eligible or not.
- T5, the model: a valid answer in at least 80% of the rounds where it is asked.
- Check on the code, not evidence: every pick is at or above both quality floors. This is true by design, so it counts for nothing.

**Decision.** All of T1 to T5 pass: the owner is asked whether to switch it on. T5 alone fails: the score's order is replayed by itself on the
same sessions, and is proposed only if it passes T1 to T4. Any of T1 to T4 fails: it stays off, and there is no third design on these sessions.

Report only: how often the model and the score disagree, and how far each side's stocks moved against SPY over five sessions, beside the stocks that
took the real slots. Whether the analyst's calls are any good is still mark 7 (60 graded calls, 52%), which the first-come calls are counting towards.

17 and 18 December are used only to see that the rule does not leave the slots empty. They gave the idea, so they are not evidence.

## Feasibility check on 17 and 18 December (score order, not evidence)

All 8 slots filled on both days, over 8 rounds, with 18 to 21 and then 4 to 9 stocks eligible. One weakness is visible and is left as it is: a stock
whose move has since faded can still take a slot late on a quiet day (Vertiv on 18 December stood at +0.01%). The model may hold instead, and T4 is
the mark that catches it if this is common.
