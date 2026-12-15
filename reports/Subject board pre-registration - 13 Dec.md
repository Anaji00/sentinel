# Subject board: what is tested, fixed before any result

Written 13 December 2026, before the board had produced a row.

## What runs

- Each finished day, one row per subject and kind of data in `subject_readings`, never overwritten.
- Hourly, the subjects with at least two independent kinds unusual in the last 24 hours. News plus price or volume alone does
  not count: a story and the move it caused are one thing.
- A subject's first appearance is recorded in `subject_board`, and it is not recorded again for 8 days, so one episode is
  one entry. No alert is sent and no existing alert is changed.

## Test 1: do board stocks move more?

- Measure: move against SPY over 1 and 5 sessions from the next open, divided by the stock's usual move.
- Control: the same figure, same date, for stocks (a fixed sample of 80) whose previous session was in the same size band
  (under 1, 1 to 2, over 2 times usual). The previous session is the one before the outcome's first. Entries with fewer
  than 5 matching stocks are counted and reported, not judged.
- Pass: at least 50 entries on 10 days, mean excess over the control with t of 2 or more over entry sessions, at both 1 and 5 sessions.
- Judged once, after 60 recorded sessions. Only a pass allows board alerts to be sent or single-rule alerts to be demoted.

## Test 2: are the investigator's directions right?

- Measure: the five-session move against SPY, in the direction called.
- Both hosted models' calls are pooled (the second answers when the first has no quota) and each call records which.
- Pass: at least 100 graded calls with a hit rate above 55%. Stop date: 15 April 2027; if it has not passed by then, the
  investigator is switched off.

## Test 3: a learned model on the readings

- The board job runs it weekly and logs the result. Only days stored as they happened are used; the first 35 days, filled in
  afterwards, are history for the counts and are not test data.
- Pass: over at least 6 test weeks, rank correlation above that of "how much it moved yesterday" alone, t of 2 or more.
- Not run for a decision before 15 March 2027.

None of the three changes what the paper book trades.
