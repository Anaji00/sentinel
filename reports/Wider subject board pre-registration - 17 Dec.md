# Wider subject board: what is tested, fixed before any result

Written 17 December 2026, before the wider board had read a single live figure. Built because the owner asked for the
expansions N2 to N9 on 17 December; N2 is this.

## What runs

- Five more kinds of data, each one figure a day per stock, for the about 1,945 stocks with a numbers card:
  - borrow fee: the day's rise against the rises of the past 60 days;
  - implied volatility (at the money): the same;
  - Wikipedia page views: the day's level against the past 60 days' levels;
  - short interest: a new FINRA report's rise in days to cover, against every card stock's rise in the same report, for one
    day after the job first sees a report that settled within 16 days;
  - the Reg SHO threshold list: a stock new on the list after 10 list days off it, scored by how often it was listed in
    the 60 list days before.
- Only rises count. Each is scored as the board scores price: -log10 of the latest figure's rank, unusual at 2 or more
  (about 1 in 100). Groups: borrow fee, short interest and Reg SHO are one group ("short"), implied volatility joins
  option flow ("options"), page views are their own ("attention").
- The wider board is the main board's readings plus these, with the same two-group rule. Only the subjects it adds (not on
  the main board in the same hour) are recorded, in `subject_board_wide`, with the same 8-day re-entry rule.
- The main board, its table, its key and its test are unchanged. The wider board's key is read only by the dashboard. It
  sends no alert, starts no investigation and calls no model.

## The test

The main board's Test 1, unchanged, on the wider board's entries: move against SPY over 1 and 5 sessions from the next open,
divided by the stock's usual move, against the same matched control (same size band of the previous session, the 1,000
most traded names, entries near earnings reported apart and not judged).

- Pass: at least 50 judged entries on 10 days, mean excess over the control with t of 2 or more over entry sessions, at
  both 1 and 5 sessions.
- Judged once, after 60 recorded sessions (about mid-March 2027). Fewer than 50 judged entries by then is "too few", not
  a pass.
- Only a pass allows the five kinds onto the main board, and then only by a new registration for the main board's test.

## What it is not

Nothing here changes what the paper book trades, and retail posts (record-only since 26 November) are not among the kinds.
