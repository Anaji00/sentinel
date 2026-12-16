# Stock shock coverage: pre-registration, 16 December 2026

Written before any of the changes below has run live. The owner said "build all fixes, proposals, and recommendations" on 16 December 2026 after the stress test (tests/test_daily_crises.py, artifact section "Stress test, 16 December").

## What the stress test found

- Between 23 November and 11 December, stocks worth $1B or more moved 10 points or more beyond SPY 341 times. For 169 of them the platform recorded nothing about the stock that day. 114 had a price event, and 78 raised an alert other than the peer-split rule.
- None of the 5,381 radar "heavy trading" events from 9 to 16 December carried the day's move. The collector computes it and sends it, but the enricher did not copy it.
- Radar scores measure minute volume only (mean 0.39, 90th percentile 0.54). The stock-shock rules need 0.6 and a move of 8% or more.
- In the replay, 4 of 25 single-stock and crypto cases raised an alert.

## Changes

| | Change | Switch |
|---|---|---|
| a | The radar event carries the day's move and the overnight gap the collector sent. | none (a data fix) |
| b | A radar event on a stock moving 8% or more on the day scores at least 0.6, rising to 0.9 at a 30% move. The volume score is kept when it is higher. | `RADAR_MOVE_SCORE=0` turns it off |
| c | One event per stock, per day and direction, when a stock worth $1B or more moves 8 points or more beyond SPY on at least $250K of trading on the radar's IEX feed (a few percent of all trading), during the US session. It is made from the radar's existing sweep, with no new data and no model call. It raises no alert alone; the existing stock-shock rules join it to news and filings. | `DAY_MOVE_EVENTS=0` turns it off |
| d | The three stock-shock rules (news after a shock, shock after news, shock after a filing) also try the other companies a headline names when the primary subject has no move. "Morgan Stanley downgrades Tesla" can then meet Tesla's move. | rule flag `named_subjects` |
| e | Crypto headlines naming USDC, USDT or Tether are read as crypto news. | none |

The 8% bar and the rules' other conditions are unchanged.

## Pass marks

Judged at the trial-rule review on 29 December 2026 and again after 10 full US sessions, whichever is later. A failing item is switched off. It is not re-tuned and re-judged on the same sessions.

1. **The move is carried (a).** At least 99% of radar events in regular sessions carry `change_pct_day`.
2. **The score lift is narrow (b).** At most 15% of radar events in a session are lifted. Lifted events have |day move| ≥ 8%.
3. **The day-move volume is sane (c).** Median sessions have 5 to 60 day-move events. No ticker appears twice in one direction on one day. There are none on weekends or holidays, and all are for names in the $1B+ cap table.
4. **Coverage rises.** Over the 10 sessions, re-run the recall query (moves ≥ 10 points beyond SPY for $1B+ names). The share with any price event must reach at least 90%, up from 33%. The share with an alert other than the peer rule must reach at least 40%, up from 23%.
5. **Alert load stays bounded.** The three stock-shock rules together raise a median of at most 25 alerts a session.
6. **Named subjects are right (d).** At most 30% of those rules' alerts come through a named subject. In a hand check of 20 such alerts, at least 18 name the right stock.
7. **Noise stays quiet.** All 10 noise cases in tests/test_daily_crises.py stay silent with every change on. This is checked before deploy.

## Known gaps kept after this change

- Moves under 8% whose story names another party: downgrades, activist stakes, strikes.
- Block sales whose story names only the seller (Archegos).
- Stablecoin depegs: there is no free stablecoin price feed in the platform.
- A macro surprise joined to a broad index move.
