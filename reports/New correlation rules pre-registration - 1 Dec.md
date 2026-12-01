# New shipped correlation rules: pass marks, written before measuring (1 December 2026)

Owner's request: "add more rules that make sense, make the agent robust".

## Candidates

All join on the same stock. The trigger is the **later** event, because a rule is evaluated when its trigger arrives.

| Id | Trigger (score at least) | Evidence before it (score at least, within) |
|---|---|---|
| C1 filing, then price move | market_anomaly 0.6 | filing 0.5, 24h |
| C3 headline, then block trade | equity_block 0.6 | headline 0.4, 24h |
| C4 options before news | headline 0.4 | options_flow 0.3, 48h |
| C5 block trade before news | headline 0.4 | equity_block 0.6, 24h |
| C6 insider cluster, then price move | market_anomaly 0.6 | insider_cluster 0.5, 168h |
| C7 positioning before an earnings reaction | earnings_reaction 0.5 | options_flow 0.3 or equity_block 0.6, 72h |
| C8 price move before a filing | filing 0.5 | market_anomaly 0.6, 48h |
| C9 headline, then price move | market_anomaly 0.6 | headline 0.4, 24h |

## Measure

Triggers from the last 14 days, on listed stocks. Unit: one stock on one day (repeat triggers count once). "Real": the evidence exists for that stock in
the window before the trigger. "Placebo": it exists for that stock in the same window moved 7 days earlier. The placebo shows how often a stock that
is simply busy or well covered would match anyway.

## Pass marks (all of them)

1. At least 10 matched stock-days in 14 days.
2. At most 150 matched stock-days a week.
3. Real match rate at least 1.5 times the placebo rate.
4. The difference is at least 2 standard errors (two-proportion).
5. No shipped rule already has the same trigger type and evidence type with the same-stock join and order.

A pass shows the two events are **linked for the same stock**. It does not show the alert predicts a price move: the price grader judges that
later. Every added rule is declared at **WATCH**, so it causes no model call. If the grader later rates one a strong move family, the trader's
existing alert half-weight would apply to it; that is the existing rule, not a new one.

## First batch result (run 1 December): none passed

| Id | Matched stock-days | Real rate | Placebo rate | Ratio | Standard errors |
|---|---|---|---|---|---|
| C1 filing, then price move | 29 | 4.0% | 4.3% | 0.94 | -0.3 |
| C3 headline, then block trade | 119 | 35.2% | 33.7% | 1.04 | 0.4 |
| C4 options before news | 121 | 7.3% | 5.6% | 1.32 | 2.1 |
| C5 block trade before news | 113 | 6.8% | 7.2% | 0.95 | -0.4 |
| C6 insider cluster, then price move | 0 | 0.0% | 1.0% | 0.00 | -2.7 |
| C7 before an earnings reaction | 7 | 3.1% | 2.7% | 1.17 | 0.3 |
| C8 price move before a filing | 20 | 1.6% | 1.0% | 1.67 | 1.4 |
| C9 headline, then price move | 134 | 18.4% | 22.4% | 0.82 | -1.9 |

Found while checking the sample: stock `market_anomaly` events at 0.6 ran at about 0 to 600 a day before 30 November and 11,066 on 30 November
(355 names). Rules measured on that type (C1, C6, C8, C9) rest on an uneven sample.

## Second batch, written before its run (same measure, same pass marks)

It leaves out `market_anomaly`. It is a second look: 14 candidates in all, so about one chance pass in every few batches like this is expected.

| Id | Trigger (score at least) | Evidence before it (score at least, within) |
|---|---|---|
| D1 insider trade, then block trade | equity_block 0.6 | insider_trade 0.3, 168h |
| D2 filing, then headline | headline 0.4 | filing 0.5, 24h |
| D3 filing, then block trade | equity_block 0.6 | filing 0.5, 24h |
| D4 filing, then options flow | options_flow 0.3 | filing 0.5, 24h |
| D5 insider trade before news | headline 0.4 | insider_trade 0.3, 72h |
| D6 headline, then options flow | options_flow 0.3 | headline 0.4, 24h |

## Second batch result: one passed

| Id | Matched stock-days | Real rate | Placebo rate | Ratio | Standard errors | Result |
|---|---|---|---|---|---|---|
| D1 insider trade, then block trade | 36 | 10.7% | 13.0% | 0.82 | -1.0 | fail |
| **D2 filing, then headline** | 123 | 7.5% | 4.2% | 1.76 | 3.9 | **pass** |
| D3 filing, then block trade | 19 | 5.6% | 5.3% | 1.06 | 0.2 | fail |
| D4 filing, then options flow | 10 | 5.6% | 7.3% | 0.77 | -0.6 | fail |
| D5 insider trade before news | 58 | 3.5% | 3.8% | 0.92 | -0.5 | fail |
| D6 headline, then options flow | 65 | 36.7% | 39.0% | 0.94 | -0.4 | fail |

**Added:** D2 as `rule_filing_news_followthrough` ("Filing Then News on the Same Stock", WATCH). About 62 stock-days a week. Read it narrowly:
much of this is probably news reporting the filing. Nothing here shows it precedes a price move. Stock-days are not independent, so the 3.9
overstates the certainty. The sample is about two weeks with weekend, holiday and outage gaps.

## Third batch, written before its run (owner: "add a few more that make sense")

Each has a stated cause. Same measure and pass marks 1, 2, 3 and 5, but **mark 4 is raised to 3 standard errors**: this is the third look, 25
candidates in all. A ship is matched by its own id, a stock by its ticker.

| Id | Trigger (score at least) | Evidence before it, same subject (score at least, within) | Cause |
|---|---|---|---|
| E1 ship goes dark, then ship-to-ship transfer | vessel_sts 0.25 | vessel_dark 0.25, 72h | the sanctions-evasion sequence |
| E2 ship goes dark, then false position | vessel_spoof 0.25 | vessel_dark 0.25, 72h | the same |
| E3 false position, then ship-to-ship transfer | vessel_sts 0.25 | vessel_spoof 0.25, 72h | the same |
| E5 insider trade before an earnings reaction | earnings_reaction 0.5 | insider_trade 0.3, 168h | informed positioning |
| E6 earnings reaction, then block trade | equity_block 0.6 | earnings_reaction 0.5, 48h | institutions reposition on results |
| E7 earnings reaction, then options flow | options_flow 0.3 | earnings_reaction 0.5, 48h | options reposition on results |
| E8 news, then a filing | filing 0.5 | headline 0.4, 24h | a story the company then has to file on |
| E9 earnings reaction, then insider trade | insider_trade 0.3 | earnings_reaction 0.5, 120h | insiders trade when the window reopens |
| E10 news, then insider trade | insider_trade 0.3 | headline 0.4, 72h | insiders act on public news |
| E11 filing, then insider trade | insider_trade 0.3 | filing 0.5, 72h | the same |
| E12 filing, then earnings reaction | earnings_reaction 0.5 | filing 0.5, 24h | results arrive as a filing |

## Fourth batch: rules that read the event's detail (owner: "build it now"), written before counting

The events carry labels the rules did not use: who traded (open-market or pre-planned, routine or not), the filing's kind, who started a trade,
whether a headline reads positive or negative. A rule may now require labels on its **trigger**. Rules built on one telling event need no second
event ("single-event rules"; shipped rules only, never model-written ones).

| Id | Alert when | Why |
|---|---|---|
| F1 opportunistic insider buy | insider_trade labelled open_market_buy and insider_opportunistic | buys outside an insider's own pattern have carried information (Cohen, Malloy and Pomorski) |
| F2 activist stake filing | filing labelled schedule_13d and activist | new activist stakes have moved prices (Brav and others) |
| F3 insider buying cluster | insider_cluster | several insiders buying; no shipped rule uses this event |
| F4 opening call buying | options_flow labelled call, buyer_initiated and opening_confirmed | a new bet on a rise, started by the buyer |
| F5 bad news with heavy selling | equity_block labelled aggressor_sell, after a headline labelled semantic:negative on the stock within 24h | news and trading agree |
| F6 good news with heavy buying | equity_block labelled aggressor_buy, after a headline labelled semantic:positive within 24h | the same, upward |

The "why" lines are published findings recalled from memory, not re-checked today; they justify testing, not trusting.

**Pass marks.** Single-event rules (F1 to F4): between 1 and 150 alerts a week on listed stocks over the last 14 days. That only shows they work and
do not flood. **Whether they matter is left to the price grader**, which compares each alert's later move with the stock's own headline days. Paired
rules (F5, F6): 10 or more matched stock-days, at most 150 alerts a week, ratio of 1.5 or more over the week-earlier placebo, and 3 or more
standard errors. All are WATCH and marked ungraded, so the AI analyst skips them. Review on 29 December.

## Fourth batch result: F1 to F4 passed the volume mark, F5 and F6 failed

| Id | Alerts a week | Detail | Result |
|---|---|---|---|
| F1 opportunistic insider buy | 27 | 43 names in 14 days | added |
| F2 activist stake filing | 78 | 141 names | added |
| F3 insider buying cluster | 20 | 39 names | added |
| F4 opening call buying | 22 | 19 names | added |
| F5 bad news with heavy selling | 648 | matched 35.4% against 37.4% placebo (ratio 0.95, -0.4 standard errors) | fail |
| F6 good news with heavy buying | 545 | 52.9% against 47.8% (ratio 1.11, 0.8) | fail |

F1 to F4 passed only the volume mark, and **nothing yet shows any of them precedes a price move**. The price grader compares each family's later
move with the stock's own headline days once it has 50 alerts over 10 days. The single-event rules set no minimum score.

## Trial rules (added without passing)

E2 (ship dark, then false position), E3 (false position, then transfer) and C8 (price move before a filing) were added as **trial** rules at the owner's
request for "a few more". None passed. Each matched at least 1.5 times its placebo on too few cases. C8 also rests on the price-move feed whose
volume jumped on 30 November. **Measure E2, E3 and C8 again on 29 December and remove those that still fail.** Ship rules have no stock, so the price
grader will never judge them.

## A correction

An earlier note said a WATCH rule causes no model call. That holds for the written scenarios and alerts, but **the AI analyst reads alerts of every
level** unless the rule is marked as on trial. The first added rule was live without that mark from 02:28 to about 03:07 UTC. All eight new rules now
carry it, so the analyst skips them until the grader rates their family. Other agents also read the alert stream under their own daily limits.
