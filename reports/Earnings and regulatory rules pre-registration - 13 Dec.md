# Earnings and regulatory events as rule evidence: pass marks, written before measuring (13 December 2026)

Owner's request: "fix all 9 and build the expansion". Gap: earnings reactions, earnings reports and regulatory events start no alert and support none.

These three types are written by jobs, not published to the correlator, so they can only be evidence: the trigger is the later news, options or block
event on the same stock.

| Id | Trigger (score at least) | Evidence before it (score at least, within) |
|---|---|---|
| E1 earnings reaction, then headline | headline 0.4 | earnings_reaction 0.5, 72h |
| E2 earnings reaction, then options flow | options_flow 0.3 | earnings_reaction 0.5, 72h |
| E3 earnings reaction, then block trade | equity_block 0.6 | earnings_reaction 0.5, 72h |
| E4 regulatory event, then headline | headline 0.4 | regulatory_event 0.3, 72h |
| E5 regulatory event, then block trade | equity_block 0.6 | regulatory_event 0.3, 72h |
| E6 earnings report, then headline | headline 0.4 | earnings_report 0, 48h |
| E7 earnings report, then block trade | equity_block 0.6 | earnings_report 0, 48h |

## Measure and pass marks

The same as `New correlation rules pre-registration - 1 Dec.md`: triggers from the last 14 days, one stock on one day; the evidence must already have
been stored when the trigger was; placebo is the same window 7 days earlier. All of: at least 10 matched stock-days; at most 150 a week; real rate at
least 1.5 times the placebo rate; difference at least 2 standard errors; no shipped rule with the same trigger and evidence types.

A passing candidate is added at WATCH, ungraded, so it causes no model call. A failing one is not added.

## Result (run 13 December): none passed

| Id | Triggers | Real | Placebo | Failed on |
|---|---|---|---|---|
| E1 | 3407 | 21 | 17 | ratio 1.24 |
| E2 | 381 | 6 | 12 | under 10 matches |
| E3 | 763 | 4 | 7 | under 10 matches |
| E4 | 3407 | 13 | 5 | 1.9 standard errors, under 2 |
| E5 | 763 | 1 | 0 | under 10 matches |
| E6 | 3407 | 54 | 56 | ratio 0.96 |
| E7 | 763 | 26 | 19 | ratio 1.37 |

No rule was added. The three types now reach scenarios as stored facts about the subject (services/reasoning/subject_evidence.py).
E4 is close: measure it again after two more weeks of events.
