# Messy crisis cases, 13 December

Cases: `tests/integration/messy_crises.py`, checked by `tests/test_messy_crises.py`. Each replays events in the order they would
arrive and evaluates the shipped correlation rules after every one. Enrichment is not run: events are written as it would leave
them (ticker as the subject, the price move on the event).

## What `scripts/replay_crisis.py` covers

Its 15 replays pass and run daily (telemetry worker). They call single functions with tidy inputs and never run the correlation
rules or enrichment. Some checks only read back what the script put in (the solar-storm "false alarm" is added by hand, then counted).

## Result

| | Before | After |
|---|---|---|
| Crises with an alert, of 15 | 2 | 10 |
| Noise cases with an alert, of 2 | 0 | 0 |

The gap was one of design: a headline and its stock's fall are one kind of market reading, and the headline rule asks for two.

## Three trial rules (watch tier, ungraded, review 29 December)

`rule_trial_shock_after_news`, `rule_trial_shock_after_filing`, `rule_trial_news_after_shock`: a move of 8% or more with a
headline or filing on the same stock within 24 hours.

Volume measured before adding, over 14 days: 171 stock-days with a move of 8% or more and a headline or filing on the same stock
(274 at 5%, 428 at 3%). One alert per stock, rule family and session. Whether the stock then does anything unusual is not known;
the price grader answers that, and a rule that fails is retired.

## Still missed

| Case | Why |
|---|---|
| Pipeline explosion, crude +6% | under the 8% bar; commodities move less than single stocks |
| Two tankers dark in Hormuz | the rule wants a third, or a second kind of reading |
| Insiders sell, filed after the fall | rules are checked only when their trigger arrives |
| War odds jump, then oil | a prediction market and an oil move share no rule |
| Sovereign default | the release and the fund that falls have different names and no link |

## Accuracy fix found on the way

A bare "HR" or "PM"-style word in an article was read as a ticker (an HR story was filed under Healthcare Realty). The listed
ones are now read only when written as a ticker. `HR` and `PM` moves are unaffected.
