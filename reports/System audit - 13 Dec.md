# System audit: collectors to agents, 13 December 2026

Measured on the live database and code. Alert and source figures cover 30 days; event flow covers 7 days.

## The short version

The collectors work. The weak link is what happens after: most alerts come from a few rules that report little, and several
kinds of data never reach an alert or a model. More rules would add less than scoring each company or asset across sources.

## Findings, most important first

1. **The biggest alert source is often empty.** "Quantitative Equity Peer Cointegration & Decoupling" made 6,081 of about 17,200
   alerts and 220 of about 300 scenarios. Of 3,963 alerts that recorded it, 2,275 had no peer that passed the lag test.
2. **Model-written rules made 4,440 alerts from 91 rules.** Two near-identical ones, "headline followed by block trade", made
   1,841. Others link things with no plausible connection (natural gas price to Microsoft block trades).
3. **Coin prices never joined coin news** (`BTCUSDT` against `exposes:BTC`). Fixed today.
4. **The developments list almost never matched a later headline** (0 of 29,739 by exact phrase). Fixed today: 42 matches.
5. **Aircraft batches were being dropped** when the feed sent no country (70 failed events in 14 days). Fixed today.
6. **The funds developments point at have no price events.** USO, UNG and BNO had only a filing each in 30 days, so an oil or
   gas development cannot meet any price activity.
7. **Stock calls are at coin-flip.** Hit rates over 60 days: stock correlation 45% to 52%, quant engine 50%, analyst shadow 51%,
   macro 53%. Down calls from the stock model hit 34% and up calls 60%, which looks like market drift, not skill.
8. **Little of some data reaches an alert** (7 days):

| Data | Events | Reach an alert |
|---|---|---|
| Prediction market trades | 41,695 | 1.6% |
| Vessel positions | 2,921 | 2.0% |
| Insider trades | 1,440 | 7.7% |
| Options flow | 858 | 8.7% |
| Earnings reactions | 66 | 0% |
| Alternative data (satellite heat, attention) | 13 | 0% |

9. **Stored data no model reads:** COT positioning, EIA weekly stocks, PortWatch shipping, commodity prices, 13F and fund
   holdings, fails to deliver, short-sale threshold list, supply pressure index, treasury auctions, fundamentals facts.
10. **The scenario writer says it covers cyber and military movements** but receives no cyber or military event type; it gets
    them only through headlines and flight anomalies.
11. **Some personas never run:** macro, radar, quant advisory (model switched off), war-gamer and analyst (disabled).
    Supervisor, consensus and edge validator never call a model.

12. **The developments reader records noise.** Its second live reading included a foreign minister's outreach pledge and
    supporters urging upheaval as market developments. Grading its directions will show whether this matters.

## What published designs do differently

- **Score the entity, not the pair.** Security platforms add up weak findings per entity over a window, count each detection
  once, weigh how many distinct sources agree, and alert on the total
  ([Splunk risk-based alerting](https://help.splunk.com/en/splunk-enterprise-security-8/administer/8.9/risk-based-alerting),
  [worked example](https://community.splunk.com/t5/Community-Blog/Operationalizing-Entity-Risk-Scoring-in-Splunk-Enterprise/ba-p/757257)).
- **Start forecasts from the market's price.** Recent forecasting work finds LLMs mostly add value blended with prediction-market
  prices, not replacing them ([AIA Forecaster](https://arxiv.org/html/2511.07678v1),
  [market-conditioned prompting](https://arxiv.org/pdf/2602.21229),
  [sequential Bayesian updating](https://arxiv.org/html/2604.18576)).
- **Distrust backtested model skill.** Reported LLM trading edges shrink under longer, broader tests, and models can recall
  past prices ([FINSABER](https://arxiv.org/pdf/2505.07078v4), [Look-Ahead-Bench](https://arxiv.org/pdf/2601.13770)).
  Forward grading, as this platform does, is the right test.

## Recommended next, in order (none built)

1. **Publish a peer alert only when at least one peer passes the lag test.** Removes the largest source of empty alerts and frees
   scenario calls. Small change.
2. **Add an entity score.** One score per company, coin or chokepoint: the strongest recent finding of each kind, fading over 7
   days, needing two independent kinds. Use it to choose what the scenario writer and analyst work on. The platform already has
   the "several kinds of alert on one stock" pattern to grow from.
3. **Grade every rule against its base rate and retire or merge.** Compare the move after each alert with the same stock's usual
   move. Start with the model-written rules and the duplicates.
4. **Give scenarios the market's odds.** Where a Kalshi or Polymarket question matches, show the price to the writer and grade
   the scenario's probability against it.
5. **Add USO, UNG, BNO, XLE and GLD to the price watch.**
6. **Feed the unread tables to the writers as facts**, by subject: EIA and PortWatch for oil and shipping, COT for commodities,
   13F and fails to deliver for stocks.

## Built today

- Agents run on a pool of Groq and Gemini models, each with its own hosted fallback; higher hourly and daily caps.
- Daily Bitcoin exchange flows from Coin Metrics (free, non-commercial licence), with a headline on unusual days.
- The developments reader's expected price directions are recorded and graded at 1 and 5 sessions.
- The scenario writer's persona covers crypto and macro, and treats the developments list as background.
- The fixes in findings 3, 4 and 5.

## Limits of this audit

- The 30-day replay applied today's developments list to old headlines, so it shows matching, not forecasting.
- Wallet rules have no Bitcoin history to replay.
- Source quality was judged by volume, freshness and reach, not by checking each collector's values against its provider.
- Research was a handful of searches, read from summaries; the papers were not read in full.
