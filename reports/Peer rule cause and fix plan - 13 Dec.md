# Why the peer rule dominates and fails, and the wider fix plan (13 December 2026)

## Why it dominates

The rule is in `services/agents/quant_trading_engine.py`. Its name says "cointegration and decoupling"; it measures neither.

1. **Trigger:** any event on a stock or coin with an anomaly score of 0.6 or more, from news, events or other alerts.
2. **Candidates:** peers already on the relationship map.
3. **Alert condition:** at least one peer with a link weight of 0.65 or more. Nothing about today's prices is asked.
4. **The test cannot block it.** All 22,688 competitor links are weighted 0.75 or higher. A failed test takes off 0.10, leaving at
   least 0.65, which still passes.
5. **Only brake:** one alert per ticker per 6 hours. There were about 170 a day (most: 583) across 1,854 names. Bitcoin appears
   twice, as `BTC` and `BTCUSDT`.

It fed the scenario writer 59 to 77 scenarios a week in mid-November (84% to 97% of all), and 37 of 78 this week.

## Why the test fails

Measured today on 30 days of hourly bars, pairs the rule alerted on against random pairs of the same stocks:

| | Alerted pairs (328) | Random pairs (596) |
|---|---|---|
| Leader predicts peer (the test passes) | 7.6% | 7.6% |
| Peer predicts leader | 8.8% | 7.9% |
| Move together in the same hour (median correlation) | 0.53 | 0.18 |
| Leader's hour against peer's next hour | 0.023 | 0.017 |

- The peers are real: they move together far more than random pairs.
- Neither leads the other by an hour. Passes happen as often for random pairs, so **a pass is chance**.
- This fits the literature: lead-lag is strongest at one-minute spacing and fades at coarser ones
  ([A-share study](https://arxiv.org/pdf/2506.19255)), and small samples and lag choice produce false passes
  ([ANU paper](https://openresearch-repository.anu.edu.au/bitstream/1885/204050/6/Lag%20length%20selection.pdf)).

## The damage beyond the alerts

- A pass from this engine is written to the relationship map as `GRANGER_CAUSES`, with no multiple-testing correction, and with
  the link's existing weight plus 0.15 as its confidence, not anything the test measured.
- The map holds 2,842 such links. 2,575 are weighted 0.75 or higher. About half have a partner saying the reverse.
- Nothing in this engine removes a link when the pair later fails. (The discovery job writes its own with a correction, and an
  edge validator grades links against price reactions.)
- Writers rank these links first when choosing context (`shared/utils/context_picks.py`), so chance results reach the models as
  the strongest relationships.

## Fix plan

### A. The peer rule
1. **Stop publishing this alert.** A measured version already exists: "Stock Moving Against Its Peers" (with and without news),
   449 alerts in 30 days. Point the scenario writer's peer groups at that family instead.
2. **Keep discovery, drop the map write** from this engine. Let only the corrected discovery job add lead-lag links, and require a
   pass in two separate periods.
3. **Remove the existing links** this engine wrote. This deletes data, so it needs your yes.

### B. Make the measured peer signal better
- Measure the stock's move less its group's, in standard deviations, and split by whether there was news. Research reports that
  moves without news tend to reverse and moves with news tend to carry on
  ([Chan, search summary only; the paper did not load](http://www.econ.yale.edu/~shiller/behfin/2001-05-11/chan.pdf)), though
  one recent paper finds benchmark choice can create that effect ([paper](https://arxiv.org/pdf/2608.14014)). Test it here
  before relying on it.

### C. Grade every rule
- Compare the move after each alert with the same stock's usual move and report lift: how much more often than chance. Retire or
  merge rules at 1.0 after enough cases. Judge on data from after the rule was written.

### D. Entity score
- Sum the strongest recent finding of each kind per entity over a window, and require two independent kinds. A 2026 security
  study reports ranking quality of 0.92 against 0.72 for severity alone
  ([abstract](https://arxiv.org/abs/2609.02465); method details not read; security data, so unproven for markets).

### E. Scenarios and odds
- Show a matching Kalshi or Polymarket price to the writer and grade the scenario against it.

### F. Data no model reads
| Data | Evidence found | Use |
|---|---|---|
| EIA weekly stocks | Oil moves against inventory surprises on release day | Fact for oil scenarios on release days |
| CFTC positioning | Mixed; returns often lead positions | Background only |
| Fails to deliver, 13F, PortWatch | None found in one search | Background only, not a signal |

### G. Coverage
- Add USO, UNG, BNO, XLE and GLD to the price watch.
- Treat `BTC` and `BTCUSDT` (and Ether likewise) as one name in alert cooldowns.

## Order
A1 and A2 first (small, stops the noise), then C (tells what else to cut), then D.

## Limits
- One 30-day window of about 137 hourly bars. 272 of the 600 sampled alerted pairs lacked 40 bars and were not tested.
- A shorter spacing (1 or 5 minutes) might show real lead-lag; it was not tested.
- Research came from search summaries. One paper's abstract was read; one paper failed to load.
