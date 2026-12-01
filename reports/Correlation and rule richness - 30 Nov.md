# Where correlations and rules lose richness (30 Nov 2026, about 05:55 UTC)

Read from the last seven days of stored data (1,333 correlations, 49 families, 56 model-written rules) and the code. Read only.

## 1. The alert's own evidence never reaches the writer
Each alert carries a headline, supporting headlines and measured figures. The automatic prompt prints the rule's name, tier, description
and tags, and none of those three. A stock-against-its-peers alert measures the gap, its size in usual moves, the peers' returns, the
likely cause and what would change the reading; the writer got only the description.

## 2. Which alerts get a scenario is first come, first served
Any family graded to come before bigger moves qualifies, up to 12 a day across all of them. "Peer link found" fired 437 times in the week
(about 62 a day) and took **63 of 69** scenarios. It carries **no supporting events**. The 24 "stock against its peers, no news" alerts,
the most detailed kind, got **none**.

## 3. "Peer link found" says something false
Its description says the peers are "graph candidates that passed a lag test on hourly bars". The list beside it, for the newest one, reads
`granger_not_supported` for every peer shown. The filter keeps a peer on the relationship map's weight (0.65 or more) whether or not the
test passed. The writer was shown the sentence and not the list.

## 4. Model-written rules pair unrelated things
A rule may use timing alone as its link ("the second event follows within 15 minutes"), which was meant for fast spill-over between
markets. The rule writer uses it for any pair. Ship-to-ship transfers arrive about every minute or two, so one nearly always follows any
headline: "Headline with Vessel Status Convergence" fired 140 times, joining a story on biotech stocks to tankers meeting at sea. Others
pair any insider trade with any prediction-market bet.

## 5. Also seen
- 25 of 56 stored rules have no subject link in any clause.
- The same trade can appear twice among one alert's supporting headlines.
- Many single-domain and ship alerts stay at the lowest tier and never get a scenario; whether they should was not judged here.

## What was changed (live from 06:09 UTC, 30 Nov; scenarios written before and after are not the same series)
1. The writer is given the alert's headline, supporting lines and measurements (writer input version 2).
2. "Peer link found" says how many peers passed the test and which came only from the relationship map.
3. A scenario needs something measured or observed behind it, and no family takes more than 3 of the day's 12.
4. In model-written rules, timing counts as a link only when the second kind of event is rare enough that chance would seldom supply one.
   Rules shipped with the platform are unchanged.
Each has an off switch. None touches orders, sizes or the trader.

## Measured on last week's stored data before deploying
Eligible peer alerts with something measured or observed behind them: 0 of 438 (older alerts did not record the lag test). Scenarios the
new rules would have chosen: 25 instead of 69. Model-written clauses resting on timing alone: 22, of which 17 are explained by chance at
today's rates; their rules raised 175 alerts in the week, 142 from the headline-and-vessel rule. The newer "stock against its peers, no
news" type is not on the list of types shown to come before bigger moves, so it still gets no scenario.

## First live result
The first peer alert after deploying read "0 of 5 passed a lag test", with the five listed as coming from the relationship map only. Three of
them (MCHI, VEU, SCHX) are funds, which should not be offered as a company's peers: seen, not fixed.
