# Downstream proposals, ranked (15 December 2026)

Thirty proposals from six sessions, each from read-only queries on live data. Nothing below is built. Gaps from the owner's
shutdown (stack and host down 14-15 December) were not counted as faults.

Ranked by what it adds for what it costs. "Free" means no model call.

## Being fixed now (part of the approved review fixes)

| What | From | Why |
|---|---|---|
| Tag "instrument"-typed events with their stock | expansion | 1,403 events a day (23%: price anomalies, insider trades, block trades) got no subject |
| Board comparison group from liquid stocks, 30+ per band | quant | the hashed sample is mostly illiquid names that move 0.10-0.24 more, biasing the test against the board |
| Exclude or match entries near earnings | senior SWE | 33 replayed entries since 30 Nov are mostly earnings weeks; the test would measure earnings gaps |
| Per-kind check for a collector being down | senior SWE | a day can have events in most hours and still miss whole kinds |
| Times on investigator records; findings stored as JSON | senior SWE | the ORCL claim called reported earnings "upcoming" |

## Recommended next: free, small, measurable

1. **Make scenario claims checkable** (layer audit). 83% of claims cannot be settled; give the writer the measures it can be
   graded on and add three measure kinds. Free. Graded by the share of claims settled (now 17%).
2. **Tag the two producers that skip enrichment** (expansion): dark vessels (57 of 57 untagged, none with a zone tag) and
   Alpaca news (84 of 84). Free.
3. **Read each competitor pair once, and two-way lead-lag links as undirected** (graph audit): 4,283 pairs stored both
   ways, 742 two-way Granger pairs. Read-side only, no graph writes.
4. **Insider headlines show "$0.0M" under $50,000** (expansion): 216 of 774 last week. Show $K.
5. **One living scenario per subject** (layer audit): NVDA had 15 in 12 days; write a new one only when a new kind of
   evidence arrives. Saves about 3 model calls a day.
6. **Grade with one unit per stock and session, t over dates** (quant). Today's tables treat every alert as independent
   (peer decoupling t 28 on 42 days; a date-clustered regrade gave 3.2). List every verdict that flips before switching.

## Shadow first, then judge

7. **The board as a scenario source**, inside the existing daily cap (layer audit); graded on the verdict mix at 30
   settled claims.
8. **Same-subject evidence lines for the scenario writer**, logged in shadow for 5 sessions (layer audit).
9. **Subject facts in agent case files** (agent suite): agents called only 3 of 11 subjects that had two or more kinds
   unusual. Free.
10. **Agreement count between independent series as confidence** (agent suite): stated confidence sits at 0.4-0.5 on
    2,340 of 2,370 calls. Free.

## Need the owner's yes

- **Peer rule writes scenarios only when corroborated** (layer audit): 46 of 112 scenarios, none ever settled. Fewer calls.
- **Model calls go to days where the rules disagree** (agent suite): the model agreed with the free rule 80% of the time.
  Same number of calls; the owner declined a stock-agent retrigger on 5 Dec.
- **Source and confidence on competitor links**, a backfill of 2,573 blank sources, and re-testing the 1,834 untested
  lead-lag links before any delete (graph audit). Writes to the graph.
- **Shrunk, per-horizon weights for ordering alerts** (quant). Must not touch strong_move_families, which the trader's
  risk weights read.
- **Looser news-linker gate**, only after a pre-registered test on 41 stored days (agent suite).

## Smaller, later

Range-bet titles to coins and index funds; one shared country table (about 60 names); preferred-share names in the name
index; the paired test in alert_move_model.report(); decay for a proven family whose edge fades; an agents column on the
stock card; the validator extended to supplier and competitor links.
