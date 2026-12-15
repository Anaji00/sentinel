# Making the platform smarter downstream: research and design (13 December 2026)

## Short answer

The limit is not the amount of data or the models. It is four things between them:

1. Events often cannot be joined: many never say which company, commodity or country they bear on.
2. An event counts because it happened, not because it is unusual for that subject.
3. Grading exists but barely changes what runs.
4. The model writers get one fixed prompt and cannot look anything up.

A second limit is real and should shape the goal: from public events, this platform has mostly found **no edge in price direction**.
More intelligence here means better knowing what happened, what it touches, what is unusual and what to watch.

## Two corrections to my earlier plan

- **"Grade every rule" already exists** (`grades:producers`, same-day random-stock control, comparison with a plain headline day).
- **"Score each company across sources" already exists** as the evidence board (`shared/utils/evidence_fusion.py`): 386 tickers,
  independent sources, weighted by each signal's graded record. It feeds the dashboard and quant engine, not alerts or scenarios.

## What the code and data show

### Joining
| Events, last 2 days | Name an instrument they bear on |
|---|---|
| Ship transfers, ship positions | 92% to 96% |
| Price anomalies | 65% |
| Headlines | 27% |
| Filings, social posts | 11% to 13% (filings mostly carry a ticker instead) |
| Bet market trades, flights | 0% |

- 9,013 of 14,264 bet market trades are crypto up/down or price-level markets.
- Of 2,841 headlines in 3 days, 197 are filed under the feed's own name and 65 under a whole sentence.
- Of 2,537 subjects with a strong event in 3 days, 181 (7%) had two or more kinds of event. Those were alerted 81% of the time,
  others 16%. When a join exists, the platform uses it.

### Grading
| Test | Result |
|---|---|
| 115 alert families against a plain headline day (5 days) | 2 beat it, 15 below, 56 no better, 42 too few |
| 52 families against random stocks on the same day | 8 move more, 7 less, 37 no difference |
| 895 individual rules | 787 too few cases to judge |
| 55 signal types in the reaction study, as the evidence board rates them | 1 proven, 45 no edge, 8 unstudied, 1 shadow |
| Learned "how big a move" model on 26,743 alerts | weekly rank correlation 0.005, not validated |

- Grades only cap the tier of a rule graded uninformative. Signal attribution and the move model are read by nothing that decides.
- Splitting rules finely (91 model-written ones make 4,438 alerts) leaves most too thin to grade.

### Model writers
No service gives a model tools. Each call is one assembled prompt.

## What the research supports

| Finding | Source | Weight |
|---|---|---|
| Searching a dated record raised forecast accuracy from 58.7% to 68.8%. Adding causal-graph building lowered it to 64.4% | [WorldReasoner](https://arxiv.org/html/2606.11816) | Partial read; world events, not prices |
| Agents that query an event database in several rounds are a workable design | [MIRAI](https://arxiv.org/pdf/2407.01231) | Search summary |
| Event links weighted by their own past reliability, added as a small correction to a price and news baseline, improved ranking | [RICE-Alpha](https://arxiv.org/html/2609.34004) | Partial read; self-reported; large caps; authors warn of optimism |
| Scoring an entity across several detections beats sorting by severity (0.92 against 0.72) | [security study](https://arxiv.org/abs/2609.02465) | Abstract; security data |
| Return spillover between linked firms has weakened since publication | [customer momentum](https://arxiv.org/pdf/2301.11394) | Search summary |
| Cheap online tests exist for "more events than usual" | [Poisson-FOCuS](https://arxiv.org/pdf/2208.01494) | Method only, from astronomy |
| Bet market prices are well calibrated; little shown about leading stocks | [Fed paper](https://www.federalreserve.gov/econres/feds/files/2026010pap.pdf) | Search summary |
| Studies disagree on whether more news means more or less later volatility | [paper](https://arxiv.org/pdf/2009.10392) and others in search | Unsettled |
| Ship tracking is linked to freight rates more than to oil prices | [VLCC study](https://www.sciencedirect.com/science/article/abs/pii/S1366554518309517) | Search summary |

## Design

```
events -> 1. subject link -> 2. unusual or not -> 3. evidence board -> 4. investigate -> 5. claim -> 6. grade -> back to 3
```

### 1. Subject link (do first)
- Every event records which **subjects** it bears on (company, commodity, country, theme) and how that was decided.
- Reuse `commodity_links`, `theme_links`, the alias table and `exposes:` tags.
- Headlines: never file under the feed name or a sentence. Link by company, commodity and country names.
- Bet markets: map series (Fed, inflation, tariffs, elections, company events) to subjects; treat the crypto coin-flips as crypto
  statistics only.
- Flights: link to country and theme.
- **Measure:** share of events with a subject, by type, and a hand check of 200 links for precision.

### 2. Unusual, not present
- One row per subject, day and kind of event: how many, how large, which way, and how far from that subject's own normal.
  `shared/utils/diurnal.py` already has the robust score.
- Rules and the board read these rows. Routine traffic stops counting.
- This table is also what every later model and test trains on.
- **Measure:** alerts on unusual readings against the same subjects' ordinary days.

### 3. The evidence board as the hub
- Let it read the unusual readings, bet odds changes, court, contract, lobbying and flight findings (unproven ones shown, weight 0).
- Scenarios and analyst calls start from the board's subjects where two or more independent kinds are unusual.
- One alert per subject per window that lists its evidence, replacing many single-rule alerts.
- **Measure:** alerts per day down; share followed by a larger than usual move against a plain headline day.

### 4. An investigator that can look things up
- For a few subjects an hour (quota allows no more), the model picks from a **fixed list of read-only queries**: history of this
  subject, linked subjects, what happened last time, price so far, bet odds. Two or three rounds, then it writes.
- Trigger: board subjects only. Cap: per hour and per subject per day. Admission: the existing hosted quota. Consumer: scenarios.
- Every sentence cites an event id; a checker drops the ones that don't.
- **Measure:** run beside today's writer on the same cases; compare confirmed and denied rates and Brier score.

### 5. Claims that can be checked
- Each scenario states a dated, checkable outcome and a probability. So far 33 confirmed, 74 denied.
- Where a bet market asks the same question, record its price as the benchmark.

### 6. Close the loop
- Families that show no difference after enough cases drop to stored-only. Rules merge into families until each can be judged.
- New model-written rules must name the outcome they will be graded on.
- Attribution results set board weights instead of only being displayed.

## Expansion, once the base is in place

| Area | New link or scenario | Condition |
|---|---|---|
| Shipping | Strait or port readings, to commodity, to exposed firms | Operational alert; price claim only if tested |
| Macro | Odds jump on a Fed or inflation market, to exposed sectors | Record first, grade at 60 cases |
| Supply chain | Customer and supplier links from 10-Ks | Connected catch-up test is already running (from 7 Dec) |
| Company | Filing, then news, then options on one firm, as one story | Already a passing family: "Filing Then News" |
| Government | Contracts, lobbying and court cases on one firm | Context until graded |
| Crypto | Exchange flows with funding and liquidations | Context until graded |

## Roadmap

| Phase | Work | Size | Needs from you |
|---|---|---|---|
| 0 | Stop the peer alert and its map writes; fix headline subjects; filter coin-flip bet markets from rules | Small | A yes |
| 1 | Subject link for all event types | Medium | - |
| 2 | Daily unusual-readings table | Medium | - |
| 3 | Board feeds alerts and scenarios; merge and demote rules | Medium | Yes to demoting alerts |
| 4 | Investigator, run beside the current writer | Medium | Yes to the quota share |
| 5 | Learned model on the readings table, after about 3 months of rows | Large | - |

Phase 5 is not promised to work: the move model on alert details already failed.

## Limits

- Data windows are 2 to 30 days; grades cover up to 90.
- Two papers were read in part, the rest come from search summaries.
- Nothing here has been tested on this platform. Each phase names the number that would show it worked.
