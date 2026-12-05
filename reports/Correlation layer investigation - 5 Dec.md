# Correlation layer investigation, 5 December 2026 (UTC 01:08-01:20)

Read-only: container state and logs, SQL on the last 4 to 8 days, `scripts/research_family_cluster.py` (90 days). Nothing edited except this file.

## Health
Service healthy, up 4 h since the last redeploy, 0 tracebacks in its log. Memory 2.25 GiB of 3.5 at 01:08; its own recorder logged 3.10 of 3.76 GB at 01:01 (82%). Another session's uncommitted work (`services/correlation/main.py`, `run_recorder.py`) records cache sizes to find what grows.

## Volume
4,912 correlations in 4 days from 454 distinct rules; 229 rules fired twice or less. ALERT tier or higher: 559-859 a weekday since 30 Nov (about 200-400 two weeks ago). Telegram messages 1-4 Dec: about 280-370 a day, of which Peer Cointegration 114-157, Equity Block & Options 48-60, Hawkes 1-2.

## What the grades say (90 days, one unit per family, ticker and date; excess of move size over 120 random stocks the same day)

| Family | Horizon | Units | Dates | Excess | t |
|---|---|---|---|---|---|
| Peer Cointegration & Decoupling | 1 session | 6,785 | 32 | +0.24 | 4.05 |
| Peer Cointegration & Decoupling | 5 sessions | 5,094 | 28 | +0.00 | 0.03 |
| Equity Block & Options Convergence | 1 session | 3,225 | 54 | -0.05 | -1.30 |
| Equity Block & Options Convergence | 5 sessions | 2,779 | 50 | -0.13 | -3.12 |
| Cross-Domain Hawkes Excitation | 5 sessions | 3,141 | 16 | -0.08 | -1.31 |

The peer family's one-session effect has strengthened with more dates; it is gone by five sessions and says nothing about direction. No family is positive at |t| 2 at five sessions.

## Findings

| # | Finding | Evidence | Recommendation | Changes behaviour? |
|---|---|---|---|---|
| C1 | Equity Block & Options Convergence raises ALERT-tier messages while doing worse than a random stock | hard-coded `alert_tier: ELEVATED` (`rule_financial_block_volume_spike`); 285 of 596 rows ALERT+ in 4 days; about 50 Telegram a day; -0.13, t -3.12 at 5 sessions | Demote to WATCH (keep storing and grading) | Yes: about 50 fewer messages a day |
| C2 | The Hawkes forecast alerts on a subject that is not a security | all 17 rows in 4 days have `primary_entity_id = HAWKES`, 16 ALERT tier; nothing to grade or trade | WATCH until it names an instrument | Yes, small |
| C3 | Statistical discovery reports symbols as having no price history when they do | the warning names ASML, CVX, GD, LMT, OXY, RTX, XLI, XOM with BTC-USD, DXY, EURUSD, TNX; the first eight have 1,000-2,900 bars in 3 days and are evaluated (XOM to CVX link logged 4 Dec 21:08). It compares named symbols with the 60 busiest tickers only (`_tickers_with_history`, limit 60) | Test the named symbols for any recent bar; warn only for the truly absent | No (log truth) |
| C4 | Peer alerts are 2,092 of the 4-day rows, all ALERT, confidence 0.94 with 5 distinct values | table above | Already registered: tier test, first 20 sessions from 7 Dec. Change nothing before it | No |
| C5 | Rule proliferation | 449 non-constant rule ids fired in 4 days, half twice or less | Measure how many model calls and agent reads the long tail costs before pruning; not measured here | Not proposed yet |
| C6 | Candidate noise | `candidate_not_an_instrument` about 330 drops since restart, mostly vessel names offered as symbols | Filter at the graph query; low value | No |

Known and not re-measured here: headline-family subjects that are not securities; the three trial rules (review 29 Dec); alert expected-move model not validated.

## Not checked
Latency from event to alert (healthy at the last measure, 18 Nov); the cascade and soft correlator internals; whether the 82% memory reading grows over a full day; any directional test.

## Built, 5 December (owner: "build everything you recommend"; not deployed, not committed)

- **C1** `rule_financial_block_volume_spike` declared WATCH, definition version raised so the stored copy is replaced at start-up. Rows are still stored, published and graded. Effect on other readers, checked in code: the trader's alert-risk weights (`_RECENT_ALERTS_SQL`) and the alert-drift trial feature read every correlation with no tier filter, so neither changes. Anything that reads only ALERT tier loses these rows: Telegram (about 50 a day), the stock page's alert list (`stock_events`, `alert_tier >= 2`) and scenario generation.
- **C2** the Hawkes forecast is created at WATCH.
- **C3** statistical discovery names a symbol as without history only when it has no bar in 30 days (one index probe per symbol, 0.14 s for twelve). Live, that leaves BTC-USD, DXY, EURUSD and TNX.
- **Not built:** C4 (waits for its registered test), C5 (nothing proposed until its cost is measured), C6 (a filter at the graph query would not remove the ticker-shaped vessel codes that make up most of it).
- Tests: `tests/test_correlation_alerting_5_dec.py`.
- Restart needed: correlation only.

## Overhaul built the same night (owner: rules more robust and dynamic, linked to entities and news, imaginative scenarios; "use llm calls if it helps"). Not deployed, not committed.

**C1 reversed** on the owner's word: Equity Block & Options Convergence alerts again, unchanged. C2 (Hawkes to WATCH) and C3 stay.

**What was missing.** On 4 December semiconductors fell 6.6% beside a report that OpenAI's revenue had stalled, Nvidia fell 7.8% after its chief executive's hearing and a delayed-filing report, and gold, healthcare and staples rose. The layer raised a "peer link NVDA with ALAB" and nothing that named any of it.

**New in correlation (`services/correlation/theme_watch.py`), every 15 minutes on trading days:**
| Alert | What it is |
|---|---|
| Theme Rotation | baskets money left and went to today |
| Theme Move | one of 14 baskets far outside its habit, with the news tied to it |
| Discovered Group Move | unusual movers across about 700 liquid stocks that move together or are named together; no list involved |
| Stock Move With News | one stock far outside its habit, with a timeline per kind of news: when it first appeared, the busiest earlier session, and what the stock did then |
| Model-Proposed Link | the hosted model groups movers by shared cause; sent only when a basket, headlines or price history also tie the stocks, otherwise stored as WATCH and marked "possible link only" |
| Linked context | every ALERT correlation raised by this service now carries its stocks' moves, basket, peers, headlines and history (`shared/utils/alert_context.py`); rule, tier and confidence unchanged |

**Odds** come only from stored history, each beside the figure for any day. Model sizes ("could fall 5-8%") are removed; model probabilities reject the write-up.

**Model calls:** hosted only, at most 24 a day (`THEME_LLM_DAILY_CAP`), spare quota required, one linker pass per 2 hours. About 10 calls were spent testing tonight.

**Run on 4 December's data:** 14 findings, 12 at ALERT. The Nvidia item shows 123 legal headlines; the hearing's session (3 Dec) was -0.8%, the fall came 4 Dec beside the filing-delay reports, so the hearing alone is not shown to have caused it.

**Limits.** Nothing here is graded yet; the producer grader will grade each family on its subject. The five-day theme bar was raised after a random week cleared it; with 28 looks a day some one-day theme alerts will also be chance. Thresholds were chosen with 4 December in view. Alerts made outside this service (peer decoupling, divergence) get no linked context. Reasoning was not changed: scenarios still come only from graded families, 12 a day, 3 a family.

Tests: 1,102 correlation-related tests passed. Restart needed: correlation only.

## Merge with the news-first ripple alerts (5 December, after commit 1e80cb2; uncommitted)

Theme Move, Discovered Group Move and Stock Move With News alerts now cite any ripple alert (agent suite, `sentinel:ripple:alerts`) of the same session, made before them, whose linked, second-order or named tickers meet theirs: one line and a `ripple:<anchor>` tag, at most three, tier and confidence unchanged. Its quoted headlines are not copied. Day is matched on the New York session against the ripple entry's UTC date, so an evening headline never cites a later alert. The list does not exist until the agent suite's job is deployed; absent is normal. Restart needed: correlation.
