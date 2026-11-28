# State of Sentinel, 27 November 2026, about 17:15 UTC

One set of facts for every session's page. Where your own report says otherwise, check it and say so. Times are UTC.

## Live now

- **Tests:** full suite 6,791 passed, 37 skipped on the final code (17:11), no code changed during that run. **Nothing is committed** since the owner's 21 Nov commit.
- **Today's trade** (14:42, old trader code): 111 orders, 0 failed, 0 rejected, 0 duplicates; scores one session old. Fills are recorded after 21:05 and have not been checked.
- **Redeployed:** api-gateway, enrichment, collector-filings, collector-tradfi at 17:11-17:12 (15-minute health watch in progress when written); agents-fast and agents-heavy at 16:38 (watch clean); correlation, collector-prediction, collector-sar at 11:28-11:30; collector-macro at 13:58.
- **Every agent is record-only** (`AGENT_PROVEN` empty): the combined view is empty on purpose and says why. No agent has shown an edge over the market on the date-clustered test.
- **Agent records:** since 26 Nov 15:51 the stock agent's own calls are no longer lost to side claims; late calls are priced at their deadline or left unresolved; rows are stored when the call is made, with their source event. Do not pool call records across 26 Nov 15:51.
- **Grading:** unnamed rows no longer enter the combined view's base rate; a stock call with no S&P 500 price is left ungraded.
- **API keys:** a caller is stored under a one-way fingerprint, not characters of the key; a wrong key no longer hides a valid session (wrong attempts still count). Four old audit-ledger rows keep the old form on purpose.
- **Macro data:** a defect from the 11:28 deploy stopped FRED context being stored; fixed 13:58, storing again.
- **Wargamer, analyst agent, knowledge-graph engine** were already off before 27 Nov (`AGENTS_DISABLED`). Two earlier requests to "stop" them were mistaken.

## Built, not live

| What | Waits for |
|---|---|
| Trader changes: flip opens only after its close fills; no trading on empty positions with open fills on record; held names missing from the size table kept up to 5 sessions (gross stays within design); holidays not counted as missed sessions; private backup of monthly scores under the same age limit; cost recorder after orders. Code review: no blocker after one blocker was fixed | factor-model restart, planned 21:16 |
| Covariance-weight record-only job; deflated-Sharpe record beside promotions; grader logging and other small factor-model fixes | same restart |
| Daily-bar grading rule (`AGENT_GRADE_RULE`, needs migration 0108) and random 15% model-call comparison (`RANDOM_ADMIT_SHARE`) | off; owner's yes to turn on |
| After-hours option score fix (`OPTIONS_DEPTH_IN_SCALE`): met 3 of 4 replay bars | off; recommended to stay off; asked in the anomaly session |
| Civil-nuclear news fix: failed both read-throughs | off; keep off |
| Frontend redesigns and fixes (all but U16 and the Markets time-basis choice) | owner's browser review, then a frontend image build |
| Filing Reader (model) | off; needs a yes for about 490 hosted calls. Keyword-only Reader failed T1(b). Owner labelling sheet: `reports/agent_tests/T1c labelling sheet.csv` |

## Data changes: previews only, nothing applied

| Change | Preview |
|---|---|
| Re-grade calls whose price bars changed | 246 of 4,433 graded calls differ; scorecards unaffected (only 2 of 7 reproduce exactly, and rewriting them changes nothing) |
| Delete junk graph links | 86 edges on 19 junk names |
| Delete old Wikipedia view rows | 2,324 rows |

Code review's three blockers in these scripts are fixed. Each runs only after the owner sees the preview and confirms.

## Recent test results

- Anomaly score: higher scores mostly do not pick tradable events (1 of 20 size cells, 0 of 20 direction cells). A calendar-and-volatility ranking is in a registered record-only forward test from 30 Nov; against size- and volatility-matched stocks its edge over random is smaller than first reported (+0.139 / +0.245 own units).
- Five-model drawdown rule: not met; no longer recommended.
- Family alerts against own-move-matched controls: only Peer Cointegration & Decoupling survives at one session.
- Agent edge: proving +0.3% would take about 780 call-dates.

## Waiting on the owner

Confirm the three data changes; answer the options-score question (recommend off); decide on the two off switches and the model Reader; browser review of the redesigns; commit. Not approved and still held: everything else in section B of `reports/Build list - 27 Nov.md`, and anything involving Cboe, Reddit or other outside accounts.
