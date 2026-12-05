# Catch-up and recommended next steps (4 December 2026 UTC)

Research and report only. No code, service, setting or registered rule was changed, no test was run, nothing was committed.
Live figures are small read-only queries made about 03:35 to 03:50 UTC. External sources are **search summaries; I did not open the papers.**

## Where things stand

| Area | State | Source |
|---|---|---|
| Account | 101,423 on 3 Dec (100,574 on 30 Nov). 100% long / 40% short since 1 Dec | `auto_trade_equity`; decision record |
| Fills | 27 Nov to 3 Dec: 781 orders, 776 with a fill; average realized cost by day 12.4, 7.2, 9.8, 3.9, 3.2 bps. Paper fills | `auto_trade_orders` |
| Model gate | **Not validated.** Monthly net Sharpe 0.56, deflated Sharpe 0.48 against 0.95 required, 12 trials | factor report, as of 3 Dec |
| Replays | B1 net Sharpe 0.34; SPY 0.89 over the buy-study window; no challenger promoted | Phase 4/5 results; buy study |
| Agent calls, 30 days | 4,140 graded with beta-adjusted excess over 25 days: mean signed excess -0.003%. Largest family: hit 0.515, Brier 0.255 (2,490 calls) | `agent_predictions`; my query. Mixed horizons, not clustered by day, no significance test |
| AI book | Replay -8.7% after costs against -3.0% | AI book memory note |
| New tests | Filing reader failed T1(b); nine alternative-data tests failed | their reports |
| My earlier items | Queue crash: 0 occurrences in the current correlation log (starts 3 Dec 18:21); the 30 Nov report saw none after 05:11 UTC that day. P-A/P-B: both under 0.05; delisting effects untested | logs; reports |
| Code | 77 uncommitted entries (29 modified, 48 untracked; 75 about ten minutes earlier) on `0aef3d7`, which equals `origin/main`. Code is mounted into the containers, so a restart runs the working tree | `git status` |
| Backups | Daily since 29 Nov, 5 kept (16 GB), 3 Dec succeeded (4.1 GB); restore drills passed 29 Nov. Stored under the repository on `C:` (91% full, 90 GB free). I found no step that copies them, the working tree or secrets off the machine. I did not check what other Windows backup tasks include | `scripts/backup*.sh`; closure ledger |
| Correlation | One automatic restart 3 Dec 21:05:32 UTC: exit 0, not out of memory, no message before it. Cause not established | `docker inspect`, log |

## Recommendations

### 1. Get the running code and its backups off this one disk
- **Evidence:** the uncommitted and backup rows above. A disk or laptop loss would take code that is live now.
- **Do:** after the owner's yes, review for secrets, commit in logical groups and push; copy the newest snapshot (encrypted) to a second device.
- **Effort:** half a day to one day. **Risk:** committing a secret or a bulky backup file (`reports/` holds `.jsonl`/`.csv` backups: check before adding). A second device or destination is the owner's choice.

### 2. Make the two trade-less ideas judgeable before their data piles up
- **Evidence:** after the first day, adds and trims were 92% of filled dollars over 40 days, roughly 1% of the account a year at about 9 bps (rough, rules review). Registered rule T4 is due late December to mid-January. The fair rebuild F5 replayed at Sharpe 0.561 against 0.344 with 57% less turnover, but failed the bootstrap and was not blind. The 1 Dec note says its grading script is not written. Published work finds a buy/hold spread the most effective simple cost fix ([Novy-Marx and Velikov](https://www.nber.org/papers/w20721)).
- **Do:** write both grading scripts now from the registered text; confirm the `fair_combined` daily record is actually loading (not checked here). Change no trading.
- **Effort:** one to two days. **Risk:** looking early; the script should refuse to print a verdict before its date.

### 3. Repair the history the model is judged on
- **Evidence:** the gate's own caveat says later-delisted names are missing; in P-A, 635 of 636 terminal names could never be shorted and the delisting loss hit no held position. `universe_snapshot_daily` has recorded since 28 Nov (7 days), so it helps only forward.
- **Do:** a coverage probe only: do free sources (Alpaca bars for inactive symbols, **unverified**; SEC Form 25 filings) cover the missing names? Register any rerun before it.
- **Effort:** one day for the probe, several more if it passes. **Risk:** free coverage may be too thin; heavy loads have crashed the database, so go month by month; B1's figures may fall.

### 4. Freeze new agents and rules; spend the effort on making output checkable
- **Evidence:** agent and AI-book rows above; two alert families moved less than the same stock's ordinary headline days at the next session (Hawkes forecast 0.93x, which beats barely at 5 sessions; Semantic Convergence 0.88x, already retired). Peer decoupling was 1,561 of 3,736 alerts in the last 3 days. Outside: a [six-month record of two production LLM trading fleets](https://arxiv.org/pdf/2609.05663) reports no directional edge; a [2025 live arena](https://arxiv.org/html/2510.11695v1) reports some agents beating buy-and-hold on a few assets; [look-ahead work](https://arxiv.org/pdf/2512.23847v1) finds pre-cutoff backtests inflate model skill, so forward records are the ones to trust.
- **Do:** hold additions until the 29 Dec rule review. Next model-call work: turn each scenario's confirm/rule-out sentences into typed, code-checked conditions (idea 1 in the 30 Nov layer-gaps note), after writing its test.
- **Effort:** the freeze is free; typed conditions two to three days. **Risk:** changes a graded series, so version it; sparse families may never reach a verdict. The owner chose on 27 Nov to keep publishing Hawkes forecasts; the 0.93x figure and the 0.6-second fit I reported on 29 Nov are reasons to ask again, not to change it.

## Also open, smaller
- Failed-event queue: 13,071 unresolved on 30 Nov (not recounted); replaying needs a rule against late alerts.
- Open owner decisions on FRED, IMF and FINRA terms (alternative-data notes).
- My 27 Nov document still says P-A/P-B are waiting to be measured.

## Limits
One pass over recent reports and a few queries; the 108 KB code review was not reread (its closure ledger was skimmed). Four web searches, no paper opened. Account history since 1 December is far too short to judge. I did not recompute any replay figure.
