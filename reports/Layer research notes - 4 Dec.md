# Layer research notes, 4 December 2026 (UTC 03:35-03:50)

Read-only: light SQL on recent windows, container stats, logs, code. Nothing edited except this file. Full-archive scans avoided.

## Trading: the benchmark is one session behind the account value

`auto_trade_equity` stores the account value at order time (about 14:40 UTC) beside the latest `daily_bars` SPY close, which is the previous session's close (`services/agents/auto_trader.py`, `_SPY_SQL` line 242, used in `_check_and_record` from line 1029). The loss-stop check (`safety_halts`) and the dashboard yardstick (`shared/utils/yardstick.py`) compare the two series.

| Day | Account | SPY recorded | SPY 5-minute close at the run |
|---|---|---|---|
| 20 Nov | 100,540 | 715.87 | 717.17 |
| 23 Nov | 101,444 | 689.81 | 721.82 |
| 27 Nov | 99,964 | 716.70 | 722.68 |
| 3 Dec | 101,423 | 738.86 | 734.40 |

20 to 23 Nov: account +0.9%; SPY recorded -3.6%, at the run +0.65%. 23 to 27 Nov: account -1.46%; SPY recorded +3.9%, at the run +0.12%. So the measured gap to SPY over those four days was -5.4 points against about -1.6 actual. The limits are 6% day, 20% drawdown, 10% trailing. A false halt, or a late one, is possible after a large market day. I did not simulate how often it would have changed a halt, and I did not read how `safety_halts` scales by beta.

## Storage
Database 26 GB. Daily backups work (3 Dec run complete, 4.1 GB; 5 kept in `backups/daily`, 16 GB). They sit on the same disk as the database; the disk is 91% full (90 GB free). Restore tests passed on 29 Nov (closure ledger). `timescaledb` 80% of 2.5 GB, correlation 70% of 3.5 GB; the database crashed on memory 30 Nov.

## Collection
`un_news` answers 404 (1,781 drops); last event 29 Nov. `fed_press` last event 29 Nov 13:01; I found no error in the news log, so quiet or broken is not established. Reddit last 27 Nov. `option_chain_daily` ends 19 Nov (Cboe 403, 0 of 685 on 3 Dec per the coordinator).

## Correlation and reasoning
Last 7 days: ALERT tier or higher 3,156, of which Peer Cointegration 2,233 (71%). Scenarios in 6 days: 71, 25 opening 55/30 (35%, from 54-92% earlier), 9 confirmed. The three trial rules fire (37, 7, 6 since 1 Dec).

## Agents
Calls since the 26 Nov fix: 1,886 rows; only 3 entry sessions are bar-graded, so no t value is usable (macro -145 bps t -4.1 on 3 sessions is noise until more sessions). 850 resolved rows lack a grade, mostly not yet due or awaiting the next daily pass (last pass 3 Dec 06:24). 88 24-hour rows since 27 Nov unresolved live (53 made Friday to Sunday); the bar grader takes unresolved rows, so they are not lost. `grade_rule` is null on all 1,014 rows resolved in 3 days: the daily-bar rule is still off.

## Trading plumbing
Orders: 27 Nov 111/111 filled, 30 Nov 153/153, 1 Dec 311/312, 2 Dec 103/103, 3 Dec 98/102 filled (2 submitted not yet marked filled). No rejections. Scores as of 3 Dec, 999 names. Since 100/40 (1 Dec) there are too few sessions to judge.

## Not checked
Dashboard pages (platform-health section not deployed), API latency, frontend, the weekly extractor and expected-move checks (taken from the coordinator's message), alternative-data feeds.
