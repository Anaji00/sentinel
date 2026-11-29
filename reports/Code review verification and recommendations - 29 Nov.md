# Code review of 29 Nov: what holds up, and what to do

Checked on 29 November 2026, about 11:50 to 12:15 UTC, against the working tree and running services. Subject: `reports/Comprehensive code review - 29 Nov.md` ("the review").
No code, data or service was changed. `.env` was not opened. Live checks only read.

## 1. Bottom line

- **The review is largely right where I tested it.** Many serious defects are real, and several are failing on the live system now.
- **It needs correcting before anyone works from it.** One claim is false, several are narrower than stated, some were fixed on 29 November, and its scorecard counts do not match its listed items.
- **It missed something important:** the platform's master kill switch does not stop the auto-trader.
- **Do not start its roadmap as written.** It mixes urgent fixes with large migrations, and some fixes change graded scores, model features or trading behaviour.

## 2. How far this check goes

The review lists 44 items with a "critical" ID. (Its two scorecards add to 28 and 27 criticals, 55 in all.) I checked the critical items below, plus a few high ones. I did **not** check most high, medium or low items, its performance figures, or its file and test counts.

How to read "Evidence": **Live** = seen on running services or stored data. **Reproduced** = run offline against current code. **Code** = read in the source only. **Not checked** = no view.

## 3. Corrections to the review

| Review says | What I found |
|---|---|
| `backup.sh` hashes its own checksum file, so every restore fails | **False.** Bash expands `./*` before creating the output file. In a temporary folder the checksum file listed only the data file and verified OK. Other backup faults remain (section 4.3). |
| Callers can spoof their address to bypass login limits | **Not live.** `TRUSTED_PROXY_CIDRS` is unset, so forwarding headers are ignored. The other half follows from the same setting: callers behind the proxy share one limit bucket. The left-most-address bug would activate if someone set the variable. |
| The short-book flaw keeps shorts for ever and fills them with unborrowable names | **Reproduced, but not triggered by today's list.** The first needs 40% or fewer names borrowable, the second fewer than 20%. Today 994 of 998 ranked names (99.6%) are shortable and easy to borrow. Past dates were not measured. It is used in the backtest path. |
| The cache key leaves out temperature | **Wrong reason, likely right effect.** Temperature is in the key. The three samples share one temperature and nothing numbers them, so samples 2 and 3 can still be answered from cache. |
| AIS codes 35 to 39 are military | **Both the code and the review are wrong.** 35 is military, 36 sailing, 37 pleasure craft. Today the code calls 35 "Fishing" and 36 and 37 "Military". |
| Four tables lack a unique key | **Three do:** `option_ticks`, `tick_quotes`, `tick_trades`. `fundamental_facts` has one. |
| `commit({})` commits every partition | **Latent.** The wrapper would, but the agent caller I read skips an empty set and the enrichment caller passes a filled one. The separate claim that 13F data is not stored fits the schema: `events` has no such column. |
| A halt stored only in Redis is lost on restart | **Weak.** Redis runs with its append-only file on. |
| P-A/P-B script gives shorts a +30% takeover windfall | **Already handled.** The all-names version (A3) is a stated bound that decides nothing. The owner chose to keep the rules and add counts before the run. Do not change them mid-run. |
| `aiohttp` CVE-2024-23334 | **Not reachable here:** it needs aiohttp static file routes, and I found no aiohttp web server. Other advisories for that version were not assessed. |
| Starlette form-limit flaw (CVE-2026-54283) | **No route to it found:** the gateway reads no forms and `python-multipart` is not installed in its container. |

## 4. Verified findings

### 4.1 Fix first: security

| Item | Evidence | What is true now |
|---|---|---|
| **Starlette Host-header flaw, CVE-2026-48710** | **Reproduced** in the gateway container, offline | Starlette 0.35.1 is installed. `verify_api_key` decides which paths are open from `request.url.path` (`dependencies.py:386`), which a forged `Host` header can change while routing stays on the protected route. The review lists the CVE but does not connect it to this code. **Exposure:** the gateway publishes no host port and the dashboard proxy deletes `Host`. nginx should reject a Host containing `/` (from search results, not tested). So the likely attacker is something already inside the Docker network. |
| SEC-C2 open telemetry | **Live** | `GET /api/v1/health/liveness` with no sign-in returns the mechanism list. |
| SEC-C3 audit log | **Live** | 92 of 104 audit rows have actor `unknown`, all 92 are `REPLAY_DEAD_LETTERS`. |
| FE-C1 sign-in loop | Code | 403 counts as signed out, and the middleware only checks expiry. |
| UTL-C2 kill switch fails open | **Reproduced** | With Redis unreachable, `is_enabled('order_execution')` returns True. |
| **New: master kill switch does not reach the auto-trader** | Code | `auto_trader._halted()` reads only `AUTO_TRADE_HALT` and its own Redis halt key. Neither the trader nor the flag module refers to the other. Tripping "master" leaves the paper auto-trader running. |
| SEC-C7 headline text becomes tags | Code | Partly fixed on 29 Nov: alert words only. Other language-library spans can still become tags. |
| SEC-C1 account lookup, SEC-C5 ship TLS | Code, and Live for TLS | **Fixed and deployed 29 Nov.** The ship feed was delivering with no certificate errors at 11:51. |
| SEC-C6 map pop-ups, and the empty region map | Code | Fixed in source on 29 Nov, but **the dashboard has not been rebuilt, so I expect the old code to be what is served.** One tooltip (`CivicWatch.tsx:900`) is still unescaped; its inputs are a count and a state code. |

### 4.2 Fix next: signals and measurements that are silently wrong

These matter most for accuracy. Several change what gets scored or graded.

| Item | Evidence | Effect |
|---|---|---|
| PIPE-C1 prediction feed | **Live** | First connection subscribed 120 outcomes. Reconnections subscribed only new ones, 2 to 6 at a time in the lines read. |
| PIPE-C3 macro prices | **Live** | Alpaca answered 200 and the function returned 0 quotes for 12 mapped tickers. |
| PIPE-C4 watch-list check | **Live** | QQQ is on the list and the check says it is not. Both lists are sorted sets (63 stocks, 245 vessels). |
| ENR-C4 wrong asset types | **Live** | QQQ is stored as "Common Stock". APTV, SOLV, OPEN and SEIC are rejected as equities. |
| AGT-C1 graph query | **Live** | Neo4j rejects the query for its `#` comment lines. |
| AGT-C2 cointegration | **Live** | 0 graph nodes have type `instrument`. |
| AGT-C4 link validator | Code | A link is stamped only when its confidence moves. 22 of 227,901 links carry a stamp, newest 13 Nov. I did not establish whether the job is still running. |
| PIPE-C7 unsaved correlations | **Live** and Code | `save_correlation` returns nothing and publishing follows. The failure queue holds 114 entries and I found no reader. Enrichment's ordering was not checked. |
| PIPE-C8 backpressure and calibration | Code | Line 2744 resets the backpressure flag. Events are stored before the calibration search, which does not exclude the event itself. The scenario matcher looks back 48 hours regardless of creation time; the empty-keyword claim was not checked. |
| PIPE-C6 analyst sampling | Code | See section 3. If confirmed live, the analyst's "three samples" have been fewer. **Check stored answers before changing anything.** |
| PIPE-C5 hosted-only fallback | **Reproduced** (signature) and Code | The call's own default is the local model, so `fallback_model=None` on an agent does not stop a local fallback on retry. I did not see it happen in logs. |
| QNT-C6 split guessing | **Reproduced** | A real doubling of shares is treated as a split. How often it happens in real data was not measured. |
| ENR-C1, ENR-C2, ENR-C3 | Code | A stopped ship reads as speed 99; the volume-capitulation lift raises an error that is swallowed; prediction price changes are keyed per market, not per outcome. |
| Market hours (SES-H1) | **Reproduced** | 22:00 on a half day reads as after-hours; the NYSE stock LTC reads as open on a Sunday. |
| AGT-C6 double publishing | Code | Confirmed for the quant engine's explicit send. The other two agents were not checked. |

### 4.3 Resilience

| Item | Evidence | What is true |
|---|---|---|
| OPS-C1 backups | Code | The checksum claim is false. Still apparent: the script does not load `.env` itself, uses an APOC export that Compose disables, saves a Redis snapshot while Redis uses its append-only file, and the restore lacks the Timescale pre/post steps. **I did not run a backup or restore, and saw no output of this script in `backups/`.** Treat recovery as unproven. |
| OPS-C2 health checks | Code and Live | `SENTINEL_SERVICE` was unset in 5 of 6 containers sampled, so their check passes without looking. The timestamp is text, so the age test never runs. |
| OPS-C3 build contents | Code | A stale worktree exists and `.dockerignore` does not exclude `.claude`, backups, logs or reports. Image contents not inspected. |
| TST-C1 tests | **Reproduced** and Code | The collector telemetry test skips 21 of 26. Neither CI workflow installs `pytest-asyncio`. |
| Missing shutdown handling | Code | Among `services/*/main.py`, only the agents' file mentions `SIGTERM`. |

### 4.4 Trading and research code

| Item | Evidence | What is true |
|---|---|---|
| QNT-C5 drawdown and safety read | Code | **Fixed and deployed 29 Nov.** Not yet exercised in a trading session. |
| QNT-C4 risk reads zero | **Reproduced** | Value-at-risk functions are fixed. `ewma_volatility` and `garch_volatility` still return 0.0 with one missing value. |
| QNT-C1 practice broker | **Reproduced** | Selling 100 shares never owned adds cash and records no short. This is the built-in `PaperBroker`, not the Alpaca account the auto-trader uses. |
| QNT-C3 option spread | **Reproduced** | A credit spread filled at a debit reports risk 50 where the true maximum loss is 550. Its expected value is negative, so that case would not rank top. The review's inflated-score case was not reproduced. |
| UTL-C1 backtester | Code | Redis bars are read newest-first without reversing, and one annualisation uses a fixed timeframe. Redis is only a fallback after the database. The 8.83x figure was not reproduced. |
| UTL-C3 co-occurrence lift | Code | A repeat inside the window returns before the type is counted. The size of the distortion was not measured. |

**Not checked:** AGT-C3, TRL-C2, TST-C2, PIPE-C2 beyond reading the clash of scores and timestamps (which does look real), PIPE-C9 beyond shutdown handling, and AGT-C5, which looks reachable only when one return figure is missing and another is present.

## 5. Recommendations

### Wave 1: small, contained, no change to scores or trading (recommend now)

1. **Host-header flaw:** in `verify_api_key`, decide open paths from `request.scope["path"]`, the path actually routed, and add a test with a forged Host. Check the other uses of `request.url.path` (two only log it, one records timings). Upgrading FastAPI and Starlette to a fixed line is a bigger, separate job; the listed fix is Starlette 1.0.1 or later.
2. **Open telemetry route:** move the mechanism list off `/liveness` and require a role.
3. **Audit log attribution:** pass the request into `record_admin_action`.
4. **Sign-in loop:** treat only 401 as signed out. Needs a dashboard rebuild.
5. **Kill switch fails closed** for execution flags when Redis is unreachable.
6. **Macro prices** and **prediction resubscribe**: both restore data that is missing now.
7. **Backups:** repair the script, then run a restore into a throwaway database. Until that works, say plainly that there is no proven backup.
8. **Health checks:** name each service and parse the timestamp. Expect containers to turn unhealthy once the check really runs; watch them before relying on restarts.

### Wave 2: needs your approval, because it changes trading

9. **Connect the master kill switch to the auto-trader**, so that a trip, or an unreadable switch, stops new orders.
10. Remaining zero-risk volatility cases, practice-broker validation and option-spread checks. These do not drive the Alpaca auto-trader, as far as I read.

### Wave 3: changes scores or graded series. Measure first, date the switch

11. Watch-list check, ETF asset types, volume-capitulation lift, prediction price keys, ship dwell time and ship types.
12. Analyst sampling and hosted fallback. First measure how often stored samples are identical and which model answered. If either affected a graded series, mark the series and restart its count from the fix date.
13. Calibration self-match, backpressure, scenario self-confirmation, graph queries and link validator.

For each: replay recent events without publishing, report how many scores, alerts and model calls would change, write the pass rule first, then switch.

### Wave 4: research code

14. Replace split guessing with real corporate-action records. It changes model features, so treat it as a registered model trial, not a bug patch.
15. Short-buffer and backtester fixes. Restate affected backtest figures together with the P-A/P-B outcome, not twice.

### Delivery

- One wave per branch of work, with tests that fail before the fix. Do not let two sessions edit the same folders.
- Code is mounted into containers, so any restart loads whatever is on disk. The working tree already holds much uncommitted work: **commit it before starting wave 1.**
- Today is Sunday. Finish anything touching the trader well before Monday's session, or leave it until after.

## 6. The tool recommendations

Project rules: free data, and no new packages where the standard library or current ones will do.

| Proposal | My view | Reason |
|---|---|---|
| `fakeredis[lua]`, Hypothesis, `pytest-xdist`, pinned test requirements | **Adopt for tests only** | Directly targets faults seen here, such as the sorted-set error. They add nothing to running services. Parallel tests may expose shared-state problems. |
| `shellcheck` in CI | **Adopt** | Cheap help for the shell scripts. |
| Kafka without ZooKeeper (KRaft) | **Later, as a planned migration** | Kafka 4.0 supports only KRaft, and moving a ZooKeeper cluster goes through a migration on 3.9. "No Python change" is not the same as no operational risk. |
| FastEmbed in place of the current embedding library | **Measure first** | Any change of model or runtime may shift similarity values. Check stored vectors and thresholds before switching. |
| `@vnedyalk0v/react19-simple-maps` | **Not yet** | A search snapshot showed one maintainer and about 11,000 weekly downloads. Too thin a reason to add supply-chain risk just to drop an install flag. |
| CVXPY with Clarabel | **Do not adopt now** | It changes sizing. No evidence yet that sizing limits B1. |
| Polars, DuckDB, Splink, H3, River, NATS, `llama-server`, PydanticAI, LiteLLM, Atlas, PgBouncer, Valkey, OpenTelemetry | **Defer** | Each needs a measured bottleneck first. A migration lock may need only a few lines in the current script. |
| The review's memory savings (5 to 6 GiB) and speed-ups | **Unverified** | I measured none of them. |

## 7. Open items from the deployment work (not part of the review)

- The five services restarted at 11:48 were healthy at about 11:51, with no crash traces. My follow-up check of new events and the watch list was cut off and was not repeated.
- The daily filing-reader runner stopped when the earlier session ended. Its next batch was due 30 Nov 00:10 UTC. I have not restarted it.
- The Sentinel State page does not yet show the 11:48 deployment.

## Sources

- Starlette Host-header flaw: [OpenCVE](https://app.opencve.io/cve/CVE-2026-48710), [badhost.org](https://badhost.org/)
- Starlette form limit: [GitLab advisory](https://advisories.gitlab.com/pypi/starlette/CVE-2026-54283/)
- aiohttp static routes: [OSV](https://osv.dev/vulnerability/CVE-2024-23334), [Snyk](https://security.snyk.io/vuln/SNYK-PYTHON-AIOHTTP-6209406)
- AIS ship types: [US Coast Guard Navigation Center](https://navcen.uscg.gov/node/85), [BarentsWatch](https://developer.barentswatch.no/docs/AIS/aisshiptype)
- Kafka: [4.0 release](https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/), [3.9 release](https://kafka.apache.org/blog/2024/11/06/apache-kafka-3.9.0-release-announcement/)
- nginx Host validation: [nginx change](https://mailman.nginx.org/pipermail/nginx-devel/2021-June/014151.html)
- Map package: [Socket](https://socket.dev/npm/package/@vnedyalk0v/react19-simple-maps)

These outside sources were read as search results, not opened in full.
