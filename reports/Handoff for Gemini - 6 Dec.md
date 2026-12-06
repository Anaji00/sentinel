# Sentinel handoff - 6 Dec 2026 (state as of about 04:40 UTC)

For: Gemini (or any agent taking over). Read this first, then `CLAUDE.md`. Depth lives in `README.md`, `GUIDE.md`, `DATA_PIPELINE.md`, `MODEL_TRIALS.md` and the files in `reports/`; open them only when your task touches that area.

## 1. What Sentinel is

An event-driven market-intelligence platform. Collectors publish to Kafka. Correlation, reasoning and an agent swarm (hosted models first, local Ollama only at the cap) read the events. Results go to TimescaleDB, Neo4j, Qdrant and Redis, and a Next.js dashboard shows them. A nightly cross-sectional factor model drives a **paper-trading** auto-trader (Alpaca paper account, book B1: the model's picks only, equal weight). Python 3.11 in `services/` and `shared/`, TypeScript in `frontend/`, about 410 test files in `tests/`.

## 2. Rules you must not break

- Paper trading only. Never trade SPY, QQQ or index funds. Do not change sizing, caps, kill switch or execution logic without the owner's explicit yes.
- Free data only. No paid feeds, no new third-party packages if the standard library or existing dependencies do it. SEC requests use `SEC_USER_AGENT` from `.env` and go through `sec_slot()`.
- Secrets live in `.env` only. Never print `.env`, `docker inspect` environment blocks, keys or credentials. The repository may be public.
- Commit only when the owner asks. **Do not push. Do not switch branches.** The tree is on branch `sentinel-4-dec` (HEAD `0b8b8cc`, "3.0.2") with about 165 uncommitted changed files. All the work below is in that working tree, and a service restart ships the whole tree (code is bind-mounted read-only).
- Ask before anything destructive: `git reset --hard`, `git clean`, `rm -rf`, dropping or truncating tables, deleting volumes (`make nuke`). Back up data before deleting rows.
- Persist before publish. Failures are counted (`dropped(...)`, `swallowed(...)`), never silent. Do not retry model overload. Missing data is not "no filter". Every new model call needs a trigger, a cap, an admission check and a consumer.
- Guard tests encode past incidents. Fix the code or change the test deliberately with a comment. Never skip or weaken a test to go green.
- No placeholders or TODOs in code. Minimal diffs. Pydantic at external boundaries. Pure logic in `shared/utils/<topic>.py`, I/O in `services/`, separate tests for the pure part.

## 3. Run, test, deploy

Host is Windows 11 with Git Bash. Local time is UTC-6.

- Tests: `python -m pytest tests/ -q --tb=short` (or `-k name`). Lint: `ruff check --select F,E9 <files>`; ruff is not a project dependency, so use a throwaway venv, never the global Python.
- **One shared gate** (about 10 minutes, run in the background): `python scripts/deploy_gate.py run`, with the ruff path in the `RUFF` environment variable. `python scripts/deploy_gate.py check` refuses if code changed since the last pass. The gate hash covers `services`, `shared`, `tests`, `docker-compose.yml`, healthcheck and requirements (not frontend, README or reports). **Any write under those during a run voids it**, so tell other agents to hold writes while it runs. Last pass: 8,088 passed, 27 skipped. Any later edit under those folders voids that pass.
- Redeploy: `scripts/redeploy.sh <service>` does gate check, saves the log to `logs/archive`, then `docker compose --profile agents --profile collectors up -d --no-build --force-recreate <service>`. It refuses factor-model 22:00-06:00 UTC and factor-model/auto-trader on weekdays 14:00-21:15 UTC. Compose service names differ from container names (service `collector-macro` is container `sentinel-macro`, `collector-tradfi` is `sentinel-tradfi`).
- Frontend: `cd frontend && npm run typecheck && npm run lint && npm test`; deploy with `docker compose build frontend`, then `up -d --no-build --no-deps --force-recreate frontend`.
- Migrations: add a numbered step to `shared/db/migrate.py`, apply with `MSYS_NO_PATHCONV=1 docker exec -w /app sentinel-factor-model python shared/db/migrate.py`.
- Postgres: `MSYS_NO_PATHCONV=1 docker exec -i sentinel-timescaledb sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At'`. Redis and Postgres credentials come from `.env`; reach them through the app (`from shared.db import get_redis`) or inside the container.
- After any restart, verify events are advancing across sources, not just that containers are Up. Long stops expire factor scores.

### Environment gotchas
- Prefix `docker exec` with `MSYS_NO_PATHCONV=1` when an argument is a container path.
- Bash heredocs strip backslashes and break multi-line quoting: write a script file and run it.
- Containers have no `kill` or `ps`; signal with `python -c "import os,signal; os.kill(PID, signal.SIGTERM)"`.
- `docker logs --since` and `--tail` are unreliable: pipe the full log through `grep`/`tail`.
- Docker DNS fails in bursts on this host. A `ClientConnectorDNSError` traceback is usually DNS, not code.
- The laptop sleeps and runs out of battery. Log gaps from host-off periods are not platform faults (owner's ruling).
- Chrome shows a certificate warning for `https://localhost` and `https://127.0.0.1`. The built-in preview pane cannot reach local HTTPS. Dashboard screens from this window were not checked visually.
- Container memory is tight (the API container has 512 MiB); research loads there run out of memory. Do not scan the whole archive table during backfills or the model run; go by month.

## 4. Live state (6 Dec, about 04:40 UTC)

- 34 containers; all that have health checks are healthy. No restarts or memory kills (Kafka restarted once earlier). Gateway health returns 200.
- Auto-trader: last paper runs 1-4 Dec, equity about 101,100-101,800, 0 failed orders, 177-184 names. Next run Monday 7 Dec.
- Known harmless noise: DNS failures to opensky-network.org, federalregister.gov, ice.gov and usgs (they recover next sweep); an old traceback in collector-civic "287(g) spreadsheet link not found on ICE's page"; `enrichment.anomaly_scorer.calibration_window` suppressed failures (insufficient training data); pattern-runner daily caps reached for `case_joined` and `sys_echo` (each limited to 10 alerts per day).
- Geo collector sweeps return 0 quakes and 0 thermals; fire alerts are not expected before about 12 Dec.

## 5. What was built or changed in this stretch (all uncommitted, all live unless stated)

- **Wrong-company matching fixed.** `shared/utils/entity_resolution.py` `resolve_to_parent(..., allow_ticker=False)` skips a record's own ticker unless it is also the company name. Used by `shared/utils/courts.py` (case parties split on `,`, `;`, "et al", "and"), `shared/utils/federal_register.py` (named tickers only), and `services/collector-civic/corporate_osint.py`. Stored court rows were repaired (backup `logs/archive/court-dockets-before-repair-*.json`). 84 wrong trial rows were deleted with the owner's yes (backup `logs/archive/osint-features-deleted-*.json`). Caveats: some captions such as "In re X Securities Litigation" now match no company; Neo4j proposals from the old wrong rows remain; 4 litigation feature rows remain for today.
- **BIS feed** (policy rates for US, euro area, JP, GB, CN, IN, CA, BR; inflation for euro area, DE, JP, GB, CN, IN, CA, BR) in `shared/utils/altdata_bis.py` and `services/collector-macro/alt_series.py`, read every 12 hours. **IMF commodity prices** (`shared/utils/altdata_imf.py`) were read once by hand; the schedule is OFF (`IMF_MONTHLY_ENABLED=0`) because IMF's terms forbid bulk automated download without written permission (copyright@imf.org). Do not switch it on without the owner. Dashboard panels "World commodity prices" and "Policy rates and inflation abroad" are in `frontend/src/components/AltDataBoard.tsx`; gateway fields `world` and `rates` are in `services/api_gateway/routes/alt_data.py`.
- **Alert output** (layer-audit session): evidence picker `shared/utils/alert_cited.py`, hosted plain-language reading `shared/utils/alert_read.py` and `services/alert_manager/reader.py` (capped 40 per day), ship-noise filter `shared/utils/ship_noise.py`, pattern follow-up double-encoding fix. Not yet seen: a stored `plain_read` reading.
- **Anomaly scoring v2** (`shared/utils/candle_score.py`, `shared/utils/candles.py`, `services/enrichment/enrichers/tradfi.py`) is behind `CANDLE_SCORE_V2`, **off by default and not enabled**, and enrichment was not restarted. Tested in the gate. Per the anomaly-scores session, v2 passed all four pass marks it registered at 21:40 UTC on 5 Dec, before any result, in replay; it changes stock price-bar events only, not crypto; the full suite it ran showed 8,086 passed and 2 failed, both from the then-unfinished regulatory-feeds work. Replay script: `scripts/replay_candle_score.py`; tests: `tests/test_candle_score.py`. Switching it on (`CANDLE_SCORE_V2=1`, then restart enrichment) is the owner's call.
- **FINRA** (`shared/utils/finra_auth.py`, `services/collector-filings/short_interest.py`, `tests/test_finra_auth.py`): gated and passing, deployed, collector-filings healthy. Per the FINRA session: the token request returns 200, and an authenticated AAPL read for the newest settlement (2026-11-13) matched the stored table (397,154 rows, newest 2026-11-13). Not yet seen: a scheduled top-up pass in the service log (nothing new to fetch until FINRA publishes the next settlement). Earlier failed logins briefly locked the credential; it cleared. Do not hammer the login.
- **SEC enforcement and EASA feeds** (session osint-feeds-sec-easa): built, tested (25 new tests), record-only (no alerts, models, scores or trading), **not yet migrated or deployed**. SEC: 3 official RSS feeds hourly via `sec_slot`, stored in `sec_enforcement_actions`; a ticker is credited only when a fetched litigation release corroborates the name. EASA: `feed.xml` and JSON export every 6 hours into `easa_czibs`, zone tags only, no zone scores changed. Files: `shared/utils/sec_enforcement.py`, `shared/utils/easa_czib.py`, `services/collector-civic/regulatory_feeds.py`, `tests/test_sec_enforcement.py`, `tests/test_easa_czib.py`, edits to `services/collector-civic/main.py` and `shared/db/migrate.py` (step `0128_regulatory_feeds`). Next: gate pass, apply migration, `redeploy.sh civic`, check live rows. Known limit: "R.R. Donnelley" is missed (safe side). Optional owner decision: add a PDF reader so admin proceedings and trading suspensions can credit tickers. Terms: SEC allows copying with a declared User-Agent at no more than 10 requests a second; EASA allows reproduction with the source acknowledged.
- **Pattern tightening** (layer-audit, edits done, awaiting gate then pattern-runner restart): `case_joined` now needs 5 kinds (116 to 17 cases) and `sys_echo` 3 families (50 to 11), both version 2; daily caps stay 10. Counts measured before the edit, not after.
- **Maritime finding** (layer-audit, read-only, nothing changed): 66% of the week's dark-vessel events come from 23 port or marina cells, so most speculative maritime scenarios are noise. A port-aware fix is written up but not built; raising container memory was held because the compose file was frozen during the gate.

## 6. Not yet proven (do not report these as working)

- Pattern follow-up judging: first chance after the Monday 7 Dec close (`case_joined` used 1 of 3 tries on 10 rows).
- Stored alert readings, geo fire alerts (about 12 Dec), `country_risk`, dashboard screens, a scheduled FINRA top-up pass.
- Agent returns and the AI book: the AI book is paper-only and judged once at 126 recorded sessions; agent read about 28 Dec; rules review 29 Dec; steady-beta forward reading at 126 sessions.
- All 8 new rules from the rule review are unproven. Alternative-data tests all failed in the 3 Dec pre-registered round (context only, nothing promoted). Phase 3-5 research: nothing promoted; T3-T5 replay rows are not comparable to B1.

## 7. Open owner decisions (do not decide for them)

1. Turn on IMF commodity updates? Recommended: keep off until IMF gives permission.
2. Tighten noisy patterns: `case_joined` needs 5 kinds (116 down to 17 alerts); `sys_echo` needs 3 families (50 down to 11).
3. (FINRA credentials: resolved, no decision pending. Yahoo/Nasdaq data terms are separate and untouched.)
4. Build the anomaly bar-score fix.
5. Data terms still open: FRED, IMF, FINRA. Two never-confirmed accounts.
6. Infrastructure: `TRUSTED_PROXY_CIDRS`; a backend exposed on Tailscale Funnel; Vercel redeploy; full-backup destination.
7. Trading: steady-beta application (replay passed, gain all in the first half), halt-response default, order-cancel button, `restate_spy_at_equity`, delisted loader symbol source, aircraft merge `--apply`, agent F2/F3, quant five-model bag.
8. Whether and when to commit to git.

Found by the layer-audit session, not fixed: peer-decoupling alerts are 707 of the ALERT tier in 48 hours; most speculative maritime scenarios have other causes; the `anom_loud_but_flat` judge text still says "about half of ordinary days are larger"; `quant_quiet` timed out once on its first pass (cause unproven); pattern rows name thousands of stocks beyond the 1,000-per-read price cap; the same-days comparison of held follow-ups (63.2% vs 56.9% at 1 session, 59.2% vs 54.0% at 5) is not a registered test. Layer-audit also changed `services/pattern-runner/main.py`, `shared/patterns/base.py` and `shared/utils/pattern_followup.py`, with new tests `test_pattern_followup_storage.py`, `test_pattern_runner_retries.py`, `test_alert_cited_and_read.py` and `test_ship_noise.py`. Its README edit is the only undeployed change; the full suite was not rerun after it.

Review mediums and lows not fixed: lobbying double count, company split series, contracts lack a date limit, `sys_echo` grouping, CourtListener non-200 responses uncounted, geo heartbeat reports healthy on a failing sweep, aviation dedupe key set before the store call. A proposed task "Fix stock news timestamps and gaps" was never started.

## 8. How to coordinate

- Several Claude sessions work in this one tree (layer-audit, anomaly-scores, agent-suite, quant-research, alt-data, swe-review, frontend, frontier-bot, expansion, FINRA, osint-feeds-sec-easa). Claim files before editing and do not touch another session's files. Run `git status` first.
- Only one gate run at a time, and no writes under `services`, `shared`, `tests` or `docker-compose.yml` while it runs.
- Redeploy only after a gate pass, one service at a time, with logs saved. Check live logs and data afterward; a green test is not proof.
- Reports for the owner go in plain language: what changed, what failed, what is unverified, then two plain sentences.
- Reports to read next: `reports/Expansion options - 5 Dec.md`, `reports/OSINT expansion - 5 Dec.md`, `reports/Anomaly expansion and accuracy - 5 Dec.md`, `reports/Five-layer pipeline audit.md`, `reports/Terms check - 5 Dec.md`. `reports/Progress and open items.md` is stale (mid-November).
