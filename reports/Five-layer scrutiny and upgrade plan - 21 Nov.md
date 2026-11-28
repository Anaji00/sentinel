# Five-layer scrutiny and upgrade plan (21 November 2026)

Scope of this pass: a code-first check of the requested five-phase programme against what is already in the tree, one safe build, and a ranked plan for the rest. Nothing committed. The brief's first rule (read the code, not the docstrings) was followed by grepping implementations, not by reading the READMEs.

## 1. Most of the programme already exists

| Brief item | Where it already is | Status |
|---|---|---|
| Microprice, Iceberg, Bulk-Volume VPIN, Corwin-Schultz, Yang-Zhang, Almgren-Chriss | `shared/utils/microstructure.py`, `trading_costs.py`, `execution_guards.py` | Built; shortfall gate and guards are not called by the live trader (`Phase 5 execution design - 21 Nov.md`) |
| GEX, gamma flip, 25-delta skew, VRP, charm | `gex.py`, `option_chain.py`, `option_iv.py`, `cboe_chains.py` | Built |
| Hierarchical Bayes, meta-label, regime changepoint, Exp3 | `hier_bayes.py`, `meta_label.py`, `equity_regime.py` (`changepoint_p3`), `regime_alpha.py` | Built; changepoint outputs are read by nothing |
| Ledoit-Wolf, Black-Litterman, joint sizing | `joint_sizing.py`, `quant_trading_engine.py` | Built; not wired into B1 sizing |
| Deflated Sharpe, purged walk-forward, passive-fill haircut | `champion_gate.py`, `strategy_backtester.py` (flag off) | Built; DSR gate needs trial counts the trial scripts do not record |
| Inference budget, catalyst verification, P6 | `inference_budget.py`, `catalyst_verification.py`, `P6 scenario probabilities design - 21 Nov.md` | Built / designed |
| Cyber retirement | `collector-cyber`, `enrichers/cyber.py`, `cyber_mapper.py` deleted (staged) | Done 21 Nov; retirement and noise-source tests pass. Remaining "cyber" strings are the domain enum and historical data |
| Event-loop isolation | CPU-heavy jobs already run under `asyncio.to_thread`; `auto_trader.py` has none because it is I/O | Process pool not needed (design doc) |

Genuinely absent (grep finds nothing): edge SimHash/MinHash dedup, conditional polling (before today), an `ingested_at` field (events carry `collected_at` in the table, set at insert), micro-batched enrichment, a surprise-z structured frame, an in-memory 3-hop subgraph cache, supply-chain diffusion, a ProcessPoolExecutor.

## 2. Audit findings from the code

- Sync I/O in async code: `time.sleep` appears only in two background threads (`api_meter.py:144`, `loop_watch.py:100`), which is correct there. No `requests` use. No blocking finding.
- Silent swallows: 13 `except ... pass` sites remain across `services/` and `shared/`; the guard test for silent drops passes, so they are cases it accepts. Not individually re-audited here.
- Reachability: `check_reachability` reports 4 known operator entry points (supervisor, debug_check, deep_history_backfill, ofac_sync), unchanged. `check_constructor_arity` reports two `ResilientWebSocketClient(... on_connect)` omissions in `collector-crypto`; both are Binance URL-subscribed streams that need no subscribe message, so they are not bugs.
- Timestamps: Hawkes already keys on `occurred_at`; the collection audit found no future-dated `occurred_at` and explained the back-fill lags as correct by design.

## 3. What was built

`collector-news`: conditional GET. Each feed's `ETag` and `Last-Modified` are sent back as `If-None-Match` and `If-Modified-Since`; a 304 returns without a download, parse or dedup pass and is not counted as an upstream error; a response without validators forgets the old ones. Test: `tests/test_collection_fixes_19_nov.py` (`test_news_feed_sends_validators_and_treats_304_as_unchanged`). Also removed two unused imports so ruff F is clean on the file. Not deployed: collector-news needs a recreate.

## 4. Decisions, with the evidence

1. **SimHash/MinHash edge dedup: not built.** The collection audit measured cross-source headline duplicates at 17 clusters (34 events) in a week, about 1% of volume, and within-source duplicates at zero. A near-duplicate filter that can drop a distinct headline costs more than 34 events a week returns. Revisit if the duplicate rate rises.
2. **`ingested_at`: not added.** It is `collected_at` already; adding a second field to `RawEvent` in `shared/models` touches every producer and consumer for no new information. The real risk named in the audit (backfilled event times as a look-ahead trap) is documented, and no consumer keys on `collected_at`.
3. **Micro-batched enrichment: not built.** Needs a measured latency or throughput problem first. Run `scripts/measure_intelligence_flow.py` and only build if enrichment p99 is the bottleneck; the 7-day flow numbers in the layer audit show stream lag under 30 s p99.
4. **Phase 5 live changes: not wired.** The 21 Nov design doc already lists each change with its risk and says each needs the owner's explicit yes; `CLAUDE.md` makes sizing, cap, kill-switch and execution changes approval-gated. The brief asks for them but does not answer the doc's open question (is E[R_net] before or after cost) and the time-decay and thesis-flip exits change B1's 21-session holding rule, which the doc advises against without a registered trial. Nothing in this pass changes the trader.
5. **Supply-chain diffusion, subgraph cache, novelty score, surprise-z frames:** each is a new live signal or a performance change in code the improvements session also writes; per the project's rules each needs a stated trigger, a cap, an admission check and a registered test first. Ranked below.

## 5. Ranked plan for the rest (each its own task, test first)

| # | Item | Why this rank | Gate |
|---|---|---|---|
| 1 | Shortfall-gate shadow run in `auto_trader` (record what it would veto) | Records only; unlocks a real decision | Owner yes on the E[R_net] definition |
| 2 | Covariance-aware within-leg weights, shadow then replay on the 19 Nov calendars | Only the split inside a leg changes | Replay beats equal weight under the pre-registered bar |
| 3 | Record trial counts and Sharpe variance in the trial scripts | Prerequisite for any DSR gate | None |
| 4 | Information-novelty score on news (7-day recycled narrative penalty) | Needs a labelled check that recycled stories score worse | Pre-register, then measure |
| 5 | Supply-chain diffusion from typed edges | Depends on the Neo4j edge quality fixes of 18 Nov | Graph audit items closed |
| 6 | Enrichment micro-batching | Only if the flow measurement shows a bottleneck | Measured p99 |

## 6. Verification status

Collector tests, telemetry contract, domain retirement and noise-source tests pass (47 passed, 13 skipped). Full `pytest -q` was started in the background and its result is not in this report. The frontend gate (`tsc`, `npm test`) was not run because no frontend file changed. Not verified live: the conditional GET on real feeds (needs a news-collector recreate, then check that 304s appear and event counts hold).

## 7. Shortfall-gate shadow run (built 21 Nov, owner yes)

- `shared/utils/shortfall_shadow.py` (pure): for each planned order, Corwin-Schultz spread, Yang-Zhang volatility and ADV20 from `daily_bars` feed `shortfall_cost_bps`, then `shortfall_gate` against one reference edge, 66 bps (B1's measured monthly alpha, MODEL_TRIALS F1; a whole-book figure, not a per-name forecast). A name with a missing input is recorded as unknown, not passed or invented.
- `auto_trader._record_shortfall_shadow` runs after the plans are final and before any order is sent, and writes JSON to `sentinel:auto_trade:shortfall_shadow:{portfolio}:{day}` (90 days): orders, would_veto, unknown, and up to 300 rows. It reads nothing back, changes no plan, and a failure is counted as `agents.auto_trader.shortfall_shadow` and the run continues.
- Tests: `tests/test_shortfall_shadow.py` (5: pass vs veto, unknown inputs, record written and plans untouched, failure does not stop the run, call sits between plan finalisation and `_send`). 41 trader tests pass; ruff F,E9 clean.
- Deployed: factor-model recreated 21 Nov 08:48 UTC (auto-trader started, module imports in the container). First record Monday 23 Nov, about 14:30 UTC, with the first run record.
- How to judge it: after about 10 trading days, compare would_veto and unknown shares and which names bind. Turning it into a live veto remains a separate approval; the 66 bps edge is a placeholder for a per-name forecast.
- Found while running the full suite: `tests/integration/test_rules_can_fire.py::test_every_type_a_scenario_uses_is_one_the_platform_emits` fails because three scenarios still use `bgp_anomaly`, `breach_detected` and `ransomware`, event types only the deleted cyber collector produced. The cyber purge broke it; it is outside this session's scope and not fixed.

## 8. Re-check, outside research and a finding on the shadow gate (21 Nov, later)

- **Re-check of this session's work:** the collector, trader-record and shadow suites pass (73 passed, 13 skipped); ruff F,E9 is clean on the new files and on `collector_metrics.py` apart from one pre-existing unused import there. The other 38 ruff findings in the collector files are unused imports that exist unchanged at HEAD (counts equal), left alone. The one failing integration test from the cyber deletion was already fixed by the Quant system upgrade session.
- **Outside research:** SEC states 10 requests a second per user regardless of the number of machines, which confirms the host-wide Redis slot is the right shape and that per-process pacing was never enough ([sec.gov developer page](https://www.sec.gov/developer)). Reddit's free OAuth tier is reported at 100 queries a minute for non-commercial use, unauthenticated at 10, but these figures come from third-party posts and Reddit's own terms were not reached, so check them before building ([summary of 2023 announcement](https://zuplo.com/blog/2024/10/01/reddit-api-guide)). The Almgren-Chriss search confirmed the square-root impact form and that spread is often omitted from impact models; it found nothing on Corwin-Schultz accuracy, so that gap is unresearched.
- **Finding, run on live data:** I ran the shadow gate over the 481 names the trader has ordered in the last 30 days at order sizes of $1k, $3k and $10k. Unknown 0. **Would veto 178 to 187 names (37 to 39%).** Cost p50 is 37 bps, p90 77 bps, max 149 (PENG, MRNA, CORZ, SMTC, ASTS, AEHR). The impact term is negligible at these sizes, so the cost is almost entirely the Corwin-Schultz spread from daily bars. A median half-spread of about 37 bps is not credible for the large caps in B1; daily high-low spreads are known to absorb volatility and overnight gaps. So with this input the gate would veto on estimator noise, not on liquidity.
- **Consequence:** do not move the gate from shadow to live on the daily Corwin-Schultz spread. Before it can gate money, the spread needs a better source: the live IEX quote spread for the traded book (collector-tradfi already carries free quotes for the book's names), or a cap such as the median of the daily estimate and a quote-based floor. The shadow records `cost_bps` per name, so this can be tested on real records from 23 Nov.

## 9. Shadow gate on the live quote spread (21 Nov, 09:08 UTC; deployed) and more research

**Built.** The shadow's spread is now, in order: the median IEX top-of-book spread over 10:00 to 15:59 ET for names with at least 200 quotes in 5 days (`tick_quotes`, about 55 names), else the daily-bar Corwin-Schultz spread multiplied by the median quote/bar ratio measured that day on the names that have both (bounded to 0.1 to 1.0, and only applied with at least 10 overlapping names), else the unscaled bar spread, labelled `bars_unscaled`. Each row records `spread_bps` and `spread_source`; the record carries `bars_scale` and `quoted_names`; vetoed names sort first within the 300-row cap. No plan or order is touched. Tests: 9 in `tests/test_shortfall_shadow.py`; 46 with the trader suites pass; ruff clean; factor-model recreated 09:08 UTC, auto-trader up.

**Live result (481 names, $3k orders).** With bar spreads only: 178 would veto (37%). With quote spreads and the measured scale (0.33): **11 would veto (2%)**, cost p50 12.7 bps, p90 28 bps, max 219. Vetoes among names with a quote spread: AAOI 46, ANET 44, CLS 47, INTU 48 (all just over the 44 bps break-even of 66/1.5), ETN 219, KKR 162, MSTR 89. The last three are likely IEX top-of-book gaps on thinly quoted names rather than true costs.

**Caveats that stay.** IEX quotes are one venue and wider than the consolidated quote (AVGO 17 bps on IEX against a few bps consolidated), so every cost here is an upper bound. The 0.33 scale comes from 39 names measured on 5 days, mostly mid-caps and the traded book; large-cap bar spreads may scale differently. The 66 bps edge is still a whole-book figure. The gate remains record-only.

**Research, by layer** (search snippets only; full texts not read):
- Collection and costs: Corwin-Schultz tracks TAQ effective spreads well in the cross-section (correlation 0.87 in the original paper) but the Federal Reserve work on low-frequency measures finds a volatility-driven upward bias, larger when true costs are small relative to volatility, which is the pattern measured here ([Corwin and Schultz](https://projects.nber.org/confer/2009/mms09/Corwin_Schultz.pdf), [Federal Reserve FEDS 2017-045](https://www.federalreserve.gov/econres/feds/files/2017045pap.pdf)). Scaling by measured overlap is consistent with that; a better bar estimator exists in the literature ([efficient OHLC estimation](https://acfr.aut.ac.nz/__data/assets/pdf_file/0016/570202/Efficient_Estimation_of_Bid_Ask_Spreads_from_OHLC_Prices-39.pdf)) and is the natural next candidate to test against the quote spreads.
- Reasoning and agents (catalyst drift): evidence on post-earnings drift is mixed. One study finds it gone from non-microcap stocks by 2006; 2025 papers argue it persists, with about 30 bps a month factor-adjusted for a retail-horizon-conditioned strategy ([UCLA Anderson brief](https://anderson-review.ucla.edu/is-post-earnings-announcement-drift-a-thing-again), [arXiv 2512.00280](https://arxiv.org/html/2512.00280v1)). The `CONFIRMED_CATALYST_DRIFT` class in the Phase 4 brief should therefore be a registered, measured hypothesis, not an assumed edge.
- Reasoning (LLM signals): LLM headline sentiment predicts out-of-sample returns after the model's cutoff, stronger in small caps and after negative news, but backtests inside the training window carry look-ahead bias ([arXiv 2304.07619](https://arxiv.org/html/2304.07619v6), [arXiv 2309.17322](https://arxiv.org/html/2309.17322v1)). This supports grading only on post-cutoff, point-in-time outputs, as the platform's graded series already does. The searches found nothing on novelty or recycled-news filtering, so the novelty-score item stays unresearched.
