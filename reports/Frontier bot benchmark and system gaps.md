# Frontier bot benchmark and system gaps (27 November 2026)

Read-only research on the uncommitted working tree (last commit 21 Nov). No runtime code, test, flag or stored data was changed, nothing was
deployed or committed. This report is the only repository file written. Nothing here is owner approval for any change.

**Scope.** All five sections of the brief. The first message was cut off inside section 4; the rest arrived later and is included. The report
follows the section-5 format: **Part 1** Executive Diagnosis, **Part 2** upgrade blueprint, **Part 3** roadmap. The research behind them (brief
sections 1 to 4) follows as **Evidence §1 to §4**.

**Evidence marks.** **[code]** read in the working tree. **[live]** one read-only query of the running system today. **[probe]** a synthetic-data
check, prediction written first. **[ours]** an earlier report or trial in this repository, not re-run. **[docs]** an official page read today.
**[search]** a web-search summary only; the source was not read in full. **[memory]** background knowledge not re-checked.

**Coverage limit.** About 68,000 lines of core Python were in scope. I read the paths that decide something (timestamps, dedup, model
walk-forward, trader, broker adapters, graph queries, Hawkes, prompt budgets, the built-but-unused modules) and searched the rest. This is not a
line-by-line reading of every service. `frontend/src/lib/`: listed, with `kelly.ts` and `b1.ts` read and the heads of `bookReplay.ts` and
`whatIf.ts`. The other files were not audited.

---

## Update: what was built after this research (27 Nov, owner: "build what you reccomend")

The diagnosis, line numbers and evidence below describe the tree **before** these changes. Nothing is committed or deployed. Code is
bind-mounted, so the next restart of a service runs whatever is in the tree.

| Roadmap rank | Built | Files | Live effect on restart |
|---|---|---|---|
| 8 | Publish-then-mark, counted failures, build-failure parking; Form 4 SEC time, paging (5 pages), `sec_slot` | `publish_once.py`, `collector-filings/{main,edgar_firehose}.py`, `collector-tradfi/main.py` | Yes. Form 4 `occurred_at` is now the SEC time, so a late one can be treated as stale |
| 2 | Round-trip cost and verdict beside the one-way fields, openings only; **borrow not included; no per-name edge** | `shortfall_shadow.py` | Record only (factor model) |
| 5 (P-C) | `b1_book_*` figures in each model's nightly `exposures` | `factor_model.py` | Record only |
| 11 | Sleeping experts with cash and fixed share replaces the Exp3 update; probe rerun: the lone loser ends at the 0.05 floor | `regime_alpha.py` | None (unwired) |
| 20, part | Second-level point-in-time gate, claim-by-claim check, saveable admission state | `catalyst_verification.py` | None (flag off, no caller). The dedupe digest covers content and prompt version, not `decision_at`, or every pass would be new |
| 4, part | Label-end-time purge (the one deflated-Sharpe function is **not** built: needs approval) | `champion_gate.py` | None |
| 13 | CUSUM, feature dissimilarity, live ranked-set truncation check (functions and tests; no nightly job writes them) | `model_drift.py` | None |
| 16, part | Run-length posterior (past-only scale, several series), truncation weights, weighted Ledoit-Wolf; CP-1 not run | `equity_regime.py`, `joint_sizing.py` | None |
| 17, part | Four-level tree with exact two-pass posterior, checked against a dense Gaussian solution; EB-1 not run | `hier_tree.py` | None |

Rank 7 was built by a separate session (shared rebased window in `hawkes_correlator.py`, not deployed; checked here on synthetic data
through `common_window`: baselines recover the true rate). **Owner decision, 27 Nov: Hawkes forecast alerts keep publishing**; publishing code is
unchanged. This overrides the pause suggested in the diagnosis and in §1.3. The held-out check against independent Poisson has not been built or run.

Not built: ranks 1, 6 (separate session, waiting for 06:00 UTC), 3, 4's single formula, 9, 10, 12, 14, 15, 18, 19, 21, and the live-path
parts of Part 2. Full Python suite after the build: **6,833 passed, 37 skipped, 0 failed** (started about 21:55 local, 7 min 39 s). It includes the Hawkes
fix and none of this build's files changed during it; files another session added during the run are not covered. `make verify` and any live
check were not run.

### Second round (owner: "build the rest", then "go ahead and add to database")

| Item | What | State |
|---|---|---|
| Rank 4 | One deflated Sharpe in `champion_gate`; the factor model calls it; numbers pinned unchanged; dated MODEL_TRIALS entry | Factor model, next restart |
| Rank 9 | Local `PaperBroker`: a limit fills only when marketable, else rests until traded through. A guard test that asserted the old instant fill was changed, with the reason | API, next restart |
| §2.5 parity | `order_replay.plan_day`; 40 seeded cases give the live `run_once`'s orders exactly. Trader files unchanged | Test only |
| Hawkes held-out | Record-only check against Poisson in the fitted params. Its test caught a NumPy boolean that would have failed every refit's save. Publishing unchanged | **Live** 29 Nov (see the correlation restart note below) |
| CP-1, EB-1, HL-1 | Runners and pure pieces; bars in `Frontier pre-registrations - 28 Nov.md`. **None run.** CP-1's counts-only check was killed for memory inside the 512 MB API container (process only; API healthy, no restart); loader made lighter, still not completed on real data | Offline |
| Rank 15 | `option_surface_alpaca.py`, `collector-tradfi/alpaca_surface.py`, table `option_surface_indicative` (migration 0110, **applied alone**; 0108 and 0109 still pending) | **Live**: 27 Nov stored 187/187, 0 failed. Non-null: ATM IV 162, GEX 135, charm 135, skew 133, IV30 98, VRP 98 (77 negative), flip 62. SPY RV20 32% matches stored bars (not cross-checked). Cboe table unchanged (11,133 rows) |

**Deployed:** `collector-filings` (04:05:57 UTC) and `collector-tradfi` (04:05:57 and 04:34:25) restarted on 28 Nov UTC; after the last restart tradfi was
healthy after 22 minutes, no OOM, no traceback or error lines. No new SEC filing arrived in the first check, so the publish path is unproven live.
**Last full suite:** 6,908 passed, 37 skipped, 1 failed (the new job did not count rejects); fixed, related tests 239 passed, 21 skipped; full suite not rerun.

**Correlation restart (29 Nov 01:16 UTC, owner: "Restart and check").** Commit `88dfed3` and other sessions' edits had landed since the service
started, so seven imported files had changed: two mine, `hawkes_correlator.py`, and small changes to `market_cap.py`, `signal_store.py`,
`kafka/__init__.py` (two unused topic names removed) and `ollama.py` (uncommitted; inert unless a caller sets it). Import preflight passed. About
3 minutes after boot: healthy, 0 restarts, no OOM, no traceback in 96 new log lines, 466 MiB (2.0 GiB of 2.5 GiB before the restart).
Refit: 551 of 40,744 events (cap 250 per domain), 11,156 s shared window, 4 domains, converged. Spectral radius 0.206 -> 0.791, beta 16,938 -> 1.147
per second, 10 non-zero branching pairs (largest: prediction self 0.79, tradfi self 0.47, news -> maritime 0.10). Non-zero baselines: maritime, tradfi,
news, prediction (the other four had no estimate; the live tracker keeps its earlier value for a zero). Held-out: 130 events, log-likelihood per event
-4.477 against -5.132 for Poisson. **Reading:** timestamps are seconds, so excitation halves in about 0.6 s. Batched arrival would produce this, so it
is not evidence of cross-domain lead-lag over hours, and it does not support the 24-hour forecast wording. One window, one run.

**Found in the baseline, not fixed:** `HawkesIntensityTracker.record_event` (`shared/utils/streaming_detectors.py:762`) calls `deque.insert` on a full
bounded deque when an event arrives late, which raises `IndexError` before the following `popleft` can run. In the pre-restart log (27 Nov 11:28 to
29 Nov 01:13 UTC): 4,401 tracebacks of this one type. Each aborts `_process_correlation_event` from `services/correlation/main.py:2643` on; the event is
counted (`correlation.event`) and sent to the DLQ. The file did not change since the previous start; the restart only empties the deques.

**Queue bug fixed (29 Nov, owner: "Fix and restart").** `record_event` now makes room before a late insert into a full history (the oldest goes);
an event older than everything in a full history is not kept, which is what the old trim intended. `tests/test_hawkes_late_event_full_history.py`:
4 of 5 failed first with the live `IndexError`; all 5 pass after. 72 related test files: 1,392 passed. Full suite not rerun. Ruff `F,E9` on the file
reports two older unused imports (lines 970-971, a scikit-learn availability check), left unchanged. Only this file had changed since the previous
restart. Correlation restarted 02:17:17 UTC: after about 4 minutes healthy, 0 restarts, no OOM, no traceback in 94 new lines. Refit: 617 of 40,944
events, spectral radius 0.759, beta 1.286 per second, held-out 130 events, -3.843 against -5.172 per event (the 0.6 s caveat above still applies).
**Not yet proven live:** the error needs a full history (after the 27 Nov start the first ones came in the 15:00 UTC hour, about 3.5 hours in; both
timestamps as logged). `sentinel-enrichment-1` also uses this class through `anomaly_scorer.py`; its log had no such error and it was not restarted.
The failed events were not replayed.

**Coordinating session's reports, not checked here:** M-1 run, neither spread estimator passed, Corwin-Schultz stays; day-bracket exit legs still
unconfirmed (2,516 past paper orders all simple); universe snapshot built, records nothing until 0109 and a factor-model restart; S-1 waits for P-B;
P-D unclaimed.

**Still not built:** rank 18 (event interaction test), B-1, L-1 (no fund-size source), P-D (waits for P-A/P-B), a nightly job storing the drift
records, graph edge q-values and expiry, wiring the replay function into the live trader (order code, deliberately).

---

## Part 1. Executive Diagnosis: the ten highest-leverage flaws

"Leverage" means how far the flaw can distort live results, or a decision the owner will take from them. The order is my judgment. No flaw's
effect on returns has been measured. Evidence marks are defined above. Paths are relative to the repository root, and line numbers are from the
27 Nov working tree.

| # | Flaw | Where (`file:line`) | What goes wrong | Evidence |
|---|---|---|---|---|
| D1 | **Backtest picks its test universe using the future** | `shared/utils/factor_model.py:865-867` (`keep = ok & np.isfinite(y)`), called for test dates at `:1199`; live filter `:1329` has no such term | A name with no price 21 sessions later (delisted, taken over, halted, bar gap) is never ranked or held in the test. The B1 trials reuse these predictions. Direction of bias unknown | [code] |
| D2 | **No execution lag between signal and fill** | label `factor_model.py:701-708`; the simulator rebalances at the signal close, `scripts/trial_quant_common.py:103, 158`; live trades next day, `services/agents/auto_trader.py:40` | One overnight move, which includes the fast reversal features' payoff, is credited to a book that cannot trade it | [code] |
| D3 | **Today's attributes applied to eleven years of history** | `services/agents/factor_engine.py:500, 504, 507` (industry, common-stock mask, borrowable); price floor on adjusted prices `factor_model.py:756` | Shortability and survival status leak into past books. The short leg carries B1's return | [code] |
| D4 | **The gate and nightly model choice score a book nobody trades** | buffered quintiles `factor_model.py:1213-1218`; traded book `shared/utils/auto_trade.py:43-44, 66` | The champion is chosen for a different portfolio, with no daily re-trade, vetoes or share rounding | [code] |
| D5 | **Execution cost cannot be measured, and the cost gate compares the wrong quantities** | local fills `shared/broker/paper.py:161, 190`; shadow gate `shared/utils/shortfall_shadow.py:15, 57-58` with `trading_costs.py:142, 165` | Alpaca paper ignores queue, size, impact, latency slippage and borrow [docs]. The local broker fills any limit instantly. The shadow divides a whole-book monthly edge (66 bps) by a **one-way** cost, so at its 1.5 bar a 44 bps one-way cost passes although the round trip is 88 bps | [code] [docs] |
| D6 | **The Hawkes fit is degenerate** | `services/correlation/hawkes_correlator.py:129, 188` (epoch times integrated from 1970), `:580` (per-domain 250-event windows), `:518` (no horizon in the "24-hour" forecast) | Live baselines near 0, decay 16,938 per second; forecast alerts rest on it | [code] [probe] [live] |
| D7 | **Signal inputs are empty or unread** | GEX read at `services/agents/interaction_shadow.py:106` from columns with 0 non-null rows of 11,133; `shared/utils/microstructure.py:377` has no caller; the stream is IEX only, `services/collector-tradfi/alpaca_stream.py:42` | Volatility-surface and tick signals look built but cannot be tested or used | [code] [live] |
| D8 | **Primary-source events can be lost or mis-timed** | mark-before-publish `services/collector-filings/main.py:423` against `:471`, failure logged at debug `:476`; Form 4 `services/collector-tradfi/main.py:673`, collection-time stamp `:733`, one page `:608` | Missing filings and unmeasurable insider latency feed vetoes, clusters and studies | [code] |
| D9 | **Model verification does not verify** | `shared/utils/catalyst_verification.py:82` (date-level point-in-time test), `:128` (only checks cited keys exist), `:134` (cap and dedupe in memory); `shared/utils/fact_check.py:30-31` (half the numbers may be unsupported) | Same-day future data can enter a packet, and a confident unsupported reason passes. No tool-calling or quantitative check exists. The first file is not yet wired | [code] |
| D10 | **The adaptive-alpha layer cannot learn correctly** | catalyst and residual definitions `interaction_shadow.py:128-129`; Exp3 update `shared/utils/regime_alpha.py:175-176` | Each interaction term is non-zero for only 0 to 7 of 184 names. Exp3 **raises a strategy that loses on every trade** to its 50% cap when it trades alone | [code] [probe] [live] |

D1 to D4 come first: they decide how much any other measured gain can be believed. None of D1 to D10 is a recommendation to change sizing,
caps, the kill switch or execution without the owner's approval.

**Also found, below the top ten:** the manual-order adapter always sends `time_in_force: day`, brackets included
(`shared/broker/alpaca.py:213`); the changepoint output is read by nothing (`shared/utils/equity_regime.py:156`); there are two different
deflated-Sharpe formulas (`factor_model.py:1398` floors the trial variance, `champion_gate.py:76` does not); the trader's 8-K veto is
direction-blind and omits some adverse items (`auto_trade.py:133-147`); the wargamer's disabled graph query mislabels multi-hop paths.

### What already exists

Several requested items are built but connected to nothing that decides. The gap is mostly **inputs, wiring and evidence**, not code.

| Item | Module | State [code] |
|---|---|---|
| LLM adjudicates only top-EV candidates with a point-in-time packet | `catalyst_verification.py` | No importer |
| Quote and number checker, typed filing reader | `checker.py`, `reader.py` | Offline tests only |
| Session split, leveraged-ETF pressure, ETF/NAV lead-lag, buyback blackout | `structural_flows.py` | Only the blackout flag is used (shadow and a log line) |
| GEX, gamma flip, charm, 25-delta risk reversal, VRP | `gex.py`, `option_iv.py`, `option_chain.py` | Collector-wired, no data. Vanna absent |
| Bayesian online changepoint detection | `equity_regime.py:175` | Computed nightly and displayed; sizes nothing |
| Regime interaction terms, Exp3 | `regime_alpha.py` | Four terms in shadow; Exp3 has no caller |
| Hierarchical empirical Bayes | `hier_bayes.py` | Used only by `scripts/shadow_cap_cells.py` |
| Multi-hop shock propagation | `shock_diffusion.py` | Daily shadow row |
| Covariance sizing (EWMA, Ledoit-Wolf, Black-Litterman) | `joint_sizing.py` | Shadow only |
| Square-root shortfall cost and gate | `trading_costs.py:142-168` | Shadow record only |
| Time-decay, thesis-flip, slippage-kill rules | `execution_guards.py:85-110` | No caller |
| Deflated Sharpe, purged walk-forward | `champion_gate.py:76, 113` | Verdict recorded; `purged_walk_forward` has no caller (the factor model purges in its own loop, `factor_model.py:1187`) |

### Claims from the brief, checked

- **Agents are record-only: confirmed** [code]. `consensus_engine.py:555` drops unproven bulletins; `quant_trading_engine.py:814-826` caps an
  unproven size and cannot raise its win rate above 0.5. "None showed an edge" is [ours] and was not re-tested.
- **`excess_spy` / `excess_beta` are unsigned: confirmed** [code] (`shared/utils/excess_return.py:53-58`). `call_excess` signs them. Clustering
  by entry session is an analysis rule that the stored columns do not enforce.
- **Event reaction study exists:** not rebuilt.

---

## Part 2. Layer-by-layer upgrade blueprint

**Rules for every layer.** Pure logic in `shared/utils/<topic>.py`, I/O in `services/`. Every new field or table is a numbered migration. Grep all
producers and consumers before changing a Kafka payload or Redis key. A missing input is "unknown", never zero or pass. Anything new starts
record-only with a registered bar. Items marked **(approval)** need the owner's yes before they affect live behaviour.

### 2.1 Layer 1: Collection

**Target:** at-least-once delivery for primary sources, and an honest time on every event.

```
fetch -> parse -> produce (await ack) -> mark seen (key set only now) -> count
                       |-- failure: count it with dropped(...), leave unmarked, retry next pass, park after N attempts
Form 4: page the current-filings feed until a seen accession appears or a page cap is reached (count a cap hit)
```

**Formulas.** `latency = collected_at - source_time` only where `time_basis = source`. Gap check per day:
`missing = daily SEC index accessions - stored accessions` (a read-only reconciliation, same idea as the existing 8-K gap job).

| Data | Best free source now | Fallback | When neither is available |
|---|---|---|---|
| Equity prices | IEX/Finnhub streams (partial tape) | SIP bars 15 minutes old | Mark the bar provisional or missing |
| Quotes (L1) | IEX top of book, 30 names | none intraday | Spread = unknown; use the bar estimator in research only |
| Trade prints, TRF | SIP trades, 15 minutes delayed | none live | No TRF classification live |
| Options | Alpaca indicative (delayed, not OPRA) | Daily option bars | Surface = unknown |
| Filings | SEC feeds (rate-limited through `sec_slot()`) | Daily index reconciliation | Count the gap |

**Wiring.** `collector-filings/main.py`, `collector-tradfi/main.py` (`poll_form4`): reorder the seen key and publish, and count failures.
Put `time_basis` (`source`, `observed`, `filled`) and, for Form 4, the acceptance time in `raw_payload`; enrichment carries them into
`filing_data` or `financial_data` (no new column needed). Check consumers of Form 4 `occurred_at` (clusters, signal engine) before changing it.

### 2.2 Layer 2: Enrichment and features

**Target:** every feature answers "what was knowable at decision time D", and the backtest universe is built by the same function as the live one.

- One function `eligible(panel, i)` and one `complete(X)` decide the ranked set for training-date scoring, test dates and `score_latest`. The
  label filter applies to **training rows only**.
- Test outcome for a held name with no exit price: last traded price, with the delisting sensitivity of P-A.
- Label with lag: `y_i,t = ln(P_i,t+1+h / P_i,t+1) - ln(P_m,t+1+h / P_m,t+1)`. Changing the **training** label is a model trial; changing how
  the book is **scored** is P-B.
- Today's-list attributes: store a dated snapshot of the asset list and borrow flags nightly from now on. Before the first snapshot they are
  unknown, and historical results must be reported with and without the filter (P-D).
- Panel audit: hash each historical month; compare eligible set, ranks and picks between a truncated and a full panel (extends L1).

| Feature family | Free bars (always) | Live L1 / options (when present) |
|---|---|---|
| Spread | EDGE or Corwin-Schultz, scaled and labelled `bars` (test M-1 first) | Median quoted half-spread, labelled `iex_quote` (an upper bound) |
| Volatility | Yang-Zhang daily | Same |
| Flow | Bulk-classification imbalance per bar, descriptive only | OFI and imbalance, record-only, IEX only |
| Surface | IV rebuilt from daily option closes | Greeks computed locally from indicative quotes |

**Wiring.** `factor_model.design` gains an explicit `require_label` argument (default true for training, false for test scoring);
`walk_forward` and the trial harness pass false and handle missing outcomes. This is model-evaluation code: land it only after P-A reports,
because it changes nightly Sharpe and can change the chosen model **(approval for the live nightly path)**.

### 2.3 Layer 3: Correlation and knowledge graph

**Target:** only identifiable statistics publish, and every edge has provenance, a replication state and an expiry.

*Hawkes.* One window `[t0, t1]` shared by all domains, `u = t - t0`, `T = t1 - t0`; choose `t0` so the whole window holds a bounded number of
events, thinning no domain separately (if one domain dominates, model it as an exogenous covariate or leave it out).
`lambda_j(u) = mu_j + sum_i sum_{u_ik < u} alpha_ij * exp(-beta (u - u_ik))`;
`LL = sum_j [ sum_k ln lambda_j(u_jk) - mu_j T - sum_i (alpha_ij / beta) sum_k (1 - exp(-beta (T - u_ik))) ]`.
Collapse same-timestamp collector batches to one arrival. Bound `beta` to the clock resolution. **Publish only if** held-out log-likelihood per
event beats independent Poisson on the following window. A horizon forecast, if kept, is the integral of expected intensity over that horizon,
`(I - G)^-1`-based with `G = alpha/beta`, not a text label. **(approval to change alert publishing)**

*Edges.* `PEER_OF` and correlation edges carry `n`, `r`, `p`, the false-discovery `q` across all pairs tested in that run, `first_seen`,
`last_confirmed`, and expire if not re-confirmed in a stated window. Multi-hop stays `S = sum_{k=1..3} (gamma W)^k dx` in shadow; estimate
`gamma` out of sample only after customer links alone reach the 100-episode bar. Bound any variable-length query by naming **every** hop's
relation. Deleting edges remains a dry-run script the owner approves.

| Mechanism | Free bars | Live L1 | Integration |
|---|---|---|---|
| Peer residual `z` | Daily and SIP-delayed intraday | Same, fresher | Compute for **every** universe name and store it (the 4.2 test needs it) |
| Hawkes | Event times only | Same | `maybe_refit` writes parameters plus a `fit_valid` flag; consumers refuse invalid fits |
| Shock diffusion | Daily moves | Not needed | `book_shadow_ledger` kind `shock_catch_up` |

### 2.4 Layer 4: Reasoning and agents

**Target:** rules compute, code retrieves, a model only adjudicates, and code verifies the adjudication. The full 12-stage protocol is in
Evidence §2.4.

```
rules candidates -> calibrated net EV (does not exist yet) -> top 5
 -> packet builder (code calls the data tools; known_at <= decision_at, to the second)
 -> completeness by candidate type -> durable admission (Redis/DB: flag, budget, cap, hash dedupe)
 -> one pinned model, one call -> schema -> claim check (key + repeated value/quote must match)
 -> veto / abstain / label only -> ledger -> graded against rules-only and a random veto
```

**Verification formula.** A verdict is accepted only if every claim `(key, value_or_quote)` has `key` in the packet, numbers within a stated
unit-aware tolerance of the packet value, quotes literally present, and no number in the reason absent from the claims. Otherwise the verdict is
discarded and counted, and the rules decision stands. Data tiers change only which packet groups can be filled: without a stored option
surface the options group is "unknown" and candidate types that require it are not admitted.

**Wiring.** `catalyst_verification.py` (timestamp comparison, claim schema), `checker.py` (claim check), `inference_budget.py` (admission),
a ledger table by migration, `agent_standing.py` unchanged. The flag stays off. Enabling it spends model calls **(approval)**.

### 2.5 Layer 5: Agents, sizing and execution

**Target:** one portfolio-level decision path, replayable, where every proposed change appears first as a shadow beside B1.

```
scores -> eligible set (shared function) -> B1 picks -> [shadow: covariance split] -> targets
 -> order plan (one pure function used by replay AND live) -> [shadow: round-trip cost verdict] -> broker
 -> fills -> reconciliation (labelled "paper-simulated")
```

- **Parity:** `plan_day(book, account, positions, prices, flags) -> plans`, pure, called by both `auto_trader.run_once` and the simulator;
  golden replay of stored days must give identical plans. Refactoring the live path is execution code **(approval)**; building the replay
  around the existing pure functions in `auto_trade.py` is not.
- **No greedy sizing:** any future sizing of ideas solves the day's candidates jointly under one gross budget and per-name bounds, never one
  alert at a time. B1 stays equal weight.
- **Formulas:** changepoint-weighted covariance, round-trip cost gate, strategy weights, exits and the gate statistics are in Evidence §4.3.

| Decision input | Free bars | Live L1 | If unknown |
|---|---|---|---|
| Spread for cost | Labelled bar estimate after M-1 | IEX median quote | Record "not judged"; never pass or silently veto |
| Impact | `eta * sigma_YZ * (Q/ADV20)^0.5` | Same | Not judged |
| Borrow | Latest quoted fee | Same | Not shortable for a new short, as now |
| Reference price | Venue mark | IEX trade under 30 minutes old | Current rule (market order bounded by ADV cap) stays unless changed with approval |

**Wiring.** New record-only rows go in `book_shadow_ledger` (one `kind` each). The trader reads none of them.

---

## Part 3. Prioritized implementation roadmap

**How the ranking works.** The brief asks for `(expected Sharpe or edge gain) / complexity`. **No item has a measured Sharpe gain**, and most of
the top items change how much to believe the numbers, not the returns. So `G` is an ordinal judgment from 1 to 5 of how much the item can
change expected live results or a decision taken from them, and `C` is my estimate of engineering days, excluding waiting for data or
approvals. `G/C` ranks them. Treat gaps under about 1.0 as ties. Measured figures from earlier trials are shown where they exist.

| Rank | Item | G | C | G/C | Expected Sharpe or edge | Phase | Needs approval |
|---|---|---|---|---|---|---|---|
| 1 | P-B: entry at next open and next close on saved scores | 5 | 1 | 5.0 | Unknown; likely lowers or leaves the estimate | 1 | No (measurement) |
| 2 | Shadow cost gate: round trip and borrow against per-name remaining edge | 2 | 0.5 | 4.0 | None; fixes a record | 3 | No (record-only; needs a restart) |
| 3 | Confirm what a day bracket's exit legs do at the close | 2 | 0.5 | 4.0 | None; risk check | 3 | Any order-code change |
| 4 | One deflated-Sharpe function; complete the trial record | 3 | 1 | 3.0 | None; gate honesty | 4 | Yes, as a dated gate-policy entry |
| 5 | P-C: nightly B1-book metrics beside quintile metrics | 4 | 1.5 | 2.7 | Unknown | 1 | Only to switch the gate's book |
| 6 | P-A: remove the future-price filter in test scoring | 5 | 2 | 2.5 | Unknown, either sign | 1 | No (measurement) |
| 7 | Hawkes: shared rebased window, validity check | 2 | 1 | 2.0 | None shown | 2 | Alert publishing |
| 8 | Publish-then-mark, counted failures, Form 4 time and paging | 3 | 1.5 | 2.0 | Data completeness | 2 | Normal review |
| 9 | Label fills as simulated; local broker leaves non-marketable limits open | 2 | 1 | 2.0 | None | 3 | Broker code: yes |
| 10 | S-1: overnight and intraday split of each leg around rebuilds | 2 | 1 | 2.0 | Informs timing; unknown | 1 | No |
| 11 | Replace the Exp3 update (stays unwired) | 1 | 0.5 | 2.0 | None while unwired | 4 | No |
| 12 | P-D: today's-attribute filters, one at a time | 3 | 2 | 1.5 | Unknown | 1 | No |
| 13 | Truncation test of eligible set and picks; CUSUM and dissimilarity records | 2 | 2 | 1.0 | None; early warning | 2 | No |
| 14 | M-1: spread estimator against stored quotes | 2 | 2 | 1.0 | Cost accuracy | 3 | No |
| 15 | Option-data source, then confirm surface columns fill | 3 | 4 | 0.75 | None until tested | 2 | New outside source: yes |
| 16 | Changepoint-weighted covariance, shadow | 2 | 3 | 0.67 | Prior low: the 13 Nov covariance cell failed on log-scored returns | 4 | Live sizing: yes |
| 17 | EB-1: four-level shrinkage | 3 | 5 | 0.60 | Releases candidates, not returns | 4 | Gate moves: yes |
| 18 | Event-level dislocation / drift / trap test | 3 | 8 | 0.38 | Prior weak (peer direction t 0.20) | 4 | Registration; live use: yes |
| 19 | Half-life exit study for event ideas only | 1 | 3 | 0.33 | Earlier B1 exits all failed | 4 | Live use: yes |
| 20 | LLM verification protocol fixes | 1 | 4 | 0.25 | None until a calibrated EV exists | 5 | Enabling: yes |
| 21 | Leveraged-ETF pressure and buyback-blackout studies | 1 | 6 | 0.17 | Unknown | 5 | Source terms |
| Not ranked: do not build | ETF lead-lag arbitrage, market-making quotes, TRF retail signals on the live free feed, more graph hops before edge quality, a trading-schedule optimiser at this account size | | | | | | |

Reference figures from earlier work [ours], none adopted by this report: five-seed averaging +0.07 to +0.10 Sharpe (bar not met); conviction
weights +0.095 (shadow); staggered tranches cut start-date variance 84% (not recommended at this account size); the drawdown rule failed.

### Phases (each can be run on its own)

Ratio decides priority across phases. **Inside Phase 1, run P-A and P-B first**, whatever their rank, because later readings depend on them.

| Phase | Contents | Starts when | Files | Done when |
|---|---|---|---|---|
| **1. Believe the backtest** | P-B, P-A, P-D, P-C, S-1 | Entries added to the pre-registration file | New `scripts/` only (P-C adds a record in the factor engine) | A table of paired differences over eight calendars, long and short legs apart; a statement whether B1's figures are restated. Heavy runs one at a time, outside 22:00-06:00 UTC |
| **2. Trust the data** | Collection fixes, Hawkes fix, drift and truncation records, option source | Independent of Phase 1 | `collector-filings`, `collector-tradfi`, `hawkes_correlator.py`, new `shared/utils` files, tests | Failing-first tests pass (an injected failed send keeps the filing unseen; epoch-time fit recovers baselines); after deploy, live counts and fitted values checked |
| **3. Honest execution** | Round-trip shadow gate, bracket check, fill labelling, local-broker fill rule, M-1 | Independent | `shortfall_shadow.py`, `trading_costs.py`, `broker/paper.py`, report scripts | Shadow rows carry round-trip cost and per-name edge or "not judged"; no live order changes without a separate yes |
| **4. Statistical core** | One DSR, Exp3, covariance shadow, EB-1, interaction test, exit study | DSR and Exp3 now; the tests after Phase 1 | `champion_gate.py`, `factor_model.py`, `regime_alpha.py`, `equity_regime.py`, `cov_weight_shadow.py`, `hier_bayes.py`, scripts | Each registered bar reported pass or fail; nothing wired into sizing |
| **5. Models and flows** | LLM protocol, L-1, B-1 | T1 and T2 passed, a calibrated EV exists, sources confirmed | `catalyst_verification.py`, `checker.py`, migration, scripts | Gaps in D9 closed with tests; flag still off until approved |

---

## Evidence §0. Finding index (F-numbers used below)

I did not find any of these in the reports I read. I did not search all of them for each item. Part 1 ranks them as D1 to D10.

| # | Finding | Evidence | Why it matters |
|---|---|---|---|
| F1 | **The Hawkes fit receives raw Unix times, but its likelihood assumes time starts at zero.** Fitted baselines go to zero. Live today: all 8 listed baselines are 0 to 0.000001, decay 16,938 per second (half-life about 41 microseconds) | [code] [probe] [live] | Cross-domain "excitation" parameters are meaningless; the alert text promises a 24-hour forecast |
| F2 | **Backtest test dates keep only names that still have a price 21 sessions later.** Live scoring has no such filter | [code] | Uses the future to choose the tested universe. Size unmeasured |
| F3 | **The backtest and the B1 simulator trade at the same close the features are computed from.** Live trades next day at 09:40 ET | [code] | One overnight of execution lag is never charged. Size unmeasured |
| F4 | **The nightly gate and model choice score a different book from the one traded** (buffered quintiles, not B1's 90th-99th / bottom 10%) | [code] | Model selection optimises a book nobody holds |
| F5 | **The option-surface columns have never held a value:** 11,133 rows in `option_chain_daily`; net GEX, gamma flip, VRP, risk reversal and charm are all 0 non-null. Rows end 19 Nov | [live] | Section 3's volatility-surface layer has no history; the GEX input to two interaction terms is empty |
| F6 | **Alpaca paper fills ignore queue position, quoted size, market impact, latency slippage and borrow fees** | [docs] | The trader's fill record cannot calibrate real execution cost |
| F7 | **The local paper broker fills every limit order at once at its limit price**, marketable or not | [code] | Hallucinated passive fills on the gateway's default broker |
| F8 | **Two collectors mark a filing "seen" before publishing it** (company-filings poll, Form 4 poll) | [code] | A failed publish loses the filing (30 days and 7 days); the 8-K gap job covers only 8-Ks |
| F9 | **The Form 4 poller stamps `occurred_at` with collection time** and reads one 40-entry page a minute | [code] | Latency cannot be measured on this path; bursts can overrun the page. Conflicts with the 13 Nov note that Form 4 uses acceptance time |
| F10 | **Tick microstructure is computed and never read.** `get_microstructure_state` has no caller outside its module, and the live stream is IEX only, so off-exchange (TRF) prints cannot appear | [code] | The tick-mode signals do not exist in practice |

---

## Evidence §1. Ground-truth audit of the five layers

### 1.1 Collection

| Feed | Cadence [code] | Tier and delay |
|---|---|---|
| Equity trades (Finnhub websocket) to minute bars | Stream; flush just after each minute | Free, 50 symbols |
| Alpaca IEX stream | Minute bars for the liquid universe; trades and quotes for 30 names; 5 s flush | One venue, a few percent of the tape (module's own statement); later replaced by SIP bars |
| Equity snapshots, extended hours | `poll_interval(60)` | IEX by default |
| Options | `OPTIONS_POLL_SLEEP_SEC` 150 s | Indicative feed, 15 minutes delayed; `latestTrade` polling misses prints [ours] |
| Option stream | Up to 200 contracts | Indicative, not OPRA |
| Cboe chains | Daily | Refused (403) per layer audit [ours]; see F5 |
| News RSS | 120 s, top 50 entries per feed, conditional GET | Publisher delay |
| Stock news | 120 s | Alpaca |
| SEC company filings / 8-K gap | 90 s adaptive / 6 h | SEC acceptance time |
| Form 4 | 60 s, one 40-entry page (`collector-tradfi/main.py:603-614, 2090-2094`) | Collection time (F9) |
| Form 144, 13D/G | 600 s | |
| Macro / FRED / calendar / Kalshi | 60 s / 600 s / 120 s / 600 s | |
| Prediction markets | Websocket plus 300 s | |
| Radar / social / ADS-B / crypto OI | 60 / 60 / 300 / 300 s | |
| FINRA short volume / borrow | 1 h / 2 h | Daily file / snapshot |
| SAR | 24 h | |

**Timestamps.** `RawEvent` has `occurred_at` (optional) and `collected_at` (default now). There is no `ingested_at`; the 21 Nov pass judged
`collected_at` sufficient [ours].
- `occurred_at` is a real source time for: SEC firehose and company filings (`filing_time.occurred_at`, falls back to now for missing, future
  or very old values), news (`published_parsed`, else now), AIS, ADS-B, and option prints (`trade_at`, else now).
- It is **observation time** for crypto, radar, social polls, live Polymarket, minute candles, extended-hours blocks and Form 4.
- Enrichers fill a missing value with `now()` (about 30 call sites), so a missing time is indistinguishable from a fresh one downstream. A
  flag such as `time_basis in {source, observed, filled}` would fix this without a new timestamp column.
- `candle_observation_ts` clamps an open bar to the present, which removed future-dated bars (`shared/utils/candles.py:113-145`).

**Deduplication gaps** [code].
- News: URL only, 30 days, marked after a successful publish (correct order). A republished story under a new URL passes; the collection audit
  measured cross-source duplicates at about 1% [ours], so near-duplicate filtering stays rejected.
- Company filings (F8): `mark_seen` at `collector-filings/main.py:423`, publish at line 470. The surrounding `except` logs at debug level and
  returns, which also breaks the "failures are counted" invariant. The Redis `is_seen` returns False on any error.
- Form 4 (F8): the seen key is set before the document fetch and publish. An exception ends the whole pass through the outer handler.
- Repair shape: set the key after the publish succeeds (or delete it on failure), count the failure, and page the Form 4 feed until a seen
  accession appears. This is collection code, not trading logic. A test can inject one failing `send`.

### 1.2 Enrichment

- Flow [code]: one consumer batch is grouped by topic, each topic's `enrich_batch` runs under `asyncio.gather`, then scoring calibration, DB
  write, cross-domain signal attach, then publish to `ENRICHED_EVENTS`. Zero-scored events are stored but not fanned out. Offsets commit only
  after dead-letter delivery succeeds.
- Storage is idempotent on `(event_id, occurred_at)` and keeps the larger anomaly score. A redelivery with a changed `occurred_at` (a
  `now()` fill) would therefore make a **second row**; I did not measure whether this happens.
- **Blocking I/O:** the 21 Nov pass found no blocking `requests` or `time.sleep` in async paths [ours]. I did not repeat that sweep.
- **Entity splits:** Neo4j uniqueness is per label, so one name can exist under two labels, and four readers query `:Entity`, 0.6% of nodes
  (graph audit [ours]). `macro_intelligence_engine.py:901` still does. The headline-subject fix is on (`NEWS_PRIMARY_V2`) [ours].
- **Anomaly score:** 1 of 20 size cells and 0 of 20 direction cells select anything; a four-input calendar-and-volatility ranking beat all
  tested models for size of move [ours]. Do not treat the score as a direction or priority signal.

**Point-in-time status of the factor panel** [code].

| Input | Handling | Verdict |
|---|---|---|
| Short interest | Visible 14 days after settlement, dropped after 45 | Sound |
| FINRA off-exchange short volume | Shifted one row | Sound |
| Fundamentals, earnings reaction | Filing-dated; reaction visible only after its window | Sound |
| 46 price features | Identical under truncation (trial L1) [ours] | Sound, but L1 does not test universe choice |
| Option IV | Same session as the close | Sound only if executed after that close (see F3) |
| `borrowable`, `not_a_stock`, SIC industry | **Today's** asset list and profile applied to all history (`factor_engine.py:499-507`) | Look-ahead, partly admitted in MODEL_TRIALS |
| `MIN_PRICE` 3 on adjusted prices | Later splits change which names pass in the past | Look-ahead; the `adjusted prices` caveat does not name the filter |
| Test cross-section | **F2** | Look-ahead |

**F2 in detail.** `walk_forward` builds each test date with `design(panel, feats, target, [i])` (`factor_model.py:1199`). `design` ranks
features over eligible names, then keeps `keep = ok & np.isfinite(y)` where `y` is the forward 21-day return (lines 865-867). A name with no
close at `i + 21` (delisted, acquired, halted, bar gap) is removed from that date's predictions and books. `score_latest` (lines 1327-1332)
applies only history and feature completeness. The saved scores used by the 19-27 Nov B1 trials come from this same path
(`trial_quant_scores.py` collects `walk_forward`'s predictions), so S0, T1, T7 and T8 inherit it. The panel is not forward-filled in
`_panel`. `CAVEATS` says delisted names are missing from the universe, while MODEL_TRIALS (6 Nov) says 1,216 stopped names are in the data;
both can be partly true, and neither describes this filter. **Direction of bias is not obvious:** dropping bankruptcies removes winning shorts;
dropping takeovers removes losing shorts.

### 1.3 Correlation and knowledge graph

**Hawkes (F1)** [code]. `HawkesMLE.fit` is called without `T` (`hawkes_correlator.py:593`). It sets `T = max(timestamps)` (about 1.8e9) and
the likelihood subtracts `mu_j * T` (lines 127-129, 188-189), the integral from 1970. The initial `mu` uses the correct span (line 139), then
the optimiser drives it to the bound. Kernel terms use differences and are unaffected.

*Probe, registered in its docstring before the run:* three independent Poisson streams, 0.07 events a second, one hour.

| Arm | Fitted baselines | Decay per second | Spectral radius |
|---|---|---|---|
| Epoch times (as live) | all 0.000000 | 546.8 | 0.0001 |
| Rebased to zero | 0.065 to 0.069 (true 0.07) | 1.06 | 0.084 |

The predicted collapse of the baselines happened. **My second prediction, spurious excitation with radius above 0.3, was wrong:** on clean
streams the decay explodes instead. Live today [live]: baselines 0 to 1e-6, decay 16,938, radius 0.206, 17 non-zero pairs. With real data,
that excitation can only act between events microseconds apart, which is consistent with same-batch collector stamps (an inference).

Two further problems in the same path:
- Each domain is cut to its own latest 250 events (line 579). At about 4.7 crypto events a second [code comment] that is under a minute,
  against days for quiet domains. The streams do not share an observation window, so cross-terms are not identified even after rebasing.
- `excess_multiplier = 1 + branching * (ratio - 1)` (line 518). `forecast_hours` appears only in the text. No quantity is forecast over 24 hours.

Consumers: `HAWKES_EXCITATION` correlations (9 on 2 days in the last 7 [live]) and the fitted values pushed into the live tracker used by the
soft correlator (the tracker prefers its observed baseline once established). **Repair:** one common window `[t0, t1]` for all domains, times
rebased to `t0`, `T = t1 - t0`; a regression test with epoch-scale input; and until a refit passes a held-out likelihood check against
independent Poisson, stop publishing the forecast cluster. Changing what alerts are sent is the owner's call.

**Peer residuals** [code]. `peer_residual.py` computes `(r_stock - beta * r_ref) / sigma` with breadth, move-size and volume gates, with higher
bars for short horizons. It is sound as a detector. Its direction is unproven (4,462 units, t 0.20) [ours]; its size-of-move information is
the one surviving family signal [ours]. It reaches the trader only through the 3-sigma divergence veto, which was inert in simulation [ours].

**Peer edges** [code]. Pearson on hourly returns, at least 20 bars, absolute r at least 0.60, p at most 0.01, market-beta pairs excluded. Every
pair is tested with no multiple-testing correction, and edges are never deleted (graph audit [ours]). Stable-pair peers added nothing over live
sympathy peers (t -0.33) [ours]: do not retry that swap.

**How signals travel through Neo4j** [code].

| Reader | Hops | Note |
|---|---|---|
| Reasoning context | 1 | Deliberately reduced from 3 after labels were found attached to the wrong edge; top 25 per entity by weight and recency, 30-day decay applied after selection |
| Quant engine | 1 | Typed relations and a sector cohort |
| Macro engine | 1-2 | `:Entity` label, so it reaches very little [ours] |
| Wargamer (agent disabled) | 1-3 | Returns `type(r[-1])` as the relation between the **start** node and the far node, the same mislabelled-path defect fixed in reasoning (`adversarial_wargamer.py:444-449`). Fix before any re-enable |
| Shock ledger | 3, damped | `S = sum_k (gamma W)^k dx`, gamma 0.5; record-only. Live links: 3,210 peer (both directions), 101 customer, **0 commodity**; 9 shocks and 10 signals on 20 Nov, 0 signals on 23, 25 and 27 Nov [live] |

The static 1-hop limit distorts less than the edge quality does: unreplicated correlation edges, no expiry and uncalibrated gamma mean more
hops would mostly spread noise. Keep multi-hop in shadow until customer links alone pass the registered 100-episode bar (12 Nov).

### 1.4 Reasoning and LLM agents

**Budgets** [code].

| Control | Value |
|---|---|
| Context window | Per model, capped at `OLLAMA_MAX_CTX` 8,192 |
| Prompt budget | `(ctx - num_predict - 256) * 4` characters |
| Overflow | Middle dropped; 60% of the room kept for the tail (the task) |
| Local speed and timeout | 2.5 tokens a second assumed; 1,200 s default timeout |
| Output caps | Default 640 or 768; ceiling 2,048; scenario 1,800; one pair assessment 800 |
| Hosted | Reserves `len(prompt)//4 + max_tokens`; chain advances on error or quota, never retries a step |
| Scenario context | By item count: 5 events, 10 graph entities with 3 relations, 3 patterns plus base rate. The docstring still describes a 4,096-token Llama3 |

**Fallbacks.** Scenario pass 1 retries the same request; a failed critique keeps the draft; the critique is skipped when the draft looks
confident or the flag is off; `base.py` retries schema or truncation errors with a larger budget and the fallback model. The `ollama.py` header
still describes moving to smaller models on timeout, which would breach "don't retry overload". I did not trace whether any live path does.

**Can agents verify a hypothesis quantitatively? No** [code]. I found no tool-calling (`tools=`, `tool_choice`) in the Ollama client, hosted
client or agent base. A scenario is one generation over a pre-built text block plus an optional second pass over the same text. What checks
exist are after the fact: pruning signals naming unknown entities, rejecting hypotheses no observation could separate, and `fact_check.py`,
which passes an answer when **up to half its numbers are unsupported**, and cannot fail an answer with fewer than two checked numbers. That is
a coarse hallucination screen, not verification.

### 1.5 Consensus, sizing and execution

**Path** [code]. Two separate systems:
1. **Money (paper):** factor scores, `b1_book`, picks-only and $1bn filter, frozen alert weights, vetoes, size-unknown keep rule, 3% name cap,
   share rounding, order plan, unshortable skip, 1% ADV cap, marketable limit within 0.5% of the last IEX trade (flip-closes at market),
   halts. No agent output reaches it; graded correlation-alert families can scale down a name's weight at a rebuild. This is the working
   tree: the 17:15 state note listed the 27 Nov trader changes as waiting for a 21:16 factor-model restart, which I did not check.
2. **Ideas:** triggers and votes (`trade_plan.py`), recommendation engine, grading, paper ledger. Record and display.

**Champion gate** [code]. `challenger_may_replace` governs the news-model refits. For the stock model, `run_panel` picks the best net Sharpe with
a 0.10 switch margin and stores the deflated-Sharpe verdict as a record. No model passes 0.95; paper trading continues by recorded policy [ours].
The trial record behind that gate holds 29 trials against a running total of 39 [ours], so it must keep reading "unknown".

**Portfolio lab** [code] [ours]. `adoptions()` switches a construction for the model portfolio and idea layer when it beats its baseline by 0.10
Sharpe, with no multiplicity correction, although 0.10 is about the noise of one refit (two standard deviations 0.094). It does not touch B1.
Require agreement over several fits and calendars, or record only.

**Where linear rules, starvation, per-alert sizing and static brackets can cost money**

| Place | Behaviour | Cost mechanism | Reaches money? |
|---|---|---|---|
| `trade_plan.direction_votes` | Unit votes (model counts 2), net of 2 required; conviction `0.45 + 0.3 * agreement` | Moving-average and EMA votes are one measurement counted twice; conviction is not a probability. Earlier technical-vote calls ran 46% [code comment] | Ideas only |
| `tradable_cells.py` | A frozen list of 5 (family, horizon) pairs and a fixed $140.8M liquidity floor | Untested and newly proven cells stay shadow until someone edits the list (starvation, deliberately) | Idea layer |
| Quant engine Kelly | One ticker at a time: shrunk win rate, backtest payoff, half Kelly, caps | No covariance or total budget across alerts; each size ignores the others (greedy). Payoff comes from a replay with the fill flaws in 2.1 | No (record-only) |
| Meta-label | Logistic on `side * 21d excess > cost`; size `clip(2p-1)` | Fixed-horizon label ignores path; did not help (0.92 to 0.39) [ours] | No |
| Paper ledger and ideas | Fixed ATR-based stop, exit at horizon | Stops cost about 39 bps on monthly ideas; the loss is the ideas [ours]. Stop width is closed as a lever | No |
| Manual order routes (`routes/scenarios.py`, `routes/portfolio.py`) | Bracket with fixed stop and target; the adapter always sends `time_in_force: day` | Static exits. Alpaca allows day or GTC brackets [docs]; the page I read does not say what a day bracket's exit legs do at the close. **Confirm before relying on a stop overnight** | Manual paper orders |
| B1 | Equal weight, 21-session hold, daily re-trade to target | No sizing by confidence or covariance; about 5.8% of NAV a day of small drift orders [ours]. Covariance, stop, buffer, tranche and veto variants have been trialled [ours] | Yes; every change needs approval |

**Already tested and not to be re-proposed** [ours]: industry, size and beta neutralisation; wider books; inverse-volatility and
shrinkage-covariance weights (V3); stops and exits (B6, V1, V2, V4); weekly or biweekly rebalance and buffers; model blends; denser training;
multi-horizon and volatility-scaled labels; fundamentals, insider, 8-K, commodity and earnings-surprise features; days-to-cover filter; regime
gauges; the five-model drawdown rule; five-seed bag (not met, owner's choice); stable-pair peers; stop width; intraday 15-minute and 1-hour
scanning (needs a new registration). S5 conviction weights stay a shadow.

---

## Evidence §2. Benchmark against institutional and open-source designs

### 2.1 Replay-to-live parity (NautilusTrader, LEAN)

| Mechanism in the framework | SENTINEL | Gap |
|---|---|---|
| NautilusTrader: backtest, sandbox and live share one kernel; the docs still warn live inputs and latency differ [docs] | Separate code: `walk_forward`, `book_strategies.simulate`, `auto_trader.run_once`, plus a third replay in `strategy_backtester.py`. `B1_LONG`/`B1_SHORT_MAX` are shared; selection logic is written twice | No test that replays a stored day through the trader and compares order plans with the simulator |
| NautilusTrader: optional queue tracking ahead of a limit order; default fill model has a limit-fill probability (0.2) and slippage probability [search]; bar triggers assume a continuous path [docs] | Local `PaperBroker`: instant full fill for any order (F7). Alpaca paper: fills when marketable, random partials 10% of the time, no size, queue or impact check [docs] | Neither venue measures passive fill quality |
| LEAN: a limit order waits for a later bar and a buy fills only when low is strictly below the limit; stale-fill rules; auction prices for market-on-open/close with tick data. Built-in models assume complete fills [docs] | Replay: target fills on a touch (`high >= target`) by default; a stricter haircut exists behind `SENTINEL_REPLAY_PASSIVE_HAIRCUT`, off. Entry at the **signal bar's close** (`strategy_backtester.py:573, 689, 763`) | Same-bar entry and touch fills |
| Qlib's example label is next-close to the close after (`Ref($close,-2)/Ref($close,-1)-1`) because a signal at T trades at T+1 [docs] | Label and book start at close T (F3) | The one-day lag is absent from label, gate and simulator |

**Other live-only behaviour missing from the S0 simulator** [code]: next-day entry; daily re-trade to target (the simulator lets weights drift);
whole-share shorts; $1bn market-cap and picks-only filters; alert weights; vetoes (separate cells only); ADV cap; unshortable refusals;
800-score minimum; stale-score skips. The simulator charges 10 bps a side and a borrow fee, which are assumptions.

**What this means for the fill record (F6).** Planned calibrations from recorded fills (C1 cost model, T4 and T9) measure **Alpaca's paper
simulator** against a reference price. They remain useful for timing drift (decision price to fill time) but cannot measure impact, queue
loss, partial-fill risk or borrow. Label them so, and do not fit a spread or impact coefficient to them.

**Parity tests to register (offline, no trader change).**

| ID | Measurement | Fixed reading |
|---|---|---|
| P-A | On the saved fits, re-simulate S0 with the test cross-section equal to the live rule (all eligible names). A held name with no exit price is closed at its last print; sensitivity: -30% terminal return for performance delistings (-30% is a convention from the delisting-return literature [memory]; takeovers use last print). Needs a re-run that saves predictions before the `y` filter | Report the paired difference in net Sharpe over 8 calendars for each arm. Identical fits, so no refit noise. If the size of the difference is 0.05 or more, restate every B1 figure |
| P-B | S0 entering at (i) close T, (ii) open T+1, (iii) close T+1 | Same. Also report long and short legs. Descriptive; no trading change |
| P-C | Nightly record of B1-book metrics (90-99 long, borrowable bottom 10% short, equal weight) beside the quintile metrics, for each candidate model | Count nights where the two disagree on the best model over 30 nights. Switching the gate's book is a separate approval |
| P-D | Add today's-list filters one at a time: borrowable mask off, adjusted-price filter replaced by dollar volume only | Report each paired difference |

P-A and P-B come first: they can change how much the 0.33 to 0.53 fee-adjusted Sharpe estimates [ours] should be believed.

### 2.2 Features, normalisation, labels and drift (Qlib, FreqAI)

| Topic | Framework | SENTINEL [code] | Assessment |
|---|---|---|---|
| Feature store | Qlib `DataHandlerLP` with processors fitted on a named fit window; cross-sectional rank and z processors [docs]. Qlib also advertises a point-in-time database [search] | `stock_features_daily` with per-feature expiry; panel features are rebuilt each night from current stored data | No versioned "as known on date D" snapshot. A bar repair or vendor restatement changes history silently |
| Cross-sectional normalisation | `CSRankNorm`, `CSZScoreNorm` | Daily rank in [-0.5, 0.5] over eligible names; missing optional features set to the middle for linear models, left missing for trees | Sound. No fitted state, so no fit-window leak |
| Labels | Configurable; example lags one day | Fixed 21-session log excess over SPY, quintile relevance for LambdaRank | Fix the lag (P-B). Other label families already failed (T2, T6, O2, T1) |
| Triple barrier | Not part of these two docs | Registered on 12 Nov for the meta-model (barriers at ±1 horizon sigma, AUC 0.55 bar). I found **no implementation** | Still open. It suits an event-level meta-model that decides take or skip, not the B1 ranker, which holds 21 sessions with no barriers |
| Online retraining | FreqAI: sliding `train_period_days`, `live_retrain_hours`, model expiry; backtests emulate the same schedule [docs]. Qlib: online manager and rolling strategy [docs] | Nightly walk-forward and refit on an **expanding** window sampled every 21 sessions; 3-day score expiry; trader skips orders when scores are 2 sessions old | Cadence is adequate for a monthly horizon. No recency weighting |
| Drift detection | FreqAI: dissimilarity index, SVM or DBSCAN outlier removal [docs] | Forward IC against the promised IC (`ic_monitor.py`), alert-drift jobs, 800-score floor. I found **no code** for the 5 Nov B1 CUSUM retirement rule (`S = max(0, S + 0.036 - z)`) and no input-distribution check | Two cheap record-only additions below |
| Look-ahead testing | Freqtrade `lookahead-analysis` re-runs on truncated data and compares signals; it checks only triggered signals and can misread cross-pair logic [docs] | L1 truncates features | Extend L1 to compare **eligible set, ranks and picks** between a truncated panel and the full one. That would catch F2 |

**Additions, record-only, no new package:**
1. **Feature dissimilarity:** each night, for each scored name, the distance to the nearest sampled training row in rank space divided by the
   mean training spread; store the share above the training 99th percentile. No gating without a registered replay.
2. **CUSUM line:** compute the registered B1 statistic monthly from 30 Nov.
3. **Panel hash:** store a hash of each historical month's panel so silent revisions are visible.

### 2.3 Microstructure and execution

**Tick / L1 mode**

| Signal | State [code] | What is missing |
|---|---|---|
| Microprice | `(V_b P_a + V_a P_b)/(V_a+V_b)`, the size-weighted mid | This is **not** Stoikov's microprice, which estimates the expected future mid from the imbalance and spread as a Markov limit [memory; the search found only a related paper]. Rename it, or fit `E[Δmid given imbalance bucket, spread bucket]` per name |
| Order-flow imbalance | Top-of-book increments in the Cont-Kukanov-Stoikov form [memory], z-scored by time bucket | Computed on every IEX quote, then read by nothing (F10) |
| Sweep share | Lit intermarket-sweep condition | IEX sweeps only |
| TRF sub-penny segmentation | `classify_print` exists | The IEX stream cannot carry TRF prints. Only 15-minute-delayed SIP trades could. As a retail label it is weak even with the full tape: a validation on 85,000 real retail trades found 35% identified and 28% of those signed wrongly, improved to about 5% by signing against the quote midpoint [search]; a 2025 draft finds under 28% of known retail trades caught [search] |
| Iceberg replenishment | Refill count at an unchanged touch | One venue's displayed size says little about consolidated depth. Treat as unvalidated |
| Queue-aware passive fills | None | Free data has no depth or order-level feed |

**Bar mode**

| Measure | State [code] | Caveat |
|---|---|---|
| Bulk-volume VPIN | Per **bar**, `V_B = V * Phi((C-O)/sigma)` | Not volume-bucketed VPIN. Andersen and Bondarenko argue bulk classification is worse than a tick rule and that its predictive power disappears after controlling for volume and volatility [search]. 822 of 1,184 filled orders read above 0.5 on daily bars [ours], so the threshold barely separates. Use as a descriptive feature only |
| Corwin-Schultz | Mean of non-negative pair estimates; **no overnight-gap adjustment** that I can see (the paper has one [memory]) | Read about 3x the IEX quote spread [ours]. The EDGE open-high-low-close estimator (Ardia, Guidotti, Kroencke 2024) reports about twice the accuracy of the best alternative [search] and is a few dozen lines of NumPy. Test it against stored `tick_quotes` spreads before any use |
| Yang-Zhang | Implemented with overnight, open-close and Rogers-Satchell parts | Fine. Needs daily bars; do not annualise minute-bar output as if it were daily |

**Hummingbot** is chiefly a market-making design: Avellaneda-Stoikov reservation price with inventory skew, driven by volatility and book
liquidity [search]. B1 is a monthly cross-sectional book that crosses the spread on small orders. Quoting both sides on delayed or one-venue
data would be adversely selected. The transferable idea is narrow: **skew urgency, not quotes**. Any later "passive first" rule needs a
venue that models queues, so it cannot be validated on paper (F6). The 11 Nov decision to revisit only above 10 bps measured slippage should
be re-read in that light.

**Registered test to propose, M-1:** for names with 5 or more days of `tick_quotes`, compare Corwin-Schultz, a gap-adjusted version and EDGE
against the median quoted spread. One unit per name-day. Bar: lower median absolute log error than the current estimator in both halves.

### 2.4 Why ungrounded agent trading disappoints, and a strict verification protocol

**What the outside evidence supports** [all search]:
- TradingAgents' headline Sharpe ratios (5.6 to 8.2) come from January to March 2024 during a rally in a few large names
  ([survey](https://arxiv.org/pdf/2603.27539)). Its paper says data were limited to what was known each day
  ([paper](https://arxiv.org/html/2412.20138v3)). I found **no** direct long-horizon test of TradingAgents against buy-and-hold, so I do not
  claim it underperforms; the claim that survives is that its evidence is too short to show it outperforms.
- Reviews list short single-regime windows, look-ahead and model-knowledge leakage as failures that can reverse results; one paper argues
  that more agents of one family do not add independent opinions. A cited longer re-test of LLM timing strategies found much weaker results.

**Mechanisms, with local evidence** [ours]: errors are correlated across models, so agreement is not proof; weekends and shared market days
inflate sample counts (clustered by entry session, the baseline moved from -18 to -4 bps); conviction was not calibrated; most calls echoed a
free baseline; no agent cleared the date-clustered bar; proving +0.3% needs about 780 call-dates.

**Protocol.** It extends the existing `catalyst_verification.py`, and does not replace the 27 Nov retool plan (rules-first Checker, model-free
B1 reviewer, record-only agents).

*Design choice:* **code calls the tools; the model never does.** Free tool-calling makes the evidence depend on the model's choices, breaks
replay, and costs several inferences a candidate. The "tools" are server-side packet builders.

| Stage | Rule |
|---|---|
| 1 Trigger | A rules-only candidate in the day's top 5 by net expected value. EV must come from a **registered, calibrated** estimator. None exists today, so the protocol cannot start; ranking by raw score or conviction is forbidden |
| 2 Packet | Fixed schema. Filing: accession, items, verbatim passages that passed `checker.check`. Financial: filing-dated facts. Options: only when a stored surface exists (F5). Also short data, borrow, peer residual, calendar. Each field: value, unit, source ID, `known_at` **timestamp** |
| 3 Point-in-time gate | Require `known_at <= decision_at` to the second. **Current gap:** `build_packet` compares dates (`known > cand.as_of`), so an after-close or later-that-day item passes for a morning decision |
| 4 Completeness | Replace "any 3 fields" with required groups per candidate type (catalyst inputs measured, as `regime_packet.classify` already requires) |
| 5 Identity | Packet hash includes `decision_at`, schema, prompt and model versions |
| 6 Admission | Flag, budget, one call per ticker-session-hash, daily cap. **Current gap:** `Admission` is in memory, so a restart resets cap and dedupe. Keep both in Redis or the database before enabling |
| 7 Call | One pinned model per graded series, post-training-cutoff data only. Retry once for malformed output; never for timeout |
| 8 Verify | Class from the closed set. Each claim names a packet key **and repeats its value or a verbatim span**; code compares them and requires every number to match. **Current gap:** `parse_verdict` checks only that cited keys exist, which does not show the reason follows from them |
| 9 Authority | Down only: veto, abstain or label. It cannot add a name, set direction, raise size or override a rules veto. No verdict means the rules decision stands |
| 10 Ledger | Store packet, hash, raw answer, verdict, rejection reason and versions at decision time |
| 11 Controls | Beside each real verdict: the rules-only decision, and a random veto at the same rate |
| 12 Bar | Per entry session: beta-adjusted, direction-signed return of kept minus vetoed names, net of 20 bps; at least 20 sessions, t at least 2.5, both halves positive, and better than the random veto. Promotion is the owner's act |

At 5 candidates a day, a veto effect of realistic size will take far longer than 20 sessions to detect; 20 is a floor. Run the Reader and
Checker tests (T1, T2) first, since they decide whether the packet can be trusted.

---

## Evidence §3. Structural and non-discretionary flows without co-location

**Constraints that apply to all of them:** free data; the traded account holds single stocks only, never ETFs or index funds; intraday
scanning is closed without a new registration; every use in the trader needs approval. So a flow can be a **record, a feature trial, an
execution-timing study or an idea veto**, not an ETF arbitrage.

### 3.1 Session decomposition

`r_on = ln(O_t / C_{t-1})`, `r_id = ln(C_t / O_t)`, with sub-windows 09:30-10:00, 10:00-15:30, 15:30-16:00 ET.

- **Exists** [code]: the identity and windows in `structural_flows.py` (no live caller for the windows); two model features from it, adopted 9 Oct
  (`mom_on_12_1`, `id_21`). So the model-side idea is largely **done**.
- **Evidence** [search]: [Lou, Polk and Skouras](https://personal.lse.ac.uk/polk/research/TugOfWar.pdf) find some anomaly profits accrue wholly
  overnight and others intraday, often with opposite signs; momentum's accrue overnight. The authors note that costs make exploiting it much
  less attractive.
- **Do not assume** overnight is "institutional repricing" and intraday is "reversion". The paper reads institutional ownership as rising with
  intraday returns, the opposite of that shorthand. Treat the names as labels for two return windows.
- **Open and useful:** B1 trades at 09:40, inside the widest-spread window. **S-1 (descriptive):** for each stored and simulated rebuild,
  split the first 1 and 5 sessions of each leg into overnight and intraday parts. This says whether a later or next-close entry gives up
  return. It pairs with P-B. Daily open and close suffice. Auction prints are the correct reference for open and close studies; I did not
  verify free access to historical auction data.

### 3.2 Leveraged and inverse ETF rebalancing

Required trade near the close: `Delta E = sum_k A_k * beta_k * (beta_k - 1) * r_t`. For beta = -1, -2, 2, 3 the multiplier is 2, 6, 2, 6, all
positive: every fund trades with the day's move. Pressure ratio: `Delta E / (ADV20 in dollars)`, better against typical 15:30-16:00 volume.

- **Exists** [code]: `rebalance_flow` and `rebalance_pressure`. **No caller, and no fund AUM or holdings source.**
- **Correction needed for use:** `A_k` is prior-close AUM; swap and futures exposure and same-day creations or redemptions change the hedge
  (net `A_k` by flows when known). For an index fund, allocate by constituent weight. Single-stock leveraged funds matter most for B1's
  high-volatility names.
- **Evidence** [search]: rebalancing has been estimated to explain about a third of late-day volatility
  ([Shum et al.](https://ideas.repec.org/a/oup/revfin/v20y2016i6p2379-2409..html)); intraday momentum linked to hedging demand reverts over
  following days ([Baltussen et al.](https://www3.nd.edu/~zda/intramom.pdf)); one practitioner re-test was unprofitable after costs
  ([QuantRocket](https://www.quantrocket.com/blog/leveraged-etf-intraday-momentum/)). I did not re-check the original Cheng-Madhavan formula
  text.
- **Use:** record daily pressure for B1 names; later test whether orders placed after high-pressure days fill into a reversal. Free
  issuer AUM files are an unverified assumption: confirm source, terms and publication time first. **Registered bar to propose, L-1:** signed
  next-session beta-adjusted reversal in the top pressure decile against volatility-and-`r_t`-matched names (without matching on `r_t` this
  just measures reversal), clustered by day, at least 60 sessions, t at least 2.5.

### 3.3 Sector ETF against constituents

`d_t = r_ETF,t - sum_i w_i r_i,t` (renormalised, coverage at least 60%).

- **Exists** [code]: `nav_divergence`, `lead_lag`; no caller. `lead_lag` returns the lag with the largest absolute correlation out of seven,
  with 20 points allowed, which is a selected maximum and will usually "find" a lag in noise.
- **Not tradable here:** the ETF leg is barred; large sector ETF arbitrage is done by authorised participants at speeds free data cannot
  match [memory]; IEX bars are non-synchronous and manufacture lead-lag; SIP is 15 minutes late.
- **Recommendation:** do not build further. If studied at all: daily horizon, constituent side only, weights as published on the day, lag
  chosen on an earlier window and tested on a later one. SEC N-PORT weights are too stale for NAV.

### 3.4 Buyback blackout calendar

Flag: `today in [T - 30d, T + 2d]` for any earnings date `T`.

- **Exists and runs** [code]: from the Finnhub calendar (7 days back, 60 ahead); used by the interaction shadow and a log line. Absent
  names stay absent rather than "open".
- **It is a convention, not a rule** [code docstring; search]. The 2022 SEC amendments set Rule 10b5-1 cooling-off periods for insiders and
  none for issuers ([SEC release](https://www.sec.gov/files/rules/final/2022/33-11138.pdf)); issuers can keep buying under plans through a
  blackout. The brief's "10b5-1 buyback blackout" joins two different things. I found **no study of returns inside blackouts**.
- 33 days of about 91 is roughly 36% of the calendar, clustered by reporting season, so it is confounded with earnings-season volatility.
- **Better input:** the flag matters only for firms that buy back stock. Condition on filed repurchase activity (quarterly company facts)
  and size it as repurchases over ADV. Report estimated earnings dates as estimates.
- **Bar, B-1:** within matched firms with active buybacks, the 5-session reversal of peer dislocations inside against outside the window,
  clustered by entry session, season fixed effects, at least 40 sessions each side.

### 3.5 Volatility surface and dealer hedging

For strike K, time T, volatility s, spot S, `d1 = (ln(S/K) + (r + s^2/2)T)/(s sqrt T)`, `d2 = d1 - s sqrt T`, dividend yield ignored:

| Quantity | Per-share formula | State [code] |
|---|---|---|
| Gamma | `phi(d1)/(S s sqrt T)` | Built |
| Net GEX (dollars per 1% move) | `sum sign * Gamma * OI * 100 * S^2 * 0.01` | Built |
| Gamma flip | Spot level where GEX(S) changes sign, gamma recomputed at fixed IV | Built, ±20% grid, nearest crossing |
| Vanna (delta change per 1.00 of volatility) | `-phi(d1) * d2 / s` | **Missing** |
| Charm (delta change per year of calendar time, same for calls and puts here) | `-phi(d1) * (2rT - d2 s sqrt T)/(2T s sqrt T)` | Built as a per-day book total; report it by days-to-OPEX bucket |
| 25-delta risk reversal | `IV_25c - IV_25p` | Built; opposite sign to `skew_25d`, so label both |
| Variance risk premium | `IV30^2 - RV20^2` | Built |

Book totals: `VEX = sum sign * Vanna * OI * 100 * S * 0.01` (dollar delta per volatility point). Derivative signs follow from Black-Scholes
[memory]; check each against a finite difference in a unit test.

**The two blockers are data, not math.**
1. **F5:** no row has ever held GEX, flip, VRP, risk reversal or charm. The reading that the columns arrived after Cboe began refusing
   (about 20 Nov) is my inference. The registered "GEX sign test after 60 sessions" has **zero** sessions banked. Redis holds 2
   `gex:history` keys [live], whose contents I did not read. Do not add a Cboe workaround (audit R10).
2. **Sign:** "customers long calls, short puts" is an assumption stated in `gex.py`; open interest has no owner.

**Free alternative to evaluate:** Alpaca's free options data is indicative and delayed, not OPRA
([docs index](https://docs.alpaca.markets/us/docs/about-market-data-api), [search]); open interest appears on the contracts endpoint (a forum
report [search]); I could not confirm Greeks. `option_history.py` already rebuilds IV from raw option closes, so Greeks can be computed
locally. The work is: measure coverage and staleness of open interest and prices for B1 names, then compare with the 502 to 683 names a
day of stored Cboe IV and skew (those columns are filled through 19 Nov).

**Regime routing (mean reversion against momentum).** Baltussen et al. tie intraday momentum to **negative index** gamma on futures [search].
A later study reports single stocks reversing into the close in a way hedging does not explain [search]. So index-level evidence does not
license a per-stock router. VRP and risk-reversal predictability for single names was not researched in this pass. Specify the router as a
**hypothesis**: `G = sign(S - S_flip)` (unknown when no flip), predict reversal stronger when `G = +1`, drift stronger when `G = -1`, and test it
inside section 4.2's regression. Nothing routes until it passes.

---

## Evidence §4. Statistical core

### 4.1 Hierarchical empirical Bayes that does not starve sparse cells

**Current** [code]: three levels (zero, then family by horizon, then cap band); method-of-moments variances with a floor; cells under 5
observations are skipped. Shadow only. The size-band study gave 79 candidates with episodes treated as independent and **48** with weekly
units [ours]; 30-day weekly units still overlap [ours]. No regime level. No cell is added to the live gate.

**Units.** Cell `c = (domain d, event_type e, cap k, regime g)`, per horizon `h`. Align every episode: `y = direction * beta-adjusted return - cost`.
Average within entry session, then use sessions as units, giving `y_ct`, `t = 1..n_c`.

**Dependence.** With overlap lag `L = h - 1` sessions and Bartlett weights, using autocorrelations pooled by parent and horizon:
`D_c = max(1, 1 + 2 * sum_{l=1..L} (1 - l/(L+1)) * rho_l)`, `n_eff = n_c / D_c`. Sessions with no episode break adjacency; compute lags in
calendar sessions. Cells also share days, so confirm intervals with a whole-session block bootstrap.

**Within-cell variance, itself shrunk** (a 4-observation variance is unusable):
`s~2_c = (nu_0 * s2_parent + (n_c - 1) * s2_c) / (nu_0 + n_c - 1)`, with `nu_0` fitted from the spread of sibling variances.
`v_c = s~2_c / n_eff`.

**Tree.** `theta_domain ~ N(0, tau2_1)`; `theta_event ~ N(theta_domain, tau2_2)`; `theta_cap ~ N(theta_event, tau2_3)`;
`theta_regime ~ N(theta_cap, tau2_4)`. Horizon stays separate: one tree per horizon.

**Fit.** Estimate all `tau2_j` jointly by marginal likelihood (REML), sharing `tau2_j` across parents at a level so thin families do not each
need their own. A half-normal prior on `tau_j` keeps it off zero and replaces the arbitrary floor. Compute with one upward pass (precision-
weighted child summaries) and one downward pass (Gaussian tree smoothing). NumPy and the existing SciPy suffice.

For one level, with parent posterior mean `m` and variance `V_m`:
`B_c = v_c/(v_c + tau2)`; `post_mean = (1 - B_c) * ybar_c + B_c * m`; `post_var = (1 - B_c) * v_c + B_c^2 * V_m`.
(Correction made while building it: with `m` and `V_m` the parent's **full** posterior, `ybar_c` and `v_c` the cell's own (or subtree)
estimate, this is the exact Gaussian smoother, not an approximation, and nothing is counted twice. `shared/utils/hier_tree.py` uses it
downward after the upward pass.)

**No starvation, no free pass.**
- `n_c = 0`: return `m` with variance `V_m + tau2`. The cell gets an estimate and an honest interval, not zero or silence.
- Every output carries `borrowed = B_c`.
- **Release needs all of:** `P(theta_c > 0 | data) >= 0.95` after cost; total `n_eff >= 30` as registered; **own** `n_eff >= 8` (new: borrowed
  strength alone must not release); own mean of the same sign; false-discovery step over all cells; liquidity and borrow checks.
- Do not pool opposite mechanisms: align signs first, and define "domain" by mechanism (supply or dilution, forced selling, earnings,
  positioning), not by collector.
- Regime level: use two or three pre-declared states from data known at entry. Do not let one calendar week define a regime's evidence.

**Registered bar to propose, EB-1** (before any outcome is computed): walk forward by quarter, fit on the past, score the next quarter's cell-
session means. The four-level tree must beat (a) raw cell means, (b) the current three-level model and (c) parent-only, on mean Gaussian log
score and weighted squared error, in at least 6 of 8 offset calendars; and its 90% intervals must cover 85% to 95%. If (c) is as good, the
regime or cap level carries nothing and is dropped. Passing yields **candidates**; moving the live gate stays the owner's act.

### 4.2 Regime-conditional interactions: dislocation against catalyst drift

Three groups: `UNEXPLAINED_DISLOCATION` (mean reversion), `CONFIRMED_CATALYST_DRIFT` (momentum and post-earnings drift) and
`FUNDAMENTAL_IMPAIRMENT_TRAP` (hard veto).

**What exists and what is wrong with it** [code] [live].

| Fact | Consequence |
|---|---|
| Rule labels in `regime_packet.py` require all three catalyst inputs before "no catalyst"; directional actions are marked unsupported | Good definition |
| The shadow terms use a different one: catalyst = a news divergence **or any filing-change feature present**; no flagged divergence is set to residual 0 | "Catalyst" can be true from a stale filing feature, and unflagged is not the same as zero |
| 184 names per day; non-zero values: reversion 1 to 5, drift 3 to 7, insider 0 to 3; supply chain only 2 names on 20 Nov and none after [live] | A within-side rank IC on mostly tied zeros has little information. The 22 Nov bar (20 days, IC 0.03, t 2) is unlikely to be informative as built |
| GEX input has no data (F5) | Two terms never receive their boost |
| ±25% boosts are fixed guesses | Not estimates |
| Dropping four regime interactions from the **ranker** raised net Sharpe from 0.68 to 0.96 on every calendar [ours, P1] | **Do not add these to the factor model** |
| Peer alerts: no direction at 1 session (t 0.20); labelled fades -29 bps, t -0.90 on 5 dates [ours] | Prior for either effect is weak |

**The impairment trap as a hard veto.** For a would-be mean-reversion **long** with `z <= -2`:

`V = 1[ an adverse item accepted in the last 3 sessions and no later than decision_at ] OR 1[ earnings surprise or reaction <= -5% ]`
`x_MR = -z * 1[C=0] * (1 - V)`, applied **before** any score, interaction, model verdict or size. `V = 1` gives no candidate, and nothing
downstream can restore it. If the filing or earnings inputs were not measured, the state is unknown and the event is excluded, not passed.

- **One list is needed, and there are three** [code] [ours]: `regime_packet.py:26` uses items 1.03, 2.04, 2.06, 3.01, 4.01, 4.02; the trader
  uses 1.03, 3.01, 4.02 (`auto_trade.py:133`), applies them to **shorts too** (`:137-147`) and windows on ingestion time over 3 days
  (`auto_trader.py:82-86`); the registered B1 warning flag uses dilution of at least 1% of market value, 3.01, 4.02, a checked guidance cut and
  late filing. Local evidence on liquid names supports dilution and delisting, not auditor change or impairment.
- **For this test:** `V` uses the `regime_packet` list plus the surprise rule, as the brief and the existing label define it. Report results for
  each item separately so weak ones can be dropped by a later registration.
- **A veto needs evidence too.** Record every vetoed event's would-be outcome. Test `H1`: vetoed events earn less than reversion events with a
  similar `z`, size and volatility, same entry sessions. If they rebound as much, the veto is protecting nothing.
- **Never use `V` against a short.** Adverse news supports a short; it is not a reason to cover.
- **The B1 book is separate.** Its longs-only 8-K veto added nothing in simulation (5 of 8 calendars, +0.000) [ours]. Changing the trader's veto
  list or side rule needs approval; nothing here proposes it.

**Specification (event level, record-only).** Do not edit the 22 Nov registration or its bar; register this as a new test.

- Event: first session a name's `|z| >= 2`, where `z = (r_i - beta_i * r_ref)/sigma_res`; one event per name per 5 sessions. **Compute `z` for
  every universe name**, not only flagged ones.
- `C in {1, 0, unknown}`: 1 if a dated catalyst published after the previous close and before the decision agrees in sign (item-coded 8-K,
  checked guidance, earnings surprise of 5% or more). 0 only if filings, earnings and news were all measured and show none. Else unknown, and
  excluded, with the count reported. Conflicting or crowded cases (the existing rules) are a fourth, abstain group.
- Two disjoint signals: `x_MR = -z * 1[C=0]`; `x_CD = z * 1[C=1 and sign(catalyst) = sign(z)]`. Adverse filing with a drop keeps its trap
  label and is excluded from reversion.
- States, missing kept as its own indicator: `G` as in 3.5; `NB = 1` if not in blackout and the firm has active buybacks; `P` = standardised
  signed leveraged-ETF pressure; `V` = standardised volatility-regime measure known at the close.
- Outcome: beta-adjusted return over `h in {1, 5}` from the **next** open, net of costs, not including the dislocation move.
- Model, one regression per entry session, coefficients averaged over sessions with Newey-West standard errors (lag `h - 1`):

  `y = a + b1*x_MR + b2*x_CD + b3*x_MR*1[G=+1] + b4*x_CD*1[G=-1] + b5*x_MR*NB + controls(rev_5, vol_63, log ADV, industry)`

  Predicted before the run: `b1, b2, b3, b4, b5 > 0`. Primary tests are `b1` and `b2`. The rest are secondary and join the same
  false-discovery step. States enter as separate coefficients, with no hand-set multipliers.
- Non-linearity: first the piecewise terms above. Use a shallow tree model only if both primaries pass, with purged, embargoed folds.
- **Meta-model:** reuse the registered 12 Nov triple-barrier design and its bars (AUC 0.55; better than unfiltered on 6 of 8 calendars). A miss
  closes it, as registered.
- **Power, stated first.** Assume 5-day residual noise of 6% and 10 events a session. One session's mean has a standard error of about 1.9%.
  Detecting 30 bps at t = 2.5 needs about `(2.5 * 1.9 / 0.30)^2`, about 250 independent entry sessions, more with 5-day overlap or same-day
  correlation. These inputs are assumptions to replace with measured values before registering. Plan on **history** (filings back to 2016 give
  catalyst states for the 8-K and earnings subsets; news history is much shorter), with GEX and pressure terms forward-only.
- Exp3 (`regime_alpha.py`) should stay unwired: with no family showing a positive net return, adaptive weights would only chase noise
  [judgment].

### 4.3 Online adaptation and overfitting gates

#### (a) Changepoint detection that truncates covariance lookbacks

**Today** [code]. `equity_regime.changepoint_probability` (`:175`) already implements Adams and MacKay's online recursion with a constant hazard
`H = 1/100` and a Normal-Gamma model on up to 253 SPY returns. Its output halves a half-life when `P(r_t <= 3) > 0.65`, and **nothing reads that
multiplier**; the covariance shadow uses a fixed 126-session Ledoit-Wolf (`cov_weight_shadow.py:25, 44`).

**Recursion** (unchanged; the paper's message passing [search]). With `pi_r` the Student-t predictive `t(2a_r, m_r, b_r (k_r+1)/(a_r k_r))`:
`P(r_t = r+1) ∝ P(r_{t-1} = r) pi_r(x_t) (1 - H)`; `P(r_t = 0) ∝ sum_r P(r_{t-1} = r) pi_r(x_t) H`;
`m' = (k m + x)/(k+1)`, `k' = k+1`, `a' = a + 1/2`, `b' = b + k (x - m)^2 / (2 (k+1))`.

Two properties matter. With a constant hazard the normalised `P(r_t = 0)` equals `H` on every step, so detection comes from runs 1 to 3 and
lags by a few sessions. And the code standardises by the mean and spread of the **whole** window including the break (`:184-187`), which dilutes
a variance jump. That is not look-ahead at the latest point.

**Upgrade.**
1. Standardise with a robust scale from sessions `t-504` to `t-64` only.
2. Run on three daily series: SPY return, momentum-factor return, log cross-sectional dispersion. Multiply the three predictives for each run
   length. This assumes conditional independence, which must be stated with any result.
3. Replace the binary switch with **soft truncation**. An observation of age `a` (0 = newest) belongs to the current segment when the run is
   longer than `a`: `s_a = P(r_t > a)`. Weight `omega_a = max(s_a, phi * 0.5^(a / H_long))`, with `phi = 0.1`, `H_long = 126` fixed before the test.
   Normalise `w_a = omega_a / sum(omega)`.
4. `n_eff = 1 / sum(w_a^2)`. If `n_eff < 40` (the module's `MIN_OBS`), raise `phi` until it is not. This stops a false alarm from leaving a
   covariance estimated on a few days.
5. `mean = sum w_a x_a`; `S_w = sum w_a (x_a - mean)(x_a - mean)' / (1 - sum w_a^2)`; shrink `S* = delta nu I + (1 - delta) S_w`, `nu = tr(S_w)/N`.
   Ledoit-Wolf's intensity assumes equal weights, so using it with `n_eff` is an approximation to validate, not a theorem.

**Registered test to propose, CP-1** (daily bars only): at each month end, forecast the next 21 sessions' variance for 200 fixed-seed B1-like
dollar-neutral baskets with (i) `S*` and (ii) fixed 126-session Ledoit-Wolf. Loss `QLIKE = realised/forecast - ln(realised/forecast) - 1`.
One unit per month. Bar: lower mean loss, paired block-bootstrap p below 0.05, and no worse in calm months by more than 2%. Better variance
forecasts do not imply better returns: the 13 Nov shrinkage-covariance book lost on all eight calendars.
**Wiring:** `gauge()` returns the run-length weights; the shadow job writes a second kind beside `cov_weights`. Do not edit the registered S2 row.

#### (b) Bounded multiplicative weights over strategy families

**Defect** (D10) [code] [probe]. `Exp3Weights.update` divides each observed reward by that family's probability. Exp3's importance weighting is
for a **bandit that samples one arm** and sees only its reward [memory]. Here nothing samples: every family that traded is observed. Rewards are
also mapped to [0, 1], so a small loss is still a positive increment.

*Probe, registered before the run* (default parameters, 200 periods):

| Case | Result at period 200 |
|---|---|
| A: one family trades alone, losing 0.2% each period | Its weight rose from 0.25 to **0.50** (the cap) |
| B: one family +0.5%, one -0.5%, two never trade | Loser **0.392**; each idle family **0.054** |

Both predictions held. The existing test (`tests/test_phase4_regime_alpha.py:113`) only checks that a winner ends above a loser.

**Replacement: sleeping experts with a cash expert and fixed share** [memory].
Experts are the four families plus `cash` (gain always 0, always awake). `A_t` is the set with a resolved outcome.
`g_f = clip(r_f,net / s, -1, 1)`, `s = 0.02`. `p_f = w_f / sum w`. `gbar = sum_{f in A} p_f g_f / sum_{f in A} p_f`.
For `f in A`: `w_f <- w_f * exp(eta (g_f - gbar))`; idle families are unchanged. Renormalise the awake set to keep its earlier total mass.
Fixed share for drift: `w_f <- (1 - kappa) w_f + kappa * mean(w)`. Project to `[floor, cap]` with the existing `_clamp`.
Fix before use: `eta = sqrt(8 ln K / T_ref)` with `T_ref = 250` sessions and `kappa = 1/250`. One update per **entry session**, when its
outcomes resolve (delayed by the horizon). When changepoint mass `P(r_t <= 3)` first exceeds 0.65, apply one extra share of 0.2.
Exploration `gamma` is dropped, since nothing is sampled. If a future design samples one family, use textbook Exp3 and store the sampled
probability at decision time.

**Tests:** cases A and B must end with the loser below cash and below idle families. **Bar before any use:** on forward shadow data, the weighted
mix beats equal weight net of costs over at least 120 sessions, day-clustered t at least 2. Allocating live capital is approval-gated, and B1
is one strategy, so there is nothing for this to allocate today.

#### (c) Non-linear implementation-shortfall gate (Almgren-Chriss)

**Today** [code]. `shortfall_cost_bps` is `spread/2 + eta sigma sqrt(Q/ADV) + k max(0, VPIN - 0.5) sigma`. Its docstring calls this
Almgren-Chriss, but it is a **square-root impact cost estimate**. Almgren-Chriss is an execution **schedule**, and its original form uses linear
impact [search]. The square-root law is widely used and also disputed outside a central size range [search].

**Cost, one way:** `c(Q) = s/2 + eta sigma_d (Q/ADV)^delta + c_tox`, with `delta = 0.5`. `c_tox = 0` until the VPIN coefficient is calibrated
(822 of 1,184 fills read above 0.5 [ours]).

**Gate for an opening or adding order** (closes and trims are never gated):
`pass iff alpha_i,rem >= k * (c_in + c_out + 1[short] * borrow_annual * h_rem / 252)`, `k = 1.5`.
`alpha_i,rem` is a **per-name** expected beta-adjusted, direction-signed return over the sessions left to the rebuild, calibrated by score
percentile from earlier months only (`shared/utils/expected_returns.py` is the starting point; its fitness for this use is not verified).
If calibration is not distinguishable from zero for a bucket, the output is "not judged". This replaces the one-way cost against 66 bps (D5).
`k` and the bar are execution policy **(approval)**.

**Schedule, only if size ever matters** [search for the sinh path; discrete relations [memory]]. With linear temporary impact `eta_t`, permanent
impact `gamma_p`, interval `tau`, risk aversion `lambda`: `eta~ = eta_t - gamma_p tau/2`; `cosh(kappa tau) = 1 + lambda sigma^2 tau^2 / (2 eta~)`;
remaining holding `x_j = X sinh(kappa (T - t_j)) / sinh(kappa T)`. As `lambda -> 0` this is equal slices.
**It is not worth building now:** a $500 order in a $140.8M-a-day name (the current liquidity floor) is 0.00036% of daily volume; with
`eta = 1` and 3% daily volatility the square-root impact is about 0.6 bps. Spread dominates. The existing 1.5%-of-five-minute-volume slicing
trigger is the right place to leave it.

**Data tiers:** IEX median quoted half-spread (upper bound), else the estimator that wins M-1 with its measured scale, else not judged. Alpaca
paper cannot validate impact or fill probability (D5), so calibration of `eta` waits for real fills and may never be possible on paper.

#### (d) Half-life time-decay exits

**Estimate.** From purged out-of-sample positions of one family, with `A(u)` the mean cumulative aligned, beta-adjusted return `u` sessions after
entry, fit `A(u) = A_inf (1 - 2^(-u/H))` by weighted least squares, weights from the session-clustered variance. Report `H` only if the lower
confidence bound of `A_inf` is above zero and the fit beats a straight line; otherwise `H` is unknown.

**Exit rule, cost-based:** exit at `u` only if `E[A(h) - A(u)] < extra cost of exiting now + remaining borrow saved with its sign`, where leaving
the capital idle earns zero. Under a monotone decay curve with positive `A_inf`, remaining expected return stays positive, so **a long should be
held to the horizon**; exits can pay only for shorts with borrow above the remaining edge, or when capital has a better use net of two costs.
`execution_guards.time_decay_exit` (`:85`) is different: "older than 1.5 half-lives **and** not in profit" conditions on the path, which makes it
a stop.

**Prior evidence** [ours]: on B1, time decay lost on 0 of 8 calendars (-0.253), thesis exit won 1 of 8 (-0.043), the volatility trailing stop
0 of 8 (-0.054); stops added cost on the idea ledger. **A caveat I found** [code]: that variant simulator scores **log** excess returns
(`shared/utils/b1_variants.py:33, 94`; fed log returns at `factor_model.py:1243-1244`), and MODEL_TRIALS records on 5 Nov that log scoring
credits shorts with half their variance and affects comparisons. I do not claim the verdicts would flip, and I do not propose re-opening
them; the owner should know the basis. So: **keep B1 exits rejected**; study half-lives only for event ideas, descriptively.

#### (e) Deflated Sharpe and purged walk-forward in `champion_gate`

**Formula** (Bailey and Lopez de Prado; as coded, check against the paper before changing it). Per-period Sharpe `SR`, `T` periods, skew `g3`,
raw kurtosis `g4`, `N` trials, `V` the variance of trial Sharpe ratios, `E = 0.5772`:
`SR0 = sqrt(V) [ (1-E) Phi^-1(1 - 1/N) + E Phi^-1(1 - 1/(N e)) ]`
`DSR = Phi( (SR - SR0) sqrt(T-1) / sqrt(1 - g3 SR + (g4 - 1)/4 SR^2) )`

**Defect** [code]. Two versions exist. The live one applies `V = max(V, 1/T)` (`factor_model.py:1398`); `champion_gate.deflated_sharpe_ratio`
(`:76`) does not. It matters. Illustration only, with `N = 39`, `T = 96`, the stored cross-trial variance 0.001287, and the denominator taken as 1:

| Version | `SR0` per month (annualised) | DSR at B1's annual Sharpe 0.527 |
|---|---|---|
| Without floor | 0.078 (0.27) | about 0.76 |
| With floor | 0.222 (0.77) | about 0.25 |

Neither passes 0.95. The two verdicts still tell the owner very different things. This is hand arithmetic, not a run of the gate.

**Upgrade.**
1. One implementation: `champion_gate` holds it, the factor model calls it. The 4 Nov policy keeps the gate **as coded** and requires any change to
   be written first, so the default is the floored version with the threshold unchanged **(approval, dated entry)**.
2. `N` is the registered running trial count (39), not the nightly 12; every trial writes its per-period Sharpe, period length and return series.
   The stored record covers 29 [ours], so the output stays "unknown" until complete.
3. Report beside it an effective `N` from clustering trial return series [search], and the number it gives. Many trials share one panel, so
   neither `N` nor `V` is clean. The gate uses the more conservative reading.
4. Report the existing probability of backtest overfitting next to it (0.62 mean on the 18 stored cells [ours]).

**Purged walk-forward.** For label `i` with start `t0_i` and **end** `t1_i`, and a test block starting at `s`: train on `i` only if
`t1_i + embargo < s`; with several test blocks, also drop training labels overlapping any block. The factor model's fixed-horizon version is
correct (`factor_model.py:1187`, embargo one horizon). `purged_walk_forward` (`champion_gate.py:113`) assumes fixed spacing and has no caller: extend
it to take `t1` arrays, which triple-barrier labels need. A test: no training label's `[t0, t1]` may intersect the test window plus embargo.

**Champion rule to record beside the current one** (record-only first): a challenger would replace the champion only if all hold: its **B1-book**
net return, next-day entry, beats the champion's on the same dates on at least 6 of 8 calendars with a mean Sharpe gain of at least 0.10 (the
current margin, and about one refit's noise, so use at least five fits); the existing IC rule; and a recorded DSR and PBO. Today
`challenger_may_replace` governs only the news models, and the stock model uses `model_choice.choose`.

#### What "non-stationary" adds up to

Detection (changepoint weights), adaptation (fixed share), and honesty (DSR, PBO, purge) are separate jobs. Only honesty changes what should be
believed today. The other two stay in shadow until a registered test shows they help.

---

## Not done and not verified

- No walk-forward, replay, test suite or `make verify` was run. D1 to D4 are code readings; **their effect on returns is unknown**.
- Part 3's scores and day estimates are judgments. No roadmap item has a measured Sharpe gain.
- The deflated-Sharpe table in §4.3(e) is hand arithmetic with stated simplifications.
- F7 and F8 were not reproduced by injecting a failure or an order. I did not check how often either has happened live.
- Live reads were limited to the Hawkes parameter key, option-surface column counts, Hawkes alert counts, two shadow-ledger kinds and a key
  count. All through the running API container, read-only.
- Two synthetic probes (Hawkes and Exp3; scripts in the session scratch folder, not in the repository). Half of the Hawkes prediction
  failed, as reported; both Exp3 predictions held.
- Outside claims marked [search] rest on summaries. Official pages read in full or in part today are marked [docs]; the Alpaca orders page was
  only partly read verbatim. Items marked [memory] need checking before use.
- Variance-risk-premium and skew predictability literature, free ETF AUM sources, free auction history and Alpaca option Greeks were not
  established.

## Sources read or searched

Official pages read today:
[NautilusTrader fill prices](https://nautilustrader.io/docs/latest/concepts/backtesting/fill-prices-and-matching/),
[NautilusTrader architecture](https://nautilustrader.io/docs/latest/concepts/architecture/),
[LEAN fill concepts](https://www.quantconnect.com/docs/v2/writing-algorithms/reality-modeling/trade-fills/key-concepts),
[LEAN equity fill model](https://www.quantconnect.com/docs/v2/writing-algorithms/reality-modeling/trade-fills/supported-models/equity-model),
[Qlib data](https://raw.githubusercontent.com/microsoft/qlib/main/docs/component/data.rst),
[Qlib online](https://raw.githubusercontent.com/microsoft/qlib/main/docs/component/online.rst),
[FreqAI features](https://www.freqtrade.io/en/stable/freqai-feature-engineering/),
[FreqAI running](https://www.freqtrade.io/en/stable/freqai-running/),
[Freqtrade lookahead analysis](https://www.freqtrade.io/en/stable/lookahead-analysis/),
[Alpaca paper trading](https://docs.alpaca.markets/us/docs/paper-trading),
[Alpaca orders](https://docs.alpaca.markets/us/docs/orders-at-alpaca).

Search summaries (second pass): [Bayesian online changepoint detection](https://arxiv.org/abs/0710.3742),
[Deflated Sharpe ratio](https://en.wikipedia.org/wiki/Deflated_Sharpe_ratio), [Almgren-Chriss](https://en.wikipedia.org/wiki/Almgren%E2%80%93Chriss_model),
[market impact beyond the square root](https://arxiv.org/pdf/1412.2152).

Search summaries (first pass): [NautilusTrader fill models](https://nautilustrader.io/docs/latest/concepts/backtesting/fill-models/),
[Hummingbot Avellaneda](https://hummingbot.org/strategies/avellaneda-market-making),
[TradingAgents](https://arxiv.org/html/2412.20138v3), [LLM multi-agent survey](https://arxiv.org/pdf/2603.27539),
[Alpha illusion](https://arxiv.org/html/2605.16895v1), [Lou, Polk, Skouras](https://personal.lse.ac.uk/polk/research/TugOfWar.pdf),
[Baltussen et al.](https://www3.nd.edu/~zda/intramom.pdf), [later end-of-day study](https://www3.nd.edu/~zda/EOD.pdf),
[Shum et al.](https://ideas.repec.org/a/oup/revfin/v20y2016i6p2379-2409..html),
[SEC 10b5-1 release](https://www.sec.gov/files/rules/final/2022/33-11138.pdf),
[Barber et al. retail identification](https://papers.ssrn.com/abstract=4202874),
[Battalio et al. draft](https://tc.lsu.edu/business/files/event-files/2025-finance-mardi-gras/battalio-jennings-saglam-wu.pdf),
[Andersen and Bondarenko](https://econpapers.repec.org/RePEc:oup:revfin:v:19:y:2015:i:1:p:1-54.),
[EDGE spread estimator](https://ideas.repec.org/a/eee/jfinec/v161y2024ics0304405x24001399.html),
[Alpaca market data](https://docs.alpaca.markets/us/docs/about-market-data-api).

## Changelog

New file: this report. No other repository file edited. Nothing committed or deployed; no order sent; no model called by me.
