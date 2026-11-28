# Build list, 22 Nov 2026 (merged from nine sessions; swe-review and quant-trials still to report)

Sources: collection-fixes (C), improvements (B), anomaly-scores (A), layer-audit (L), quant-upgrade (Q), Neo4j (N), quant-research (R), frontend (F), system-research (S). Duplicates merged, built items removed, ranked by effect on accuracy or returns.

## Tier 1: build now, no owner approval (additive, record-only, offline or defect fixes)

| # | What | From | Why | Effort |
|---|---|---|---|---|
| 1 | Dense factor-score history (store every run, backfill from the walk-forward) | S2, L7 | Prerequisite for calibrated idea scores and IC grading; `factor_scores_daily` has about 12 dates since 15 Oct | S |
| 2 | Grade-pending starvation: late-bar rows refill the 500-row LIMIT ahead of older gradable rows | B3 | Real defect; backlog sits at 688 and 388 | S |
| 3 | Direction grading: divergence labels and peer residual sign, signed and clustered by date; plus the signed-forward test per family | S4, L11 | Peer family predicts size, not direction; no family is graded on direction | S to M |
| 4 | Peer-set shadow replay for the one informative family (about 1,580 stable pairs against about 30 used) | S3 | Only family with a controlled gain (+0.33, t 3.3) | M |
| 5 | Neo4j additive fixes: default edge source from producer, self-loop and non-ticker write guard, ordered and capped context builder reads, ticker lookups restricted to company-type nodes | N5, N6 guard, N4, N9 | Fixes silent data loss in graph context (74% of rows dropped) | S each |
| 6 | Block tier-effect replay (what SCORE_CALIBRATION_V2 would do to alerts, correlations, agent inputs) and a monthly outcome report for every producer score | A1, A8 | The one passed rescore cannot be judged without this | S to M |
| 7 | Idea-list stop-width backtest on the stored paper ledger (ideas only, not B1) | S5 | 228 of 237 closed by stop, 18% right, -556 bps | S to M |
| 8 | Persist the new option-chain fields; shadow the regime_alpha interaction terms and the hierarchical hit rate beside the live ones | Q2, Q3, Q4 | Makes the Phase 3 and 4 modules testable | S to M |
| 9 | ~~13F ownership-breadth feature through the walk-forward gate~~ DROPPED 22 Nov: A3 already ran (18 Nov, 76 rebalance dates, t 0.035, halves of opposite sign) and failed its registered bar; a model-feature arm would be an unregistered trial on a dead candidate | S6 | n/a | none |
| 10 | Offline retest of the five-seed rank-average on a fresh registered draw | R Q1 | +0.095 Sharpe on 7 of 8 calendars, failed the correction; variance-reducing by design | 1 night |
| 11 | 5-minute aggregate for the study path only, if the replay equals raw over 365 days | B4 | Cuts about 4,756 s a day of database time | S |
| 12 | Civic feed state field (court cases, news, lobbying) for the Watchlight map | F11 | Frontend needs it; I build it | S |
| 13 | Deploy the news conditional GET; clean the 38 unused-import findings in collectors | C1, C6 | Fewer fetches; lint hygiene | S |
| 14 | Trade-day verification of the run record and shadows (Mon 23 Nov 14:30 UTC); 424B2 counter at the open; radar after the close | C4, C7 | Proves what is deployed | 15 min each |
| 15 | After 10 trading days: shortfall-shadow analysis (bar spread against quote spread, predicted against realised cost) | C2, S7 | Decides whether any execution gate is worth proposing | S, dated |

## Tier 2: needs a registration first, then no approval to measure

N1 macro pairing, N2 centrality and N3 discovery seeding reads (registered replay before any scored output changes); A2 to A5 fresh registrations for the four near-miss anomaly scores (bars fixed before any run, held-out dates only); A7 the unwired short-volume registration; Q3-R amendment of the short-fee basis to quoted fees (a registered amendment, not an edit); S9 scenario admission gate (C4 registration).

## Tier 3: needs your explicit yes (execution, sizing, kill switch, gates, scores, authentication)

- Trader and execution: L6 flip-open timing; the extra F1 guard; shortfall gate going live; covariance-aware within-leg weights; the slippage kill switch; DSR promotion gate; five-seed model live (about 5x fit CPU); drawdown de-gross variant; tranches; rebuild-day start time and limit offset A/B.
- Scores and live output: SCORE_CALIBRATION_V2 on; wiring any of A2 to A5; Hawkes event time (Q5); P6 switch (after its Phase 1); contradiction flag into consensus (B5); scorecard rebuild from durable rows (B5-rebuild).
- Authentication and data: L3 API key hash with migration; Neo4j edge pruning, SUPPLIER_TO backfill, position-edge storage.
- Yours alone: Reddit credentials; one real price alert; the frontend design calls (sidebar, Options/Crypto/Charts, civic placement, Home story, operator view); the commit.

## Dropped or already done

Done: borrow-fee shadow and per-side veto counters (shadow ledger), shock-diffusion job, trader run record and reconcile, P5, P7 (on), P6 Phase 0, F4 DLQ, Neo4j junk edge deletion, entity golden set, narrative confidence backfill, `scripts/redeploy.sh`, F8 pulse overlay.
Dropped: P3, SimHash dedup, ingested_at field, micro-batched enrichment, microstructure chip and route, crumbling-quote guard and slicing, time-decay and thesis-flip exits, Exp3 weights, BOCPD half-life use, ConditionedBaseline, catalyst_verification live call, flat-bar guard (0.00%), T5 vetoes, drift no-trade band, S11, OIDC test asserts, L5 and L9.

## Verified or stale notes

The collection-fixes note that the SEC rate slot is not live under both filings pollers is stale: collector-filings was recreated 21 Nov 02:55 UTC after the wiring. The layer-audit list was written before the 21 Nov builds; its B1, B4, B6 and B8 are done.

## Added after the last two lists (swe-review, quant-trials), 22 Nov

- **G5 (fixed and deployed):** `entity_primary.py` used BRK-B and let ambiguous names (Apple, Target, Intel, Micron, Amazon, Oracle, Google, Alphabet, Freeport, Ford Motor) match without context ("Apple cider", "Target date funds"). Now BRK.B, and ambiguous names need a finance word in the headline. Tests added; golden 40 of 41 unchanged; enrichment recreated, healthy.
- **G1, G2 (sent to quant-trials, no approval):** the shock ledger takes stale-bar names and keys rows by UTC date, so weekend rows copy Friday and would count as independent dates.
- **G3 (sent to collection-fixes, record-only):** a trader run that raises leaves no run record; record `error:<type>` and re-raise.
- **G4 held (needs approval):** moving the shortfall shadow after the send loop reorders code around order submission.
- **Quant-trials list:** Q6 (record per-trial Sharpe series and n_trials in results files) can start; Q1 shadow grading waits for 200 signals; Q2 per-name fee re-score waits for the 30 Nov rebuild; Q5 (record inputs on every fill) only if a separate recorder, since touching the fill path is execution. Noise floor finished: five fits on one panel, mean net Sharpe 0.261 at 5.3% borrow (range 0.188 to 0.304, sd 0.047), 0.440 at 2.0%; single-fit differences under about 0.10 are indistinguishable from a refit, so the 19 Nov base of 0.153 was a low draw and the flat-bar cell's +0.26 is noise.

**Results 22 Nov:** item 3 (direction): peer family no measurable direction, others not judgeable until about 11 Dec; item 4 (peer sets): FAIL, S3 closed; item 7 (stop width): validation failed, no width is a candidate, stop sizing is not the lever. See Progress and open items.md.
