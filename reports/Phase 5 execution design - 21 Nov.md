# Phase 5 execution design and approval request (21 November 2026)

Status: **nothing in this document is live.** Every Phase 5 module is pure, tested, and not called by `auto_trader`, `auto_trade`, the broker layer or any sizing, cap or kill-switch path. The single wired change is in the replay backtester, behind an off-by-default flag. The owner's approval is needed before any of the "Proposed live change" items below.

## What exists now (record-only)

| Module | What it does | Called by |
|---|---|---|
| `shared/utils/trading_costs.py` `shortfall_cost_bps`, `shortfall_gate` | Cost = 0.5 x spread + eta x sigma_YZ x sqrt(Q/ADV20) + Impact_VPIN, in bps; veto unless edge/cost >= 1.5; unknown edge or cost is a veto | nothing (tests only) |
| `shared/utils/joint_sizing.py` | EWMA and Ledoit-Wolf covariance, Black-Litterman posterior, joint mean-variance on both legs with per-leg bounded simplex, weight deltas, relative weights in the form `target_weights(weights=)` takes | nothing (tests only) |
| `shared/utils/execution_guards.py` | `crumbling_quote`, `slice_lots` (Poisson count, log-normal sizes), `time_decay_exit` (> 1.5 half-lives, no progress), `thesis_flip_exit`, `slippage_kill` (>= 2x modelled over >= 5 fills), `passive_exit_filled` | replay backtester only, flag off |
| `shared/utils/champion_gate.py` `deflated_sharpe_ratio`, `expected_max_sharpe`, `promotion_allowed` (> 0.95), `purged_walk_forward` | Deflated Sharpe on purged, embargoed walk-forward splits | nothing; `challenger_may_replace` is unchanged |
| `services/reasoning/strategy_backtester.py` | The two resting-target exits go through `passive_exit_filled`. With `SENTINEL_REPLAY_PASSIVE_HAIRCUT` unset the result is identical to before (tested); with it on, a bar that only touches the target does not fill, and a fill is 2 bps worse | replay reports |
| `equity_regime.gauge()` | Adds `changepoint_p3` and `cov_halflife_mult` (halve half-lives when P(run length <= 3) > 0.65) to the gauge dict. Nothing reads them | the nightly gauge |

## Proposed live change, in order of risk (each needs your explicit yes)

1. **Shortfall veto on new entries.** Call `shortfall_gate` in `auto_trader.run_once` before an order is built; a vetoed name is logged with `dropped(...)` and counted, never silently skipped. Needs: sigma_YZ per name (from `daily_bars`), ADV20, the quote spread (or the Corwin-Schultz bar estimate). Risk: with B1's equal-weight legs on a small paper account most orders are a tiny share of ADV, so the veto will mostly bind on illiquid names; the first step is a shadow run that records what it would have vetoed, as `shadow_ledger` does for the 8-K and divergence vetoes. **Open question for you:** is "E[R_net]" the expected return before or after this cost? The code treats it as the expected edge before cost, so passing means edge >= 1.5 x cost.
2. **Covariance-aware within-leg weights.** Feed `relative_weights(joint_weights(...))` to `target_weights(weights=)`. B1's picks, sides and leg gross do not change; only the split inside a leg, bounded to 0.5x to 2x the equal share. Shadow first: record the weight deltas nightly beside the stored book, then replay over the 19 Nov calendars. The B1 trials were run at equal weight, so any gain is unproven until that replay.
3. **Crumbling-quote guard, slicing, time-decay and thesis-flip exits.** Today the trader places orders at the open and the broker layer has no resting passive limits for B1 (the 11 Nov decision was no passive-first orders), so `crumbling_quote` has nothing to act on until passive-first is revisited. Slicing needs a five-minute volume feed per name and only applies above 1.5% of it, which a small paper account will not reach. Time-decay and thesis-flip exits change the B1 holding rule (21-session rebalance) and are **not** recommended without a registered trial: B1 is a monthly rebalance and its edge was measured at that horizon.
4. **2x realised-slippage kill switch.** `slippage_kill` compares mean realised slippage with the modelled cost. It would be a new kill-switch input. The existing notes say the kill switch is still to build (memory: "kill switch, caps, execution, drift alarm still to build"), so this should be designed with that, not on its own. `shared/utils/shortfall.py` already measures realised slippage against the day VWAP and prior close and can feed it.
5. **DSR promotion gate.** Use `promotion_allowed(deflated_sharpe_ratio(...))` beside `challenger_may_replace`. It needs the number of strategies tried and the variance of their Sharpe ratios, which the trial scripts do not record yet; without them the gate would be fabricating `n_trials`. Record those in the trial reports first.

## Shadow result from the collection-fixes session (21 Nov)

`shared/utils/shortfall_shadow.py` and `auto_trader._record_shortfall_shadow` (record-only, not mine) ran the shortfall cost over the 481 names the trader ordered in 30 days. On the Corwin-Schultz daily-bar spread alone, 37% would have been vetoed. With the live IEX quote spread (about 55 names), else the bar spread scaled by the measured quote/bar ratio, would-veto fell to 11 of 481 (2%) and cost p50 to 12.7 bps. So proposal 1 must take its spread from that Redis record (`spread_source`, `bars_scale`) and not recompute it, and the 66 bps edge used there is a whole-book placeholder, not a per-name edge. Details: `reports/Five-layer scrutiny and upgrade plan - 21 Nov.md` sections 8-9.

## Process isolation

No path in `services/agents/auto_trader.py` runs heavy numeric work: it is I/O. The heavy jobs in `services/agents` (factor fit, regime gauge, portfolio lab, divergence scans) already run under `asyncio.to_thread`; `equity_regime.gauge`, which now also runs the changepoint scan, is called through `to_thread` in `factor_engine.py:577`. A `ProcessPoolExecutor` was not added: nothing measured shows the thread offload failing, and a process pool in the shared factor-model container adds memory and start-up cost for no observed gain. If the covariance step in proposal 2 is adopted and measured above ~1 s, move it to a process pool then.

## Calibration that is not done

`eta` defaults to the module's `IMPACT_Y` (1.0); the VPIN impact coefficient (0.5), the crumbling-quote thresholds, the DSR trial variance and the 2 bps passive haircut are stated defaults, not fitted. Each needs a registered calibration before it gates money.
