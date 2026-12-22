"""
scripts/audit_osint_alpha.py

Purged walk-forward RankIC & multi-horizon event-study ablation auditor for
SENTINEL Phase 6 OSINT features (`stock_features_daily` x `daily_bars`).

Rules enforced:
  - Strictly point-in-time feature panels (no forward-looking backfill).
  - Purged walk-forward folds with embargo >= horizon_days so overlapping
    forward return windows never leak across fold boundaries.
  - Multi-horizon excess returns vs SPY at 1d, 5d, 21d, and 60d.
  - Benjamini-Hochberg FDR adjustment across all tested (feature, horizon) pairs.
  - Automatic verdicts:
      * UNMEASURABLE_RETIRE_CANDIDATE : insufficient observations (< min_obs)
      * RETIRE                        : measured and carries zero statistical edge
      * KEEP_TRIAL                    : directional promise, below promotion bar
      * PROMOTE_CANDIDATE             : clears purged RankIC, t-stat, and BH-FDR bars
                                        (still requires human sign-off before touching B1)

Usage:
  python -m scripts.audit_osint_alpha --json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
from dataclasses import asdict, dataclass
from datetime import date
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

import numpy as np
from scipy import stats

from shared.utils.osint_features import OSINT_FEATURE_NAMES, PUBLIC_TRIAL_FEATURE_NAMES
from shared.utils.stock_features import to_panel, ttl

EVAL_HORIZONS: Tuple[int, ...] = (1, 5, 21, 60)
DEFAULT_MIN_CROSS_SECTION = 5
DEFAULT_MIN_FOLDS = 3
DEFAULT_MIN_OBS = 30
PROMOTE_IC_THRESHOLD = 0.025
PROMOTE_TSTAT_THRESHOLD = 2.0
PROMOTE_FDR_ALPHA = 0.10
KEEP_TRIAL_IC_THRESHOLD = 0.015

EXPECTED_SIGN: Dict[str, int] = {
    "osint_chokepoint_stress_5d": -1,
    "osint_infra_thermal_anom": -1,
    "osint_corpjet_cluster_21d": 0,
    "osint_litigation_shock_5d": -1,
    "osint_contract_rev_pct": 1,
    "osint_fedreg_exposure_5d": 0,
    "osint_country_risk_delta_21d": -1,
    "pub_accounting_red_flag_21d": -1,
    "pub_fdic_stress_60d": -1,
    "pub_cfpb_velocity_z_21d": -1,
    "pub_cyber_breach_5d": -1,
    "pub_safety_recall_21d": -1,
    "pub_congress_net_buys_21d": 1,
    "pub_federal_grant_21d": 1,
}


@dataclass(frozen=True)
class HorizonAudit:
    feature: str
    horizon_days: int
    n_folds: int
    n_obs: int
    mean_rank_ic: Optional[float]
    ic_ir: Optional[float]
    t_stat: Optional[float]
    p_value: Optional[float]
    q_value: Optional[float]
    event_n: int
    event_excess_bps: Optional[float]
    event_hit_rate: Optional[float]

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


def _spearman(x: np.ndarray, y: np.ndarray) -> Optional[float]:
    mask = np.isfinite(x) & np.isfinite(y)
    if int(mask.sum()) < DEFAULT_MIN_CROSS_SECTION:
        return None
    xv, yv = x[mask], y[mask]
    if float(np.std(xv)) == 0.0 or float(np.std(yv)) == 0.0:
        return None
    rho, _ = stats.spearmanr(xv, yv)
    return float(rho) if np.isfinite(rho) else None


def forward_excess_returns(
    close_panel: np.ndarray,
    spy_closes: np.ndarray,
    horizon_days: int,
) -> np.ndarray:
    """[T, N] forward `horizon_days` excess returns vs SPY. Final `horizon_days` rows are NaN."""
    T, N = close_panel.shape
    out = np.full((T, N), np.nan, dtype=np.float64)
    if horizon_days <= 0 or horizon_days >= T:
        return out
    c0 = close_panel[:-horizon_days]
    c1 = close_panel[horizon_days:]
    s0 = spy_closes[:-horizon_days, None]
    s1 = spy_closes[horizon_days:, None]
    valid = (c0 > 0) & (c1 > 0) & (s0 > 0) & (s1 > 0) & np.isfinite(c0) & np.isfinite(c1) & np.isfinite(s0) & np.isfinite(s1)
    with np.errstate(divide="ignore", invalid="ignore"):
        stock_ret = np.where(valid, c1 / c0 - 1.0, np.nan)
        spy_ret = np.where(valid, s1 / s0 - 1.0, np.nan)
    out[:-horizon_days] = stock_ret - spy_ret
    return out


def purged_walk_forward_rank_ic(
    feature_panel: np.ndarray,
    fwd_excess: np.ndarray,
    *,
    horizon_days: int,
    n_folds: int = 5,
    embargo_days: Optional[int] = None,
) -> Dict[str, Any]:
    """Compute purged walk-forward Spearman RankIC across non-overlapping time folds.

    A purge/embargo gap of `max(horizon_days, embargo_days)` trading days is excised
    between consecutive folds so forward-return labels cannot overlap across splits.
    """
    T = feature_panel.shape[0]
    gap = max(int(horizon_days), int(embargo_days or horizon_days))
    usable_T = max(0, T - horizon_days)
    if usable_T < max(10, n_folds * 2):
        return {"n_folds": 0, "n_obs": 0, "mean_rank_ic": None, "ic_ir": None, "t_stat": None, "p_value": None, "fold_ics": []}

    fold_len = usable_T // n_folds
    fold_ics: List[float] = []
    total_obs = 0

    for f in range(n_folds):
        start = f * fold_len + (gap if f > 0 else 0)
        end = (f + 1) * fold_len if f < n_folds - 1 else usable_T
        if start >= end:
            continue
        day_ics: List[float] = []
        for t in range(start, end):
            rho = _spearman(feature_panel[t], fwd_excess[t])
            if rho is not None:
                day_ics.append(rho)
                cur = feature_panel[t]
                valid = np.isfinite(cur) & np.isfinite(fwd_excess[t])
                if t > 0:
                    prev = feature_panel[t - 1]
                    onset = (~np.isfinite(prev)) | (cur != prev)
                    valid = valid & onset
                total_obs += int(np.sum(valid))
        if day_ics:
            fold_ics.append(float(np.mean(day_ics)))

    if not fold_ics:
        return {"n_folds": 0, "n_obs": total_obs, "mean_rank_ic": None, "ic_ir": None, "t_stat": None, "p_value": None, "fold_ics": []}

    arr = np.array(fold_ics, dtype=np.float64)
    mean_ic = float(np.mean(arr))
    std_ic = float(np.std(arr, ddof=1)) if len(arr) >= 2 else 0.0
    if len(arr) >= 2 and std_ic > 1e-12:
        ic_ir = mean_ic / std_ic
        t_stat = mean_ic / (std_ic / math.sqrt(len(arr)))
        p_val = float(2.0 * stats.t.sf(abs(t_stat), df=len(arr) - 1))
    else:
        ic_ir = None
        t_stat = None
        p_val = None

    return {
        "n_folds": len(fold_ics),
        "n_obs": total_obs,
        "mean_rank_ic": round(mean_ic, 5),
        "ic_ir": round(ic_ir, 4) if ic_ir is not None else None,
        "t_stat": round(t_stat, 4) if t_stat is not None else None,
        "p_value": round(p_val, 6) if p_val is not None else None,
        "fold_ics": [round(x, 5) for x in fold_ics],
    }


def event_study_excess_returns(
    feature_panel: np.ndarray,
    fwd_excess: np.ndarray,
    *,
    quantile_threshold: float = 0.80,
    expected_sign: int = 0,
    min_history: int = 20,
) -> Dict[str, Any]:
    """Walk-forward causal excess return vs SPY (in bps) and directional hit rate on onset events."""
    T, N = feature_panel.shape
    prior_abs: List[float] = []
    signed_rets: List[float] = []
    for t in range(T):
        day_onsets: List[Tuple[float, float]] = []
        for j in range(N):
            val = feature_panel[t, j]
            if not np.isfinite(val) or val == 0.0:
                continue
            if t > 0:
                prev = feature_panel[t - 1, j]
                if np.isfinite(prev) and prev == val:
                    continue
            day_onsets.append((float(val), float(fwd_excess[t, j])))
        if len(prior_abs) >= min_history and day_onsets:
            cutoff = float(np.quantile(prior_abs, quantile_threshold))
            for val, ret in day_onsets:
                if abs(val) >= cutoff and math.isfinite(ret):
                    sign = float(expected_sign) if expected_sign != 0 else float(np.sign(val))
                    signed_rets.append(sign * ret)
        for val, _ in day_onsets:
            prior_abs.append(abs(val))
    n = len(signed_rets)
    if n == 0:
        return {"event_n": 0, "event_excess_bps": None, "event_hit_rate": None}
    arr = np.array(signed_rets, dtype=np.float64)
    return {
        "event_n": n,
        "event_excess_bps": round(float(np.mean(arr)) * 1e4, 2),
        "event_hit_rate": round(float(np.mean(arr > 0.0)), 4),
    }


def benjamini_hochberg(p_values: Sequence[Optional[float]]) -> List[Optional[float]]:
    """Benjamini-Hochberg FDR q-values preserving None positions."""
    indexed = [(i, float(p)) for i, p in enumerate(p_values) if p is not None and math.isfinite(float(p))]
    out: List[Optional[float]] = [None] * len(p_values)
    m = len(indexed)
    if m == 0:
        return out
    indexed.sort(key=lambda pair: pair[1])
    q_sorted = [0.0] * m
    running_min = 1.0
    for rank_idx in range(m - 1, -1, -1):
        rank = rank_idx + 1
        p = indexed[rank_idx][1]
        q = min(running_min, (p * m) / rank)
        running_min = q
        q_sorted[rank_idx] = min(1.0, max(0.0, q))
    for (orig_idx, _), q in zip(indexed, q_sorted):
        out[orig_idx] = round(q, 6)
    return out


def audit_osint_features(
    feature_rows_by_name: Mapping[str, Iterable[Tuple[str, date, float]]],
    dates: Sequence[date],
    tickers: Sequence[str],
    close_panel: np.ndarray,
    spy_closes: np.ndarray,
    *,
    horizons: Sequence[int] = EVAL_HORIZONS,
    n_folds: int = 5,
    min_obs: int = DEFAULT_MIN_OBS,
    feature_names: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Run full purged walk-forward ablation + multi-horizon event study over OSINT/public trial features."""
    names = tuple(feature_names) if feature_names is not None else OSINT_FEATURE_NAMES
    raw_cells: List[Dict[str, Any]] = []
    p_vals: List[Optional[float]] = []

    fwd_by_h = {int(h): forward_excess_returns(close_panel, spy_closes, int(h)) for h in horizons}

    for feat in names:
        rows = list(feature_rows_by_name.get(feat) or ())
        feat_ttl = ttl(feat) or 5
        panel = to_panel(rows, dates, tickers, feat_ttl).astype(np.float64)
        exp_sign = EXPECTED_SIGN.get(feat, 0)
        for h in horizons:
            h_int = int(h)
            wf = purged_walk_forward_rank_ic(panel, fwd_by_h[h_int], horizon_days=h_int, n_folds=n_folds)
            es = event_study_excess_returns(panel, fwd_by_h[h_int], expected_sign=exp_sign)
            raw_cells.append({
                "feature": feat,
                "horizon_days": h_int,
                "n_folds": wf["n_folds"],
                "n_obs": wf["n_obs"],
                "mean_rank_ic": wf["mean_rank_ic"],
                "ic_ir": wf["ic_ir"],
                "t_stat": wf["t_stat"],
                "p_value": wf["p_value"],
                "event_n": es["event_n"],
                "event_excess_bps": es["event_excess_bps"],
                "event_hit_rate": es["event_hit_rate"],
            })
            p_vals.append(wf["p_value"])

    q_vals = benjamini_hochberg(p_vals)
    cells: List[HorizonAudit] = []
    for raw, q in zip(raw_cells, q_vals):
        cells.append(HorizonAudit(**raw, q_value=q))

    verdicts: Dict[str, Dict[str, Any]] = {}
    for feat in names:
        f_cells = [c for c in cells if c.feature == feat]
        measured = [c for c in f_cells if c.n_obs >= min_obs and c.n_folds >= DEFAULT_MIN_FOLDS and c.mean_rank_ic is not None]
        if not measured:
            verdicts[feat] = {
                "verdict": "UNMEASURABLE_RETIRE_CANDIDATE",
                "reason": f"Fewer than {min_obs} observations or {DEFAULT_MIN_FOLDS} purged folds across {list(horizons)}d horizons.",
                "best_horizon_days": None,
                "best_rank_ic": None,
                "best_q_value": None,
            }
            continue

        best = min(
            measured,
            key=lambda c: (
                c.q_value is None,
                c.q_value if c.q_value is not None else 1.0,
                -abs(c.t_stat or 0.0),
                -abs(c.mean_rank_ic or 0.0),
            ),
        )
        abs_ic = abs(best.mean_rank_ic or 0.0)
        abs_t = abs(best.t_stat or 0.0)
        q_ok = best.q_value is not None and best.q_value < PROMOTE_FDR_ALPHA

        if abs_ic >= PROMOTE_IC_THRESHOLD and abs_t >= PROMOTE_TSTAT_THRESHOLD and q_ok:
            verdict = "PROMOTE_CANDIDATE"
            reason = (
                f"Cleared purged walk-forward bars at {best.horizon_days}d "
                f"(RankIC={best.mean_rank_ic:+.4f}, t={best.t_stat:+.2f}, q={best.q_value:.4f}). "
                f"Requires human review before adding to live B1."
            )
        elif abs_ic >= KEEP_TRIAL_IC_THRESHOLD and abs_t >= 1.25:
            verdict = "KEEP_TRIAL"
            reason = (
                f"Directional signal at {best.horizon_days}d (RankIC={best.mean_rank_ic:+.4f}, "
                f"t={best.t_stat:+.2f}) below promotion/FDR bar; keep in TRIAL_REGISTRY only."
            )
        else:
            verdict = "RETIRE"
            reason = (
                f"Zero/insignificant purged walk-forward edge across all horizons "
                f"(best |RankIC|={abs_ic:.4f} at {best.horizon_days}d, q={best.q_value})."
            )

        verdicts[feat] = {
            "verdict": verdict,
            "reason": reason,
            "best_horizon_days": best.horizon_days,
            "best_rank_ic": best.mean_rank_ic,
            "best_t_stat": best.t_stat,
            "best_q_value": best.q_value,
            "best_event_excess_bps": best.event_excess_bps,
        }

    return {
        "horizons_days": [int(h) for h in horizons],
        "n_dates": len(dates),
        "n_tickers": len(tickers),
        "live_b1_mutated": False,
        "verdicts": verdicts,
        "cells": [c.as_dict() for c in cells],
    }


def _resolve_feature_group(group: str) -> Tuple[str, ...]:
    if group == "public":
        return PUBLIC_TRIAL_FEATURE_NAMES
    if group == "all":
        return OSINT_FEATURE_NAMES + PUBLIC_TRIAL_FEATURE_NAMES
    return OSINT_FEATURE_NAMES


async def _run_from_db(
    feature_names: Sequence[str] = OSINT_FEATURE_NAMES,
    since_days: int = 365,
) -> Dict[str, Any]:
    import asyncpg  # type: ignore

    dsn = os.getenv("DATABASE_URL") or os.getenv("POSTGRES_URL")
    if not dsn:
        raise RuntimeError("DATABASE_URL is required for live DB audit")
    conn = await asyncpg.connect(dsn)
    try:
        bar_rows = await conn.fetch(
            "SELECT ticker, day, close FROM daily_bars WHERE close > 0 AND day >= CURRENT_DATE - $1::int ORDER BY day, ticker",
            int(since_days),
        )
        feat_rows = await conn.fetch(
            "SELECT ticker, day, feature, value FROM stock_features_daily WHERE feature = ANY($1::text[]) AND day >= CURRENT_DATE - $2::int",
            list(feature_names),
            int(since_days),
        )
    finally:
        await conn.close()

    dates = sorted({r["day"] for r in bar_rows})
    tickers = sorted({str(r["ticker"]).upper() for r in bar_rows if str(r["ticker"]).upper() != "SPY"})
    di = {d: i for i, d in enumerate(dates)}
    ti = {t: j for j, t in enumerate(tickers)}
    close_panel = np.full((len(dates), len(tickers)), np.nan, dtype=np.float64)
    spy_closes = np.full(len(dates), np.nan, dtype=np.float64)
    for r in bar_rows:
        t = str(r["ticker"]).upper()
        i = di[r["day"]]
        if t == "SPY":
            spy_closes[i] = float(r["close"])
        elif t in ti:
            close_panel[i, ti[t]] = float(r["close"])

    by_feat: Dict[str, List[Tuple[str, date, float]]] = {f: [] for f in feature_names}
    for r in feat_rows:
        f = str(r["feature"])
        if f in by_feat and r["value"] is not None:
            by_feat[f].append((str(r["ticker"]).upper(), r["day"], float(r["value"])))

    return audit_osint_features(by_feat, dates, tickers, close_panel, spy_closes, feature_names=feature_names)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Purged walk-forward ablation auditor for SENTINEL OSINT features.")
    parser.add_argument("--json", action="store_true", help="Print machine-readable JSON output.")
    parser.add_argument("--group", choices=("osint", "public", "all"), default="osint", help="Feature group to audit.")
    parser.add_argument("--since-days", type=int, default=365, help="Lookback window in calendar days.")
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    feature_names = _resolve_feature_group(args.group)
    report = asyncio.run(_run_from_db(feature_names=feature_names, since_days=args.since_days))
    if args.json:
        print(json.dumps(report, indent=2, default=str))
    else:
        print(f"OSINT Alpha Audit ({report['n_dates']} days x {report['n_tickers']} tickers) — live_b1_mutated={report['live_b1_mutated']}")
        for feat, info in report["verdicts"].items():
            print(f"  {feat:30s} {info['verdict']:30s} {info['reason']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
