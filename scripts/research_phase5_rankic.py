"""
Registered test R1 of Phase 5: a LightGBM ranker trained directly on rank IC, against ridge and the current monthly model, on the monthly
walk-forward's own folds. Read-only and simulation only. Run in its own capped container, as scripts/research_phase4_replay.py is, with
`--out /out`; it writes phase5_rankic.json. `--selftest` needs no database.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Tuple

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.utils import book_strategies as bs  # noqa: E402
from shared.utils import factor_model as fm  # noqa: E402
from shared.utils import rank_ic_objective as ric  # noqa: E402
from shared.utils.quiet_failures import dropped  # noqa: E402

CURRENT = "lgbm_rank"
CHALLENGER = "lambdarank_ic"
TREES, LEARNING_RATE, LEAVES, MIN_LEAF, SEED = 200, 0.05, 31, 200, 7
COST = 10.0 / 1e4


def fit_challenger(X: np.ndarray, y: np.ndarray, dates: np.ndarray) -> Callable[[np.ndarray], np.ndarray]:
    """Rows are grouped by date for the pairwise objective."""
    import lightgbm as lgb

    order = np.argsort(dates, kind="stable")
    X, y, dates = X[order], y[order], dates[order]
    _, sizes = np.unique(dates, return_counts=True)
    rng = np.random.default_rng(SEED)
    objective = lambda scores, data: ric.gradients(scores, y, sizes, rng)          # noqa: E731
    booster = lgb.train({"objective": objective, "learning_rate": LEARNING_RATE, "num_leaves": LEAVES, "min_data_in_leaf": MIN_LEAF,
                         "verbosity": -1, "seed": SEED}, lgb.Dataset(X, label=y, free_raw_data=False), num_boost_round=TREES)
    return lambda Z: booster.predict(Z)


def walk(panel: Any, feats: Dict[str, np.ndarray], model: str, spec: Any) -> Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]:
    """factor_model's folds; each test row scored on the live eligibility rule. {row: (columns, predictions, forward excess return)}."""
    h = spec.horizon
    nan_ok = (CURRENT if model == CHALLENGER else model) in fm.NAN_OK_MODELS
    target = fm.forward_excess(panel, h)
    T = len(panel.dates)
    train_sampled = list(range(fm.MIN_HISTORY, T - h, spec.train_every))
    sampled = list(range(fm.MIN_HISTORY, T - h, h))
    fold_starts = list(range(train_sampled[spec.min_train_dates], T - h, fm.FOLD_DAYS))
    out: Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    for k, begin in enumerate(fold_starts):
        end = fold_starts[k + 1] if k + 1 < len(fold_starts) else T - h
        train_rows = [i for i in train_sampled if i + h + spec.embargo <= begin]
        test_rows = [i for i in sampled if begin <= i < end]
        if len(train_rows) < spec.min_train_dates or not test_rows:
            continue
        X, y, _raw, d = fm.design(panel, feats, target, train_rows, nan_ok=nan_ok)
        if len(y) < 1000:
            dropped("scripts.research_phase5.thin_fold", f"fold at row {begin}: {len(y)} training rows", None)
            continue
        if model == CHALLENGER:
            predict = fit_challenger(X, y, d)
        else:
            estimator = fm._make(model)
            fm._fit(model, estimator, X, y, d)
            predict = lambda Z, e=estimator: fm._predict(model, e, Z)              # noqa: E731
        for i in test_rows:
            eligible = fm._eligible(panel, i)
            Xl = fm._cross_section(feats, i, eligible, nan_ok)
            cols = np.flatnonzero(eligible & fm._complete(Xl))
            if len(cols) >= fm.MIN_NAMES:
                out[i] = (cols, np.asarray(predict(Xl[cols]), dtype=float), np.asarray(target[i, cols], dtype=float))
        print(f"{model}: fold {k + 1}/{len(fold_starts)}", flush=True)
    return out


def decile_returns(scored: Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]], rows: List[int], width: int) -> Tuple[np.ndarray, np.ndarray]:
    """(net return of each 21-session holding, rank IC of each date) for equal-weight top and bottom tenths."""
    previous = np.zeros(width)
    returns, ics = [], []
    for i in rows:
        cols, pred, fwd = scored[i]
        ok = np.isfinite(fwd)
        order = np.argsort(pred, kind="stable")
        n = max(1, len(order) // 10)
        weights = np.zeros(width)
        weights[cols[order[-n:]]] = 0.5 / n
        weights[cols[order[:n]]] = -0.5 / n
        held = weights[cols]
        returns.append(float(np.sum(held * np.where(ok, fwd, 0.0))) - COST * float(np.abs(weights - previous).sum()))
        previous = weights
        a, b = ric.ranks(pred[ok]), ric.ranks(fwd[ok])
        ics.append(float(np.corrcoef(a, b)[0, 1]))
    return np.array(returns), np.array(ics)


def compare(results: Dict[str, Dict[int, Any]], width: int) -> Dict[str, Any]:
    from scripts.research_phase4_replay import bootstrap_lower

    rows = sorted(set.intersection(*(set(v) for v in results.values())))
    table: Dict[str, Any] = {}
    series: Dict[str, np.ndarray] = {}
    for model, scored in results.items():
        r, ic = decile_returns(scored, rows, width)
        series[model] = r
        half = len(r) // 2
        table[model] = {"net_sharpe": bs.sharpe(r), "mean_rank_ic": float(ic.mean()), "first_half_sharpe": bs.sharpe(r[:half]),
                        "second_half_sharpe": bs.sharpe(r[half:])}
    new_, base = table[CHALLENGER], table[CURRENT]
    lower = bootstrap_lower(series[CHALLENGER] - series[CURRENT], block=6, tail=0.025)
    supports = bool(new_["net_sharpe"] - base["net_sharpe"] >= 0.10 and new_["mean_rank_ic"] >= base["mean_rank_ic"]
                    and new_["first_half_sharpe"] > base["first_half_sharpe"] and new_["second_half_sharpe"] > base["second_half_sharpe"]
                    and lower > 0)
    return {"holdings": len(rows), "models": table, "bootstrap_lower_975": lower, "supports_replacement": supports}


async def build_panel() -> Any:
    from services.agents.factor_engine import FactorEngine
    from shared.db import get_redis, get_timescale

    panel = await FactorEngine(await get_timescale(), await get_redis())._panel()
    if panel is None:
        raise RuntimeError("no panel")
    return fm.tradable_subset(panel)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", default="/out")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args()
    if args.selftest:
        rng = np.random.default_rng(1)
        X = rng.normal(0, 1, (6000, 5))
        dates = np.repeat(np.arange(20), 300)
        y = X[:, 0] + rng.normal(0, 1, 6000)
        predict = fit_challenger(X, y, dates)
        print("selftest rank correlation", round(float(np.corrcoef(ric.ranks(predict(X)), ric.ranks(y))[0, 1]), 3))
        return
    from scripts.research_pa_pb import SPEC

    panel = asyncio.run(build_panel())
    feats = fm.features(panel)
    results = {m: walk(panel, feats, m, SPEC) for m in ("ridge", CURRENT, CHALLENGER)}
    out = compare(results, len(panel.tickers))
    Path(args.out).mkdir(parents=True, exist_ok=True)
    (Path(args.out) / "phase5_rankic.json").write_text(json.dumps(out, indent=1))
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
