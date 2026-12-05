"""H1 (rebuild every 42 sessions) and H2 (steady beta 0.6) at the live 100/40 sizes, registered in reports/Theory tests pre-registration - 5 Dec.md
before any run. Offline on saved inputs and scores; no database, no order, nothing live.

    python scripts/trial_quant_theories.py --data <folder with inputs.npz and scores_*.pkl>
"""
import argparse
import json
import pickle
import statistics
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.utils import book_strategies as bs  # noqa: E402

FITS = ["base", "seed8", "seed9", "seed10", "seed11"]
OFFSETS = (0, 5, 10, 15, 2, 7, 12, 17)
LONG, SHORT = 1.0, 0.4
TARGET_BETA, SHORT_MIN, SHORT_MAX = 0.6, 0.2, 0.8
FEE_BPS, COST_BPS = 44.0, 10.0
DRAWS, SEED, P_MAX = 10_000, 20261205, 0.025
LIMITS = {"day": 0.06, "fall": 0.20, "trail": 0.10}
Section = Callable[[int], Optional[bs.CrossSection]]
Sizes = Callable[[bs.CrossSection, np.ndarray], Tuple[float, float]]


def fixed(long: float, short: float) -> Sizes:
    return lambda cs, base: (long, short)


def steady_short(long_beta: float, short_beta: float) -> float:
    """H2: the short size that puts long x bL - short x bS at the target, inside the registered limits."""
    if not short_beta or short_beta <= 0:
        return SHORT_MAX
    return float(min(SHORT_MAX, max(SHORT_MIN, (LONG * long_beta - TARGET_BETA) / short_beta)))


def steady(cs: bs.CrossSection, base: np.ndarray) -> Tuple[float, float]:
    beta = np.where(np.isfinite(cs.beta), cs.beta, 1.0)
    lo, sh = base > 0, base < 0
    bl = float(beta[lo].mean()) if lo.any() else 1.0
    bsh = float(beta[sh].mean()) if sh.any() else 1.0
    return LONG, steady_short(bl, bsh)


def run(section: Section, ret: np.ndarray, start: int, n_blocks: int, cadence: int, sizes: Sizes) -> Dict[str, Any]:
    """The daily path of `book_strategies.simulate` for S0 with each side scaled to `sizes` and rebuilt every `cadence` sessions."""
    first_eval = start + bs.BLOCK
    last = first_eval + bs.BLOCK * n_blocks
    pos = np.zeros(ret.shape[1])
    nav = 1.0
    daily, traded = np.zeros(last + 1), np.zeros(last + 1)
    shorts_used: List[float] = []
    clean = np.nan_to_num(ret, nan=0.0)
    for t in range(start, last + 1):
        nav0 = nav
        if t > start:
            pnl = float((pos * clean[t]).sum())
            short_gross = float(-pos[pos < 0].sum())
            pos *= 1.0 + clean[t]
            nav += pnl - FEE_BPS / 1e4 / bs.BLOCK * short_gross
        if (t - start) % cadence == 0:
            cs = section(t)
            if cs is not None:
                base = bs.strategy_book(bs.S0, cs)                  # each side sums to 0.5
                long, short = sizes(cs, base)
                target = np.zeros(ret.shape[1])
                target[cs.cols] = np.where(base > 0, base * (long / bs.LEG), base * (short / bs.LEG))
                trade = float(np.abs(target - pos / nav).sum()) * nav
                pos = target * nav
                nav -= COST_BPS / 1e4 * trade
                traded[t] += trade / nav0
                shorts_used.append(short)
        daily[t] = nav / nav0 - 1.0
    rows = np.arange(first_eval + 1, last + 1)
    d = daily[rows]
    return {"daily": d, "rows": rows, "blocks": (1.0 + d).reshape(n_blocks, bs.BLOCK).prod(axis=1) - 1.0,
            "turnover": float(traded[rows].reshape(n_blocks, bs.BLOCK).sum(axis=1).mean()), "short_size": float(np.mean(shorts_used))}


def largest_fall(daily: np.ndarray) -> float:
    path = np.cumprod(1.0 + daily)
    return float((path / np.maximum.accumulate(np.r_[1.0, path])[1:] - 1.0).min())


def firings(daily: np.ndarray, market: np.ndarray, net: float) -> Dict[str, float]:
    """Per 10 years, each limit alone, a firing counted once and then treated as cleared (the peak restarts after a fall firing)."""
    out = {"day": 0, "fall": 0, "trail": 0}
    nav = peak = 1.0
    hist: List[Tuple[float, float]] = [(1.0, 1.0)]
    spy, quiet = 1.0, 0
    for r, m in zip(daily, market):
        nav *= 1.0 + r
        spy *= 1.0 + m
        out["day"] += r < -LIMITS["day"]
        peak = max(peak, nav)
        if nav / peak - 1.0 < -LIMITS["fall"]:
            out["fall"] += 1
            peak = nav
        hist.append((nav, spy))
        if quiet:
            quiet -= 1
        elif len(hist) > 21 and (nav / hist[-22][0] - 1.0) - net * (spy / hist[-22][1] - 1.0) < -LIMITS["trail"]:
            out["trail"] += 1
            quiet = 21
    years = len(daily) / 252.0
    return {k: v * 10.0 / years for k, v in out.items()}


def measures(path: Mapping[str, Any], spy: np.ndarray) -> Dict[str, float]:
    d = path["daily"]
    m = np.nan_to_num(spy[path["rows"]])
    X = np.column_stack([np.ones(len(m)), m])
    coef, *_ = np.linalg.lstsq(X, d, rcond=None)
    betas = []
    for k in range(0, len(d) - bs.BLOCK + 1, bs.BLOCK):
        x, y = m[k:k + bs.BLOCK], d[k:k + bs.BLOCK]
        if np.var(x) > 0:
            betas.append(float(np.cov(x, y, ddof=1)[0, 1] / np.var(x, ddof=1)))
    level = float(np.prod(1.0 + d))
    fire = firings(d, m, LONG - SHORT)
    return {"sharpe": bs.sharpe(path["blocks"]), "return_pct": (level ** (252.0 / len(d)) - 1.0) * 100, "vol_pct": float(d.std(ddof=1)) * 252 ** 0.5 * 100,
            "max_dd_pct": largest_fall(d) * 100, "beta": float(coef[1]), "alpha_pct": float(coef[0]) * 252 * 100,
            "block_beta_sd": statistics.pstdev(betas), "turnover": path["turnover"], "short_size": path["short_size"],
            "day_firings": fire["day"], "fall_firings": fire["fall"], "trail_firings": fire["trail"]}


def mean_cells(cells: Sequence[Mapping[str, float]]) -> Dict[str, float]:
    return {k: float(np.mean([c[k] for c in cells])) for k in cells[0]}


def h1_bars(base: Mapping[int, Mapping[str, float]], slow: Mapping[int, Mapping[str, float]], p: float) -> Dict[str, bool]:
    diff = [slow[o]["sharpe"] - base[o]["sharpe"] for o in base]
    return {"sharpe_up_0.05": float(np.mean(diff)) >= 0.05, "wins_6_of_8": sum(x > 0 for x in diff) >= 6,
            "fall_no_worse_1pt": float(np.mean([slow[o]["max_dd_pct"] - base[o]["max_dd_pct"] for o in base])) >= -1.0, "p_under_0.025": p < P_MAX}


def h2_bars(base: Mapping[int, Mapping[str, float]], held: Mapping[int, Mapping[str, float]]) -> Dict[str, bool]:
    b = float(np.mean([base[o]["max_dd_pct"] for o in base]))
    h = float(np.mean([held[o]["max_dd_pct"] for o in base]))
    return {"fall_10pct_smaller": abs(h) <= 0.9 * abs(b),
            "alpha_not_lower_0.5pt": float(np.mean([held[o]["alpha_pct"] - base[o]["alpha_pct"] for o in base])) >= -0.5,
            "fall_not_worse_6_of_8": sum(held[o]["max_dd_pct"] >= base[o]["max_dd_pct"] for o in base) >= 6}


def main() -> None:
    from scripts import trial_quant_common as qc

    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    data = Path(ap.parse_args().data)
    inp = qc.Inputs.load(data / "inputs.npz")
    mk = qc.Market(inp)
    books = {"base": (21, fixed(LONG, SHORT)), "H1_42": (42, fixed(LONG, SHORT)), "H2_beta": (21, steady)}
    cells: Dict[str, Dict[int, List[Dict[str, float]]]] = {k: {o: [] for o in OFFSETS} for k in books}
    blocks: Dict[str, Dict[int, List[np.ndarray]]] = {k: {o: [] for o in OFFSETS} for k in books}
    starts: Dict[int, int] = {}
    T = len(inp.dates)
    for fit in FITS:
        with open(data / f"scores_{fit}.pkl", "rb") as fh:
            scores = pickle.load(fh)
        section = mk.provider(scores)
        first = max(min(scores), 575)
        for o in OFFSETS:
            start = qc.calendar_start(first, o)
            n = qc.n_blocks_for(start, T)
            starts[o] = start
            check = run(section, inp.ret, start, n, 21, fixed(bs.LEG, bs.LEG))
            ref = bs.simulate(bs.S0, section, inp.ret, inp.spy, start, n, fee_bps=FEE_BPS)
            if not np.allclose(check["blocks"], ref.block_returns, atol=1e-10):
                raise RuntimeError(f"{fit} calendar {o}: the simulator does not reproduce S0; nothing is read")
            for name, (cadence, sizes) in books.items():
                path = run(section, inp.ret, start, n, cadence, sizes)
                cells[name][o].append(measures(path, inp.spy))
                blocks[name][o].append(path["blocks"])
        print(f"{fit} done", flush=True)
    table = {name: {o: mean_cells(v) for o, v in by.items()} for name, by in cells.items()}
    average = {name: [np.mean(blocks[name][o], axis=0) for o in OFFSETS] for name in books}
    bins = [np.arange(starts[o] + bs.BLOCK + 1, starts[o] + bs.BLOCK + 1 + bs.BLOCK * len(average["base"][i]), bs.BLOCK) // bs.BLOCK
            for i, o in enumerate(OFFSETS)]
    boot = bs.paired_bootstrap(average["H1_42"], average["base"], bins, draws=DRAWS, seed=SEED)
    h1, h2 = h1_bars(table["base"], table["H1_42"], boot["p"]), h2_bars(table["base"], table["H2_beta"])
    out = {"fits": FITS, "calendars": list(OFFSETS), "mean": {k: mean_cells([table[k][o] for o in OFFSETS]) for k in books},
           "per_calendar": {k: {str(o): table[k][o] for o in OFFSETS} for k in books},
           "H1": {"bars": h1, "met": all(h1.values()), "p": boot["p"], "sharpe_diff_of_average_blocks": boot["mean_diff"]},
           "H2": {"bars": h2, "met": all(h2.values())}, "from": str(inp.dates[starts[0]]), "to": str(inp.dates[-1])}
    (data / "theories.json").write_text(json.dumps(out, indent=1, default=float))
    print(json.dumps({k: out[k] for k in ("mean", "H1", "H2")}, indent=1, default=float))


if __name__ == "__main__":
    main()
