"""
The buy-side study registered in reports/Buy side study pre-registration - 1 Dec.md: how long B1's picks work by rank, and mixes that put more
into buys. Read-only replay on the Phase 4 run's saved inputs; no database.

    python scripts/research_buy_side.py --out <the Phase 4 run's output folder>
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import research_pa_pb_sim as pa_sim  # noqa: E402
from scripts import research_phase4_replay as r  # noqa: E402
from scripts.run_book_strategies import OFFSETS, calendar_start  # noqa: E402
from shared.utils import book_strategies as bs  # noqa: E402

HORIZONS = (1, 5, 10, 21, 42, 63)
BANDS = {"ranks 80-90": (0.80, 0.90), "ranks 90-95": (0.90, 0.95), "ranks 95-99": (0.95, 0.99), "ranks 99-100": (0.99, 1.01)}
MIXES = {"M0": (0.5, 0.5), "M1": (1.0, 0.5), "M2": (1.0, 0.4), "M3": (1.0, 0.3), "M4": (1.0, 0.0), "M5": (0.7, 0.3)}


def groups_at(cs: bs.CrossSection) -> Dict[str, np.ndarray]:
    """{group: panel columns} for one score date."""
    pct = bs.percentiles(cs.score)
    longs, shorts = bs.b1_select(pct, cs.borrowable)
    out = {name: cs.cols[(pct >= lo) & (pct < hi)] for name, (lo, hi) in BANDS.items()}
    out["B1 buys (90-99)"] = cs.cols[longs]
    out["B1 shorts"] = cs.cols[shorts]
    return out


def forward(close: np.ndarray, row: int, horizon: int) -> np.ndarray:
    """close[row + horizon] / close[row] - 1, NaN where either is missing."""
    with np.errstate(all="ignore"):
        return close[row + horizon] / close[row] - 1.0


def holding_periods(d: r.Data, close: np.ndarray) -> Dict[str, Dict[str, Any]]:
    T = close.shape[0]
    rows = [i for i in range(d.first_scored, T - 1) if d.section(i) is not None]
    picked = {i: (d.section(i).cols, groups_at(d.section(i))) for i in rows}
    out: Dict[str, Dict[str, Any]] = {}
    for h in HORIZONS:
        excess: Dict[str, Dict[int, float]] = {}
        for i in rows:
            if i + h >= T:
                continue
            moves = forward(close, i, h)
            cols, groups = picked[i]
            market = float(np.nanmean(moves[cols]))
            for name, members in groups.items():
                got = moves[members]
                got = got[np.isfinite(got)]
                if len(got):
                    excess.setdefault(name, {})[i] = float(got.mean()) - market
        for name, by_row in excess.items():
            means, ts, first, second, periods = [], [], [], [], []
            for offset in range(h):
                series = np.array([by_row[i] for i in range(rows[0] + offset, T, h) if i in by_row])
                if len(series) < 12:
                    continue
                means.append(series.mean())
                ts.append(series.mean() / (series.std(ddof=1) / np.sqrt(len(series))) if series.std(ddof=1) > 0 else 0.0)
                half = len(series) // 2
                first.append(series[:half].mean())
                second.append(series[half:].mean())
                periods.append(len(series))
            if not means:
                continue
            cell = {"excess_bps": float(np.mean(means)) * 1e4, "t": float(np.mean(ts)), "first_half_bps": float(np.mean(first)) * 1e4,
                    "second_half_bps": float(np.mean(second)) * 1e4, "periods": int(np.mean(periods))}
            cell["supported"] = bool(cell["excess_bps"] > 0 and cell["t"] >= 2 and cell["first_half_bps"] > 0 and cell["second_half_bps"] > 0)
            out.setdefault(name, {})[str(h)] = cell
    return out


def mix_book(d: r.Data, row: int, longs: float, shorts: float) -> Optional[np.ndarray]:
    """B1's picks of that session with each side scaled from 0.5 to the mix's size."""
    base = r.b0_book(d, row)
    if base is None:
        return None
    return np.where(base > 0, base * (longs / 0.5), base * (shorts / 0.5))


def market_fit(daily: np.ndarray, market: np.ndarray) -> Dict[str, float]:
    """Yearly alpha (and its t) and beta from daily returns regressed on the market's."""
    ok = np.isfinite(daily) & np.isfinite(market)
    y, x = daily[ok], market[ok]
    X = np.column_stack([np.ones(len(x)), x])
    coef, *_ = np.linalg.lstsq(X, y, rcond=None)
    resid = y - X @ coef
    cov = float(resid @ resid) / (len(y) - 2) * np.linalg.inv(X.T @ X)
    return {"alpha_pct": float(coef[0]) * 252 * 100, "alpha_t": float(coef[0] / np.sqrt(cov[0, 0])), "beta": float(coef[1])}


def stats(daily: np.ndarray, market: np.ndarray, blocks: np.ndarray, turnover: float) -> Dict[str, float]:
    equity = np.cumprod(1.0 + daily)
    return {"return_pct": float(equity[-1] ** (252.0 / len(daily)) - 1.0) * 100, "vol_pct": float(daily.std(ddof=1) * np.sqrt(252)) * 100,
            "sharpe": bs.sharpe(blocks), "max_drawdown_pct": float((equity / np.maximum.accumulate(np.r_[1.0, equity])[1:] - 1.0).min()) * 100,
            "turnover": turnover, **market_fit(daily, market)}


def mixes(d: r.Data, offsets: Sequence[int]) -> Dict[str, Dict[str, float]]:
    T = d.ret.shape[0]
    starts = {o: calendar_start(d.first_scored, o) for o in offsets}
    n_blocks = min((T - 1 - (s + bs.BLOCK)) // bs.BLOCK for s in starts.values())
    table: Dict[str, List[Dict[str, float]]] = {name: [] for name in list(MIXES) + ["SPY"]}
    for o, start in starts.items():
        first_eval, last = start + bs.BLOCK, start + bs.BLOCK * (n_blocks + 1)
        rows = np.arange(first_eval + 1, first_eval + bs.BLOCK * n_blocks + 1)
        market = np.nan_to_num(d.spy[rows])
        monthly = set(range(start, last + 1, bs.BLOCK))
        for name, (longs, shorts) in MIXES.items():
            path = r.run_daily(d.ret, start, last, lambda t, c, p, a=longs, b=shorts: mix_book(d, t, a, b) if t in monthly else None)
            got = r.measures(path, first_eval, n_blocks)
            if name == "M0" and not np.allclose(got["blocks"], pa_sim.simulate_legs(d.section, d.ret, start, n_blocks).block_returns, atol=1e-10):
                raise RuntimeError(f"calendar {o}: current B1 does not reproduce")
            table[name].append(stats(path.daily[rows], market, got["blocks"], got["turnover"]))
        spy_blocks = (1.0 + market).reshape(n_blocks, bs.BLOCK).prod(axis=1) - 1.0
        table["SPY"].append(stats(market, market, spy_blocks, 0.0))
        print(f"calendar {o} done", flush=True)
    return {name: {k: float(np.mean([c[k] for c in cells])) for k in cells[0]} for name, cells in table.items()}


def markdown(out: Dict[str, Any]) -> str:
    lines = ["### How long the picks work (average return above all scored names, hundredths of a percent; t in brackets; * supported)", "",
             "| Group | " + " | ".join(f"{h} sessions" for h in HORIZONS) + " |", "|" + "---|" * (len(HORIZONS) + 1)]
    for name, cells in out["holding"].items():
        row = []
        for h in HORIZONS:
            c = cells.get(str(h))
            row.append("" if c is None else f"{c['excess_bps']:+.0f} ({c['t']:+.1f}){' *' if c['supported'] and name != 'B1 shorts' else ''}")
        lines.append(f"| {name} | " + " | ".join(row) + " |")
    lines += ["", "### Mixes", "", "| Row | Buys / shorts | Yearly return | Volatility | Sharpe | Largest fall | Beta to SPY | Return left after SPY (t) | Turnover |",
              "|---|---|---|---|---|---|---|---|---|"]
    for name, e in out["mixes"].items():
        size = "SPY itself" if name == "SPY" else f"{MIXES[name][0]:.0%} / {MIXES[name][1]:.0%}"
        lines.append(f"| {name} | {size} | {e['return_pct']:+.1f}% | {e['vol_pct']:.1f}% | {e['sharpe']:.2f} | {e['max_drawdown_pct']:.1f}% | "
                     f"{e['beta']:+.2f} | " + ("" if name == "SPY" else f"{e['alpha_pct']:+.1f}% ({e['alpha_t']:+.1f})") + f" | {e['turnover']:.2f}x |")
    return "\n".join(lines) + "\n"


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    out = Path(args.out)
    data = r.load_data(out)
    close = np.load(out / "inputs.npz")["close"].astype(np.float64)
    result = {"holding": holding_periods(data, close), "mixes": mixes(data, OFFSETS),
              "dates": [str(np.load(out / "inputs.npz")["dates"][data.first_scored]), str(np.load(out / "inputs.npz")["dates"][-1])]}
    (out / "buy_side.json").write_text(json.dumps(result, indent=1))
    (out / "buy_side.md").write_text(markdown(result))
    print(markdown(result))
    print("scored from", result["dates"])


if __name__ == "__main__":
    main()
