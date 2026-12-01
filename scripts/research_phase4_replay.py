"""
The Phase 4 challengers against current B1, as registered in reports/Phase 4 pre-registration - 30 Nov.md. Read-only and simulation only: nothing
here touches the live model, trader, sizing, caps or execution.

Run in its own capped container, never inside a service container, and not between 22:00 and 06:00 UTC (it builds the whole panel):

    MSYS_NO_PATHCONV=1 docker run -d --name sentinel-phase4 --memory 7g --cpus 8 --network sentinel-network --env-file .env \
        -v <repo>/shared:/app/shared:ro -v <repo>/services:/app/services:ro -v <repo>/scripts:/app/scripts:ro -v <out>:/out \
        -w /app -e PYTHONPATH=/app sentinel-agents-heavy python scripts/research_phase4_replay.py --out /out

<out> keeps the walk-forward's `inputs.npz` and `scores_live.pkl` (as research_pa_pb writes them), `phase4_extras.npz`, `phase4_results.json` and
`phase4_table.md`. With the first three present, a second call only re-runs the simulations. `--selftest` needs no database.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import pickle
import sys
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import research_pa_pb_sim as pa_sim  # noqa: E402
from scripts.run_book_strategies import OFFSETS, calendar_start  # noqa: E402
from shared.utils import book_strategies as bs  # noqa: E402
from shared.utils import conformal_risk as cr  # noqa: E402
from shared.utils import crowding  # noqa: E402
from shared.utils import equity_regime as er  # noqa: E402
from shared.utils import robust_cov as rc  # noqa: E402
from shared.utils import turnover_control as tc  # noqa: E402
from shared.utils.sectors import sector_of  # noqa: E402

COV_SESSIONS = 126
LEG = 0.5
ROWS = ("B0", "T1", "T2", "T3", "T4", "T5", "C1", "R1", "R2", "A1")
TURNOVER_ROWS = ("T1", "T2", "T3", "T4", "T5")
NAMES = {"B0": "current B1 (single monthly cliff)", "T1": "four weekly tranches", "T2": "rank buffer", "T3": "tracking-error buffer",
         "T4": "marginal-score deadband", "T5": "T1-T4 combined", "C1": "MENS + clustered weights, neutralized",
         "R1": "spread-volatility scaling", "R2": "jump-model regime scaling", "A1": "crowded-short cut"}
BOOT_BLOCK = 6
BOOT_DRAWS = 10_000
BOOT_SEED = 7
LOWER_TAIL = 0.05 / 9
A1_MIN_BLOCKS = 36


@dataclass
class Data:
    ret: np.ndarray                       # [T, N] simple returns, NaN where unpriced
    spy: np.ndarray                       # [T] SPY simple returns
    section: Callable[[int], Optional[bs.CrossSection]]
    sectors: List[Optional[str]]
    dtc: np.ndarray                       # [T, N] days to cover as published by that session, NaN unknown
    stressed: np.ndarray                  # [T] the jump model's state known at that close
    first_scored: int


@dataclass
class Path_:
    daily: np.ndarray                     # [last + 1] net return of each session
    traded: np.ndarray                    # [last + 1] traded notional over opening NAV
    cut_blocks: int = 0                   # A1: evaluation blocks in which days-to-cover was known


def run_daily(ret: np.ndarray, start: int, last: int, decide: Callable[[int, np.ndarray, np.ndarray], Optional[np.ndarray]],
              cost_bps: float = bs.COST_BPS_PER_SIDE, fee_bps: float = bs.SHORT_FEE_BPS) -> Path_:
    """research_pa_pb_sim.simulate_legs' accounting at lag 0, for any rule: decide(session, current weights, daily returns so far) gives the new
    weights or None. Positions drift between decisions; the short fee accrues daily; cost is charged on every unit traded."""
    clean = np.nan_to_num(ret, nan=0.0)
    pos = np.zeros(ret.shape[1])
    nav = 1.0
    fee_day = fee_bps / 1e4 / bs.BLOCK
    daily, traded = np.zeros(last + 1), np.zeros(last + 1)
    for t in range(start, last + 1):
        nav0 = nav
        if t > start:
            fee = fee_day * float(-pos[pos < 0].sum())
            pnl = pos * clean[t]
            pos += pnl
            nav += float(pnl.sum()) - fee
        current = pos / nav
        target = decide(t, current, daily[start + 1:t])
        if target is not None:
            long_trade = float(np.abs(np.maximum(target, 0) - np.maximum(current, 0)).sum()) * nav
            short_trade = float(np.abs(np.minimum(target, 0) - np.minimum(current, 0)).sum()) * nav
            pos = target * nav
            traded[t] = (long_trade + short_trade) / nav0
            nav -= cost_bps / 1e4 * (long_trade + short_trade)
        daily[t] = nav / nav0 - 1.0
    return Path_(daily, traded)


def _vector(n: int, cols: np.ndarray, values: np.ndarray) -> np.ndarray:
    out = np.zeros(n)
    out[cols] = values
    return out


def b0_book(d: Data, row: int) -> Optional[np.ndarray]:
    cs = d.section(row)
    return None if cs is None else _vector(d.ret.shape[1], cs.cols, bs.strategy_book(bs.S0, cs))


def _equal_legs(n: int, longs: np.ndarray, shorts: np.ndarray) -> np.ndarray:
    out = np.zeros(n)
    if len(longs):
        out[longs] = LEG / len(longs)
    if len(shorts):
        out[shorts] = -LEG / len(shorts)
    return out


def buffered(d: Data, row: int, held: np.ndarray) -> Optional[np.ndarray]:
    """T2 at one row: entry as B0, kept while inside the hold cuts, judged on `held` weights."""
    cs = d.section(row)
    if cs is None:
        return None
    pct = bs.percentiles(cs.score)
    keys = [int(j) for j in cs.cols]
    longs, shorts = tc.buffered_book(dict(zip(keys, pct)), {int(j) for j, ok in zip(cs.cols, cs.borrowable) if ok},
                                     {int(j) for j in np.flatnonzero(held > 0)}, {int(j) for j in np.flatnonzero(held < 0)})
    return _equal_legs(len(held), np.array(longs, dtype=int), np.array(shorts, dtype=int))


def _window(d: Data, row: int, cols: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
    """(returns [sessions, names with a full window], those names), ending at `row`."""
    block = d.ret[max(0, row - COV_SESSIONS + 1):row + 1][:, cols]
    full = np.isfinite(block).all(axis=0) if len(block) == COV_SESSIONS else np.zeros(len(cols), dtype=bool)
    return block[:, full], cols[full]


def apply_buffers(d: Data, row: int, current: np.ndarray, target: np.ndarray, deadband: bool, te: bool) -> np.ndarray:
    """T4 then T3 on the names in either book that have a full covariance window; any other name trades in full."""
    union = np.flatnonzero((current != 0) | (target != 0))
    if not len(union):
        return target
    block, cols = _window(d, row, union)
    if len(cols) < 5:
        return target
    cov = rc.mens_cov(block)
    if cov is None:
        return target
    cur, tgt = current[cols], target[cols]
    if deadband:
        cs = d.section(row)
        score = np.full(len(cols), np.nan)
        if cs is not None:
            at = {int(j): k for k, j in enumerate(cs.cols)}
            score = np.array([cs.score[at[int(j)]] if int(j) in at else np.nan for j in cols])
        horizon = cov * bs.BLOCK
        expected = tc.expected_returns(score, np.sqrt(np.diag(horizon)))
        kept = tc.kkt_deadband(cur, tgt, expected, horizon, np.full(len(cols), bs.COST_BPS_PER_SIDE / 1e4))
        # a name with no score today has nothing to be held on: it leaves whatever the band says
        tgt = np.where(np.isfinite(score), kept, tgt)
    if te:
        tgt = tc.tracking_error_buffer(cur, tgt, cov)
    out = target.copy()
    out[cols] = tgt
    return out


def nco_book(d: Data, row: int) -> Optional[np.ndarray]:
    base = b0_book(d, row)
    if base is None:
        return None
    cols = np.flatnonzero(base)
    if row + 1 < COV_SESSIONS:
        return base
    block = d.ret[row - COV_SESSIONS + 1:row + 1]
    got = rc.leg_weights([str(j) for j in cols if base[j] > 0], [str(j) for j in cols if base[j] < 0],
                         {str(j): block[:, j] for j in cols}, np.nan_to_num(d.spy[row - COV_SESSIONS + 1:row + 1]),
                         {str(j): d.sectors[j] for j in cols if d.sectors[j]}, LEG)
    if got is None:
        return base
    return _vector(len(base), np.array([int(k) for k in got[0]]), np.array(list(got[0].values())))


def path_for(row_id: str, d: Data, start: int, last: int, baseline: Optional[Path_] = None) -> Path_:
    n = d.ret.shape[1]
    monthly = set(range(start, last + 1, bs.BLOCK))
    cohorts = {k: set(range(start + off, last + 1, bs.BLOCK)) for k, off in enumerate(tc.TRANCHE_STARTS)}
    held: Dict[int, np.ndarray] = {k: np.zeros(n) for k in cohorts}
    dtc_days: set = set()

    def decide(t: int, current: np.ndarray, past: np.ndarray) -> Optional[np.ndarray]:
        if row_id in ("T1", "T5"):
            due = [k for k, days in cohorts.items() if t in days]
            changed = False
            for k in due:
                book = buffered(d, t, held[k]) if row_id == "T5" else b0_book(d, t)
                if book is not None:
                    held[k], changed = book, True
            if not changed:
                return None
            target = sum(held.values()) / len(held)
            return apply_buffers(d, t, current, target, True, True) if row_id == "T5" else target
        if t not in monthly:
            return None
        if row_id == "T2":
            return buffered(d, t, current)
        if row_id == "C1":
            return nco_book(d, t)
        base = b0_book(d, t)
        if base is None:
            return None
        if row_id in ("T3", "T4"):
            return apply_buffers(d, t, current, base, row_id == "T4", row_id == "T3")
        if row_id == "R1":
            spread = np.r_[baseline.daily[start + 1:t + 1]] if baseline is not None else past
            scale = cr.spread_vol_scale(spread)
            return base if scale is None else base * scale
        if row_id == "R2":
            return base * 0.5 if d.stressed[t] == 1.0 else base
        if row_id == "A1":
            cs = d.section(t)
            universe = {int(j): float(d.dtc[t, j]) for j in cs.cols if np.isfinite(d.dtc[t, j])}
            if len(universe) >= 20:
                dtc_days.add(t)
            names = {int(j): universe.get(int(j)) for j in np.flatnonzero(base)}
            crowded = crowding.crowded_shorts(names, universe)
            cut = crowding.asymmetric_cut({int(j): float(base[j]) for j in np.flatnonzero(base)}, crowded)
            return _vector(n, np.array(list(cut), dtype=int), np.array(list(cut.values())))
        return base

    out = run_daily(d.ret, start, last, decide)
    out.cut_blocks = len(dtc_days)
    return out


def measures(path: Path_, first_eval: int, n_blocks: int) -> Dict[str, Any]:
    rows = np.arange(first_eval + 1, first_eval + bs.BLOCK * n_blocks + 1)
    daily = path.daily[rows]
    blocks = (1.0 + daily).reshape(n_blocks, bs.BLOCK).prod(axis=1) - 1.0
    equity = np.cumprod(1.0 + daily)
    return {"sharpe": bs.sharpe(blocks), "turnover": float(path.traded[rows].reshape(n_blocks, bs.BLOCK).sum(axis=1).mean()),
            "max_drawdown": float((equity / np.maximum.accumulate(np.r_[1.0, equity])[1:] - 1.0).min()),
            "mean_block_pct": float(blocks.mean()) * 100, "blocks": blocks}


def bootstrap_lower(diff: np.ndarray, block: int = BOOT_BLOCK, draws: int = BOOT_DRAWS, tail: float = LOWER_TAIL, seed: int = BOOT_SEED) -> float:
    """The lower `tail` quantile of the mean of a series under a circular moving-block bootstrap."""
    rng = np.random.default_rng(seed)
    n = len(diff)
    starts = rng.integers(0, n, size=(draws, int(np.ceil(n / block))))
    idx = (starts[:, :, None] + np.arange(block)[None, None, :]).reshape(draws, -1)[:, :n] % n
    return float(np.quantile(diff[idx].mean(axis=1), tail))


def verdicts(table: Dict[str, Dict[int, Dict[str, Any]]], a1_blocks: int) -> Dict[str, Dict[str, Any]]:
    base = table["B0"]
    out: Dict[str, Dict[str, Any]] = {}
    for row_id in ROWS:
        cells = table[row_id]
        mean = {k: float(np.mean([cells[o][k] for o in cells])) for k in ("sharpe", "turnover", "max_drawdown", "mean_block_pct")}
        entry: Dict[str, Any] = dict(mean)
        if row_id != "B0":
            deltas = [cells[o]["sharpe"] - base[o]["sharpe"] for o in cells]
            length = min(len(cells[o]["blocks"]) for o in cells)
            diff = np.mean([cells[o]["blocks"][:length] - base[o]["blocks"][:length] for o in cells], axis=0)
            base_mean = {k: float(np.mean([base[o][k] for o in cells])) for k in ("sharpe", "turnover", "max_drawdown")}
            lower = bootstrap_lower(diff)
            drawdown_ok = mean["max_drawdown"] >= base_mean["max_drawdown"] - 0.01
            entry.update(sharpe_delta=float(np.mean(deltas)), calendars_ahead=int(sum(x > 0 for x in deltas)),
                         turnover_change=mean["turnover"] / base_mean["turnover"] - 1.0, bootstrap_lower=lower,
                         supports=bool(np.mean(deltas) >= 0.10 and sum(x > 0 for x in deltas) >= 7 and drawdown_ok and lower > 0))
            if row_id in TURNOVER_ROWS:
                entry["relief"] = bool(entry["turnover_change"] <= -0.30 and entry["sharpe_delta"] >= -0.02 and drawdown_ok)
            if row_id == "A1" and a1_blocks < A1_MIN_BLOCKS:
                entry.update(supports=False, not_testable=f"days to cover known in only {a1_blocks} blocks on some calendar")
        out[row_id] = entry
    return out


def markdown(result: Dict[str, Any]) -> str:
    lines = ["| Row | Net Sharpe | vs B1 | Calendars ahead | Turnover per 21 sessions | Change | Max drawdown | Supports promotion | Turnover relief |",
             "|---|---|---|---|---|---|---|---|---|"]
    for row_id, e in result["rows"].items():
        if row_id == "B0":
            lines.append(f"| B0 {NAMES[row_id]} | {e['sharpe']:.3f} | | | {e['turnover']:.2f}x | | {e['max_drawdown']:.1%} | | |")
            continue
        relief = "" if "relief" not in e else ("yes" if e["relief"] else "no")
        supports = "not testable" if e.get("not_testable") else ("yes" if e["supports"] else "no")
        lines.append(f"| {row_id} {NAMES[row_id]} | {e['sharpe']:.3f} | {e['sharpe_delta']:+.3f} | {e['calendars_ahead']} of {result['calendars']} | "
                     f"{e['turnover']:.2f}x | {e['turnover_change']:+.0%} | {e['max_drawdown']:.1%} | {supports} | {relief} |")
    return "\n".join(lines) + "\n"


def evaluate(d: Data, offsets: List[int]) -> Dict[str, Any]:
    T = d.ret.shape[0]
    table: Dict[str, Dict[int, Dict[str, Any]]] = {r: {} for r in ROWS}
    starts = {o: calendar_start(d.first_scored, o) for o in offsets}
    n_blocks = min((T - 1 - (s + bs.BLOCK)) // bs.BLOCK for s in starts.values())
    if n_blocks < 6:
        raise RuntimeError("too few evaluation blocks")
    aci_hits, aci_issued, a1_blocks = 0, 0, []
    for o, start in starts.items():
        first_eval, last = start + bs.BLOCK, start + bs.BLOCK * (n_blocks + 1)
        baseline = path_for("B0", d, start, last)
        # the baseline must be the existing simulator's, to the last digit, before any other row is read
        reference = pa_sim.simulate_legs(d.section, d.ret, start, n_blocks)
        mine = measures(baseline, first_eval, n_blocks)
        if not np.allclose(mine["blocks"], reference.block_returns, atol=1e-10):
            raise RuntimeError(f"calendar {o}: the new simulator does not reproduce the existing one for current B1")
        table["B0"][o] = mine
        for row_id in ROWS[1:]:
            path = path_for(row_id, d, start, last, baseline)
            table[row_id][o] = measures(path, first_eval, n_blocks)
            if row_id == "A1":
                a1_blocks.append(path.cut_blocks)
        aci = cr.StandardizedACI()
        series = baseline.daily[start + 1:last + 1]
        for k in range(cr.SPREAD_VOL_SESSIONS, len(series)):
            sigma = cr.trailing_vol(series[:k])
            if sigma:
                aci.update(float(series[k]), 0.0, sigma)
        aci_hits, aci_issued = aci_hits + aci.covered, aci_issued + aci.issued
        print(f"calendar {o} done", flush=True)
    return {"calendars": len(offsets), "blocks": n_blocks, "rows": verdicts(table, min(a1_blocks)),
            "aci": {"target_coverage": 1 - cr.ALPHA_TARGET, "realised_coverage": aci_hits / aci_issued if aci_issued else None, "sessions": aci_issued},
            "per_calendar": {r: {str(o): {k: v for k, v in cell.items() if k != "blocks"} for o, cell in cells.items()} for r, cells in table.items()}}


# -- inputs -----------------------------------------------------------------------------------------------------------------------

def publish_matrix(dates: List[date], tickers: List[str], rows: List[Tuple[str, date, float]], lag_days: int, max_age_days: int = 60) -> np.ndarray:
    """[T, N] short-interest figures as published: a settlement's value from `lag_days` after it until a newer one, or `max_age_days`."""
    out = np.full((len(dates), len(tickers)), np.nan, dtype=np.float32)
    col = {t: j for j, t in enumerate(tickers)}
    ordinal = np.array([x.toordinal() for x in dates])
    for ticker, settled, value in sorted(rows, key=lambda r: r[1]):
        j = col.get(ticker)
        if j is None:
            continue
        known = (settled + timedelta(days=lag_days)).toordinal()
        out[(ordinal >= known) & (ordinal < settled.toordinal() + max_age_days), j] = value
    return out


async def build_extras(out: Path) -> None:
    from shared.db import get_timescale

    z = np.load(out / "inputs.npz")
    dates = [date.fromisoformat(str(x)[:10]) for x in z["dates"]]
    tickers = [str(t) for t in z["tickers"]]
    db = await get_timescale()
    sic = {str(r["ticker"]).upper(): int(r["sic"]) for r in await db.query("SELECT ticker, sic FROM company_profile WHERE sic IS NOT NULL") or []}
    short: List[Tuple[str, date, float]] = []
    for k in range(0, len(tickers), 300):
        short += [(str(r["ticker"]), r["settlement_date"], float(r["days_to_cover"])) for r in await db.query(
            "SELECT ticker, settlement_date, days_to_cover FROM short_interest WHERE ticker = ANY($1::text[]) AND days_to_cover IS NOT NULL",
            tickers[k:k + 300]) or []]
    closes: Dict[str, Dict[date, float]] = {}
    for r in await db.query("SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0",
                            ["SPY", "HYG", "LQD"], dates[0]) or []:
        closes.setdefault(str(r["ticker"]), {})[r["day"]] = float(r["close"])
    series = {t: np.array([closes.get(t, {}).get(x, np.nan) for x in dates]) for t in ("SPY", "HYG", "LQD")}
    if any(np.isfinite(v).mean() < 0.95 for v in series.values()):
        raise RuntimeError("SPY, HYG or LQD closes are missing on too many of the panel's sessions")
    features = er.regime_features(series["SPY"], series["HYG"], series["LQD"])
    stressed = await asyncio.to_thread(er.stressed_online, features)
    with np.errstate(all="ignore"):
        spy = np.r_[np.nan, series["SPY"][1:] / series["SPY"][:-1] - 1.0]
    states = await asyncio.to_thread(cr.market_state, z["close"])
    di = np.array([cr.session_di(states, t) for t in range(len(dates))])
    np.savez_compressed(out / "phase4_extras.npz", spy=spy, stressed=stressed, di=di,
                        sectors=np.array([sector_of(sic.get(t)) for t in tickers]),
                        dtc=publish_matrix(dates, tickers, short, crowding.SHORT_INTEREST_LAG_DAYS))


async def prepare(out: Path) -> None:
    """Both reading stages on ONE event loop: the database pool is cached and belongs to the loop that made it, so a second asyncio.run failed
    with "Event loop is closed" after the 80 MB first stage (the first run, 30 Nov 2026)."""
    if not ((out / "inputs.npz").exists() and (out / "scores_live.pkl").exists()):
        from scripts.research_pa_pb import build_inputs

        await build_inputs(out)
    if not (out / "phase4_extras.npz").exists():
        await build_extras(out)


def load_data(out: Path) -> Data:
    from scripts.research_pa_pb import first_old_row, sections

    z, x = np.load(out / "inputs.npz"), np.load(out / "phase4_extras.npz")
    with open(out / "scores_live.pkl", "rb") as fh:         # written by this run's walk-forward; never a file from elsewhere
        scores = pickle.load(fh)
    return Data(pa_sim.simple_returns(z["close"]), x["spy"], sections(scores, z["borrowable"], True), [str(s) for s in x["sectors"]], x["dtc"],
                x["stressed"], first_old_row(scores))


def synthetic(T: int = 520, N: int = 220, seed: int = 3) -> Data:
    rng = np.random.default_rng(seed)
    market = rng.normal(0.0003, 0.01, T)
    ret = market[:, None] + rng.normal(0, 0.02, (T, N))
    ret[0] = np.nan
    signal = rng.normal(0, 1, N)

    def section(row: int) -> Optional[bs.CrossSection]:
        if row < 260:
            return None
        pred = signal + 0.6 * np.random.default_rng(row // 5).normal(0, 1, N)
        blank = np.full(N, np.nan)
        return bs.CrossSection(np.arange(N), pred, np.ones(N, dtype=bool), np.full(N, -1), blank, blank, blank, blank, blank)

    dtc = np.abs(rng.normal(3, 2, (T, N))).astype(np.float32)
    stressed = (np.arange(T) % 100 < 20).astype(float)
    return Data(ret, market, section, [("Information Technology", "Energy", "Industrials", "Health Care")[j % 4] for j in range(N)], dtc,
                stressed, 260)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="/out")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args()
    if args.selftest:
        print(markdown(evaluate(synthetic(), [0, 5])))
        return
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    asyncio.run(prepare(out))
    data = load_data(out)
    result = evaluate(data, OFFSETS)
    di = np.load(out / "phase4_extras.npz")["di"][data.first_scored:]
    measured = di[np.isfinite(di)]
    result["dissimilarity"] = {"sessions": int(len(measured)), "share_flagged": float((measured > cr.DI_FLAG).mean()) if len(measured) else None,
                               "flag_above": cr.DI_FLAG}
    (out / "phase4_results.json").write_text(json.dumps(result, indent=1))
    (out / "phase4_table.md").write_text(markdown(result))
    print(markdown(result))
    print(json.dumps(result["aci"]))
    print(json.dumps(result["dissimilarity"]))


if __name__ == "__main__":
    main()
