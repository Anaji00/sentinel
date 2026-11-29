"""Pure pieces of the registered tests P-A and P-B ("Upgrade pre-registrations - 12 Nov", registered 28 Nov 2026): bridged returns, terminal
classification, the split of a day into overnight and intraday, a copy of `book_strategies.simulate` for B1 that can trade one row later (at that row's
open or close) and reports the long and short legs, and the paired summaries. No I/O; `shared/` is imported and not changed.
"""
from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, List, Optional, Sequence, Set, Tuple

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.utils import book_strategies as bs  # noqa: E402

MAX_BRIDGE = 21              # sessions without a bar that a return is still carried across
TERMINAL_MIN_AGE = 10        # a last bar at least this many sessions before the panel's end is terminal, not late data
PERF_MIN_PRICE = 3.0
PERF_PEAK_SHARE = 0.5
PERF_PEAK_WINDOW = 252
BANKRUPTCY_DAYS_BEFORE = 365
BANKRUPTCY_DAYS_AFTER = 60
TERMINAL_RETURN = -0.30
Section = Callable[[int], Optional[bs.CrossSection]]


def simple_returns(close: np.ndarray) -> np.ndarray:
    """The stored S0 convention (`run_book_strategies`): close over the row before, NaN where either is missing."""
    with np.errstate(all="ignore"):
        return np.vstack([np.full((1, close.shape[1]), np.nan), close[1:] / close[:-1] - 1.0]).astype(np.float64)


def bridged_returns(close: np.ndarray, max_bridge: int = MAX_BRIDGE) -> np.ndarray:
    """As `simple_returns`, and after a hole of at most `max_bridge` rows the first bar carries the move from the last print."""
    out = simple_returns(close)
    for j in range(close.shape[1]):
        have = np.flatnonzero(np.isfinite(close[:, j]))
        gap = np.diff(have) - 1
        for k in np.flatnonzero((gap > 0) & (gap <= max_bridge)):
            a, b = have[k], have[k + 1]
            out[b, j] = float(close[b, j]) / float(close[a, j]) - 1.0
    return out


def last_print_rows(close: np.ndarray) -> np.ndarray:
    """Per column, the last row with a bar; -1 for a column with none."""
    have = np.isfinite(close)
    return np.where(have.any(axis=0), close.shape[0] - 1 - np.argmax(have[::-1], axis=0), -1)


def classify_terminals(close: np.ndarray, bankruptcy: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
    """(terminal, performance) per column. `bankruptcy` is True where an 8-K Item 1.03 sits in the registered window around the last print."""
    T, N = close.shape
    last = last_print_rows(close)
    terminal = (last >= 0) & (last <= T - 1 - TERMINAL_MIN_AGE)
    performance = np.zeros(N, dtype=bool)
    for j in np.flatnonzero(terminal):
        px = float(close[last[j], j])
        peak = float(np.nanmax(close[max(0, last[j] - PERF_PEAK_WINDOW + 1): last[j] + 1, j]))
        performance[j] = bool(bankruptcy[j]) or px < PERF_MIN_PRICE or px < PERF_PEAK_SHARE * peak
    return terminal, performance


def with_terminal_loss(ret: np.ndarray, close: np.ndarray, cols: np.ndarray, loss: float = TERMINAL_RETURN) -> np.ndarray:
    """A copy of `ret` in which each column of `cols` (bool) earns `loss` on the first row after its last print."""
    out = ret.copy()
    last = last_print_rows(close)
    for j in np.flatnonzero(cols):
        if 0 <= last[j] < ret.shape[0] - 1:
            out[last[j] + 1, j] = loss
    return out


def split_day(ret: np.ndarray, close: np.ndarray, opens: np.ndarray) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """(overnight, intraday, no_open) with (1 + overnight)(1 + intraday) = 1 + ret. Where a bar has no usable open the whole move is intraday, so a
    trade "at the open" is made at the previous close. A day with no return has neither part."""
    usable = np.isfinite(opens) & (opens > 0) & np.isfinite(close)
    have = np.isfinite(ret)
    with np.errstate(all="ignore"):
        intraday = np.where(have & usable, close.astype(np.float64) / opens - 1.0, np.where(have, ret, 0.0))
        overnight = np.where(have, (1.0 + np.nan_to_num(ret)) / (1.0 + intraday) - 1.0, 0.0)
    return overnight, intraday, np.isfinite(close) & ~usable


def lagged_target(current: np.ndarray, target: np.ndarray, has_bar: np.ndarray) -> np.ndarray:
    """A name with no bar on the execution day: not entered; a held one keeps its weight if the new target is on the same side, and is otherwise
    closed at its last print."""
    out = target.copy()
    absent = ~has_bar
    same = absent & (current != 0) & (target != 0) & (np.sign(current) == np.sign(target))
    out[same] = current[same]
    out[absent & ~same] = 0.0
    return out


@dataclass
class LegResult:
    block_returns: np.ndarray
    long_blocks: np.ndarray          # the long leg's daily contributions summed within each block
    short_blocks: np.ndarray
    traded: float                    # traded notional per block as a multiple of NAV
    mean_longs: float
    mean_shorts: float
    unfilled: int                    # targets changed because the name had no bar on the execution day
    counts: Dict[str, float]         # diagnostics over the evaluation rows; they feed nothing in the simulation


TRADE_KINDS = ("entry", "exit", "resize")
FILL_KEYS = tuple(f"{kind}{suffix}" for kind in TRADE_KINDS for suffix in ("", "_bar_without_open", "_no_bar"))
LOSS_KEYS = ("long_events", "long_weight", "short_events", "short_weight")


def trade_parts(current: np.ndarray, target: np.ndarray) -> Dict[str, np.ndarray]:
    """Per-name traded weight split into entry, exit and resize. A change of side is an exit and an entry."""
    same = (current * target) > 0
    return {"entry": np.where(same, 0.0, np.abs(target)), "exit": np.where(same, 0.0, np.abs(current)),
            "resize": np.where(same, np.abs(target - current), 0.0)}


def _earn(pos: np.ndarray, r: np.ndarray) -> Tuple[float, float]:
    """Moves `pos` by one return vector in place; returns the (long, short) profit."""
    pnl = pos * r
    long_pnl, short_pnl = float(pnl[pos > 0].sum()), float(pnl[pos < 0].sum())
    pos += pnl
    return long_pnl, short_pnl


def simulate_legs(section: Section, ret: np.ndarray, start: int, n_blocks: int, lag: int = 0, at_open: bool = False,
                  split: Optional[Tuple[np.ndarray, np.ndarray]] = None, has_bar: Optional[np.ndarray] = None,
                  cost_bps: float = bs.COST_BPS_PER_SIDE, fee_bps: float = bs.SHORT_FEE_BPS,
                  no_open: Optional[np.ndarray] = None, loss_cells: Optional[np.ndarray] = None) -> LegResult:
    """`book_strategies.simulate` for S0, with the same loop, costs, fee and block cut. Decision rows are start + 21 k; the trade is made `lag` rows
    later, at that row's close, or at its open (`at_open`, which needs `split` = (overnight, intraday)). With lag 0 it equals `bs.simulate`."""
    if at_open and (split is None or lag < 1):
        raise ValueError("a trade at the open needs the overnight / intraday split and a lag of at least one row")
    if lag and has_bar is None:
        raise ValueError("a lagged trade needs the bar mask")
    N = ret.shape[1]
    first_eval = start + bs.BLOCK
    last = first_eval + bs.BLOCK * n_blocks
    due = {row + lag: row for row in range(start, last + 1, bs.BLOCK) if row + lag <= last}
    clean = np.nan_to_num(ret, nan=0.0)
    pos = np.zeros(N)
    nav = 1.0
    fee_day = fee_bps / 1e4 / bs.BLOCK
    daily = np.zeros(last + 1)
    legs = np.zeros((last + 1, 2))
    traded = np.zeros(last + 1)
    longs: List[int] = []
    shorts: List[int] = []
    unfilled = 0
    counts: Dict[str, float] = {k: 0.0 for k in FILL_KEYS + LOSS_KEYS}
    for t in range(start, last + 1):
        nav0 = nav
        long_pnl = short_pnl = fee = 0.0
        if loss_cells is not None and t > first_eval:        # weights held into a day on which the arm imposes the terminal loss
            held = pos[loss_cells[t]] / nav0
            for side, w in (("long", held[held > 0]), ("short", -held[held < 0])):
                counts[f"{side}_events"] += len(w)
                counts[f"{side}_weight"] += float(w.sum())
        if t > start:
            fee = fee_day * float(-pos[pos < 0].sum())
            long_pnl, short_pnl = _earn(pos, split[0][t] if at_open else clean[t])
            nav += long_pnl + short_pnl - fee            # the fee comes off before the book is sized, as in bs.simulate
        cs = section(due[t]) if t in due else None
        long_cost = short_cost = 0.0
        if cs is not None:
            cap = nav
            current = pos / cap
            target = np.zeros(N)
            target[cs.cols] = bs.strategy_book(bs.S0, cs)
            if lag:
                filled = lagged_target(current, target, has_bar[t])
                unfilled += int((filled != target).sum())
                target = filled
            if at_open and no_open is not None and t > first_eval:
                for kind, w in trade_parts(current, target).items():
                    dollars = w * cap / nav0
                    counts[kind] += float(dollars.sum())
                    counts[f"{kind}_bar_without_open"] += float(dollars[no_open[t]].sum())
                    counts[f"{kind}_no_bar"] += float(dollars[~has_bar[t]].sum())
            long_trade = float(np.abs(np.maximum(target, 0) - np.maximum(current, 0)).sum()) * cap
            short_trade = float(np.abs(np.minimum(target, 0) - np.minimum(current, 0)).sum()) * cap
            pos = target * cap
            long_cost, short_cost = cost_bps / 1e4 * long_trade, cost_bps / 1e4 * short_trade
            nav -= long_cost + short_cost
            traded[t] = (long_trade + short_trade) / nav0
            if t > first_eval:
                longs.append(int((target > 0).sum()))
                shorts.append(int((target < 0).sum()))
        if at_open and t > start:
            long_day, short_day = _earn(pos, split[1][t])
            long_pnl, short_pnl = long_pnl + long_day, short_pnl + short_day
            nav += long_day + short_day
        daily[t] = nav / nav0 - 1.0
        legs[t] = (long_pnl - long_cost) / nav0, (short_pnl - short_cost - fee) / nav0
    rows = np.arange(first_eval + 1, last + 1)
    shape = (n_blocks, bs.BLOCK)
    return LegResult((1.0 + daily[rows]).reshape(shape).prod(axis=1) - 1.0, legs[rows, 0].reshape(shape).sum(axis=1),
                     legs[rows, 1].reshape(shape).sum(axis=1), float(traded[rows].reshape(shape).sum(axis=1).mean()),
                     float(np.mean(longs)) if longs else 0.0, float(np.mean(shorts)) if shorts else 0.0, unfilled, counts)


def measures(res: LegResult) -> Dict[str, float]:
    return {"sharpe": bs.sharpe(res.block_returns), "long_sharpe": bs.sharpe(res.long_blocks), "short_sharpe": bs.sharpe(res.short_blocks),
            "mean_pct": float(res.block_returns.mean()) * 100, "long_mean_pct": float(res.long_blocks.mean()) * 100,
            "short_mean_pct": float(res.short_blocks.mean()) * 100}


def paired(variant: Dict[int, Dict[str, float]], base: Dict[int, Dict[str, float]]) -> Dict[str, dict]:
    """Per measure: variant minus base on each calendar both have, with the mean, range and number below zero."""
    offs: Sequence[int] = [o for o in base if o in variant]
    out: Dict[str, dict] = {}
    for key in next(iter(base.values())):
        d = [variant[o][key] - base[o][key] for o in offs]
        out[key] = {"mean": float(np.mean(d)), "min": float(min(d)), "max": float(max(d)), "below_zero": int(sum(x < 0 for x in d)),
                    "calendars": len(d), "per_calendar": {str(o): float(x) for o, x in zip(offs, d)}}
    return out


def dropped_names(live_cols: np.ndarray, old_cols: np.ndarray, row: int, horizon: int, terminal: np.ndarray, performance: np.ndarray,
                  last: np.ndarray) -> Dict[str, Set[int]]:
    """The names the old forward-price filter removed on `row`, split into those whose bars end before row + horizon (performance or other terminal)
    and the rest, which have a later bar but none on that day."""
    out: Dict[str, Set[int]] = {"terminal_performance": set(), "terminal_other": set(), "hole": set()}
    for j in np.setdiff1d(live_cols, old_cols):
        if terminal[j] and last[j] < row + horizon:
            out["terminal_performance" if performance[j] else "terminal_other"].add(int(j))
        else:
            out["hole"].add(int(j))
    return out


__all__ = ["LegResult", "MAX_BRIDGE", "TERMINAL_RETURN", "bridged_returns", "classify_terminals", "dropped_names", "lagged_target",
           "last_print_rows", "measures", "paired", "simple_returns", "simulate_legs", "split_day", "with_terminal_loss"]
