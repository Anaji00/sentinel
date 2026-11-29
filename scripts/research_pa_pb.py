"""Registered tests P-A (forward-price filter) and P-B (entry lag) on the B1 backtest ("Upgrade pre-registrations - 12 Nov", 28 Nov 2026). Read-only
and simulation only: nothing here touches the live model, trader, sizing, caps or execution. One walk-forward of B1's model, then simulations.

Run in its own capped container, never inside a service container, and not between 22:00 and 06:00 UTC (it builds the whole panel):

    MSYS_NO_PATHCONV=1 docker run -d --name sentinel-pa-pb --memory 7g --cpus 8 --network sentinel-network --env-file .env \
        -v <repo>/shared:/app/shared:ro -v <repo>/services:/app/services:ro -v <repo>/scripts:/app/scripts:ro -v <out>:/out \
        -w /app -e PYTHONPATH=/app sentinel-agents-heavy python scripts/research_pa_pb.py --out /out

<out> keeps `inputs.npz`, `scores_live.pkl` (every test date's predictions on the live eligibility rule, with the flag saying which names the old
forward-price filter kept), `results.json`, `tables.md` and `counts.json`. Only the counts (no return or Sharpe) are printed. With the first two present, a second call only re-runs the simulations.
`--selftest` runs on a synthetic market with delisted names and needs no database.
"""
import argparse
import asyncio
import json
import logging
import pickle
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import research_pa_pb_sim as sim  # noqa: E402
from scripts.run_book_strategies import OFFSETS, calendar_start  # noqa: E402
from shared.utils import book_strategies as bs  # noqa: E402
from shared.utils import factor_model as fm  # noqa: E402
from shared.utils.quiet_failures import dropped  # noqa: E402

logger = logging.getLogger("scripts.research_pa_pb")
MODEL = "lgbm_rank"
SPEC = fm.HorizonSpec("monthly_daily", 21, 1, 21, 21, 12)
FEES = {"5.3%": bs.SHORT_FEE_BPS, "2.0%": 2.0 * 100 / 12}
MATERIAL = 0.05
Scores = Dict[int, Tuple[np.ndarray, np.ndarray, np.ndarray]]      # row -> (panel columns, predictions, kept by the old filter)

_BANKRUPTCY_SQL = """
    SELECT primary_entity_id AS ticker, occurred_at FROM signal_event_archive
    WHERE 'form:8-K' = ANY(tags) AND financial_data->'items' ? '1.03' AND occurred_at IS NOT NULL
"""


# ---------------------------------------------------------------- one walk-forward, predictions without the forward-price filter

def live_scores(panel: fm.Panel, feats: Dict[str, np.ndarray], model: str = MODEL, spec: fm.HorizonSpec = SPEC) -> Scores:
    """`factor_model.walk_forward`'s folds and training calls, but each test row is predicted on `score_latest`'s eligibility rule. On every row
    the subset with a finite forward return is checked against what `design` gives the old backtest; a difference stops the run."""
    h = spec.horizon
    nan_ok = model in fm.NAN_OK_MODELS
    target = fm.forward_excess(panel, h)
    T = len(panel.dates)
    train_sampled = list(range(fm.MIN_HISTORY, T - h, spec.train_every))
    sampled = list(range(fm.MIN_HISTORY, T - h, spec.test_every))
    fold_starts = list(range(train_sampled[spec.min_train_dates], T - h, fm.FOLD_DAYS))
    out: Scores = {}
    for k, begin in enumerate(fold_starts):
        end = fold_starts[k + 1] if k + 1 < len(fold_starts) else T - h
        train_rows = [i for i in train_sampled if i + h + spec.embargo <= begin]
        test_rows = [i for i in sampled if begin <= i < end]
        if len(train_rows) < spec.min_train_dates or not test_rows:
            continue
        t0 = time.time()
        est = fm._make(model)
        X, y, _raw, d = fm.design(panel, feats, target, train_rows, nan_ok=nan_ok)
        if len(y) < 1000:
            dropped("scripts.research_pa_pb.thin_fold", f"fold at row {begin}: {len(y)} training rows", logger)
            continue
        fm._fit(model, est, X, y, d)
        del X, y, d
        for i in test_rows:
            hist_ok = fm._eligible(panel, i)
            Xl = fm._cross_section(feats, i, hist_ok, nan_ok)
            ok = hist_ok & fm._complete(Xl)
            if ok.sum() < fm.MIN_NAMES:
                continue
            cols = np.flatnonzero(ok)
            fwd_ok = np.isfinite(target[i, cols])
            Xo, yo, _r, _d, cols_old = fm.design(panel, feats, target, [i], return_cols=True, nan_ok=nan_ok)
            if len(yo) and not (np.array_equal(cols_old, cols[fwd_ok]) and np.array_equal(Xo, Xl[cols][fwd_ok], equal_nan=True)):
                raise RuntimeError(f"row {i}: the filtered subset is not the old backtest's cross-section")
            out[i] = (cols.astype(np.int32), np.asarray(fm._predict(model, est, Xl[cols]), dtype=np.float64), fwd_ok)
        print(f"fold {k + 1}/{len(fold_starts)}: train rows {len(train_rows)}, scored to row {end - 1}, {time.time() - t0:.0f}s", flush=True)
    return out


def sections(scores: Scores, borrowable: np.ndarray, live: bool) -> sim.Section:
    def get(row: int) -> Optional[bs.CrossSection]:
        if row not in scores:
            return None
        cols, pred, fwd_ok = scores[row]
        if not live:
            cols, pred = cols[fwd_ok], pred[fwd_ok]
        n = len(cols)
        if n < fm.MIN_NAMES:
            return None
        blank = np.full(n, np.nan)
        return bs.CrossSection(cols, pred, borrowable[cols], np.full(n, -1), blank, blank, blank, blank, blank)
    return get


def first_old_row(scores: Scores) -> int:
    return min(i for i, (_c, _p, ok) in scores.items() if ok.sum() >= fm.MIN_NAMES)


# ---------------------------------------------------------------- the arms

def analyse(scores: Scores, close: np.ndarray, opens: np.ndarray, borrowable: np.ndarray, bankruptcy: np.ndarray,
            offsets: List[int]) -> dict:
    T = close.shape[0]
    stored = sim.simple_returns(close)
    bridged = sim.bridged_returns(close)
    terminal, performance = sim.classify_terminals(close, bankruptcy)
    ret_perf = sim.with_terminal_loss(bridged, close, performance)
    ret_all = sim.with_terminal_loss(bridged, close, terminal)
    over, intra, no_open = sim.split_day(bridged, close, opens)
    has_bar = np.isfinite(close)
    old, live = sections(scores, borrowable, False), sections(scores, borrowable, True)
    arms = {  # name -> (section, return matrix, lag, at_open)
        "A0_stored": (old, stored, 0, False), "A0": (old, bridged, 0, False), "A1": (live, bridged, 0, False),
        "A2": (live, ret_perf, 0, False), "A3": (live, ret_all, 0, False),
        "E1_old": (old, bridged, 1, True), "E2_old": (old, bridged, 1, False),
        "E1_live": (live, bridged, 1, True), "E2_live": (live, bridged, 1, False),
    }
    comparisons = [("A1", "A0"), ("A2", "A0"), ("A3", "A0"), ("A1", "A0_stored"), ("A2", "A0_stored"), ("A0", "A0_stored"),
                   ("E1_old", "A0"), ("E2_old", "A0"), ("E1_live", "A1"), ("E2_live", "A1")]
    first = first_old_row(scores)
    last = sim.last_print_rows(close)
    loss_cells: Dict[str, np.ndarray] = {}
    for arm, cols in (("A2", performance), ("A3", terminal)):
        cells = np.zeros(close.shape, dtype=bool)
        j = np.flatnonzero(cols & (last < T - 1))
        cells[last[j] + 1, j] = True
        loss_cells[arm] = cells
    fills: Dict[str, Dict[int, Dict[str, float]]] = {a: {} for a in ("A2", "A3", "E1_old", "E1_live")}
    calendars: Dict[int, Tuple[int, int]] = {}
    for off in offsets:
        begin = calendar_start(first, off)
        n_blocks = (T - 1 - (begin + bs.BLOCK)) // bs.BLOCK
        if n_blocks < 6:
            raise RuntimeError(f"calendar {off}: only {n_blocks} blocks")
        calendars[off] = (begin, n_blocks)
    results: Dict[str, dict] = {}
    for fee_name, fee in FEES.items():
        per: Dict[str, Dict[int, dict]] = {a: {} for a in arms}
        detail: Dict[str, Dict[int, dict]] = {a: {} for a in arms}
        for off, (begin, n_blocks) in calendars.items():
            for name, (section, ret, lag, at_open) in arms.items():
                res = sim.simulate_legs(section, ret, begin, n_blocks, lag=lag, at_open=at_open, split=(over, intra) if at_open else None,
                                        has_bar=has_bar, fee_bps=fee, no_open=no_open, loss_cells=loss_cells.get(name))
                if name in fills and fee == bs.SHORT_FEE_BPS:
                    fills[name][off] = {**res.counts, "blocks": n_blocks}
                per[name][off] = sim.measures(res)
                detail[name][off] = {"traded": res.traded, "longs": res.mean_longs, "shorts": res.mean_shorts, "unfilled": res.unfilled,
                                     "blocks": n_blocks}
            # The control must be the stored S0 simulator, number for number.
            want = bs.simulate(bs.S0, old, stored, np.zeros(T), begin, n_blocks, fee_bps=fee).block_returns
            got = sim.simulate_legs(old, stored, begin, n_blocks, fee_bps=fee).block_returns
            if not np.allclose(got, want, rtol=0, atol=1e-12):
                raise RuntimeError(f"calendar {off}: the control does not equal book_strategies.simulate")
            print(f"fee {fee_name} calendar {off}: simulated, control equal", flush=True)      # no result is printed; see counts first
        results[fee_name] = {
            "levels": {a: {k: float(np.mean([per[a][o][k] for o in per[a]])) for k in next(iter(per[a].values()))} for a in arms},
            "per_calendar": per, "detail": detail,
            "paired": {f"{v} - {b}": sim.paired(per[v], per[b]) for v, b in comparisons},
        }
    return {"fees": results, "dropped": drop_report(scores, close, old, live, calendars, terminal, performance, no_open),
            "counts": count_report(fills, borrowable, terminal, performance),
            "calendars": {str(o): {"start_row": s, "blocks": n} for o, (s, n) in calendars.items()},
            "terminal_columns": int(terminal.sum()), "performance_columns": int(performance.sum()),
            "performance_with_8k_103": int((performance & bankruptcy).sum())}


def count_report(fills: Dict[str, Dict[int, Dict[str, float]]], borrowable: np.ndarray, terminal: np.ndarray,
                 performance: np.ndarray) -> dict:
    """Counts only, no returns: which terminal names the short leg can hold, the weight the imposed loss falls on, and how much of E1's trading
    had no usable open. Figures are means over the calendars at the primary fee."""
    def mean(arm: str, value) -> float:
        return float(np.mean([value(c) for c in fills[arm].values()]))

    loss = {arm: {"long_events": mean(arm, lambda c: c["long_events"]), "short_events": mean(arm, lambda c: c["short_events"]),
                  "long_weight_summed": mean(arm, lambda c: c["long_weight"]), "short_weight_summed": mean(arm, lambda c: c["short_weight"]),
                  # the imposed loss times the weight, per 21-session block, in %: what it takes from the long leg and gives the short leg
                  "long_effect_pct_per_block": mean(arm, lambda c: sim.TERMINAL_RETURN * c["long_weight"] / c["blocks"] * 100),
                  "short_effect_pct_per_block": mean(arm, lambda c: -sim.TERMINAL_RETURN * c["short_weight"] / c["blocks"] * 100)}
            for arm in ("A2", "A3")}
    e1 = {}
    for arm in ("E1_old", "E1_live"):
        row: Dict[str, float] = {}
        for kind in sim.TRADE_KINDS + ("all",):
            kinds = sim.TRADE_KINDS if kind == "all" else (kind,)
            row[f"{kind}_notional_per_block"] = mean(arm, lambda c: sum(c[k] for k in kinds) / c["blocks"])
            for suffix in ("_bar_without_open", "_no_bar"):
                row[f"{kind}_share{suffix}"] = mean(arm, lambda c: sum(c[k + suffix] for k in kinds) / max(sum(c[k] for k in kinds), 1e-12))
        e1[arm] = row
    return {"borrowable_columns": int(borrowable.sum()), "terminal_columns": int(terminal.sum()),
            "terminal_borrowable": int((terminal & borrowable).sum()), "performance_columns": int(performance.sum()),
            "performance_borrowable": int((performance & borrowable).sum()), "imposed_loss": loss, "e1_fills": e1}


def drop_report(scores: Scores, close: np.ndarray, old: sim.Section, live: sim.Section, calendars: Dict[int, Tuple[int, int]],
                terminal: np.ndarray, performance: np.ndarray, no_open: np.ndarray) -> dict:
    """What the old filter removed on the calendars' rebalance rows, and what the live book did with those names."""
    last = sim.last_print_rows(close)
    rows = sorted({begin + bs.BLOCK * k for begin, n in calendars.values() for k in range(n + 1)} & set(scores))
    classes = ("terminal_performance", "terminal_other", "hole")
    count = {c: {"dropped": 0, "in_long": 0, "in_short": 0, "names": set()} for c in classes}
    live_names = long_picks = short_picks = old_missing = entries = entries_without_open = 0
    for row in rows:
        cs = live(row)
        if cs is None:
            continue
        kept = old(row)
        old_missing += kept is None
        old_cols = kept.cols if kept is not None else scores[row][0][scores[row][2]]
        lo, sh = bs.select_book(bs.S0, cs)
        longs, shorts = set(cs.cols[lo].tolist()), set(cs.cols[sh].tolist())
        live_names += len(cs.cols)
        long_picks += len(longs)
        short_picks += len(shorts)
        if row + 1 < close.shape[0]:
            picks = np.array(sorted(longs | shorts), dtype=int)
            entries += len(picks)
            entries_without_open += int(no_open[row + 1, picks].sum())
        for c, cols in sim.dropped_names(cs.cols, old_cols, row, SPEC.horizon, terminal, performance, last).items():
            count[c]["dropped"] += len(cols)
            count[c]["in_long"] += len(cols & longs)
            count[c]["in_short"] += len(cols & shorts)
            count[c]["names"] |= cols
    return {"rebalance_rows": len(rows), "live_name_rows": live_names, "long_pick_rows": long_picks, "short_pick_rows": short_picks,
            "rows_with_no_old_cross_section": old_missing, "picks_for_next_day": entries, "picks_without_usable_next_open": entries_without_open,
            "classes": {c: {**{k: v for k, v in x.items() if k != "names"}, "distinct_names": len(x["names"])} for c, x in count.items()}}


# ---------------------------------------------------------------- tables

def markdown(out: dict) -> str:
    keys = [("sharpe", "Total"), ("long_sharpe", "Long leg"), ("short_sharpe", "Short leg")]
    means = [("mean_pct", "Total"), ("long_mean_pct", "Long leg"), ("short_mean_pct", "Short leg")]
    lines: List[str] = []
    for fee, res in out["fees"].items():
        lines += [f"### Short fee {fee} a year", "", "Levels, mean over the calendars (net Sharpe; mean net return per 21 sessions, %):", "",
                  "| Arm | Sharpe | Long Sharpe | Short Sharpe | Net % | Long % | Short % |", "|---|---|---|---|---|---|---|"]
        for arm, v in res["levels"].items():
            lines.append(f"| {arm} | " + " | ".join(f"{v[k]:.3f}" for k, _ in keys) + " | " + " | ".join(f"{v[k]:+.3f}" for k, _ in means) + " |")
        lines += ["", "Paired differences, mean over the calendars:", "",
                  "| Comparison | Sharpe diff (range; calendars below 0) | Long Sharpe diff | Short Sharpe diff | Net % diff | Long % diff | Short % diff |",
                  "|---|---|---|---|---|---|---|"]
        for name, p in res["paired"].items():
            t = p["sharpe"]
            lines.append(f"| {name} | {t['mean']:+.3f} ({t['min']:+.3f} to {t['max']:+.3f}; {t['below_zero']} of {t['calendars']}) | "
                         f"{p['long_sharpe']['mean']:+.3f} | {p['short_sharpe']['mean']:+.3f} | " +
                         " | ".join(f"{p[k]['mean']:+.3f}" for k, _ in means) + " |")
        offs = list(next(iter(res["paired"].values()))["sharpe"]["per_calendar"])
        lines += ["", "Total net-Sharpe difference by calendar:", "", "| Comparison | " + " | ".join(offs) + " |", "|---" * (len(offs) + 1) + "|"]
        for name, p in res["paired"].items():
            lines.append(f"| {name} | " + " | ".join(f"{p['sharpe']['per_calendar'][o]:+.3f}" for o in offs) + " |")
        for key, label in (("long_sharpe", "Long-leg"), ("short_sharpe", "Short-leg")):
            lines += ["", f"{label} Sharpe difference by calendar:", "", "| Comparison | " + " | ".join(offs) + " |", "|---" * (len(offs) + 1) + "|"]
            for name, p in res["paired"].items():
                lines.append(f"| {name} | " + " | ".join(f"{p[key]['per_calendar'][o]:+.3f}" for o in offs) + " |")
        lines.append("")
    return "\n".join(lines)


def verdict(out: dict) -> Dict[str, dict]:
    paired = out["fees"]["5.3%"]["paired"]
    names = {"P-A A1": "A1 - A0", "P-A A2": "A2 - A0", "P-B E1": "E1_old - A0", "P-B E2": "E2_old - A0"}
    return {k: {"mean_diff": paired[v]["sharpe"]["mean"], "material": bool(abs(paired[v]["sharpe"]["mean"]) >= MATERIAL)} for k, v in names.items()}


# ---------------------------------------------------------------- selftest

def synthetic() -> Tuple[fm.Panel, np.ndarray]:
    rng = np.random.default_rng(11)
    T, N = 760, 90
    close = 60 * np.exp(np.cumsum(rng.normal(0.0002, 0.018, (T, N)), axis=0))
    close[:, 0] = 100 * np.exp(np.cumsum(rng.normal(0.0003, 0.006, T)))
    opens = close * np.exp(rng.normal(0, 0.004, (T, N)))
    for j, end in zip(range(1, 13), range(560, 740, 15)):          # delisted names, some after a collapse
        close[end:, j] = np.nan
        if j % 2:
            close[end - 20:end, j] *= np.linspace(1.0, 0.3, 20)
    close[600:603, 20] = np.nan                                     # a short hole
    opens[~np.isfinite(close)] = np.nan
    close32 = close.astype(np.float32)
    panel = fm.Panel([date(2020, 1, 1) + timedelta(days=i) for i in range(T)], ["SPY"] + [f"T{i}" for i in range(1, N)], close32,
                     close32.copy(), np.where(np.isfinite(close32), 1e7, np.nan).astype(np.float32),
                     {"borrowable": rng.random(N) < 0.8, "open": opens.astype(np.float32)})
    return panel, opens


def selftest() -> None:
    panel, _ = synthetic()
    close = panel.close
    opens = panel.extra["open"]
    borrowable = panel.extra["borrowable"]
    feats = fm.features(panel)
    scores = live_scores(panel, feats)
    # 1. The old cross-section's predictions equal the unchanged walk_forward's.
    preds: list = []
    fm.walk_forward(panel, MODEL, spec=SPEC, feats=feats, collect_preds=preds)
    assert len(preds) > 100
    for i, cols, pred, _raw in preds:
        c, p, ok = scores[i]
        assert np.array_equal(c[ok], cols) and np.allclose(p[ok], pred, atol=1e-6), i
    assert any((~ok).any() for _c, _p, ok in scores.values()), "no name was dropped by the filter"
    # 2. Lag 0 equals book_strategies.simulate, and the legs add up to the day.
    stored, bridged = sim.simple_returns(close), sim.bridged_returns(close)
    old, live = sections(scores, borrowable, False), sections(scores, borrowable, True)
    begin = calendar_start(first_old_row(scores), 0)
    n_blocks = (close.shape[0] - 1 - (begin + bs.BLOCK)) // bs.BLOCK
    a = sim.simulate_legs(old, stored, begin, n_blocks)
    b = bs.simulate(bs.S0, old, stored, np.zeros(close.shape[0]), begin, n_blocks)
    assert np.allclose(a.block_returns, b.block_returns, rtol=0, atol=1e-12)
    assert np.allclose(a.long_blocks + a.short_blocks, a.block_returns, atol=0.01)
    # 3. With the open set equal to the close, a trade at the next open is a trade at the next close.
    has_bar = np.isfinite(close)
    over, intra, _ = sim.split_day(bridged, close, close.astype(np.float64))
    e1 = sim.simulate_legs(live, bridged, begin, n_blocks, lag=1, at_open=True, split=(over, intra), has_bar=has_bar)
    e2 = sim.simulate_legs(live, bridged, begin, n_blocks, lag=1, has_bar=has_bar)
    assert np.allclose(e1.block_returns, e2.block_returns, atol=1e-12)
    over, intra, _ = sim.split_day(bridged, close, opens)
    ok = np.isfinite(bridged)
    assert np.allclose(((1 + over) * (1 + intra) - 1)[ok], bridged[ok], atol=1e-10)
    # 4. Holes, terminals and the terminal loss.
    assert np.isfinite(bridged[603, 20]) and np.isnan(stored[603, 20]) and np.isclose(bridged[603, 20], close[603, 20] / close[599, 20] - 1)
    terminal, perf = sim.classify_terminals(close, np.zeros(close.shape[1], dtype=bool))
    assert terminal[1:13].all() and terminal.sum() == 12 and perf[1] and sim.classify_terminals(close, terminal)[1][1:13].all()
    lost = sim.with_terminal_loss(bridged, close, perf)
    assert lost[560, 1] == sim.TERMINAL_RETURN and np.isnan(bridged[560, 1])
    got = sim.lagged_target(np.array([0.0, 0.1, 0.1, -0.1]), np.array([0.2, 0.3, -0.2, 0.0]), np.zeros(4, dtype=bool))
    assert np.array_equal(got, np.array([0.0, 0.1, 0.0, 0.0])), got
    out = analyse(scores, close, opens, borrowable, np.zeros(close.shape[1], dtype=bool), [0, 7])
    json.dumps(out)
    assert sum(c["dropped"] for c in out["dropped"]["classes"].values()) > 0
    print(markdown(out))
    print(json.dumps(out["dropped"]))
    # 5. The counts: entry, exit and resize add up to the traded notional, a missing open is seen, and counting changes no return.
    no_open_all = has_bar.copy()
    over, intra, _ = sim.split_day(bridged, close, np.full(close.shape, np.nan))
    plain = sim.simulate_legs(live, bridged, begin, n_blocks, lag=1, at_open=True, split=(over, intra), has_bar=has_bar)
    seen = sim.simulate_legs(live, bridged, begin, n_blocks, lag=1, at_open=True, split=(over, intra), has_bar=has_bar,
                             no_open=no_open_all, loss_cells=~has_bar)
    assert np.array_equal(plain.block_returns, seen.block_returns)
    total = sum(seen.counts[k] for k in sim.TRADE_KINDS)
    assert np.isclose(total / n_blocks, seen.traded, rtol=1e-9)
    assert np.isclose(sum(seen.counts[k + "_bar_without_open"] + seen.counts[k + "_no_bar"] for k in sim.TRADE_KINDS), total, rtol=1e-9)
    parts = sim.trade_parts(np.array([0.1, 0.1, -0.1, 0.0]), np.array([0.3, -0.2, 0.0, 0.0]))
    assert np.allclose(parts["entry"], [0, 0.2, 0, 0]) and np.allclose(parts["exit"], [0, 0.1, 0.1, 0]) and np.allclose(parts["resize"], [0.2, 0, 0, 0])
    print(json.dumps(out["counts"]))
    print("selftest ok")


# ---------------------------------------------------------------- real run

def _day(value: "datetime | str") -> date:
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value.date()


async def build_inputs(out: Path) -> None:
    from services.agents.factor_engine import FactorEngine
    from shared.db import get_redis, get_timescale

    db, redis = await get_timescale(), await get_redis()
    panel = await FactorEngine(db, redis)._panel()
    if panel is None:
        raise RuntimeError("no panel")
    panel = fm.tradable_subset(panel)
    if panel.extra.get("borrowable") is None:
        raise RuntimeError("no borrowable list: S0 cannot reproduce B1")
    print(f"panel {len(panel.dates)} x {len(panel.tickers)}, last date {panel.dates[-1]}", flush=True)
    last = sim.last_print_rows(panel.close)
    column = {t: j for j, t in enumerate(panel.tickers)}
    bankruptcy = np.zeros(len(panel.tickers), dtype=bool)
    filings = await db.query(_BANKRUPTCY_SQL)
    if not filings:
        raise RuntimeError("no 8-K Item 1.03 rows read: the registered classification cannot be applied")
    for r in filings:
        j = column.get(str(r["ticker"] or "").upper())
        if j is None or last[j] < 0:
            continue
        gap = (_day(r["occurred_at"]) - panel.dates[last[j]]).days
        bankruptcy[j] |= -sim.BANKRUPTCY_DAYS_BEFORE <= gap <= sim.BANKRUPTCY_DAYS_AFTER
    feats = fm.features(panel)
    print("features built", flush=True)
    scores = await asyncio.to_thread(live_scores, panel, feats)
    np.savez_compressed(out / "inputs.npz", dates=np.array([str(d) for d in panel.dates]), tickers=np.array(panel.tickers),
                        close=panel.close, opens=panel.extra["open"], borrowable=np.asarray(panel.extra["borrowable"], dtype=bool),
                        bankruptcy=bankruptcy)
    with open(out / "scores_live.pkl", "wb") as fh:
        pickle.dump(scores, fh)


def run(out: Path, offsets: List[int]) -> None:
    z = np.load(out / "inputs.npz")
    with open(out / "scores_live.pkl", "rb") as fh:         # written by build_inputs above; never a file from elsewhere
        scores: Scores = pickle.load(fh)
    res = analyse(scores, z["close"], z["opens"], z["borrowable"], z["bankruptcy"], offsets)
    res["meta"] = {"model": MODEL, "rows": int(z["close"].shape[0]), "names": int(z["close"].shape[1]), "first_date": str(z["dates"][0]),
                   "last_date": str(z["dates"][-1]), "scored_rows": len(scores), "first_scored_date": str(z["dates"][first_old_row(scores)])}
    res["reading"] = verdict(res)
    (out / "results.json").write_text(json.dumps(res, indent=1))
    (out / "tables.md").write_text(markdown(res))
    head = {"meta": res["meta"], "counts": res["counts"], "dropped": res["dropped"],
            "performance_with_8k_103": res["performance_with_8k_103"]}
    (out / "counts.json").write_text(json.dumps(head, indent=1))
    print(json.dumps(head, indent=1))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/out")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args()
    if args.selftest:
        selftest()
        return
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    if not ((out / "inputs.npz").exists() and (out / "scores_live.pkl").exists()):
        asyncio.run(build_inputs(out))
    run(out, OFFSETS)


if __name__ == "__main__":
    main()
