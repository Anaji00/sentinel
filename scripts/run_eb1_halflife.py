"""Registered tests EB-1 and HL-1 (reports/Frontier pre-registrations - 28 Nov.md). Read-only; writes one JSON file to --out.
Heavy: it re-reads the reaction study's archive. Run it in a container of its own with several GB of memory (not inside a live service),
outside 22:00-06:00 UTC, with no other heavy job. It has not yet been run against the real archive.

--smoke measures only --limit instruments and prints counts: no score, curve or return is printed or written."""
from __future__ import annotations

import argparse
import asyncio
import bisect
import collections
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from services.agents import signal_engine as se  # noqa: E402
from shared.db import get_redis, get_timescale  # noqa: E402
from shared.utils import hier_bayes as hb  # noqa: E402
from shared.utils import hier_tree as ht  # noqa: E402
from shared.utils import research_core as rc  # noqa: E402
from shared.utils.reaction_study import (COST_BPS_EQUITY, HORIZONS, SIZE_BENCHMARKS, measure, scaled_horizon_stats,  # noqa: E402
                                         size_benchmark, trailing_dollar_volume)
from shared.utils.signal_families import PRICE_DIRECTED, episodes  # noqa: E402

BAND = {etf: name for (_, etf), name in zip(SIZE_BENCHMARKS, ("large", "mid", "small", "micro"))}
CURVE_DAYS = (1, 2, 3, 5, 10, 15, 20)
_SPY_SQL = "SELECT day, close FROM daily_bars WHERE ticker = 'SPY' AND close > 0 ORDER BY day"


def horizon_days(h: timedelta) -> int:
    return max(1, round(h.total_seconds() / 86400))


async def load(limit: int):
    """(rows for EB-1, curve points for HL-1, counts). A row is (horizon name, key, entry session date, aligned net return)."""
    db, redis = await get_timescale(), await get_redis()
    eng = se.SignalEngine(db, redis)
    spy_rows = await db.query(_SPY_SQL)
    spy_days = [r["day"] if isinstance(r["day"], date) else date.fromisoformat(str(r["day"])[:10]) for r in spy_rows]
    spy_close = [float(r["close"]) for r in spy_rows]
    now = datetime.now(timezone.utc)
    since = now - timedelta(days=se.STUDY_LOOKBACK_DAYS)
    obs = await eng._load_observations(since, now)
    obs += await eng._load_observations(now - timedelta(days=se.HISTORY_LOOKBACK_DAYS), since, se.DEEP_HISTORY_TYPES, step_days=30)
    by_inst = collections.defaultdict(list)
    for e in await asyncio.to_thread(episodes, obs):
        by_inst[e.instrument].append(e)
    daily_since = min([since] + [e.known_at for es in by_inst.values() for e in es]) - timedelta(days=7)
    intraday_since = since - timedelta(days=1)
    size_bench = {"SPY": se.merge_daily(await eng._daily_series("SPY", daily_since), await eng._series("SPY", intraday_since, study=True))}
    for _f, etf in SIZE_BENCHMARKS:
        if etf not in size_bench:
            size_bench[etf] = se.merge_daily(await eng._daily_series(etf, daily_since), await eng._series(etf, intraday_since, study=True))
    wanted = sorted(i for i, es in by_inst.items() if not i.endswith("=F") and any(e.family not in PRICE_DIRECTED for e in es))
    if limit:
        wanted = wanted[:limit]
    daily = {name: h for name, h in HORIZONS.items() if h >= timedelta(days=1)}
    cost = COST_BPS_EQUITY / 1e4
    rows, curves, counts = [], collections.defaultdict(lambda: collections.defaultdict(list)), collections.Counter()
    for done, inst in enumerate(wanted, 1):
        eps = by_inst[inst]
        first = min(e.known_at for e in eps)
        series = se.merge_daily(await eng._daily_series(inst, min(since, first) - timedelta(days=7)),
                                await eng._series(inst, intraday_since, study=True))
        if series is None:
            counts["no_series"] += 1
            continue
        dv = await eng._dollar_volume(inst, min(since, first) - timedelta(days=40))
        marks = [e.known_at.timestamp() for e in eps]
        bands = {}
        for e in eps:
            etf = size_benchmark(trailing_dollar_volume(dv, e.known_at.timestamp()))
            bench = size_bench.get(etf) or size_bench["SPY"]
            day = e.known_at.date()
            regime = rc.vol_regime(spy_close[: bisect.bisect_left(spy_days, day)][-300:])
            bands[id(e)] = (bench, (rc.domain_of(e.family), e.family, BAND.get(etf, etf), regime), day)
        for name, h in daily.items():
            stats = scaled_horizon_stats(series, h, marks)
            for e in eps:
                bench, key, day = bands[id(e)]
                if key[3] is None:
                    counts["no_regime"] += 1
                    continue
                m = measure(e, h, series, bench, stats)
                if m is not None:
                    rows.append((name, key, day, m.abnormal * m.direction - cost))
        for u in CURVE_DAYS:
            h = timedelta(days=u)
            stats = scaled_horizon_stats(series, h, marks)
            for e in eps:
                bench, _key, day = bands[id(e)]
                m = measure(e, h, series, bench, stats)
                if m is not None:
                    curves[(e.family, u)][day].append(m.abnormal * m.direction)
        if done % 500 == 0:
            print(f"  {done}/{len(wanted)} instruments", flush=True)
    counts.update(instruments=len(wanted), rows=len(rows))
    return rows, curves, dict(counts), {name: horizon_days(h) for name, h in daily.items()}


def _sessions(units, calendar):
    return [calendar[d] for d, _ in units]


def eb1(rows, lengths) -> dict:
    """The walk-forward of the registration, per horizon."""
    calendar = {d: i for i, d in enumerate(sorted({r[2] for r in rows}))}
    out = {}
    for name, length in lengths.items():
        cells = collections.defaultdict(lambda: collections.defaultdict(list))
        for hname, key, day, value in rows:
            if hname == name:
                cells[key][day].append(value)
        units = {k: sorted((d, sum(v) / len(v)) for d, v in by.items()) for k, by in cells.items()}
        if not units:
            continue
        first = min(u[0][0] for u in units.values())
        last = max(u[-1][0] for u in units.values())
        sessions_overlap = max(0, round(length * 5 / 7) - 1)
        per_calendar, coverage = [], []
        for shift in range(8):
            start = first + timedelta(weeks=104 + shift)
            scores = collections.defaultdict(lambda: {"log": [], "se": [], "n": []})
            inside = total = 0
            while start < last:
                end = start + timedelta(weeks=13)
                train = {k: [x for x in u if x[0] + timedelta(days=length) < start] for k, u in units.items()}
                train = {k: u for k, u in train.items() if u}
                test = {k: [x for x in u if start <= x[0] < end] for k, u in units.items()}
                test = {k: u for k, u in test.items() if len(u) >= 5}
                start = end
                if not train or not test:
                    continue
                fit = {k: ht.Cell([v for _, v in u], _sessions(u, calendar)) for k, u in train.items()}
                truth = {k: ht.Cell([v for _, v in u], _sessions(u, calendar)) for k, u in test.items()}
                try:
                    posts, taus = ht.shrink_tree(fit, overlap=sessions_overlap, wanted=list(test))
                    sampling = ht.leaf_estimates(truth, sessions_overlap)
                except ValueError:
                    continue
                tree = {p.key: p for p in posts}
                leaves = {k: (m, v) for k, (m, v, _, _) in ht.leaf_estimates(fit, sessions_overlap).items()}
                parents = {k: _parent(leaves, taus, k) for k in test}
                three = {(p.key[0], p.key[2]): p for p in hb.shrink(
                    _by_family_band(train, name), cost=0.0, min_cell_n=5)}
                for k, u in test.items():
                    actual, noise = sampling[k][0], sampling[k][1]
                    raw = leaves.get(k, (0.0, None))
                    raw_var = raw[1] if raw[1] is not None else tree[k].sd ** 2
                    h3 = three.get((k[1], k[2]))
                    predictions = {"T": (tree[k].mean, tree[k].sd ** 2), "R": (raw[0], raw_var),
                                   "H": (h3.post_mean, h3.post_sd ** 2) if h3 else (0.0, tree[k].sd ** 2), "P": parents[k]}
                    for method, (mean, var) in predictions.items():
                        scores[method]["log"].append(rc.gaussian_log_score(actual, mean, var + noise))
                        scores[method]["se"].append((actual - mean) ** 2)
                        scores[method]["n"].append(len(u))
                    half = 1.6449 * (tree[k].sd ** 2 + noise) ** 0.5
                    inside, total = inside + (abs(actual - tree[k].mean) <= half), total + 1
            if total:
                per_calendar.append({m: {"log": sum(s["log"]) / len(s["log"]),
                                         "wse": sum(e * n for e, n in zip(s["se"], s["n"])) / sum(s["n"])} for m, s in scores.items()})
                coverage.append(inside / total)
        out[name] = {**rc.eb_verdict(per_calendar, coverage), "per_calendar": per_calendar} if per_calendar else {"pass": False, "calendars": 0}
    return out


def _parent(leaves, taus, key):
    """The tree's posterior for the cell's parent (domain, family, band), as the (P) method."""
    sm = ht.smooth(leaves, taus, [key[:3] + ("__none__",)])[key[:3] + ("__none__",)]
    return sm[0], max(sm[1] - taus[3], 1e-12)                # an unseen child has parent variance + tau4


def _by_family_band(train, horizon):
    pooled = collections.defaultdict(lambda: collections.defaultdict(list))
    for (_domain, family, band, _regime), u in train.items():
        for d, v in u:
            pooled[(family, horizon, band)][d].append(v)
    return {k: [sum(v) / len(v) for _, v in sorted(by.items())] for k, by in pooled.items()}


def hl1(curves) -> dict:
    out = {}
    for family in sorted({f for f, _ in curves}):
        by_u = [{d: sum(v) / len(v) for d, v in curves.get((family, u), {}).items()} for u in CURVE_DAYS]
        if any(not h for h in by_u):
            continue
        sessions = len(set().union(*by_u))
        if sessions < 100:
            out[family] = {"sessions": sessions, "half_life": None, "why": "under 100 entry sessions"}
            continue
        curve, var, lower = rc.bootstrap_curve(by_u)
        fit = rc.fit_half_life(CURVE_DAYS, curve, var)
        out[family] = {"sessions": sessions, "curve": [round(float(x), 5) for x in curve], "lower95_last": round(lower, 5),
                       "fit": fit, "half_life": rc.reportable_half_life(fit, sessions, lower)}
    return out


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/tmp/eb1.json")
    ap.add_argument("--smoke", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    if args.smoke and not args.limit:
        args.limit = 40
    rows, curves, counts, lengths = await load(args.limit if args.smoke else 0)
    if args.smoke:
        cells = {(r[0], r[1]) for r in rows}
        print(json.dumps({"counts": counts, "horizons": lengths, "cells": len(cells),
                          "regimes": dict(collections.Counter(r[1][3] for r in rows)),
                          "domains": dict(collections.Counter(r[1][0] for r in rows))}))
        return
    result = {"counts": counts, "eb1": await asyncio.to_thread(eb1, rows, lengths), "hl1": await asyncio.to_thread(hl1, curves)}
    Path(args.out).write_text(json.dumps(result, indent=1, default=str), encoding="utf-8")
    print(json.dumps({"counts": counts, "eb1": {k: {x: v[x] for x in v if x != "per_calendar"} for k, v in result["eb1"].items()},
                      "half_lives": {k: v["half_life"] for k, v in result["hl1"].items()}}, default=str))


if __name__ == "__main__":
    asyncio.run(main())
