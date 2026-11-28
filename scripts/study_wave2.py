"""Wave 2 offline tests W6, W7, W8 (registered 27 Nov 2026 in reports/Upgrade pre-registrations - 12 Nov.md). Read-only, batched with
pauses (Postgres runs under 1.5 GiB). Reads nothing dated 18 Nov or later. Nothing live uses any result.

    docker cp scripts/study_wave2.py sentinel-factor-model:/tmp/w2.py
    docker cp scripts/study_score_selection.py sentinel-factor-model:/tmp/study_score_selection.py
    docker exec -w /app -e PYTHONPATH=/app:/tmp sentinel-factor-model python /tmp/w2.py w7|w8|w6
"""
import asyncio
import bisect
import collections
import json
import math
import random
import sys
from datetime import date, timedelta

import numpy as np

import study_score_selection as sss
from shared.db import get_timescale
from shared.utils import expected_move as em
from shared.utils import score_selection as ss
from shared.utils.reaction_study import benjamini_hochberg

STOP = date(2026, 11, 18)
PAUSE = 0.25
SEED = 20261127


def family(title, cells, unit, positive=False):
    """cells: (name, horizon, series {day: value}). BH within the family; a pass needs q <= 0.10 and both halves (and > 0 if asked)."""
    tested = [(n, h, s, ss.series_test(s, h)) for n, h, s in cells if len(s) >= 10]
    tested = [c for c in tested if c[3]]
    qs = benjamini_hochberg([c[3]["p"] for c in tested])
    print(f"\n### {title}\n\n| cell | h | days | mean ({unit}) | t | q | both halves | pass |\n|---|---|---|---|---|---|---|---|")
    for (n, h, _s, r), q in zip(tested, qs):
        ok = q <= 0.10 and r["halves"] and (r["mean"] > 0 or not positive)
        print(f"| {n} | {h} | {r['days']} | {r['mean']:+.3f} | {r['t']:+.2f} | {q:.3f} | {'yes' if r['halves'] else 'no'} | {'**PASS**' if ok else 'fail'} |")


# ---- W7 -------------------------------------------------------------------------------------------------------------------------------

async def w7(db):
    print("## W7 insider routine against opportunistic (filed 1 Jan 2023 to 16 Oct 2026)")
    rows = await db.query(
        "SELECT upper(ticker) AS t, filed, code, bool_or(insider_class = 'opportunistic') AS opp FROM insider_transactions "
        "WHERE code IN ('P','S') AND coalesce(planned, false) = false AND insider_class IN ('routine','opportunistic') "
        "AND filed >= DATE '2023-01-01' AND filed <= DATE '2026-10-16' AND ticker IS NOT NULL GROUP BY 1, 2, 3")
    base = [r["ticker"] for r in await db.query("SELECT ticker FROM daily_bars WHERE day = DATE '2023-01-03' ORDER BY ticker")]
    sample = random.Random(SEED).sample(base, min(500, len(base)))
    names = sorted({r["t"] for r in rows} | set(sample) | {"SPY"})
    sessions = [r["day"] for r in await db.query("SELECT day FROM daily_bars WHERE ticker = 'SPY' AND day >= DATE '2022-06-01' ORDER BY day")]
    pos = {d: i for i, d in enumerate(sessions)}
    idx = {t: i for i, t in enumerate(names)}
    close = np.full((len(names), len(sessions)), np.nan)
    volume = np.full_like(close, np.nan)
    for k in range(0, len(names), 100):
        for r in await db.query("SELECT ticker, day, close, volume FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= DATE '2022-06-01' AND close > 0",
                                names[k:k + 100]) or []:
            j = pos.get(r["day"])
            if j is not None:
                close[idx[r["ticker"]], j] = float(r["close"])
                volume[idx[r["ticker"]], j] = float(r["volume"] or 0)
        await asyncio.sleep(PAUSE)
    rets = np.full_like(close, np.nan)
    rets[:, 1:] = close[:, 1:] / close[:, :-1] - 1.0
    spy = idx["SPY"]

    def abnormal(r, i, h):
        """Beta-adjusted h-session return from the close of session i, in percent; None when not eligible or no bar."""
        if i < 21 or i + h >= len(sessions) or not (close[r, i - 1] >= 5.0) or not math.isfinite(close[r, i]) or not math.isfinite(close[r, i + h]):
            return None
        dv = close[r, i - 20:i] * volume[r, i - 20:i]
        if np.isfinite(dv).sum() < 10 or np.nanmean(dv) < 5e6:
            return None
        lo = max(0, i - ss.BETA_LOOKBACK + 1)
        mm = ss.market_model(rets[r, lo:i + 1].tolist(), rets[spy, lo:i + 1].tolist())
        if not mm:
            return None
        return ((close[r, i + h] / close[r, i] - 1.0) - mm[0] * (close[spy, i + h] / close[spy, i] - 1.0)) * 100.0

    control = {}

    def control_mean(i, h):
        if (i, h) not in control:
            vals = [v for v in (abnormal(idx[t], i, h) for t in sample) if v is not None]
            control[(i, h)] = sum(vals) / len(vals) if len(vals) >= 100 else None
        return control[(i, h)]

    for h in (5, 20):
        data = []                      # (day index, side, opp, signed excess)
        for r in rows:
            i = bisect.bisect_right(sessions, r["filed"])          # the first session AFTER the filed date
            if i >= len(sessions) or sessions[i] >= STOP:
                continue
            a = abnormal(idx[r["t"]], i, h)
            c = control_mean(i, h)
            if a is None or c is None:
                continue
            sign = 1.0 if r["code"] == "P" else -1.0
            data.append((i, r["code"], bool(r["opp"]), sign * (a - c)))
        counts = collections.Counter((s, o) for _, s, o, _ in data)
        print(f"\nh={h}: units {len(data)} (buys routine {counts[('P', False)]}, buys opportunistic {counts[('P', True)]}, "
              f"sales routine {counts[('S', False)]}, sales opportunistic {counts[('S', True)]})")
        cells_a, cells_b = [], []
        for label, sides in (("buys", ("P",)), ("sales", ("S",)), ("pooled", ("P", "S"))):
            op = [(i, v) for i, s, o, v in data if s in sides and o]
            ro = [(i, v) for i, s, o, v in data if s in sides and not o]
            cells_a.append((f"opportunistic minus routine, {label}", h, ss.daily_spread(op, ro)))
            if label != "pooled":
                cells_b.append((f"opportunistic {label} alone", h, ss.daily_means(op)))
        family(f"Family A, h={h} (cells judged within this horizon's three; see note)", cells_a, "pp", positive=True)
        family(f"Family B, h={h}", cells_b, "pp")
        w7.keep.extend([("A", c) for c in cells_a] + [("B", c) for c in cells_b])
    family("Family A, REGISTERED: all 6 cells together", [c for f, c in w7.keep if f == "A"], "pp", positive=True)
    family("Family B, REGISTERED: all 4 cells together", [c for f, c in w7.keep if f == "B"], "pp")


w7.keep = []


# ---- shared rows for W8 and W6 ------------------------------------------------------------------------------------------------------

async def event_rows(db, sessions, idx):
    """{(ticker row, entry index): {type: max score}} plus the two calendar facts per key, from events before 18 Nov."""
    units = collections.defaultdict(dict)
    due, surprise = set(), {}
    start = sss.FIRST
    while start < STOP:
        end = min(STOP, start + timedelta(days=7))
        for r in await db.query(sss.EVENTS_SQL, start, end) or []:
            row = idx.get(r["t"])
            i = None if row is None else ss.entry_index(sessions, r["d"], bool(r["early"]))
            if i is None:
                continue
            k = (row, i)
            units[k][r["type"]] = max(units[k].get(r["type"], 0.0), float(r["s"]))
        for r in await db.query(
                "SELECT type, upper(primary_entity_id) AS t, (occurred_at AT TIME ZONE 'America/New_York')::date AS d, "
                "(occurred_at AT TIME ZONE 'America/New_York')::time < TIME '15:45' AS early, financial_data->>'earnings_report_date' AS rd, "
                "(financial_data->>'eps_surprise_pct')::float AS s FROM events WHERE source = 'finnhub_earnings' "
                "AND occurred_at >= $1::date AND occurred_at < $2::date", start, end) or []:
            row = idx.get(r["t"])
            i = None if row is None else ss.entry_index(sessions, r["d"], bool(r["early"]))
            if i is None:
                continue
            if r["type"] == "earnings_surprise" and r["s"] is not None:
                surprise[(row, i)] = max(surprise.get((row, i), 0.0), abs(float(r["s"])))
            elif r["type"] == "earnings_report" and r["rd"]:
                try:
                    rd = date.fromisoformat(r["rd"])
                except ValueError:
                    continue
                j = bisect.bisect_left(sessions, rd)
                if j in (i, i + 1):
                    due.add((row, i))
        start = end
        await asyncio.sleep(PAUSE)
    return units, due, surprise


async def market(db):
    sessions, names, idx, close, volume = await sss.load_market(db)
    rets = np.full_like(close, np.nan)
    rets[:, 1:] = close[:, 1:] / close[:, :-1] - 1.0
    cache = {}
    return sessions, idx, close, volume, rets, lambda i: sss.day_panel(i, close, volume, rets, idx["SPY"], cache)


# ---- W8 -------------------------------------------------------------------------------------------------------------------------------

async def w8(db):
    print("## W8 market_anomaly over 20 sessions")
    sss.HORIZONS = (20,)
    sessions, idx, close, volume, rets, panel = await market(db)
    units, _, _ = await event_rows(db, sessions, idx)
    rows = []
    for (r, i), types in units.items():
        if "market_anomaly" not in types:
            continue
        p = panel(i)["h"].get(20)
        if p and r in p["vals"]:
            rows.append((i, types["market_anomaly"], np.array(p["vals"][r]) - p["all"]))
    days = sorted({x[0] for x in rows})
    print(f"rows {len(rows)} on {len(days)} entry days ({sessions[days[0]]} to {sessions[days[-1]]})" if days else "no rows with a 20-session outcome")
    if not days:
        return
    pct = ss.midrank_percentiles([x[1] for x in rows])
    thirds = [ss.third(v) for v in pct]
    cells = []
    for label, mi in (("excess own-units move", 0), ("excess signed return, pp", 2)):
        cells.append((f"all rows, {label}", 20, ss.daily_means([(x[0], float(x[2][mi])) for x in rows])))
        top = [(x[0], float(x[2][mi])) for x, t in zip(rows, thirds) if t == 2]
        bot = [(x[0], float(x[2][mi])) for x, t in zip(rows, thirds) if t == 0]
        cells.append((f"top minus bottom third, {label}", 20, ss.daily_spread(top, bot)))
    family("W8 (one family of 4)", cells, "own units or pp")


# ---- W6 -------------------------------------------------------------------------------------------------------------------------------

async def w6(db):
    import lightgbm as lgb

    print("## W6 expected abnormal move, offline")
    sss.HORIZONS = (1, 5)
    sessions, idx, close, volume, rets, panel = await market(db)
    units, due, surprise = await event_rows(db, sessions, idx)
    types = sorted({t for v in units.values() for t in v})
    day_cells = []
    results = {}
    frozen = {}
    for h in (1, 5):
        D, X, y, raw_excess, cur = [], [], [], [], []
        day_mean_log = {}
        for (r, i), tv in sorted(units.items(), key=lambda kv: (kv[0][1], kv[0][0])):
            pn = panel(i)
            p = pn["h"].get(h)
            if not p or r not in p["vals"]:
                continue
            if i not in day_mean_log:
                day_mean_log[i] = float(np.mean([math.log(0.05 + v[0]) for v in p["vals"].values()]))
            beta, sd, adv = pn["stats"][r]
            a5 = np.abs(rets[r, i - 4:i + 1])
            a60 = np.abs(rets[r, max(0, i - 59):i + 1])
            ratio = float(np.nanmean(a5) / np.nanmean(a60)) if np.nanmean(a60) > 0 else 1.0
            prior = volume[r, max(0, i - 21):i - 1]
            vrel = float(volume[r, i - 1] / np.nanmean(prior)) if np.nanmean(prior) > 0 else 1.0
            base = [1.0 if (r, i) in due else 0.0, math.log1p(surprise.get((r, i), 0.0)), math.log(sd), ratio if math.isfinite(ratio) else 1.0]
            more = [math.log(adv), math.log1p(vrel) if math.isfinite(vrel) else math.log(2.0), float(len(tv))]
            more += [1.0 if t in tv else 0.0 for t in types] + [tv.get(t, 0.0) for t in types]
            D.append(i)
            X.append(base + more)
            y.append(math.log(0.05 + p["vals"][r][0]) - day_mean_log[i])
            # "matched": against stocks in the same volatility and dollar-volume cell, which removes the own-units denominator effect
            raw_excess.append(p["vals"][r][0] - (p["matched"][r][0] if "matched" in sys.argv else p["all"][0]))
            cur.append(max(tv.values()))
        D = np.array(D)
        X = np.array(X, dtype=float)
        y = np.array(y)
        raw_excess = np.array(raw_excess)
        cur = np.array(cur)
        if "freeze" in sys.argv:            # registration G-AB: the baseline fitted once on every row before 18 Nov, then never refitted
            w, mu, fsd, ym = em.ridge_fit(X[:, :4], y)
            frozen[str(h)] = {"features": ["report_due", "log1p_abs_surprise", "log_resid_sd", "vol_5d_over_60d"], "weights": w.tolist(),
                              "means": mu.tolist(), "sds": fsd.tolist(), "intercept": ym, "rows": int(len(y)),
                              "first_entry": str(sessions[int(D.min())]), "last_entry": str(sessions[int(D.max())])}
            continue
        days = sorted(set(D.tolist()))
        preds = {m: np.full(len(D), np.nan) for m in ("B0", "M1", "M2")}
        for train, test in em.walk_forward(days, h):
            tr, te = np.isin(D, train), np.isin(D, test)
            preds["B0"][te] = em.ridge_predict(em.ridge_fit(X[tr][:, :4], y[tr]), X[te][:, :4])
            preds["M1"][te] = em.ridge_predict(em.ridge_fit(X[tr], y[tr]), X[te])
            booster = lgb.train({"objective": "regression", "max_depth": 3, "num_leaves": 8, "learning_rate": 0.03, "min_data_in_leaf": 200,
                                 "verbosity": -1, "seed": SEED, "num_threads": 2, "deterministic": True}, lgb.Dataset(X[tr], y[tr]), num_boost_round=150)
            preds["M2"][te] = booster.predict(X[te])
        mask = np.isfinite(preds["B0"])
        d = D[mask].tolist()
        top = {m: em.top_k_daily(d, preds[m][mask], raw_excess[mask]) for m in preds}
        top["current score"] = em.top_k_daily(d, cur[mask], raw_excess[mask])
        top["random (all candidates)"] = em.top_k_daily(d, np.zeros(mask.sum()), raw_excess[mask], k=10 ** 9)
        per_day = collections.Counter(d)
        print(f"\nh={h}: rows {len(D)}, tested rows {int(mask.sum())} on {len(per_day)} days; candidates a day median {int(np.median(list(per_day.values())))}; features {X.shape[1]}")
        print("| ranking | top-50 mean excess own-units move (day mean) | mean daily rank correlation with the move |")
        print("|---|---|---|")
        from scipy.stats import spearmanr
        for name, series in top.items():
            score = preds.get(name)
            score = cur if name == "current score" else score
            rhos = []
            if score is not None:
                for day in per_day:
                    sel = mask & (D == day)
                    if sel.sum() > 30 and np.std(score[sel]) > 0:
                        rhos.append(spearmanr(score[sel], raw_excess[sel]).correlation)
            print(f"| {name} | {np.mean(list(series.values())):+.4f} | {'n/a' if not rhos else format(float(np.mean(rhos)), '+.4f')} |")
        for m in ("M1", "M2"):
            day_cells.append((f"{m} minus B0, top-50", h, em.paired(top[m], top["B0"])))
        results[h] = {name: (float(np.mean(list(s.values())))) for name, s in top.items()}
        extra = [(f"B0 minus random, h={h}", h, em.paired(top["B0"], top["random (all candidates)"])),
                 (f"B0 minus current score, h={h}", h, em.paired(top["B0"], top["current score"]))]
        family(f"Not registered, information: the calendar baseline against random and against today's score, h={h}", extra, "own units")
    if frozen:
        print("FROZEN " + json.dumps(frozen))
        return
    family("W6 REGISTERED: model minus B0, 4 cells", day_cells, "own units", positive=True)


async def main():
    db = await get_timescale()
    which = sys.argv[1] if len(sys.argv) > 1 else "w7"
    await {"w7": w7, "w8": w8, "w6": w6}[which](db)


if __name__ == "__main__":
    asyncio.run(main())
