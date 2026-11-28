"""N1 replay (registered 22 Nov 2026 in reports/Upgrade pre-registrations - 12 Nov.md). Read-only.

    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-api_gateway python - < scripts/research_neo4j_n1_macro.py

Do commodity-exposed companies in the graph move the expected way the day after a 2% commodity move more often than random same-sector companies?
"""
import asyncio
import json
import math

import numpy as np
import pandas as pd

from shared.db import get_neo4j, get_timescale

COMMODITIES = ["CL=F", "BZ=F", "NG=F", "GC=F", "SI=F", "HG=F", "ZC=F", "ZW=F", "KC=F", "SB=F"]
MOVE = 0.02
BATCH = 20
DRAWS = 500
START = "2015-06-01"
SEED = 20261122


async def load_closes(db, tickers, table="daily_bars", col="ticker", day="day", close="close", extra=""):
    frames = []
    for i in range(0, len(tickers), BATCH):
        chunk = tickers[i:i + BATCH]
        rows = await db.query(
            f"SELECT {col} AS t, {day} AS d, {close} AS c FROM {table} WHERE {col} = ANY($1) AND {day} >= $2 {extra}",
            chunk, pd.Timestamp(START).date())
        if rows:
            frames.append(pd.DataFrame(rows))
        await asyncio.sleep(0.4)
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames)
    df["d"] = pd.to_datetime(df["d"])
    return df.pivot_table(index="d", columns="t", values="c").sort_index()


def abnormal_next_day(close: pd.DataFrame, spy_ret: pd.Series) -> pd.DataFrame:
    """Next-session return minus 126-session beta (known at t) times SPY's next-session return; row t holds the return from t to t+1."""
    ret = close.pct_change()
    out = {}
    for tkr in ret.columns:
        r = ret[tkr]
        beta = r.rolling(126, min_periods=100).cov(spy_ret) / spy_ret.rolling(126, min_periods=100).var()
        beta = beta.clip(0, 3)
        ab = r - beta.shift(1) * spy_ret
        out[tkr] = ab.shift(-1)
    return pd.DataFrame(out)


async def main() -> None:
    rng = np.random.default_rng(SEED)
    neo = await get_neo4j()
    db = await get_timescale()

    edges = await neo.query(
        "MATCH (a:Company)-[r:POSITIVE_EXPOSURE_TO|INVERSE_EXPOSURE_TO]->(c:Commodity) WHERE c.name IN $cs AND coalesce(r.confidence,0) >= 0.55 "
        "RETURN a.name AS a, c.name AS c, type(r) AS t", {"cs": COMMODITIES})
    sector_rows = await neo.query("MATCH (a:Company)-[:OPERATES_IN]->(s:Sector) RETURN a.name AS a, s.name AS s")
    sector = {}
    for r in sector_rows:
        sector.setdefault(r["a"], r["s"])
    print("exposure edges", len(edges), "companies with a sector", len(sector))

    exposed = sorted({e["a"] for e in edges})
    sectors_needed = {sector[a] for a in exposed if a in sector}
    pool = sorted({a for a, s in sector.items() if s in sectors_needed})
    tickers = sorted(set(pool) | set(exposed) | {"SPY"})
    print("tickers to load", len(tickers))

    close = await load_closes(db, tickers)
    spy = close["SPY"]
    spy_ret = spy.pct_change()
    keep = [t for t in close.columns if t != "SPY" and close[t].notna().sum() >= 400]
    ab = abnormal_next_day(close[keep + ["SPY"]].drop(columns=["SPY"]), spy_ret)
    print("companies with >=400 sessions", len(keep))

    cprices = {}
    for c in COMMODITIES:
        rows = await db.query("SELECT day AS d, value AS v FROM commodity_prices WHERE series=$1 AND day >= $2 ORDER BY day", c, pd.Timestamp(START).date())
        s = pd.Series({pd.Timestamp(r["d"]): r["v"] for r in rows}).sort_index()
        if len(s) >= 1000:
            cprices[c] = s.pct_change()
    print("commodities with >=1000 sessions", sorted(cprices))

    by_c = {}
    for e in edges:
        if e["a"] in keep:
            by_c.setdefault(e["c"], []).append((e["a"], 1 if e["t"] == "POSITIVE_EXPOSURE_TO" else -1))
    members_by_sector = {}
    for t in keep:
        if t in sector:
            members_by_sector.setdefault(sector[t], []).append(t)

    per_date = {}
    units = 0
    by_com = {}
    mag_g, mag_c = [], []
    for c, ret in cprices.items():
        pairs = [(a, s) for a, s in by_c.get(c, []) if a in sector]
        if not pairs:
            continue
        ev = ret[ret.abs() >= MOVE].dropna()
        for d, mv in ev.items():
            if d not in ab.index:
                continue
            row = ab.loc[d]
            sign_c = 1 if mv > 0 else -1
            g_hits, c_hits, g_mag, c_mag = [], [], [], []
            for a, s in pairs:
                x = row.get(a)
                if x is None or not np.isfinite(x):
                    continue
                g_hits.append(1.0 if np.sign(x) == s * sign_c else 0.0)
                g_mag.append(abs(x))
                cands = members_by_sector.get(sector[a], [])
                vals = row.reindex(cands).to_numpy(dtype=float)
                vals = vals[np.isfinite(vals)]
                if len(vals) < 5:
                    g_hits.pop(); g_mag.pop()
                    continue
                idx = rng.integers(0, len(vals), size=DRAWS)
                c_hits.append(float(np.mean(np.sign(vals[idx]) == s * sign_c)))
                c_mag.append(float(np.mean(np.abs(vals))))
            if len(g_hits) < 3:
                continue
            ex = float(np.mean(g_hits) - np.mean(c_hits))
            per_date.setdefault(d, []).append(ex)
            by_com.setdefault(c, []).append(ex)
            mag_g.append(np.mean(g_mag)); mag_c.append(np.mean(c_mag))
            units += 1

    dates = sorted(per_date)
    ex_d = np.array([np.mean(per_date[d]) for d in dates])

    def stat(a):
        if len(a) < 3:
            return None, None
        m = float(a.mean())
        t = m / (a.std(ddof=1) / math.sqrt(len(a))) if a.std(ddof=1) > 0 else float("nan")
        return m, t

    half = len(dates) // 2
    out = {
        "units": units, "dates": len(dates),
        "overall": stat(ex_d), "first_half": stat(ex_d[:half]), "second_half": stat(ex_d[half:]),
        "since_2026_09_19": stat(np.array([np.mean(per_date[d]) for d in dates if d >= pd.Timestamp("2026-09-19")])),
        "n_dates_since_2026_09_19": sum(1 for d in dates if d >= pd.Timestamp("2026-09-19")),
        "abs_return_ratio_graph_over_control": float(np.mean(mag_g) / np.mean(mag_c)) if mag_c else None,
        "by_commodity": {c: [len(v), round(float(np.mean(v)), 4)] for c, v in by_com.items()},
    }
    m, t = out["overall"]
    h1, h2 = out["first_half"][0], out["second_half"][0]
    out["VERDICT"] = bool(units >= 300 and m is not None and m >= 0.02 and t is not None and t >= 2 and h1 is not None and h2 is not None and h1 > 0 and h2 > 0)
    print(json.dumps(out, indent=1, default=str))
    await neo.close()


asyncio.run(main())
