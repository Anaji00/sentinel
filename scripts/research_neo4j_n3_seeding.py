"""N3 replay (registered 22 Nov 2026 in reports/Upgrade pre-registrations - 12 Nov.md). Read-only.

    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-factor-model python - < scripts/research_neo4j_n3_seeding.py

Would seeding discovery from graph structure across instrument labels feed it pairs that replicate better than random pairs?
"""
import asyncio
import hashlib
import json

import numpy as np
import pandas as pd
from scipy import stats

from shared.db import get_neo4j, get_timescale
from shared.utils.equities import asset_class
from shared.utils.residual_corr import is_market_beta_pair

PRED = "MEMBER_OF|CUSTOMER_OF|SUPPLIER_TO|COMPETES_WITH|SYMPATHY_MOVER|COMMODITY_EXPOSURE|FX_EXPOSURE_TO|OPERATES_IN|RELATED_TO"
SAMPLE = 300
BATCH = 20
SEED = 20261122


def gate(a, b):
    a, b = (a or "").upper(), (b or "").upper()
    return bool(a and b and a != b and len(a) <= 10 and len(b) <= 10 and asset_class(a) and asset_class(b) and not is_market_beta_pair(a, b))


def bh(p):
    p = np.asarray(p, dtype=float)
    n = len(p)
    order = np.argsort(p)
    q = np.empty(n)
    prev = 1.0
    for rank, i in zip(range(n, 0, -1), order[::-1]):
        prev = min(prev, p[i] * n / rank)
        q[i] = prev
    return q


async def main() -> None:
    rng = np.random.default_rng(SEED)
    neo = await get_neo4j()
    db = await get_timescale()

    before = await neo.query(f"MATCH (a:Entity)-[r:{PRED}]->(b:Entity) RETURN toUpper(coalesce(a.name, a.id)) AS s, toUpper(coalesce(b.name, b.id)) AS t")
    before_pairs = {tuple(sorted((r["s"], r["t"]))) for r in before if gate(r["s"], r["t"])}
    lab = "Company|Index|Commodity|CryptoAsset"
    after = await neo.query(f"MATCH (a:{lab})-[r:{PRED}]->(b:{lab}) RETURN DISTINCT toUpper(a.name) AS s, toUpper(b.name) AS t")
    after_pairs = {tuple(sorted((r["s"], r["t"]))) for r in after if gate(r["s"], r["t"])}
    print("before: raw", len(before), "after gates", len(before_pairs), "| after: raw", len(after), "after gates", len(after_pairs))
    new_pairs = sorted(after_pairs - before_pairs, key=lambda p: hashlib.sha1("|".join(p).encode()).hexdigest())

    tickers_all = sorted({t for p in after_pairs for t in p})
    # prices: last ~400 calendar days, in batches
    frames = []
    cand = new_pairs[:SAMPLE * 3]
    need = sorted({t for p in cand for t in p} | set(tickers_all[:0]))
    pool = sorted({t for t in tickers_all if asset_class(t) == "equity"} or set(tickers_all))
    need = sorted(set(need) | set(pool[:700]) | {"SPY"})
    for i in range(0, len(need), BATCH):
        rows = await db.query("SELECT ticker AS t, day AS d, close AS c FROM daily_bars WHERE ticker = ANY($1) AND day >= (CURRENT_DATE - 420)", need[i:i + BATCH])
        if rows:
            frames.append(pd.DataFrame(rows))
        await asyncio.sleep(0.4)
    px = pd.concat(frames)
    px["d"] = pd.to_datetime(px["d"])
    px = px.pivot_table(index="d", columns="t", values="c").sort_index()
    ret = px.pct_change(fill_method=None)
    idx = ret["SPY"].dropna().index[-250:]
    ret = ret.loc[idx]
    disc, hold = ret.iloc[:150], ret.iloc[150:]
    print("sessions", len(idx), "tickers with bars", ret.shape[1])

    def run(pairs):
        out = []
        for a, b in pairs:
            if a not in ret.columns or b not in ret.columns:
                continue
            x, y = disc[[a, b]].dropna().T.values
            if len(x) < 120:
                continue
            r, p = stats.pearsonr(x, y)
            hx = hold[[a, b]].dropna()
            if len(hx) < 60:
                continue
            r2, p2 = stats.pearsonr(hx[a], hx[b])
            out.append((a, b, r, p, r2, p2))
        df = pd.DataFrame(out, columns=["a", "b", "r", "p", "r2", "p2"])
        if df.empty:
            return df, 0, 0, None
        df["q"] = bh(df["p"].values)
        passed = df[(df["r"].abs() >= 0.65) & (df["q"] < 0.05)]
        surv = passed[(passed["r2"].abs() >= 0.20) & (passed["p2"] <= 0.05) & (np.sign(passed["r"]) == np.sign(passed["r2"]))]
        return df, len(passed), len(surv), (len(surv) / len(passed) if len(passed) else None)

    struct_sample = [p for p in new_pairs if p[0] in ret.columns and p[1] in ret.columns][:SAMPLE]
    cols = [c for c in ret.columns if c != "SPY" and asset_class(c)]
    seen = set(after_pairs)
    rand = []
    while len(rand) < SAMPLE:
        a, b = rng.choice(cols, 2, replace=False)
        p = tuple(sorted((a, b)))
        if p in seen or is_market_beta_pair(*p):
            continue
        seen.add(p)
        rand.append(p)
    d1, n1, s1, r1 = run(struct_sample)
    d2, n2, s2, r2 = run(rand)
    out = {
        "pairs_before_gate": len(before), "pairs_before_after_gates": len(before_pairs),
        "pairs_after_gates": len(after_pairs), "new_pairs": len(new_pairs),
        "structural_sample_tested": len(d1), "structural_discovery_pass": n1, "structural_survive": s1, "structural_survival_rate": r1,
        "random_sample_tested": len(d2), "random_discovery_pass": n2, "random_survive": s2, "random_survival_rate": r2,
        "structural_mean_abs_r": float(d1["r"].abs().mean()) if len(d1) else None,
        "random_mean_abs_r": float(d2["r"].abs().mean()) if len(d2) else None,
    }
    out["VERDICT"] = bool(n1 >= 20 and r1 is not None and r1 >= 0.58 and (r2 is None or r1 - r2 >= 0.10 or n2 == 0 and r1 >= 0.58))
    out["NOT_JUDGED"] = n1 < 20
    print(json.dumps(out, indent=1, default=str))
    await neo.close()


asyncio.run(main())
