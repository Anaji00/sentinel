"""N2 replay (registered 22 Nov 2026 in reports/Upgrade pre-registrations - 12 Nov.md). Read-only.

    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-factor-model python - < scripts/research_neo4j_n2_centrality.py

Do graded alerts about well-connected companies grade better? Centrality is the point-in-time count of the ticker's non-position edges.
"""
import asyncio
import json
import math

import numpy as np
import pandas as pd

from shared.db import get_neo4j, get_timescale

SEED = 20261122
BOOT = 2000


async def main() -> None:
    rng = np.random.default_rng(SEED)
    db = await get_timescale()
    neo = await get_neo4j()
    rows = await db.query(
        "SELECT ticker, occurred_at, agent_name, outcome_correct, excess_beta, direction FROM agent_predictions "
        "WHERE resolved_at IS NOT NULL AND excess_beta IS NOT NULL AND outcome_correct IS NOT NULL")
    df = pd.DataFrame(rows)
    df["ts"] = pd.to_datetime(df["occurred_at"], utc=True)
    df["date"] = df["ts"].dt.date
    df = df.drop_duplicates(["ticker", "date", "agent_name"]).reset_index(drop=True)
    print("units", len(df), "tickers", df["ticker"].nunique(), "dates", df["date"].nunique())

    tickers = sorted(df["ticker"].dropna().unique())
    created = {}
    for i in range(0, len(tickers), 100):
        chunk = tickers[i:i + 100]
        res = await neo.query(
            "MATCH (n) WHERE n.name IN $t AND (n:Company OR n:Index OR n:Commodity OR n:CryptoAsset) "
            "OPTIONAL MATCH (n)-[r]-() WHERE NOT type(r) IN ['LOCATED_IN','REGISTERED_IN'] "
            "RETURN n.name AS name, collect(r.created_at) AS ts", {"t": chunk})
        for r in res:
            created.setdefault(r["name"], []).extend([x for x in r["ts"] if x is not None])
        await asyncio.sleep(0.2)
    print("tickers with a graph node", len(created))

    deg = []
    for t, ts in zip(df["ticker"], df["ts"]):
        arr = created.get(t)
        deg.append(np.nan if arr is None else float(np.sum(np.asarray(arr) <= ts.value // 10**6)))
    df["deg"] = deg
    d = df.dropna(subset=["deg"]).copy()
    print("units with a node", len(d), "of", len(df), "| degree quartiles", d["deg"].quantile([.25, .5, .75]).tolist())
    q1, q2 = d["deg"].quantile([1 / 3, 2 / 3])
    d["terc"] = np.where(d["deg"] <= q1, "bottom", np.where(d["deg"] <= q2, "middle", "top"))
    d["hit"] = d["outcome_correct"].astype(float)
    d["signed"] = np.where(d["direction"] == "up", 1.0, -1.0) * d["excess_beta"].astype(float)
    print("tercile cuts", q1, q2, d["terc"].value_counts().to_dict())

    per = d.groupby(["date", "terc"])["hit"].mean().unstack()
    diff = (per["top"] - per["bottom"]).dropna()
    dates = list(diff.index)

    def boot(a):
        a = np.asarray(a)
        means = [rng.choice(a, size=len(a), replace=True).mean() for _ in range(BOOT)]
        return float(a.mean()), float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))

    half = len(dates) // 2
    out = {
        "units_by_tercile": d["terc"].value_counts().to_dict(),
        "hit_rate_by_tercile": d.groupby("terc")["hit"].mean().round(4).to_dict(),
        "signed_excess_by_tercile": d.groupby("terc")["signed"].mean().round(5).to_dict(),
        "dates_with_both": len(dates),
        "top_minus_bottom_mean_ci": boot(diff.values),
        "first_half": float(diff.values[:half].mean()), "second_half": float(diff.values[half:].mean()),
        "by_agent_top_minus_bottom": {
            a: round(float(g[g.terc == "top"].hit.mean() - g[g.terc == "bottom"].hit.mean()), 4) if (g.terc == "top").any() and (g.terc == "bottom").any() else None
            for a, g in d.groupby("agent_name") if len(g) >= 150},
    }
    m, lo, hi = out["top_minus_bottom_mean_ci"]
    out["VERDICT"] = bool(m >= 0.03 and lo > 0 and out["first_half"] > 0 and out["second_half"] > 0 and min(out["units_by_tercile"].values()) >= 300)
    print(json.dumps(out, indent=1, default=str))
    await neo.close()


asyncio.run(main())
