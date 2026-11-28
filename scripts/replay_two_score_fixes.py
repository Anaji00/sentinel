"""OPT and NUC replays (registered 27 Nov 2026). Read-only; events dated before 22 Nov.

    docker cp scripts/replay_two_score_fixes.py sentinel-factor-model:/tmp/r2f.py
    docker exec -w /app -e PYTHONPATH=/app sentinel-factor-model python /tmp/r2f.py
"""
import asyncio
import random
import sys
from datetime import date, datetime, timedelta

from services.enrichment.enrichers.news import THREAT_REGEXES
from services.enrichment.enrichers.tradfi import _options_premium_score
from shared.db import get_timescale
from shared.utils import score_fixes as sf
from shared.utils import score_rescale as sc
from shared.utils.market_session import session_liquidity_factor
from shared.utils.score_resolution import ALERT_CUTS, cut_changes
from shared.utils.soft_ceiling import soft_ceiling

STOP = date(2026, 11, 22)
SEED = 20261127


def ts(x):
    return datetime.fromisoformat(x.replace("Z", "+00:00")) if isinstance(x, str) else x


def verdict(name, value, ok):
    print(f"  {'PASS' if ok else 'FAIL'}  {name}: {value}")


async def options(db):
    print("=== OPT after-hours option ties (last 90 days before 22 Nov, outside regular hours)")
    ev = await db.query(
        "SELECT upper(primary_entity_id) AS t, occurred_at AS at, (financial_data->>'premium_usd')::float AS p FROM events "
        "WHERE type = 'options_flow' AND source = 'alpaca_options' AND occurred_at >= $1::date - 90 AND occurred_at < $1::date", STOP) or []
    rows = []
    for r in ev:
        at = ts(r["at"])
        depth = session_liquidity_factor(at, asset_class="equities")
        if not r["p"] or not 0 < depth < 1.0:
            continue
        base = _options_premium_score(r["p"])
        old = soft_ceiling(base / depth) if base > 0 else 0.0
        rows.append((r["t"], at.date(), depth, r["p"], round(old, 4), round(sf.session_option_score(r["p"], depth, _options_premium_score), 4)))
    print(f"options events {len(ev)}; outside regular hours with a premium {len(rows)}")
    if not rows:
        return
    old = [r[4] for r in rows]
    new = [r[5] for r in rows]
    share_o = sum(v >= 0.99 for v in old) / len(old)
    share_n = sum(v >= 0.99 for v in new) / len(new)
    verdict("1 share at 0.99 or more under 3%", f"new {share_n:.1%} (old {share_o:.1%})", share_n < 0.03)
    verdict("2 no event higher than today", f"{sum(n > o + 1e-9 for o, n in zip(old, new))} higher", all(n <= o + 1e-9 for o, n in zip(old, new)))
    bad = 0
    for depth in {r[2] for r in rows}:
        seq = sorted((r[3], r[5]) for r in rows if r[2] == depth)
        bad += sum(1 for (_, a), (_, b) in zip(seq, seq[1:]) if b < a - 1e-9)
    verdict("3 a larger premium in the same session never scores lower", f"{bad} violations", bad == 0)
    tickers = sorted({r[0] for r in rows})
    bars = {}
    for i in range(0, len(tickers), 200):
        for b in await db.query("SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0 ORDER BY ticker, day",
                                tickers[i:i + 200], STOP - timedelta(days=220)) or []:
            d, c = bars.setdefault(b["ticker"], ([], []))
            d.append(b["day"])
            c.append(float(b["close"]))
        await asyncio.sleep(0.2)
    scored = []
    for r in rows:
        t = bars.get(r[0])
        m = sc.normalized_abs_move(t[0], t[1], r[1]) if t else None
        if m is not None:
            scored.append((r[1], r[4], r[5], m))
    res = sc.date_cluster_diff(scored)
    if res is None:
        verdict("4 outcome Spearman not worse", "too few rows", False)
    else:
        verdict("4 outcome Spearman not worse than today (n>=300)",
                f"n {int(res['n'])} on {int(res['dates'])} dates; old {res['rho_old']:+.4f} new {res['rho_new']:+.4f} diff {res['diff']:+.4f} "
                f"[{res['lo']:+.4f}, {res['hi']:+.4f}]", sc.not_worse(res, 300))
    print("  at or above each cut (old, new):", {c: (sum(v >= c for v in old), sum(v >= c for v in new)) for c in ALERT_CUTS})
    print("  crossings:", cut_changes(old, new))


async def nuclear(db, lo: date = STOP - timedelta(days=30), hi: date = STOP, seed: int = SEED):
    print(f"\n=== NUC civil nuclear-energy news ({lo} to {hi}, sample seed {seed})")
    ev = await db.query(
        "SELECT source, anomaly_score AS s, headline, coalesce(summary, '') AS summary FROM events WHERE type IN ('headline','social_signal') "
        "AND occurred_at >= $1::date AND occurred_at < $2::date ORDER BY occurred_at, event_id", lo, hi) or []
    only, released = 0, []
    for r in ev:
        text = f"{r['headline']} {r['summary']}"
        hits = {rx.pattern for rx in THREAT_REGEXES if rx.search(text)}
        if hits != {sf.BARE_NUCLEAR}:
            continue
        only += 1
        if sf.civil_nuclear_only(text, hits):
            released.append(r)
    print(f"events {len(ev)}; matching only 'nuclear' {only}; released by the rule {len(released)} "
          f"({sum(1 for r in released if r['s'] >= 0.8)} of them stored at 0.8 or more)")
    for i, r in enumerate(random.Random(seed).sample(released, min(25, len(released))), 1):
        print(f"  {i:2d} [{r['source']}] {r['headline'][:150]}")


async def main():
    db = await get_timescale()
    if "nucb" in sys.argv:                  # NUC-b: held-out older events only
        await nuclear(db, date(2026, 8, 23), date(2026, 10, 23), 20261128)
        return
    await options(db)
    await nuclear(db)


if __name__ == "__main__":
    asyncio.run(main())
