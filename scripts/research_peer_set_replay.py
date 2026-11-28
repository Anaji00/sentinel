"""Read-only. Item 4 (registered 22 Nov in reports/Upgrade pre-registrations - 12 Nov.md): peer-set shadow replay.

The same peer-gap detector (shared/utils/peer_replay.py) over two peer sets: A = the live sympathy rule (shared/utils/sympathy.top_peers), B = market-neutral
stable pairs (shared/utils/residual_corr.stable_pairs). Outcome: producer-grade move ratio over 1 session from the first open after the event, minus the
same-day mean ratio of 120 random stocks. One observation per date; t over dates; halves by date; paired difference B - A.
Run in its own container (about 1.5 GiB, several minutes):
  docker run --rm --memory 4g --network sentinel-network --env-file .env -v <repo>/shared:/app/shared:ro -v <repo>/services:/app/services:ro \
      -v <repo>/scripts:/app/scripts:ro -w /app -e PYTHONPATH=/app sentinel-agents-heavy python scripts/research_peer_set_replay.py
"""
import asyncio
import random
import sys
import time
from datetime import date, datetime, timezone

import numpy as np

sys.path.insert(0, "/app")

from shared.db import get_timescale  # noqa: E402
from shared.utils import direction_grading as dg  # noqa: E402
from shared.utils import peer_replay as pr  # noqa: E402
from shared.utils import residual_corr as rc  # noqa: E402
from shared.utils import sympathy as sy  # noqa: E402
from shared.utils.producer_grades import move_ratio  # noqa: E402

N_UNIVERSE = 600
EVAL_SESSIONS = 330
BLOCK = 21
CONTROL = 120
SEED = 20261122
random.seed(SEED)


async def main() -> None:
    t0 = time.time()
    db = await get_timescale()
    top = await db.query("""SELECT ticker FROM daily_bars WHERE day > CURRENT_DATE - 100 AND volume > 0 AND close > 0
                            GROUP BY ticker HAVING count(*) >= 55 ORDER BY avg(close * volume) DESC LIMIT 800""") or []
    cand = [r["ticker"] for r in top if r["ticker"] and not rc.is_market_beta_pair(r["ticker"], "X")]
    rows = []
    for i in range(0, len(cand) + 1, 200):
        rows += await db.query("SELECT ticker, day, open, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > CURRENT_DATE - 1100 "
                               "AND close > 0 AND open > 0 ORDER BY ticker, day", cand[i:i + 200] + ["SPY"]) or []
    by = {}
    for r in rows:
        by.setdefault(r["ticker"], {})[r["day"] if isinstance(r["day"], date) else date.fromisoformat(str(r["day"])[:10])] = (float(r["open"]), float(r["close"]))
    spy = by.pop("SPY")
    days = sorted(spy)
    T = len(days)
    names = [t for t in cand if t in by and len(by[t]) >= 620][:N_UNIVERSE]
    closes = {t: np.array([by[t].get(d, (np.nan, np.nan))[1] for d in days]) for t in names}
    spy_c = np.array([spy[d][1] for d in days])
    rets = {t: np.concatenate([[np.nan], closes[t][1:] / closes[t][:-1] - 1.0]) for t in names}
    print(f"sessions {T}, universe {len(names)}, load {time.time() - t0:.0f}s")

    start = T - EVAL_SESSIONS - 2
    blocks = list(range(start, T - 2, BLOCK))
    ev = {"A": [], "B": []}                          # (name, session index)
    cover = {"A": 0, "B": 0}
    for b in blocks:
        hi = min(b + BLOCK, T - 1)                   # a forward session must exist
        # live rule on 120 sessions net of SPY (dict of (date, close) lists up to b-1)
        series = {t: [(days[j], closes[t][j]) for j in range(max(0, b - 130), b) if np.isfinite(closes[t][j])] for t in names}
        spy_series = [(days[j], spy_c[j]) for j in range(max(0, b - 130), b)]
        exc = sy.excess_returns(series, spy_series, window=sy.WINDOW)
        peers_a = pr.peers_from_top(sy.top_peers(exc))
        # market-neutral stable pairs on 250 sessions before b: only names with a complete window
        w0 = b - 251
        full = {t: [float(x) for x in closes[t][w0:b]] for t in names if np.isfinite(closes[t][w0:b]).all()}
        stable = rc.stable_pairs(full, [float(x) for x in spy_c[w0:b]], q=0.05)
        peers_b = pr.peers_from_stable(stable["stable"], k=8)
        cover["A"] += len(peers_a)
        cover["B"] += len(peers_b)
        for tag, peers in (("A", peers_a), ("B", peers_b)):
            for t, plist in peers.items():
                if len(plist) < pr.MIN_PEERS or t not in rets:
                    continue
                lo = b - pr.WINDOW - 1
                sub = {p: rets[p][lo:hi] for p, _ in plist if p in rets}
                if len([p for p, _ in plist if p in sub]) < pr.MIN_PEERS:
                    continue
                ref = pr.peer_reference(sub, plist)
                gap, z = pr.gap_z(rets[t][lo:hi], ref)
                for k in pr.events(gap, z):
                    idx = lo + k
                    if b <= idx < hi:
                        ev[tag].append((t, idx))
        print(f"block {b}: A peers for {len(peers_a)}, B peers for {len(peers_b)}, events so far A {len(ev['A'])} B {len(ev['B'])}, {time.time() - t0:.0f}s")

    spy_by_day = {d: spy[d] for d in days}
    lists = {t: ([d for d in days if d in by[t]], [by[t][d][0] for d in days if d in by[t]], [by[t][d][1] for d in days if d in by[t]]) for t in names}

    def ratio(t, idx):
        at = datetime(days[idx].year, days[idx].month, days[idx].day, 21, 0, tzinfo=timezone.utc)   # after the close
        v = move_ratio(lists[t][0], lists[t][1], lists[t][2], spy_by_day, at, 1)
        return v[0] if v else None

    ctrl = {}
    for idx in sorted({i for tag in ev for _, i in ev[tag]}):
        vals = [x for x in (ratio(t, idx) for t in random.sample(names, CONTROL)) if x is not None]
        if len(vals) >= 30:
            ctrl[idx] = sum(vals) / len(vals)
    per = {}
    for tag in ("A", "B"):
        units = []
        seen = set()
        for t, idx in ev[tag]:
            if (t, idx) in seen or idx not in ctrl:
                continue
            seen.add((t, idx))
            v = ratio(t, idx)
            if v is not None:
                units.append((days[idx], v - ctrl[idx]))
        per[tag] = units
        c = dg.cell(units, 1)
        print(f"set {tag}: events {len(ev[tag])}, units {c['units']}, dates {c['dates']}, mean excess ratio {None if c['mean_bps'] is None else c['mean_bps'] / 1e4:+.3f}, "
              f"t {c['t']}, halves {None if c['first_half_bps'] is None else c['first_half_bps'] / 1e4:+.3f} / {None if c['second_half_bps'] is None else c['second_half_bps'] / 1e4:+.3f}")
    da, db_ = dg.per_date_means(per["A"]), dg.per_date_means(per["B"])
    both = sorted(set(da) & set(db_))
    diffs = [db_[d] - da[d] for d in both]
    tdiff = dg.t_over(diffs)
    print(f"paired B-A on {len(both)} dates: mean {sum(diffs) / len(diffs):+.3f}" if diffs else "no paired dates", f"t {tdiff}")

    def half_t(tag):
        d = dg.per_date_means(per[tag])
        o = sorted(d)
        h = len(o) // 2
        return dg.t_over([d[x] for x in o[:h]]), dg.t_over([d[x] for x in o[h:]]), dg.t_over([d[x] for x in o])

    for tag in ("A", "B"):
        t1, t2, tt = half_t(tag)
        ok = tt is not None and t1 is not None and t2 is not None and tt >= 2 and t1 >= 2 and t2 >= 2
        print(f"set {tag}: t whole {tt}, first half {t1}, second half {t2}: bar (1) {'MET' if ok else 'NOT met'}; events {len(ev[tag])} (>=100 needed: {'ok' if len(ev[tag]) >= 100 else 'not judged'})")
    print("done", f"{time.time() - t0:.0f}s")


asyncio.run(main())
