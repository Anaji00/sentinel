"""Second-round replays A3, A4, A5, A7 (reports/Upgrade pre-registrations - 12 Nov.md, "Second round of score registrations", 22 Nov 2026).
Read-only. Sub-windows and bars are the registered ones; a pass is provisional until it repeats on events from 22 Nov onward.

Run in a container, outside 22:00 to 06:00 UTC:
    docker cp scripts/replay_score_rescale_b.py sentinel-factor-model:/tmp/rsb.py
    docker cp scripts/replay_score_rescale.py sentinel-factor-model:/tmp/replay_score_rescale.py
    docker exec -w /app -e PYTHONPATH=/app:/tmp sentinel-factor-model python /tmp/rsb.py a3 a4 a5 a7
"""
import asyncio
import bisect
import collections
import math
import statistics
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from replay_score_rescale import (  # noqa: E402
    _slot_crypto, adv_before, cut_line, load_bars, outcome_report, parity, ts, verdict,
)
from shared.db import get_timescale  # noqa: E402
from shared.utils import score_rescale as sc  # noqa: E402
from shared.utils.score_resolution import (  # noqa: E402
    ALERT_CUTS, five_session_abs_move, outcome_verdicts, short_volume_score, short_volume_score_b, short_volume_z, spearman, top_share_mean,
)

A3_FROM = date(2026, 11, 8)
A4_FROM, A4_TO = date(2026, 10, 16), date(2026, 11, 13)
A5_FROM, A5_TO = date(2026, 11, 7), date(2026, 11, 20)
A7_AFTER = date(2026, 11, 5)


async def a3(db) -> None:
    print("\n=== A3 Kalshi quiet cap, form b (events dated 8 Nov onward) ===")
    ev = await db.query(
        "SELECT primary_entity_id AS m, occurred_at AS at, anomaly_score AS s, (prediction_market_data->>'notional_usd')::float AS n, "
        "(prediction_market_data->>'yes_probability')::float AS p FROM events WHERE type = 'prediction_market_trade' AND source = 'kalshi' "
        "AND anomaly_score IS NOT NULL AND created_at > NOW() - INTERVAL '30 days' ORDER BY primary_entity_id, occurred_at") or []
    by: Dict[str, List[Tuple[datetime, Optional[float]]]] = collections.defaultdict(list)
    for r in ev:
        by[r["m"]].append((ts(r["at"]), r["p"]))
    times = {m: [x[0] for x in v] for m, v in by.items()}
    old, new, rows, parts = [], [], [], []
    for r in ev:
        t0 = ts(r["at"])
        if t0.date() < A3_FROM:
            continue
        o = float(r["s"])
        n = sc.kalshi_quiet_score_b(o, r["n"], r["p"])
        old.append(o)
        new.append(n)
        if abs(o - sc.KALSHI_QUIET_CAP) > 1e-9 or r["p"] is None:
            continue
        tl = times[r["m"]]
        j = bisect.bisect_right(tl, t0)
        k = bisect.bisect_right(tl, t0 + timedelta(hours=6)) - 1
        while k >= j and by[r["m"]][k][1] is None:
            k -= 1
        if k >= j:
            rows.append((t0.date(), o, n, abs(by[r["m"]][k][1] - r["p"])))
            parts.append((4.0 * r["p"] * (1.0 - r["p"]), math.log10(1.0 + max(r["n"] or 0.0, 0.0)) / math.log10(5001.0)))
    mv_o, sh_o = sc.mode_share(old)
    mv_n, sh_n = sc.mode_share(new)
    print(f"Kalshi events {len(old)}; capped group {sum(1 for o in old if abs(o - 0.3) < 1e-9)}; with a later event within 6 h {len(rows)}")
    verdict("1 no single value above 15%", f"new mode {mv_n:.3f} at {sh_n:.1%} (old {mv_o:.3f} at {sh_o:.1%}); margin {0.15 - sh_n:+.1%}", sh_n <= 0.15)
    res = sc.date_cluster_diff(rows)
    if res is None:
        verdict("2 within the capped group, Spearman >= +0.05, interval lower end > 0, n >= 1000", "too few rows", False)
    else:
        ok = res["n"] >= 1000 and res["rho_new"] >= 0.05 and res["lo"] > 0
        verdict("2 within the capped group, Spearman >= +0.05, interval lower end > 0, n >= 1000",
                f"n {int(res['n'])} on {int(res['dates'])} dates; rho {res['rho_new']:+.4f} (margin {res['rho_new'] - 0.05:+.4f}); "
                f"interval of the gain [{res['lo']:+.4f}, {res['hi']:+.4f}]", ok)
    outs = [r[3] for r in rows]
    print(f"  (information) Spearman with the outcome of the odds term 4p(1-p) alone {spearman([x[0] for x in parts], outs)} "
          f"and of the size term alone {spearman([x[1] for x in parts], outs)}")
    changed = {c: (a, b) for c in ALERT_CUTS for a, b in [(sum(1 for o in old if o >= c), sum(1 for n in new if n >= c))] if a != b}
    verdict("3 no count above any cut changes", "none" if not changed else str(changed), not changed)


async def a4(db) -> None:
    print("\n=== A4 sec_edgar filings, 0.45 discount (events dated 16 Oct to 13 Nov) ===")
    fil = await db.query(
        "SELECT upper(coalesce(filing_data->>'ticker', primary_entity_id)) AS t, occurred_at AS at, anomaly_score AS s FROM events "
        "WHERE type = 'filing' AND source = 'sec_edgar' AND anomaly_score IS NOT NULL AND primary_entity_id IS NOT NULL "
        "AND occurred_at >= $1::date AND occurred_at < $2::date", A4_FROM, A4_TO + timedelta(days=1)) or []
    bars = await load_bars(db, sorted({r["t"] for r in fil}), date.today() - timedelta(days=400), date.today())
    old, new, rows, moves = [], [], [], []
    for r in fil:
        o = float(r["s"])
        d = ts(r["at"]).date()
        n = sc.filing_score_b(o, adv_before(bars, r["t"], d))
        t = bars.get(r["t"])
        m = sc.normalized_abs_move(t[0], t[1], d) if t else None
        old.append(o)
        new.append(n)
        moves.append(m)
        if m is not None:
            rows.append((d, o, n, m))
    so, sn = sum(1 for x in old if x >= 0.8) / len(old), sum(1 for x in new if x >= 0.8) / len(new)
    print(f"filings {len(old)}; with an outcome {len(rows)}")
    verdict("1 share at 0.8 or more below 15%", f"new {sn:.1%} (old {so:.1%}); margin {0.15 - sn:+.1%}", sn < 0.15)
    outcome_report("A4", rows, 500)
    tn, to = top_share_mean(new, moves), top_share_mean(old, moves)
    verdict("3 top 1% by new keeps the old top 1% mean outcome", "n/a" if tn is None or to is None else f"new {tn:.4f} vs old {to:.4f}",
            tn is not None and to is not None and tn >= to)
    ok, msg = cut_line(old, new)
    verdict("4 no event newly above a cut", msg, ok)
    print(f"  (information) share below 0.6: old {sum(1 for x in old if x < 0.6) / len(old):.1%} new {sum(1 for x in new if x < 0.6) / len(new):.1%}")


async def a5(db) -> None:
    print("\n=== A5 coinbase candles, demote-only slot map (28-day history; events dated 7 to 20 Nov) ===")
    start_hist = A5_FROM - timedelta(days=28)
    cb = await db.query(
        "SELECT occurred_at AS at, anomaly_score AS s, crypto_data->>'trade_type' AS tt, crypto_data->>'pair' AS pair, (crypto_data->>'price')::float AS px "
        "FROM events WHERE type = 'market_anomaly' AND source = 'coinbase_candles' AND anomaly_score IS NOT NULL "
        "AND occurred_at >= $1::date AND occurred_at < $2::date ORDER BY occurred_at", start_hist, A5_TO + timedelta(days=1)) or []
    cb = [(ts(r["at"]), float(r["s"]), r["tt"] or "", r["pair"] or "", r["px"]) for r in cb]
    byday: Dict[date, List[int]] = collections.defaultdict(list)
    for i, x in enumerate(cb):
        byday[x[0].date()].append(i)
    series: Dict[str, List[Tuple[datetime, float]]] = collections.defaultdict(list)
    for x in cb:
        if x[4]:
            series[x[3]].append((x[0], x[4]))
    stimes = {p: [a for a, _ in v] for p, v in series.items()}
    fwd: List[Optional[float]] = []
    for x in cb:
        v = series.get(x[3])
        m = None
        if v and x[4]:
            j = bisect.bisect_left(stimes[x[3]], x[0] + timedelta(minutes=30))
            if j < len(v) and v[j][0] <= x[0] + timedelta(minutes=90):
                m = abs(v[j][1] / x[4] - 1.0)
        fwd.append(m)
    slot_moves: Dict[Tuple[str, int, bool], List[Tuple[date, float]]] = collections.defaultdict(list)
    for x, m in zip(cb, fwd):
        if m is not None:
            slot_moves[_slot_crypto(x[2], x[0])[0]].append((x[0].date(), m))
    old, new, rows, slots = [], [], [], collections.defaultdict(list)
    for day in sorted(d for d in byday if A5_FROM <= d <= A5_TO):
        hist_idx = [i for d in range(1, 29) for i in byday.get(day - timedelta(days=d), [])]
        pooled = sorted(cb[i][1] for i in hist_idx)
        fine, coarse = collections.defaultdict(list), collections.defaultdict(list)
        for i in hist_idx:
            k1, k2 = _slot_crypto(cb[i][2], cb[i][0])
            fine[k1].append(cb[i][1])
            coarse[k2].append(cb[i][1])
        for v in list(fine.values()) + list(coarse.values()):
            v.sort()
        for i in byday[day]:
            at, o, tt, _p, _x = cb[i]
            k1, k2 = _slot_crypto(tt, at)
            if len(fine.get(k1, [])) >= 50:
                n = sc.slot_quantile_demote(o, fine[k1], pooled)
            elif len(coarse.get(k2, [])) >= 50:
                n = sc.slot_quantile_demote(o, coarse[k2], pooled)
            else:
                n = o
            old.append(o)
            new.append(n)
            slots[k1].append((o, n))
            if fwd[i] is not None:
                base = [m for d, m in slot_moves.get(k1, []) if day - timedelta(days=14) <= d < day]
                if len(base) >= 20:
                    med = statistics.median(base)
                    if med > 0:
                        rows.append((day, o, n, fwd[i] / med))
    print(f"events {len(old)}; with a slot-neutral outcome {len(rows)}")
    _ok, msg = parity("coinbase", slots)
    inside = [int(s) for s in msg.replace("/", " ").split() if s.isdigit()]
    new_in, new_tot = inside[0], inside[1]
    verdict("1 parity: >= 50% of slots (n>=200) within 0.5-2x of the mean", f"{msg}; new {new_in / max(1, new_tot):.0%}",
            new_tot > 0 and new_in / new_tot >= 0.5)
    outcome_report("A5 coinbase", rows, 5000)
    co, cn = sum(1 for o in old if o >= 0.8), sum(1 for n in new if n >= 0.8)
    verdict("3 count at 0.8+ does not rise and falls by no more than 50%", f"old {co} new {cn} ({(cn - co) / max(1, co):+.1%})",
            co > 0 and cn <= co and cn >= 0.5 * co)


async def a7(db) -> None:
    print("\n=== A7 finra_short_volume forms A and B on events dated after 5 Nov (min 150 events with an outcome) ===")
    ev = await db.query(
        "SELECT upper(primary_entity_id) AS t, (occurred_at AT TIME ZONE 'UTC')::date AS day, anomaly_score AS s FROM events "
        "WHERE source = 'finra_short_volume' AND anomaly_score IS NOT NULL") or []
    tickers = sorted({r["t"] for r in ev})
    lo = min(r["day"] for r in ev) - timedelta(days=60)
    series: Dict[str, List[Tuple[date, float, float]]] = collections.defaultdict(list)
    for r in await db.query(
            "SELECT ticker, day, short_volume / NULLIF(total_volume, 0) AS ratio, total_volume FROM finra_short_volume "
            "WHERE ticker = ANY($1::text[]) AND day >= $2::date ORDER BY ticker, day", tickers, lo) or []:
        if r["ratio"] is not None:
            series[r["ticker"]].append((r["day"], float(r["ratio"]), float(r["total_volume"])))
    bars = await load_bars(db, tickers, lo, date.today())
    old, a, b, moves = [], [], [], []
    for r in ev:
        if r["day"] <= A7_AFTER:
            continue
        rows = series.get(r["t"], [])
        today = next((x for x in rows if x[0] == r["day"]), None)
        if today is None:
            continue
        z = short_volume_z(today[1], [x[1] for x in rows if x[0] < r["day"] and x[2] >= 500_000][-20:])
        if z is None:
            continue
        o = float(r["s"])
        t = bars.get(r["t"])
        old.append(o)
        a.append(short_volume_score(o, z))
        b.append(short_volume_score_b(o, z))
        moves.append(five_session_abs_move(t[0], t[1], r["day"]) if t else None)
    n_out = sum(1 for m in moves if m is not None)
    print(f"events after {A7_AFTER}: {len(old)}; with a 5-session outcome {n_out}")
    if n_out < 150:
        print(f"  NOT JUDGEABLE: {n_out} events with an outcome, the registered minimum is 150; the test waits for more sessions.")
    for name, new in (("form A", a), ("form B", b)):
        print(f" -- {name}")
        for bar, value, ok in outcome_verdicts(old, new, moves, min_events=150):
            verdict(bar, value, ok)


async def main() -> None:
    which = sys.argv[1:] or ["a3", "a4", "a5", "a7"]
    db = await get_timescale()
    for name, fn in (("a3", a3), ("a4", a4), ("a5", a5), ("a7", a7)):
        if name in which:
            try:
                await fn(db)
            except Exception as exc:  # one replay failing must not hide the others
                print(f"{name} FAILED TO RUN: {type(exc).__name__}: {exc}")


if __name__ == "__main__":
    asyncio.run(main())
