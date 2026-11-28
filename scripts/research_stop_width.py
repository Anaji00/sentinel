"""Read-only. Item 7 (registered 22 Nov in reports/Upgrade pre-registrations - 12 Nov.md): stop-width backtest on the stored paper ledger (ideas only).

Every `paper_trades` row is re-simulated with `paper_ledger.simulate` (the ledger's own rules: stop on the daily low/high, gap fills at the open, exit at
the horizon close, same costs) for stop widths m in GRID (None = no stop; 1.2 = the live rule). Validation first: the live width must reproduce the stored
stop price (within 1%) and the stored exit reason and net excess; otherwise nothing is judged.
Run: docker exec -i -w /app sentinel-api_gateway python - < scripts/research_stop_width.py   (read-only; under 1 GiB)
"""
import asyncio
import sys
from collections import defaultdict
from datetime import datetime, timezone

sys.path.insert(0, "/app")

from shared.db import get_timescale  # noqa: E402
from shared.utils import paper_ledger as pl  # noqa: E402
from shared.utils import recommendations as rc  # noqa: E402
from shared.utils import stop_width as sw  # noqa: E402

_SQL = """SELECT idea_day, horizon, ticker, direction, idea_at, stop_price, notional_usd, status, exit_reason, net_excess, entry_day, exit_day
          FROM paper_trades WHERE status IN ('closed', 'open')"""


def _median(xs):
    xs = sorted(xs)
    return xs[len(xs) // 2] if xs else None


async def main() -> None:
    db = await get_timescale()
    trades = await db.query(_SQL) or []
    tickers = sorted({r["ticker"] for r in trades} | {"SPY"})
    since = min(r["idea_day"] for r in trades)
    bars = defaultdict(list)
    for i in range(0, len(tickers), 300):
        for b in await db.query("SELECT ticker, day, open, high, low, close, volume FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date - 60 "
                                "AND close > 0 ORDER BY ticker, day", tickers[i:i + 300], since) or []:
            bars[str(b["ticker"]).upper()].append(pl.Bar(b["day"], float(b["open"] or b["close"]), float(b["high"] or b["close"]),
                                                         float(b["low"] or b["close"]), float(b["close"]), float(b["volume"] or 0)))
    spy = {b.day: b for b in bars["SPY"]}
    print(f"trades {len(trades)}, tickers {len(tickers)}")

    ok_stop = ok_reason = ok_net = n_stop = n_closed = 0
    rows = []
    for r in trades:
        tb = bars.get(r["ticker"], [])
        idea_at = r["idea_at"]
        idea_at = datetime.fromisoformat(idea_at.replace("Z", "+00:00")) if isinstance(idea_at, str) else idea_at
        days = [b.day for b in tb]
        i = pl.entry_session(days, idea_at.astimezone(timezone.utc))
        if i is None or i < 15 or i >= len(tb):
            continue
        h = pl.HORIZON_SESSIONS.get(r["horizon"], 5)
        price = tb[i - 1].close
        atr = rc.atr([b.high for b in tb[:i]], [b.low for b in tb[:i]], [b.close for b in tb[:i]])
        d = int(r["direction"])
        stored = r["stop_price"]
        live = sw.stop_price(d, price, atr, h, sw.LIVE_M)
        if stored and live:
            n_stop += 1
            ok_stop += abs(live / stored - 1.0) <= 0.01
        fills = {}
        for m in sw.GRID:
            f = pl.simulate(tb, spy, idea_at, d, r["horizon"], sw.stop_price(d, price, atr, h, m), float(r["notional_usd"] or pl.NOTIONAL_USD))
            fills[m] = f
        if any(f is None or f.exit_day is None for f in fills.values()):
            continue                                         # window incomplete for at least one width
        # validation against the ledger's own stored stop and result
        sf = pl.simulate(tb, spy, idea_at, d, r["horizon"], stored, float(r["notional_usd"] or pl.NOTIONAL_USD)) if stored else fills[None]
        if r["status"] == "closed" and sf is not None and sf.exit_day is not None:
            n_closed += 1
            ok_reason += sf.exit_reason == r["exit_reason"]
            ok_net += r["net_excess"] is not None and abs(sf.net_excess - float(r["net_excess"])) <= 0.0025
        hold = {m: (days.index(f.exit_day) - days.index(f.entry_day) + 1) for m, f in fills.items()}
        rows.append((r["idea_day"], r["horizon"], {m: f.net_excess for m, f in fills.items()}, hold, {m: f.exit_reason for m, f in fills.items()}))
    print(f"usable trades {len(rows)}; validation: stop price within 1% on {ok_stop}/{n_stop}; stored exit reason reproduced {ok_reason}/{n_closed}; "
          f"stored net within 25 bps {ok_net}/{n_closed}")
    valid = n_stop > 0 and n_closed > 0 and ok_stop / n_stop >= 0.90 and ok_reason / n_closed >= 0.90 and ok_net / n_closed >= 0.90
    print("validation", "PASSED" if valid else "FAILED: the grid is reported but NOT judged")
    for h in ("monthly", "weekly", "events", "daily"):
        sub = [x for x in rows if x[1] == h]
        if not sub:
            continue
        dates = sorted({x[0] for x in sub})
        print(f"\n[{h}] trades {len(sub)}, idea dates {len(dates)}, stopped share by width: " +
              ", ".join(f"{'none' if m is None else m}: {sum(1 for x in sub if x[4][m] == 'stop') / len(sub):.0%}" for m in sw.GRID))
        base = sw.by_date([(x[0], x[2][sw.LIVE_M]) for x in sub])
        order = sorted(base)
        half = len(order) // 2
        for m in sw.GRID:
            cur = sw.by_date([(x[0], x[2][m]) for x in sub])
            diffs_by = {d: cur[d] - base[d] for d in order}
            diffs = [diffs_by[d] for d in order]
            mean = sum(cur.values()) / len(cur)
            md = sum(diffs) / len(diffs)
            f1 = sum(diffs[:half]) / max(half, 1)
            f2 = sum(diffs[half:]) / max(len(diffs) - half, 1)
            hold_ratio = (_median([x[3][m] for x in sub]) or 0) / (_median([x[3][sw.LIVE_M] for x in sub]) or 1)
            p = sw.date_bootstrap_p(diffs)
            judged = valid and len(order) >= 15
            verdict = ("CANDIDATE" if sw.candidate(md * 1e4, p, f1 * 1e4, f2 * 1e4, hold_ratio) else "no") if judged and m != sw.LIVE_M else (
                "live" if m == sw.LIVE_M else "not judged")
            print(f"  m={'none' if m is None else m:>4}: mean net {mean * 1e4:+8.0f} bps | vs live {md * 1e4:+7.0f} bps (halves {f1 * 1e4:+.0f} / {f2 * 1e4:+.0f}) | "
                  f"p {None if p is None else round(p, 3)} | median hold ratio {hold_ratio:.2f} | {verdict}")


asyncio.run(main())
