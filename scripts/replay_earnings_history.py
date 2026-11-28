"""R-EARN (registered 27 Nov 2026): earnings scores from the issuer's stored surprise history. Read-only; events dated before 22 Nov.

    docker cp scripts/replay_earnings_history.py sentinel-api_gateway:/tmp/reh.py
    docker exec -w /app -e PYTHONPATH=/app sentinel-api_gateway python /tmp/reh.py
"""
import asyncio
import collections
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from services.enrichment.enrichers.tradfi import (
    PRE_ANNOUNCEMENT_CEILING, PROXIMITY_WEIGHT, PRE_ANNOUNCEMENT_FLOOR, EARNINGS_LOOKAHEAD_DAYS, SURPRISE_VOLATILITY_WEIGHT,
    _surprise_magnitude_score,
)
from shared.db import get_timescale
from shared.utils import score_rescale as sc
from shared.utils import score_selection as ss
from shared.utils import surprise_history as sh
from shared.utils.score_resolution import ALERT_CUTS, cut_changes

ET = ZoneInfo("America/New_York")
STOP = date(2026, 11, 22)


def ts(x):
    return datetime.fromisoformat(x.replace("Z", "+00:00")) if isinstance(x, str) else x


async def main() -> None:
    db = await get_timescale()
    ev = await db.query(
        "SELECT type, upper(primary_entity_id) AS t, occurred_at AS at, financial_data->>'earnings_report_date' AS rd, "
        "(financial_data->>'eps_surprise_pct')::float AS s FROM events WHERE source = 'finnhub_earnings' AND occurred_at < $1::date", STOP) or []
    tickers = sorted({r["t"] for r in ev})
    past = collections.defaultdict(list)
    for r in await db.query("SELECT ticker, period, surprise_pct FROM earnings_surprises WHERE ticker = ANY($1::text[]) ORDER BY ticker, period DESC", tickers) or []:
        past[r["ticker"]].append((r["period"], r["surprise_pct"]))
    bars = {}
    for i in range(0, len(tickers), 200):
        for b in await db.query("SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0 ORDER BY ticker, day",
                                tickers[i:i + 200], date(2026, 4, 1)) or []:
            d, c = bars.setdefault(b["ticker"], ([], []))
            d.append(b["day"])
            c.append(float(b["close"]))
        await asyncio.sleep(0.2)
    seen = set()
    parts = {"earnings_surprise": [], "earnings_report": []}
    cover = collections.Counter()
    for r in ev:
        kind = r["type"]
        if kind not in parts:
            continue
        try:
            rd = date.fromisoformat(str(r["rd"]))
        except (TypeError, ValueError):
            continue
        at = ts(r["at"])
        if kind == "earnings_surprise":
            if r["s"] is None or (r["t"], rd) in seen:
                continue
            seen.add((r["t"], rd))
        history = [v for p, v in past.get(r["t"], []) if p <= rd - timedelta(days=120)][:8]
        if kind == "earnings_surprise":
            old = _surprise_magnitude_score(abs(r["s"]))
            scored = sh.history_surprise_score(abs(r["s"]), history)
            new = old if scored is None else scored
        else:
            days_out = (rd - at.date()).days
            prox = 1.0 - days_out / float(EARNINGS_LOOKAHEAD_DAYS + 1) if 0 <= days_out <= EARNINGS_LOOKAHEAD_DAYS else 0.0
            old = round(min(PRE_ANNOUNCEMENT_CEILING, PRE_ANNOUNCEMENT_FLOOR + PROXIMITY_WEIGHT * prox), 4)
            scored = sh.history_volatility(history)
            new = old if scored is None else round(min(PRE_ANNOUNCEMENT_CEILING, old + SURPRISE_VOLATILITY_WEIGHT * scored), 4)
        cover[(kind, scored is not None)] += 1
        t = bars.get(r["t"])
        outcome = None
        if t:
            if kind == "earnings_surprise":
                e = at.astimezone(ET)
                i = ss.entry_index(t[0], e.date(), (e.hour, e.minute) < (15, 45))
                if i is not None:
                    outcome = sc.normalized_abs_move(t[0], t[1], t[0][i], sessions=1)
            elif rd < STOP:
                outcome = sc.normalized_abs_move(t[0], t[1], rd - timedelta(days=1), sessions=2)
        parts[kind].append((at.date(), old, new, outcome, scored is not None))
    for kind, rows in parts.items():
        old = [r[1] for r in rows]
        new = [r[2] for r in rows]
        have = [(r[0], r[1], r[2], r[3]) for r in rows if r[3] is not None]
        print(f"\n=== {kind}: {len(rows)} scored; history covers {cover[(kind, True)] / max(1, len(rows)):.0%}; with an outcome {len(have)}")
        res = sc.date_cluster_diff(have)
        if res is None:
            print("  too few rows")
            continue
        verdict = "PASS" if sc.not_worse(res, 100) else ("WORSE" if res["hi"] < 0 else "MISS (not shown better or worse)")
        print(f"  Spearman old {res['rho_old']:+.4f} new {res['rho_new']:+.4f} diff {res['diff']:+.4f} [{res['lo']:+.4f}, {res['hi']:+.4f}] on {int(res['dates'])} dates -> {verdict}")
        covered = [(r[0], r[1], r[2], r[3]) for r in rows if r[3] is not None and r[4]]
        c = sc.date_cluster_diff(covered)
        if c:
            print(f"  (covered rows only, n {len(covered)}) old {c['rho_old']:+.4f} new {c['rho_new']:+.4f} diff {c['diff']:+.4f} [{c['lo']:+.4f}, {c['hi']:+.4f}]")
        print("  cut crossings:", cut_changes(old, new))
        print("  at or above each cut (old, new):", {k: (sum(1 for v in old if v >= k), sum(1 for v in new if v >= k)) for k in ALERT_CUTS if any(v >= k for v in old + new)})
        print(f"  distinct values old {len({round(v, 3) for v in old})} new {len({round(v, 3) for v in new})}; most common value share old {sc.mode_share(old)[1]:.0%} new {sc.mode_share(new)[1]:.0%}")


if __name__ == "__main__":
    asyncio.run(main())
