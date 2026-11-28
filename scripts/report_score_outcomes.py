"""A8: monthly outcome report for every producer score (22 Nov 2026). Read-only; writes one markdown file under reports/.

For each (event type, source) with at least MIN_N events in the window, over events old enough to have a 5-session outcome:
distinct values, the share on the most common value, the share at 0.8 or more and, for events whose entity has daily bars, the Spearman of
the stored score with the volatility-normalised 5-session absolute move (the registered statistic of 21 Nov, shared/utils/score_rescale.py),
with a 95% interval from resamples of dates, plus the mean outcome in the top decile of scores against all events.

Run in a container, outside 22:00 to 06:00 UTC:
    docker cp scripts/report_score_outcomes.py sentinel-factor-model:/tmp/rso.py
    docker cp scripts/replay_score_rescale.py sentinel-factor-model:/tmp/replay_score_rescale.py
    docker exec -w /app -e PYTHONPATH=/app:/tmp sentinel-factor-model python /tmp/rso.py [window_days] > /tmp/rso.md
"""
import asyncio
import collections
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from replay_score_rescale import load_bars, ts  # noqa: E402
from shared.db import get_timescale  # noqa: E402
from shared.utils import score_rescale as sc  # noqa: E402

MIN_N = 200
LAG_DAYS = 9                  # 5 sessions plus a weekend and a holiday of slack
MAX_ROWS_FOR_CI = 30_000      # the bootstrap re-ranks every draw; a deterministic stride keeps big groups affordable


def decile_lift(rows: List[Tuple[object, float, float]]) -> Optional[Tuple[float, float]]:
    """(mean outcome of the top 10% by score with ties at the cutoff taken as a group mean, mean outcome of all rows)."""
    if len(rows) < 50:
        return None
    from shared.utils.score_resolution import top_share_mean
    scores = [r[1] for r in rows]
    outs = [r[2] for r in rows]
    top = top_share_mean(scores, outs, 0.10)
    return (top, sum(outs) / len(outs)) if top is not None else None


def stride_sample(rows: list, cap: int = MAX_ROWS_FOR_CI) -> list:
    if len(rows) <= cap:
        return rows
    step = len(rows) / cap
    return [rows[int(i * step)] for i in range(cap)]


async def main() -> None:
    window = int(sys.argv[1]) if len(sys.argv) > 1 else 30
    today = date.today()
    lo, hi = today - timedelta(days=window + LAG_DAYS), today - timedelta(days=LAG_DAYS)
    db = await get_timescale()
    ev = await db.query(
        "SELECT type, source, upper(coalesce(financial_data->>'ticker', filing_data->>'ticker', primary_entity_id)) AS t, "
        "occurred_at AS at, anomaly_score AS s FROM events WHERE anomaly_score IS NOT NULL "
        "AND occurred_at >= $1::date AND occurred_at < $2::date", lo, hi) or []
    groups: Dict[Tuple[str, str], list] = collections.defaultdict(list)
    for r in ev:
        groups[(r["type"], r["source"])].append(r)
    big = {k: v for k, v in groups.items() if len(v) >= MIN_N}
    tickers = sorted({r["t"] for v in big.values() for r in v if r["t"]})
    bars = await load_bars(db, tickers, lo - timedelta(days=120), today)
    print(f"# Score outcomes, events from {lo} to {hi} ({len(ev)} scored events; {len(big)} producers with at least {MIN_N})\n")
    print("Outcome: |5-session move| / (sd of the 60 prior daily log returns x sqrt(5)), from `daily_bars`. rho = Spearman of the stored score with it; "
          "interval from 1,000 resamples of dates (stride-sampled above 30,000 rows). Top decile = mean outcome of the top 10% by score "
          "(ties as a group mean) against all rows. Producers whose entities are not stocks show no outcome.\n")
    print("| Type | Source | n | distinct | top value (share) | at 0.8+ | with outcome | rho [95%] | top decile / all |")
    print("|---|---|---|---|---|---|---|---|---|")
    for (typ, src), v in sorted(big.items(), key=lambda kv: -len(kv[1])):
        scores = [float(r["s"]) for r in v]
        mv, ms = sc.mode_share(scores)
        rows = []
        for r in v:
            t = bars.get(r["t"]) if r["t"] else None
            if not t:
                continue
            m = sc.normalized_abs_move(t[0], t[1], ts(r["at"]).date())
            if m is not None:
                rows.append((ts(r["at"]).date(), float(r["s"]), m))
        rho = sc.outcome_rho(stride_sample(rows)) if len(rows) >= MIN_N else None
        lift = decile_lift(rows)
        rho_txt = f"{rho['rho']:+.3f} [{rho['lo']:+.3f}, {rho['hi']:+.3f}]" if rho else "n/a"
        lift_txt = f"{lift[0]:.2f} / {lift[1]:.2f}" if lift else "n/a"
        print(f"| {typ} | {src} | {len(v)} | {len({round(x, 3) for x in scores})} | {mv:.3f} ({ms:.0%}) | "
              f"{sum(1 for x in scores if x >= 0.8) / len(scores):.1%} | {len(rows)} | {rho_txt} | {lift_txt} |")
    small = sum(len(v) for k, v in groups.items() if k not in big)
    print(f"\n{small} events from producers with fewer than {MIN_N} events in the window are not listed.")


if __name__ == "__main__":
    asyncio.run(main())
