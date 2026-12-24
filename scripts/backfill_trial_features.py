"""
One-off history for the trial features (shared/utils/stock_features.TRIAL_REGISTRY), a calendar year at a time. Idempotent: rows are upserted.

scripts/ is not mounted in the containers, so pipe it into a throwaway one, which has its own memory limit and leaves the trader's alone:

    docker compose --profile agents run --rm -T --no-deps factor-model python - prices < scripts/backfill_trial_features.py
    docker compose --profile agents run --rm -T --no-deps factor-model python - fundamentals < scripts/backfill_trial_features.py
    docker compose --profile agents run --rm -T --no-deps factor-model python - 13f < scripts/backfill_trial_features.py

"13f" writes only the 13F features, once the collector has read every quarter. Add a year (2024) to start later. Run "fundamentals" only once the filings collector has re-fetched company facts with the new tags.
"""
from __future__ import annotations

import asyncio
import sys
from datetime import date

sys.path.insert(0, "/app")


async def main(what: str, since: date) -> None:
    from services.agents.edgar_fundamentals_job import EdgarFundamentalsJob
    from services.agents.price_features_job import PriceFeaturesJob, backfill_span
    from shared.db import get_redis, get_timescale
    from shared.utils.logging import setup_sentinel_logging

    setup_sentinel_logging("backfill_trial_features")
    db, redis = await get_timescale(), await get_redis()
    prices, figures = PriceFeaturesJob(db, redis), EdgarFundamentalsJob(db, redis)
    for first in [since] + [date(y, 1, 1) for y in range(since.year + 1, date.today().year + 1)]:
        last = date(first.year, 12, 31)
        if what == "fundamentals":
            out = await figures.write_figures(first, last)
        else:
            out = await backfill_span(prices, first, last, only="13f" if what == "13f" else None)
        print(f"BACKFILL {what} {first.year}: {out}", flush=True)


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in ("prices", "fundamentals", "13f"):
        raise SystemExit("say what to backfill: prices, fundamentals or 13f, optionally followed by a first year")
    asyncio.run(main(sys.argv[1], date(int(sys.argv[2]), 1, 1) if len(sys.argv) > 2 else date(2017, 1, 1)))
