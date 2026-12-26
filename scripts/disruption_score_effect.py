r"""What HAZARDS_NEED_ASSETS=1, STRAITS_NEED_TIES=1, STRAITS_BELOW_NORMAL=1 and STRAITS_ONLY_FALLS=1 would change on the stock pages right now. Changes nothing.

Builds the page of each of the most traded stocks once per combination through the page's own route and compares the disruption score, the conviction score,
the early warning and the revenue at risk with all four switches off. The pages are built from a read-only Redis, so no version reaches the page's cache.

The container does not hold scripts/, so it is piped in. From the repository, in cmd; the number is how many stocks:

    docker exec -i -w /app sentinel-api_gateway python - 150 < scripts\disruption_score_effect.py"""
from __future__ import annotations

import asyncio
import json
import os
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Mapping, Tuple

sys.path.insert(0, str(Path.cwd()))

# HAZARDS_NEED_ASSETS, STRAITS_NEED_TIES, STRAITS_BELOW_NORMAL, STRAITS_ONLY_FALLS
VARIANTS = {"all off": ("0", "0", "0", "0"), "disasters only (HAZARDS_NEED_ASSETS)": ("1", "0", "0", "0"),
            "straits only (STRAITS_NEED_TIES)": ("0", "1", "0", "0"), "disasters and straits": ("1", "1", "0", "0"),
            "levels only (STRAITS_BELOW_NORMAL)": ("0", "0", "1", "0"), "levels, for tied stocks only": ("0", "1", "1", "0"),
            "the three together": ("1", "1", "1", "0"), "the three, and only falls (STRAITS_ONLY_FALLS)": ("1", "1", "1", "1")}
FIELDS = ("disruption", "conviction", "direction", "warning", "warning_level", "revenue_at_risk")


class ReadOnly:
    """Redis with nothing but `get`, which is also how the page knows not to cache its answer."""

    def __init__(self, raw: Any) -> None:
        self._raw = raw

    @property
    def raw(self) -> "ReadOnly":
        return self

    async def get(self, key: str) -> Any:
        return await self._raw.get(key)


def reading(page: Mapping[str, Any]) -> Dict[str, Any]:
    return dict(zip(FIELDS, (
        page["physical_disruption"]["disruption_score"], page["conviction"]["conviction_score"], page["conviction"]["direction"],
        page["early_warning"]["lead_score"], page["early_warning"]["warning_level"], page["revenue_at_risk"]["revenue_at_risk_pct"],
    )))


def summary(rows: List[Tuple[str, Dict[str, Any], Dict[str, Any]]]) -> List[str]:
    """`rows`: ticker, reading with the switches off, reading with this variant."""
    lines = [f"Pages compared: {len(rows)}"]
    for name in FIELDS:
        moved = [(t, a[name], b[name]) for t, a, b in rows if a[name] != b[name]]
        if name in ("direction", "warning_level"):
            changes = ", ".join(f"{a} -> {b}: {n}" for (a, b), n in Counter((a, b) for _, a, b in moved).most_common())
            lines.append(f"{name}: {len(moved)} changed" + (f" ({changes})" if changes else ""))
            continue
        shifts = sorted(b - a for _, a, b in moved)
        lines.append(f"{name}: {len(moved)} changed" + (f", by {shifts[0]:+.1f} to {shifts[-1]:+.1f}, median {shifts[len(shifts) // 2]:+.1f}" if shifts else ""))
    return lines


async def main(stocks: int = 150) -> int:
    from services.api_gateway.lean_log import _NAMES_SQL, base_day
    from services.api_gateway.routes import intel_hub
    from services.api_gateway.routes.places import place_cards
    from shared.db import get_redis, get_timescale
    from shared.utils import switches
    from shared.utils.chokepoints import PORTWATCH_CHOKEPOINTS_KEY
    from shared.utils.money import FUND_SIC
    from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY

    db, redis = await get_timescale(), await get_redis()
    frozen = ReadOnly(getattr(redis, "raw", redis))
    blob = await frozen.get(OSINT_FEEDS_REDIS_KEY)
    for g in (json.loads(blob) if blob else {}).get("gdacs_disasters") or []:
        print(f"Disaster in the feed: {g.get('name')} ({g.get('iso3')}), ended {str(g.get('to_date'))[:10]}")
    blob = await frozen.get(PORTWATCH_CHOKEPOINTS_KEY)
    held = json.loads(blob) if blob else {}
    straits = [c for c in held.get("chokepoints") or [] if str(c.get("direction") or "normal") != "normal"]
    print("Straits away from their own last 30 days:", ", ".join(f"{c.get('chokepoint')} ({c.get('direction')})" for c in straits)
          or (f"none of {len(held.get('chokepoints') or [])}, read {held.get('generated_at')}" if held else "not read"))
    cards = await place_cards(db, frozen)
    print("Straits below their level before the crisis:", ", ".join(f"{k} at {v:.0%}" for k, v in intel_hub.low_waters(cards).items()) or "none")

    async def read_once(*_args: Any) -> Any:
        return cards
    intel_hub._place_cards = read_once                # every page is judged on the same levels, read once
    day = await base_day(db)
    if day is None:
        print("Prices are missing or too old, so no stock page was read.")
        return 1
    rows: Dict[str, List[Tuple[str, Dict[str, Any], Dict[str, Any]]]] = {name: [] for name in VARIANTS}
    failed = 0
    for r in await db.query(_NAMES_SQL, day, sorted(FUND_SIC), stocks) or []:
        got = {}
        try:
            for name, values in VARIANTS.items():
                for switch, value in zip((switches.HAZARDS_NEED_ASSETS, switches.STRAITS_NEED_TIES, switches.STRAITS_BELOW_NORMAL,
                                          switches.STRAITS_ONLY_FALLS), values):
                    os.environ[switch] = value                                                                            # this process only
                got[name] = reading(await asyncio.wait_for(intel_hub.get_stock_signals(r["ticker"], db=db, redis=frozen, _user=None), 25.0))
            for name in VARIANTS:
                rows[name].append((r["ticker"], got["all off"], got[name]))
        except Exception as exc:
            failed += 1
            print(f"{r['ticker']}: page not read ({type(exc).__name__}: {exc})")
    for name in list(VARIANTS)[1:]:
        print(f"\n== {name}")
        print("\n".join(summary(rows[name])))
    print(f"Pages failed: {failed}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 150)))
