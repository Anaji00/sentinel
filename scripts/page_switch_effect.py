r"""What SKEW_KNOWS_EARNINGS=1 and POLICY_NO_CONGRESS_POINTS=1 would change on the stock pages right now, each alone. Changes nothing.

Builds the page of each of the most traded stocks through the page's own route, once as it is and once with each switch on, from a read-only Redis, so
no version reaches the page's cache. It also counts the pages that carry a sentence on what usually followed (shared/utils/measured_moves.py).

The container does not hold scripts/, so it is piped in. From the repository, in cmd; the number is how many stocks:

    docker exec -i -w /app sentinel-api_gateway python - 150 < scripts\page_switch_effect.py"""
from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Mapping, Tuple

sys.path.insert(0, str(Path.cwd()))

SWITCHES = ("SKEW_KNOWS_EARNINGS", "POLICY_NO_CONGRESS_POINTS")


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
    return {"options": page["options_skew"]["regime"], "lean": page["conviction"]["conviction_score"], "direction": page["conviction"]["direction"],
            "policy score": page["policy_convergence"]["convergence_score"], "early warning": page["early_warning"]["lead_score"],
            "warning level": page["early_warning"]["warning_level"]}


def changes(rows: List[Tuple[str, Dict[str, Any], Dict[str, Any]]]) -> List[str]:
    """`rows`: ticker, reading as it is, reading with the switch on. One line for each figure that moved anywhere."""
    out = []
    for name in rows[0][1] if rows else ():
        moved = [f"{t} {a[name]} -> {b[name]}" for t, a, b in rows if a[name] != b[name]]
        out.append(f"  {name}: {len(moved)} of {len(rows)} changed" + (f" ({'; '.join(moved[:8])})" if moved else ""))
    return out


async def main(stocks: int = 150) -> int:
    from services.api_gateway.lean_log import _NAMES_SQL, base_day
    from services.api_gateway.routes import intel_hub
    from shared.db import get_redis, get_timescale
    from shared.utils.money import FUND_SIC

    db, redis = await get_timescale(), await get_redis()
    frozen = ReadOnly(getattr(redis, "raw", redis))
    day = await base_day(db)
    if day is None:
        print("Prices are missing or too old, so no stock page was read.")
        return 1
    rows: Dict[str, List[Tuple[str, Dict[str, Any], Dict[str, Any]]]] = {s: [] for s in SWITCHES}
    notes, failed = [], 0
    for r in await db.query(_NAMES_SQL, day, sorted(FUND_SIC), stocks) or []:
        ticker = r["ticker"]

        async def page(on: str = "") -> Dict[str, Any]:
            for s in SWITCHES:
                os.environ[s] = "1" if s == on else "0"                            # this process only
            return await asyncio.wait_for(intel_hub.get_stock_signals(ticker, db=db, redis=frozen, _user=None), 25.0)

        try:
            before = await page()
            after = {s: reading(await page(s)) for s in SWITCHES}
        except Exception as exc:
            failed += 1
            print(f"{ticker}: page not read ({type(exc).__name__}: {exc})")
            continue
        notes += [f"{ticker}: {n}" for n in before["measured_notes"]]
        for s in SWITCHES:
            rows[s].append((ticker, reading(before), after[s]))
    for s in SWITCHES:
        print(f"== {s}")
        print("\n".join(changes(rows[s])))
    print(f"== Sentences on what usually followed: {len(notes)}")
    print("\n".join(notes[:15]))
    print(f"Pages failed: {failed}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].isdigit() else 150)))
