r"""What CRISIS_CHECK_PLACE_LEVELS=1 would change right now, from the live readings. Changes nothing and needs no switch.

Evaluates the crisis playbooks twice, as they are and with the place pages' traffic levels, then applies the difference to the expected range on the
stock pages of the most traded stocks, asked for through the page's own route. A stock's other multipliers are untouched, so the new range is the
shown one times the ratio of the two crisis multipliers.

The container does not hold scripts/, so it is piped in. From the repository, in cmd; the number is how many stocks:

    docker exec -i -w /app sentinel-api_gateway python - 150 < scripts\crisis_level_effect.py"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from statistics import median
from typing import Any, Dict, List, Mapping, Tuple

sys.path.insert(0, str(Path.cwd()))

from shared.utils import stock_signals as ss  # noqa: E402
from shared.utils import user_intel as ui  # noqa: E402

_PRICED_SQL = "SELECT count(DISTINCT ticker) AS n FROM daily_bars WHERE day = $1::date AND close > 0"


def multiplier(active: int) -> float:
    """The crisis part of the downside, asked of the real formula rather than copied from it."""
    def down(n: int) -> float:
        return float(ss.compute_regime_conditioned_move_band("X", realized_vol_pct=1000.0, horizon_days=63, active_crisis_count=n)["expected_downside_pct"])
    return down(active) / down(0)


def widened(page: Mapping[str, Any], added: int) -> Tuple[float, float]:
    """(downside shown, downside with `added` more active playbooks), in percent."""
    shown = float(page["expected_move_band"]["expected_downside_pct"])
    active = int(page["active_playbooks"]["active_count"])
    return shown, round(shown * multiplier(active + added) / multiplier(active), 2)


def _states(playbooks: Mapping[str, Any]) -> Dict[str, str]:
    return {p["playbook_id"]: f"{p['status']}: {'; '.join(p['matched_signals'] + p['confounders'])}" for p in playbooks["playbooks"]}


async def main(stocks: int = 150) -> int:
    from services.api_gateway.lean_log import _NAMES_SQL, base_day
    from services.api_gateway.routes import intel_hub
    from services.api_gateway.routes.places import place_cards
    from shared.db import get_redis, get_timescale
    from shared.utils import switches
    from shared.utils.chokepoints import PORTWATCH_CHOKEPOINTS_KEY
    from shared.utils.money import FUND_SIC
    from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY
    from shared.utils.volatility import REALISED_VOL_KEY

    if switches.set_on(switches.CRISIS_PLACE_LEVELS):
        print("The switch is already on, so there is nothing to compare.")
        return 1
    db, redis = await get_timescale(), await get_redis()
    raw = getattr(redis, "raw", redis)
    osint, portwatch = [json.loads(blob) if blob else {} for blob in (await raw.get(OSINT_FEEDS_REDIS_KEY), await raw.get(PORTWATCH_CHOKEPOINTS_KEY))]
    low = intel_hub.low_waters(await place_cards(db, redis))
    now = ui.evaluate_crisis_playbooks(osint_feeds=osint, portwatch=portwatch)
    then = ui.evaluate_crisis_playbooks(osint_feeds=osint, portwatch=portwatch, low_waters=low)
    room = await intel_hub.get_situation_room(db=db, redis=redis, _user={})
    stored_vol = await raw.get(REALISED_VOL_KEY)
    vol = float(stored_vol) if stored_vol else None
    mood = ss.compute_macro_market_regime(realized_vol_pct=vol, active_geo_flashpoints=then["active_count"])
    print("Waters below normal:", {k: f"{v:.0%}" for k, v in low.items()} or "none")
    print("Playbooks now: ", _states(now) or "none")
    print("Playbooks then:", _states(then) or "none")
    print(f"Market mood: {room['macro_regime']['regime']} (stress {room['macro_regime']['stress_score']}) -> {mood['regime']} (stress {mood['stress_score']}), "
          f"volatility {vol}")

    day = await base_day(db)
    if day is None:
        print("Prices are missing or too old, so no stock page was read.")
        return 1
    added = then["active_count"] - now["active_count"]
    priced = (await db.query(_PRICED_SQL, day))[0]["n"]
    print(f"Active playbooks: {now['active_count']} -> {then['active_count']}. The count applies to every stock page: {priced} stocks have a price for {day}.")
    rows: List[Tuple[str, float, float]] = []
    failed = 0
    for r in await db.query(_NAMES_SQL, day, sorted(FUND_SIC), stocks) or []:
        try:
            page = await asyncio.wait_for(intel_hub.get_stock_signals(r["ticker"], db=db, redis=redis, _user=None), 25.0)
            rows.append((r["ticker"], *widened(page, added)))
        except Exception as exc:
            failed += 1
            print(f"{r['ticker']}: page not read ({type(exc).__name__}: {exc})")
    moved = [(t, a, b) for t, a, b in rows if a != b]
    print(f"Pages read: {len(rows)}, failed: {failed}, wider: {len(moved)}")
    if moved:
        points = [a - b for _, a, b in moved]
        print(f"5-day downside: median {median(a for _, a, _ in moved):.2f}% -> {median(b for _, _, b in moved):.2f}%, "
              f"wider by {median(points):.2f} points (median), {min(points):.2f} to {max(points):.2f}")
        for t, a, b in sorted(moved, key=lambda m: m[2] - m[1])[:10]:
            print(f"  {t}: {a:.2f}% -> {b:.2f}%")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 150)))
