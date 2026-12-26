r"""What CRISIS_CHECK_PLACE_LEVELS=1 would change right now, from the live readings. Changes nothing and needs no switch.

Evaluates the crisis playbooks twice, as they are and with the place pages' traffic levels, then works out the expected range on the stock pages of
the listed stocks (shared/utils/place_exposure.py) and the most traded ones, asked for through the page's own route. With the switch on, a crisis at a
place touches the listed stocks only.

The container does not hold scripts/, so it is piped in. From the repository, in cmd; the number is how many stocks:

    docker exec -i -w /app sentinel-api_gateway python - 150 < scripts\crisis_level_effect.py"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Mapping, Tuple

sys.path.insert(0, str(Path.cwd()))

from shared.utils import place_exposure  # noqa: E402
from shared.utils import stock_signals as ss  # noqa: E402
from shared.utils import user_intel as ui  # noqa: E402

_PRICED_SQL = "SELECT count(DISTINCT ticker) AS n FROM daily_bars WHERE day = $1::date AND close > 0"


def multiplier(active: int) -> float:
    """The widening for this many active playbooks, asked of the real formula rather than copied from it. Both sides use the same steps."""
    def down(n: int) -> float:
        return float(ss.compute_regime_conditioned_move_band("X", realized_vol_pct=1000.0, horizon_days=63, active_crisis_count=n)["expected_downside_pct"])
    return down(active) / down(0)


def ranges(page: Mapping[str, Any], then: Mapping[str, Any], ticker: str) -> Tuple[float, float, float, float]:
    """(downside, upside) as shown, then as they would be when only the stocks that depend on a place are touched, in percent."""
    band, own = page["expected_move_band"], page["active_playbooks"]
    down, up = float(band["expected_downside_pct"]), float(band["expected_upside_pct"])
    kept = [p for p in own["playbooks"] if p["playbook_id"] not in place_exposure.PLAYBOOK_PLACE]
    about_places = [p for p in then["playbooks"] if p["playbook_id"] in place_exposure.PLAYBOOK_PLACE]
    down_steps, up_steps = place_exposure.range_steps({"playbooks": kept + about_places}, ticker)
    return down, up, round(down * multiplier(down_steps) / multiplier(int(own["active_count"])), 2), round(up * multiplier(up_steps), 2)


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
    priced = (await db.query(_PRICED_SQL, day))[0]["n"]
    print(f"Active playbooks: {now['active_count']} -> {then['active_count']}. {priced} stocks have a price for {day}.")
    names = [r["ticker"] for r in await db.query(_NAMES_SQL, day, sorted(FUND_SIC), stocks) or []]
    listed = sorted({e.ticker for e in place_exposure.EXPOSURES})
    rows: List[Tuple[str, float, float, float, float]] = []
    failed = 0
    for ticker in dict.fromkeys(listed + names):
        try:
            page = await asyncio.wait_for(intel_hub.get_stock_signals(ticker, db=db, redis=redis, _user=None), 25.0)
            rows.append((ticker, *ranges(page, then, ticker)))
        except Exception as exc:
            failed += 1
            print(f"{ticker}: page not read ({type(exc).__name__}: {exc})")
    moved = [r for r in rows if r[1:3] != r[3:5]]
    print(f"Pages read: {len(rows)} ({len(listed)} listed stocks and the most traded), failed: {failed}, range changed: {len(moved)}, "
          f"of them on the list: {sum(r[0] in listed for r in moved)}")
    for ticker, down, up, new_down, new_up in moved:
        print(f"  {ticker}: {down:.2f}% to +{up:.2f}% -> {new_down:.2f}% to +{new_up:.2f}%")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 150)))
