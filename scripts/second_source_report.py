"""Do alerts whose headline already had a second independent source precede bigger moves than single-source ones? Decides whether
NEWS_CORROBORATION_WEIGHT may be proposed ("reports/Second source pre-registration - 24 Dec.md"). Read only; counts only until it is due.

    docker exec -w /app sentinel-factor-model python scripts/second_source_report.py"""
import asyncio
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.db import get_timescale  # noqa: E402
from shared.utils import rule_rarity as rr  # noqa: E402
from shared.utils.price_alerts import as_dt  # noqa: E402
from shared.utils.producer_grades import move_ratio, rule_family  # noqa: E402

SECOND, SINGLE = "second source", "single source"
_START = "SELECT min(corroboration->>'confirmed_at') AS at FROM events WHERE corroboration ? 'confirmed_at'"
# An alert's trigger is stored before the alert is, so its row is never far from it: the bound on occurred_at only spares the older chunks.
_ALERTS = """
    SELECT c.rule_name, c.primary_entity_id AS ticker, c.detected_at, e.corroboration->>'confirmed_at' AS confirmed_at
    FROM correlations c JOIN events e ON e.event_id = c.trigger_event_id
    WHERE c.detected_at >= $1 AND e.occurred_at > $1::timestamptz - INTERVAL '30 days' AND e.corroboration IS NOT NULL
      AND c.primary_entity_id IS NOT NULL
    ORDER BY c.detected_at
"""
_BARS = """
    SELECT ticker, day, open, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > $2::date - 260 AND open > 0 AND close > 0 ORDER BY ticker, day
"""
Unit = Tuple[str, str, date]


def units(rows: Iterable[Mapping[str, Any]]) -> Dict[Unit, Tuple[datetime, str]]:
    """The first alert of each rule family, stock and UTC date, with its group. A source that came after the alert does not count for it."""
    out: Dict[Unit, Tuple[datetime, str]] = {}
    for r in rows:
        at = as_dt(r["detected_at"])
        known = r["confirmed_at"] is not None and as_dt(r["confirmed_at"]) <= at
        out.setdefault((rule_family(r["rule_name"]), str(r["ticker"]).upper(), at.astimezone(timezone.utc).date()), (at, SECOND if known else SINGLE))
    return out


def compare(moves: Iterable[Tuple[str, date, str, float]]) -> Dict[str, Any]:
    """Second source minus single source, by the rarity trial's method: within one rule family and date, one number a date, the first 20 dates."""
    return rr.compare([(family, day, "rare" if name == SECOND else "routine", move) for family, day, name, move in moves])


async def main() -> None:
    db = await get_timescale()
    first = ((await db.query(_START)) or [{}])[0].get("at")
    if not first:
        print("No story with a recorded second source yet.")
        return
    found = units(await db.query(_ALERTS, as_dt(first)) or [])
    groups = [name for _at, name in found.values()]
    print(f"Since {as_dt(first):%d %b %Y %H:%M} UTC: {groups.count(SECOND)} alerts with a second source known, {groups.count(SINGLE)} without.")
    if not found:
        return
    bars: Dict[str, Tuple[List[date], List[float], List[float]]] = {}
    tickers, start = sorted({t for _f, t, _d in found} | {"SPY"}), min(d for _f, _t, d in found)
    for i in range(0, len(tickers), 400):
        for r in await db.query(_BARS, tickers[i:i + 400], start) or []:
            b = bars.setdefault(r["ticker"], ([], [], []))
            b[0].append(date.fromisoformat(str(r["day"])[:10]))
            b[1].append(float(r["open"]))
            b[2].append(float(r["close"]))
    spy = {d: (o, c) for d, o, c in zip(*bars.get("SPY", ([], [], [])))}
    moves = []
    for (family, ticker, day), (at, name) in found.items():
        got = move_ratio(*bars[ticker], spy, at, 1) if ticker in bars else None
        if got:
            moves.append((family, day, name, got[0]))
    out = compare(moves)
    print(f"Dates on which one rule raised both kinds: {out['dates']} of the {out['needed']} needed.")
    if out["passed"] is None:
        print("Not read yet. Only the counts are shown until then.")
        return
    print(f"Second source minus single source, next session's move against the stock's usual: {out['difference']:+.3f}, t {out['t']}. "
          f"{'PASS' if out['passed'] else 'FAIL'}: record it in the registration.")


if __name__ == "__main__":
    asyncio.run(main())
