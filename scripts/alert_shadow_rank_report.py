"""Whether the shadow ranking score picks bigger moves than the alert's own confidence ("reports/Shadow ranking pre-registration - 24 Dec.md").
Prints counts until 20 dates are in, then the one registered comparison. Read only.

    docker exec -w /app sentinel-factor-model python scripts/alert_shadow_rank_report.py"""
import asyncio
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.db import get_timescale  # noqa: E402
from shared.utils import alert_shadow_rank as sr  # noqa: E402
from shared.utils.producer_grades import move_ratio, rule_family  # noqa: E402

_SQL = """
    SELECT correlation_id::text AS id, rule_name, primary_entity_id AS ticker, detected_at, shadow_score, confidence FROM correlation_rarity
    WHERE shadow_version = $1 AND shadow_score IS NOT NULL AND confidence IS NOT NULL ORDER BY detected_at
"""
_BARS = """
    SELECT ticker, day, open, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > $2::date - 260 AND open > 0 AND close > 0 ORDER BY ticker, day
"""


def _when(value: Any) -> datetime:
    return value if isinstance(value, datetime) else datetime.fromisoformat(str(value))


def units(rows: List[Mapping[str, Any]]) -> Dict[Tuple[str, str, date], Mapping[str, Any]]:
    """The first scored alert of each rule family, stock and UTC date."""
    out: Dict[Tuple[str, str, date], Mapping[str, Any]] = {}
    for r in rows:
        if r["ticker"]:
            out.setdefault((rule_family(r["rule_name"]), str(r["ticker"]).upper(), _when(r["detected_at"]).astimezone(timezone.utc).date()), r)
    return out


async def main() -> None:
    db = await get_timescale()
    found = units(await db.query(_SQL, sr.VERSION) or [])
    print(f"Alerts with a shadow score: {len(found)}.")
    if not found:
        print("The first can come about four weeks after 25 Dec 2026, once every earlier week can be checked.")
        return
    bars: Dict[str, Tuple[list, list, list]] = {}
    tickers, first = sorted({t for _f, t, _d in found} | {"SPY"}), min(d for _f, _t, d in found)
    for i in range(0, len(tickers), 400):
        for r in await db.query(_BARS, tickers[i:i + 400], first) or []:
            b = bars.setdefault(r["ticker"], ([], [], []))
            b[0].append(r["day"] if isinstance(r["day"], date) else date.fromisoformat(str(r["day"])[:10]))
            b[1].append(float(r["open"]))
            b[2].append(float(r["close"]))
    spy = {d: (o, c) for d, o, c in zip(*bars.get("SPY", ([], [], [])))}
    rows = []
    for (_family, ticker, day), r in found.items():
        got = move_ratio(*bars[ticker], spy, _when(r["detected_at"]), 1) if ticker in bars else None
        if got:
            rows.append((day, str(r["id"]), float(r["shadow_score"]), float(r["confidence"]), got[0]))
    out = sr.compare(rows)
    print(f"Dates with at least {sr.MIN_ALERTS} such alerts on stocks: {out['dates']} of the {out['needed']} needed.")
    if out["passed"] is None:
        print("Not read yet. Only the counts are shown until then." if out["dates"] < out["needed"]
              else "The two rankings chose the same alerts on every date, so there is nothing to compare: FAIL.")
        return
    print(f"Top third by the shadow score minus top third by confidence, next session's move against the stock's usual: {out['difference']:+.3f}, "
          f"t {out['t']}. {'PASS' if out['passed'] else 'FAIL'}: record it in the registration.")


if __name__ == "__main__":
    asyncio.run(main())
