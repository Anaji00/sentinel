"""How many alerts were rare or routine for their stock (table correlation_rarity), and, once enough dates are in, the one registered comparison
with prices ("reports/Rule rarity pre-registration - 24 Dec.md"). Read only.

    docker exec -w /app sentinel-factor-model python scripts/rule_rarity_report.py"""
import asyncio
import sys
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.db import get_timescale  # noqa: E402
from shared.utils import rule_rarity as rr  # noqa: E402
from shared.utils.producer_grades import move_ratio, rule_family  # noqa: E402

_SQL = """
    SELECT rule_name, primary_entity_id AS ticker, detected_at, replayed, weeks_matched, weeks_checked FROM correlation_rarity ORDER BY detected_at
"""
_BARS = """
    SELECT ticker, day, open, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > $2::date - 260 AND open > 0 AND close > 0 ORDER BY ticker, day
"""


def _when(value: Any) -> datetime:
    return value if isinstance(value, datetime) else datetime.fromisoformat(str(value))


def units(rows: List[Mapping[str, Any]]) -> Dict[Tuple[str, str, date], Tuple[datetime, str]]:
    """The first alert of each rule family, stock and date that was checked against every week, with its group."""
    out: Dict[Tuple[str, str, date], Tuple[datetime, str]] = {}
    for r in rows:
        if not r["ticker"] or int(r["weeks_checked"]) < rr.WEEKS:
            continue
        at = _when(r["detected_at"])
        name = rr.group(int(r["weeks_matched"]), int(r["weeks_checked"])) or "between"
        out.setdefault((rule_family(r["rule_name"]), str(r["ticker"]).upper(), at.astimezone(timezone.utc).date()), (at, name))
    return out


async def main() -> None:
    db = await get_timescale()
    rows = await db.query(_SQL) or []
    print(f"Alerts checked: {len(rows)}. Replay did not find its own match: {sum(not r['replayed'] for r in rows)}.")
    for (matched, checked), n in sorted(Counter((int(r["weeks_matched"]), int(r["weeks_checked"])) for r in rows if r["replayed"]).items()):
        print(f"  matched in {matched} of {checked} earlier weeks: {n}")
    found = units(rows)
    if not found:
        print("No alert has four earlier weeks to compare with yet. The first can come about four weeks after "
              f"{rr.SERIES_START:%d %b %Y}, later for rules with long windows.")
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
    moves = []
    for (family, ticker, day), (at, name) in found.items():
        got = move_ratio(*bars[ticker], spy, at, 1) if ticker in bars and name != "between" else None
        if got:
            moves.append((family, day, name, got[0]))
    out = rr.compare(moves)
    print(f"Dates on which one rule raised both a rare and a routine alert: {out['dates']} of the {out['needed']} needed.")
    if out["passed"] is None:
        print("Not read yet. Only the counts are shown until then.")
        return
    print(f"Rare minus routine, next session's move against the stock's usual: {out['difference']:+.3f}, t {out['t']}. "
          f"{'PASS' if out['passed'] else 'FAIL'}: record it in the registration.")


if __name__ == "__main__":
    asyncio.run(main())
