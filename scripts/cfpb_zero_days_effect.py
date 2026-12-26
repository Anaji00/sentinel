r"""What CFPB_ZERO_DAYS=1 would change: which small firms' complaint spikes of the last 30 days stay, go or appear. Changes nothing.

Scores each firm's stored complaint days again with its quiet days counted. Firms with 500 complaints or more in 90 days are left out: their days are
already counted one by one. Also says for how many stocks the stock page's 20 newest filings, awards or rules are not all of them.

The container does not hold scripts/, so it is piped in. From the repository, in cmd:

    docker exec -i -w /app sentinel-api_gateway python - < scripts\cfpb_zero_days_effect.py"""
from __future__ import annotations

import asyncio
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Mapping, Sequence, Set, Tuple

sys.path.insert(0, str(Path.cwd()))

from shared.utils import public_consumer_corp as pcc  # noqa: E402

SPIKE, WINDOW, RECENT, FULL_PAGE = 2.5, 90, 30, 500
ROWS_SQL = "SELECT day, ticker, company_name, product, complaint_count, timely_pct, velocity_z FROM cfpb_complaints_daily WHERE day >= $1::date"
OVER_20 = {
    "lobbying": "SELECT count(*) AS n FROM (SELECT 1 FROM lobbying_shocks WHERE parent_ticker IS NOT NULL GROUP BY parent_ticker HAVING count(*) > 20) x",
    "contracts": "SELECT count(*) AS n FROM (SELECT 1 FROM material_federal_contracts WHERE parent_ticker IS NOT NULL GROUP BY parent_ticker HAVING count(*) > 20) x",
    "rules": "SELECT count(*) AS n FROM (SELECT 1 FROM federal_register_inspection, unnest(affected_tickers) AS t GROUP BY t HAVING count(*) > 20) x",
}


def compared(rows: Sequence[Mapping[str, Any]], today: date) -> Tuple[Set[Tuple[str, date, str]], Set[Tuple[str, date, str]], int]:
    """(spikes as stored, spikes with quiet days counted, firms compared), each spike as (company, day, product), over the last RECENT days."""
    since, recent = today - timedelta(days=WINDOW), today - timedelta(days=RECENT)
    firms: Dict[str, List[Mapping[str, Any]]] = defaultdict(list)
    for r in rows:
        if r["day"] >= since:
            firms[str(r["company_name"])].append(r)
    small = {c: rs for c, rs in firms.items() if sum(int(r["complaint_count"]) for r in rs) < FULL_PAGE and pcc.map_cfpb_company_ticker(c)}

    def spikes(company: str, scored: Sequence[Mapping[str, Any]]) -> Set[Tuple[str, date, str]]:
        return {(company, r["day"], r["product"]) for r in scored if r["day"] >= recent and (r["velocity_z"] or 0) >= SPIKE}

    before = {s for c, rs in small.items() for s in spikes(c, rs)}
    after = {s for c, rs in small.items() for s in spikes(c, pcc.cfpb_with_quiet_days(c, rs, since))}
    return before, after, len(small)


async def main() -> None:
    from shared.db import get_timescale

    db = await get_timescale()
    today = datetime.now(timezone.utc).date()
    before, after, firms = compared([dict(r) for r in await db.query(ROWS_SQL, today - timedelta(days=WINDOW)) or []], today)
    print(f"Small firms compared: {firms}")
    print(f"Spikes in the last {RECENT} days: {len(before)} now, {len(after)} with quiet days counted")
    for title, found in (("Would go", before - after), ("Would appear", after - before)):
        print(f"{title}: {len(found)}")
        for company, day, product in sorted(found, key=lambda s: s[1], reverse=True)[:15]:
            print(f"  {day} {company[:40]}: {product[:50]}")
    for name, sql in OVER_20.items():
        got = await db.query(sql) or []
        print(f"Stocks with more than 20 {name} rows: {got[0]['n'] if got else 0}")


if __name__ == "__main__":
    asyncio.run(main())
