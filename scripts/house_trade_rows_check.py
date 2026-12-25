"""House trades stored with a ticker taken from another trade's note (found 25 Dec 2026). Reads each stored report again and compares.

Lists the rows today's reader would not store, the rows it would store differently, and how many trades are corrections of earlier ones. Changes
nothing without --apply, which deletes the listed rows and needs the owner's yes. The rows that differ are put right by the collector when it next
reads the report. A report that cannot be read now is skipped and its rows are left alone.

    docker exec -w /app sentinel-civic python scripts/house_trade_rows_check.py"""
from __future__ import annotations

import asyncio
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, List, Mapping, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import aiohttp  # noqa: E402

from shared.utils import house_ptr  # noqa: E402
from shared.utils import public_accountability as pa  # noqa: E402

_STORED_SQL = """
    SELECT doc_id, member, state, ticker, asset_description, asset_type, side, amount_range, traded_date::text AS traded_date, filed_date, source_url
    FROM congress_trades WHERE asset_type IS NOT NULL AND doc_id LIKE '%:tx%' ORDER BY filed_date DESC, doc_id
"""
_DELETE_SQL = "DELETE FROM congress_trades WHERE doc_id = ANY($1::text[]) AND asset_type IS NOT NULL"
COMPARED = ("ticker", "asset_description", "asset_type", "side", "amount_range", "traded_date")


def compare(stored: Sequence[Mapping[str, Any]], read: Sequence[Mapping[str, Any]]) -> Tuple[List[Mapping[str, Any]], List[Dict[str, Any]]]:
    """(rows the report does not hold, rows it holds differently) for one report."""
    now = {str(r["doc_id"]): r for r in read}
    gone = [r for r in stored if r["doc_id"] not in now]
    differ = []
    for r in stored:
        fresh = now.get(str(r["doc_id"]))
        fields = {k: [str(r[k]), str(fresh[k])] for k in COMPARED if str(r[k]) != str(fresh[k])} if fresh else {}
        if fields:
            differ.append({"doc_id": r["doc_id"], **fields})
    return gone, differ


async def main(apply: bool = False) -> int:
    from shared.db import get_timescale

    db = await get_timescale()
    reports: Dict[str, List[Mapping[str, Any]]] = defaultdict(list)
    for r in await db.query(_STORED_SQL) or []:
        reports[str(r["doc_id"]).rsplit(":tx", 1)[0]].append(r)
    gone: List[Mapping[str, Any]] = []
    differ: List[Dict[str, Any]] = []
    statuses: Counter = Counter()
    unread = 0
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
        for doc_id, rows in reports.items():
            first = rows[0]
            try:
                async with session.get(str(first["source_url"])) as resp:
                    resp.raise_for_status()
                    body = await resp.read()
                text = await asyncio.to_thread(house_ptr.pdf_text, body)
                if not text.strip():
                    raise ValueError("no text")
            except Exception as exc:
                unread += 1
                print(f"not read, left alone: {doc_id}: {type(exc).__name__}: {exc}")
                continue
            read = pa.parse_house_ptr_pdf_text(text, doc_id=doc_id, member=str(first["member"]), state=first["state"], filed_date=first["filed_date"])
            statuses.update(r["filing_status"] or "none given" for r in read)
            missing, changed = compare(rows, read)
            gone += missing
            differ += changed
            await asyncio.sleep(0.3)
    print(f"\nRows the reports do not hold ({len(gone)}):")
    for r in gone:
        print(json.dumps(dict(r), default=str))
    print(f"\nRows that differ ({len(differ)}):")
    for d in differ:
        print(json.dumps(d))
    print(f"\n{sum(map(len, reports.values()))} stored rows, {len(reports)} reports, {unread} not read. Filing status of the trades: {dict(statuses)}")
    if apply and gone:
        await db.execute(_DELETE_SQL, [str(r["doc_id"]) for r in gone])
        print(f"deleted {len(gone)} rows")
    elif not apply:
        print("dry run: nothing changed")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main(apply="--apply" in sys.argv[1:])))
