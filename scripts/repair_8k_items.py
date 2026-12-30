"""Give each stored 8-K the full list of items the SEC shows for it. The feed reader kept only the first until 30 Dec 2026.

A dry run by default: it compares every filing in eight_k_filings with the SEC's own list for the company and prints what is missing. It also prints one
entry of the live feed as the SEC sends it, with what the reader makes of it. --apply writes the missing items and puts a filing that has text back in
line, so the passages of the items it lacked are read. It first prints the statements that undo it, so send the output to a file.

Only eight_k_filings changes, which the stock page, the check of earnings release times and the unstarted fuller agent card read. Stored alerts and red
flags stay as they are: the trader's veto and the filing reader select by the time a row was made, so nothing old is sent again.

The container does not hold scripts/, so it is piped in. From the repository, in cmd; add --apply after the dash to write:

    docker exec -i -w /app -e PYTHONPATH=/app sentinel-filings python - < scripts\\repair_8k_items.py

One request for each company (about 400, under two minutes), each waiting for sec_slot() with SEC_USER_AGENT."""
from __future__ import annotations

import asyncio
import re
import sys
from collections import Counter
from typing import Any, Dict, List, Mapping, Sequence, Tuple

sys.path[:0] = ["/app", "/app/services/collector-filings"]

VETO = ("3.01", "1.03", "4.02")          # the trader leaves a stock with one of these alone
MAX_FAILURES = 15
_ROWS_SQL = "SELECT accession, cik, ticker, items, filed_at, text_status FROM eight_k_filings ORDER BY cik"
_FIX_SQL = """
    UPDATE eight_k_filings SET items = $2::text[], attempts = 0, next_try_at = NOW(),
        text_status = CASE WHEN text_status = 'not_priced' THEN text_status ELSE 'pending' END
    WHERE accession = $1
"""


def listed_items(page: Mapping[str, Any]) -> Dict[str, List[str]]:
    """{accession: items} from a company's recent filings at the SEC."""
    recent = (page.get("filings") or {}).get("recent") or {}
    pairs = zip(recent.get("accessionNumber") or [], recent.get("items") or [])
    return {str(a): list(dict.fromkeys(re.findall(r"\d{1,2}\.\d{2}", str(i or "")))) for a, i in pairs}


def undo_sql(row: Mapping[str, Any]) -> str:
    """The statement that puts a corrected filing's items back as they were. Only digits and dots reach it."""
    accession = re.sub(r"[^0-9-]", "", str(row["accession"]))
    old = ",".join(i for i in map(str, row["items"] or []) if re.fullmatch(r"\d{1,2}\.\d{2}", i))
    return f"UPDATE eight_k_filings SET items = '{{{old}}}' WHERE accession = '{accession}';"


def to_fix(rows: Sequence[Mapping[str, Any]], at_sec: Mapping[str, List[str]]) -> List[Tuple[Mapping[str, Any], List[str]]]:
    """(row, full list) for each stored filing that lacks an item the SEC lists. A filing the SEC gives no items for is left alone."""
    return [(r, full) for r in rows if (full := at_sec.get(str(r["accession"]))) and not set(full) <= set(r["items"] or [])]


async def main(apply: bool) -> int:
    import aiohttp
    import edgar_firehose as fh
    import eight_k_text
    import main as filings_main
    from shared.db import get_timescale

    db, headers = await get_timescale(), filings_main.SEC_HEADERS
    companies: Dict[str, List[Dict[str, Any]]] = {}
    for r in await db.query(_ROWS_SQL) or []:
        companies.setdefault(str(r["cik"]), []).append(dict(r))
    fixes: List[Tuple[Mapping[str, Any], List[str]]] = []
    compared = failed = 0
    async with aiohttp.ClientSession() as session:
        try:
            feed = await eight_k_text._get(session, fh.EDGAR_CURRENT_URL.format(form="8-K", count=40), headers)
            entry = max(fh.ET.fromstring(feed).iter(f"{fh._ATOM}entry"), key=lambda e: len((fh._parse_entry(e) or {}).get("all_items") or ()))
            print("One entry of the live feed:", " ".join("".join(entry.find(f"{fh._ATOM}summary").itertext()).split())[:600])
            print("Read as:", (fh._parse_entry(entry) or {}).get("all_items"))
        except Exception as exc:
            print(f"The live feed could not be read ({type(exc).__name__}: {exc})")
        for cik, rows in companies.items():
            try:
                at_sec = listed_items(await eight_k_text._get(session, f"https://data.sec.gov/submissions/CIK{cik.zfill(10)}.json", headers, as_json=True))
            except Exception as exc:
                failed += 1
                print(f"{rows[0]['ticker']}: not read ({type(exc).__name__}: {exc})")
                if failed >= MAX_FAILURES:
                    print("Too many failures, so this stops here.")
                    break
                continue
            compared += sum(str(r["accession"]) in at_sec for r in rows)
            fixes += to_fix(rows, at_sec)
    lacked = Counter(i for r, full in fixes for i in set(full) - set(r["items"] or []))
    print(f"{sum(map(len, companies.values()))} stored, {compared} compared, {len(fixes)} lack an item, {failed} companies not read")
    print("Items missing:", ", ".join(f"{i} x{n}" for i, n in lacked.most_common()))
    print("The trader's veto items that were missing:")
    for r, full in fixes:
        if missed := [i for i in VETO if i in full and i not in (r["items"] or [])]:
            print(f"  {r['ticker']} {r['filed_at']} {r['accession']}: {', '.join(missed)} (stored {r['items']})")
    if apply and fixes:
        print("-- To undo, keep these lines and run them in the database:")
        print("\n".join(undo_sql(r) for r, _ in fixes), flush=True)          # before the write, so there is always a way back
        await db.execute_many(_FIX_SQL, [(r["accession"], full) for r, full in fixes])
        print(f"{len(fixes)} filings corrected.")
    elif not apply:
        print("Nothing was written. Add --apply to write.")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main("--apply" in sys.argv)))
