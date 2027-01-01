"""List the stored customer links that today's checks would refuse, for a person to review. Read-only: nothing is changed or deleted.

Each stored row (customer_links) is checked against its own annual report, fetched again from the SEC, with the checks the customer links job
applies to new reports (shared/utils/customer_checks.py):
  name   the row is no customer: a segment, a product or the company itself
  share  the customer stands and its percentage does not: shared with other customers, an earlier year's, or only part of sales
A name that is not in the sentences the job reads today cannot be judged and is counted apart.

By default the latest report of each supplier, which is what the pages and case files show. --all takes every stored report, --limit N the newest N,
--only AMBA,ALSN those suppliers.
One SEC request for each company and one for each report, through the shared limiter. No model is called.

The container does not hold scripts/, so it is piped in. From the repository, in cmd:

    docker exec -i -w /app -e PYTHONPATH=/app sentinel-factor-model python - --limit 40 < scripts\\list_doubtful_customers.py"""
from __future__ import annotations

import asyncio
import sys
from collections import Counter
from typing import Any, Dict, List, Mapping, Sequence, Tuple

sys.path[:0] = ["/app"]

_ROWS_SQL = """
    SELECT supplier, customer_name, customer_ticker, pct, filed, accession, method FROM customer_links ORDER BY filed DESC, accession, customer_name
"""
OK, NAME, SHARE, UNSEEN = "ok", "name", "share", "not judged"


def reports(rows: Sequence[Mapping[str, Any]], every: bool, limit: int) -> List[List[Mapping[str, Any]]]:
    """The rows by report, newest first: each supplier's latest report only, unless `every`."""
    by: Dict[str, List[Mapping[str, Any]]] = {}
    latest: Dict[str, str] = {}
    for r in rows:
        acc = str(r["accession"])
        if every or latest.setdefault(str(r["supplier"]), acc) == acc:
            by.setdefault(acc, []).append(r)
    return list(by.values())[:limit or None]


def judge(row: Mapping[str, Any], passages: Sequence[str], company: str, report: str = "") -> Tuple[str, str]:
    """(ok, name, share or not judged; why). A row the patterns read is checked as the job does, one sentence at a time."""
    from shared.utils import customer_checks as cc

    name, pct = str(row["customer_name"]), None if row["pct"] is None else float(row["pct"])
    seen = [p for p in passages if name in p]
    if not seen:
        return UNSEEN, ""
    verdicts = [cc.checked(name, pct, part, company, row["filed"], report) for part in ([[p] for p in seen] if row["method"] == "pattern" else [passages])]
    keep, _, why = min(verdicts, key=lambda v: (bool(v[2]), not v[0]))
    return (OK if not why else SHARE if keep else NAME), why


async def main(argv: Sequence[str]) -> int:
    import aiohttp

    from services.agents import customer_links_job as job
    from shared.db import get_redis, get_timescale
    from shared.utils import customer_links as cl
    from shared.utils import filing_extract as fx
    from shared.utils.untrusted_text import sanitize_lines

    limit = int(argv[argv.index("--limit") + 1]) if "--limit" in argv else 0
    db, redis = await get_timescale(), await get_redis()
    j = job.CustomerLinksJob(db, redis)
    rows = await db.query(_ROWS_SQL) or []
    only = set(argv[argv.index("--only") + 1].upper().split(",")) if "--only" in argv else set()
    todo = reports([r for r in rows if not only or r["supplier"] in only], "--all" in argv, limit)
    print(f"{len(rows)} stored rows; checking {sum(map(len, todo))} rows of {len(todo)} reports", flush=True)
    counts: Counter = Counter()
    lines: Dict[str, List[str]] = {NAME: [], SHARE: []}
    lists: Dict[str, Any] = {}
    gate = asyncio.Semaphore(2)
    done = 0

    async def check(s: Any, group: Sequence[Mapping[str, Any]]) -> None:
        nonlocal done
        supplier, acc = str(group[0]["supplier"]), str(group[0]["accession"])
        async with gate:
            try:
                cik = int((await db.query(job._CIK_SQL, supplier))[0]["cik"])
                if supplier not in lists:
                    lists[supplier] = await j._get(s, job.SUBMISSIONS_URL.format(cik=cik), as_json=True)
                recent = lists[supplier]["filings"]["recent"]
                doc = recent["primaryDocument"][recent["accessionNumber"].index(acc)]
                html = await j._get(s, job.DOC_URL.format(cik=cik, acc=acc.replace("-", ""), doc=doc), as_json=False)
                if not html:
                    raise ValueError("the SEC returned no document")
                report = await asyncio.to_thread(fx.text_of, html)
                found = [sanitize_lines(p) for p in cl.passages(report)]
            except Exception as e:
                counts["rows of reports not fetched"] += len(group)
                print(f"{supplier} {acc}: not fetched, {type(e).__name__} {str(e)[:100]}", flush=True)
                return
        for r in group:
            verdict, why = judge(r, found, str(lists[supplier].get("name") or ""), report)
            counts[f"{verdict}: {why}" if why else verdict] += 1
            if verdict in lines:
                name = str(r["customer_name"])
                text = next(p for p in found if name in p)
                at = text.find(name)
                lines[verdict].append(f"{supplier} | {r['filed']} | {acc} | {name} | {r['customer_ticker'] or 'no ticker'} | {r['pct']} | {r['method']} | "
                                      f"{why} | ...{text[max(0, at - 160):at + len(name) + 160]}...")
        done += 1
        if done % 50 == 0:
            print(f"  {done} of {len(todo)} reports", flush=True)

    async with aiohttp.ClientSession() as s:
        await asyncio.gather(*(check(s, g) for g in todo))
    for verdict, title in ((NAME, "NO CUSTOMER"), (SHARE, "CUSTOMER STANDS, PERCENTAGE DOES NOT")):
        print(f"\n{title} ({len(lines[verdict])})\nsupplier | filed | report | name | ticker | percent | read by | why | text")
        print(*sorted(lines[verdict]), sep="\n")
    print("\nCOUNTS", *(f"  {n:5d}  {k}" for k, n in counts.most_common()), "Nothing was changed.", sep="\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main(sys.argv[1:])))
