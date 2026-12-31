"""Put annual reports back in line for the customer links job when no model reading of them is on record.

Until CUSTOMER_FILINGS_RETRY, a report was marked read even when the hour's model allowance was spent or no model answered, and nothing noted which.
What is known is the opposite: model_job_checks (since 24 Dec 2026) holds one row for each report a model did read. Every other report marked read goes
back in line, including those with nothing for a model to read and those read before that table existed: reading one again changes nothing, it
costs one SEC request and, where the patterns fall short, one model call from the job's own hourly allowance.

--year 2026 takes only the reports filed that year: the newest of most companies, which is what a company's customers are read from today.
The older two years fill in past values of the customer features only.

A dry run by default. --apply first prints the accessions it takes off the list, so send the output to a file: SADD puts them back. It refuses to
write unless CUSTOMER_FILINGS_RETRY is 1 in the container, or the same reports would be lost again. No table is changed.

The container does not hold scripts/, so it is piped in. From the repository, in cmd; add --apply after the dash to write:

    docker exec -i -w /app -e PYTHONPATH=/app sentinel-factor-model python - < scripts\\reread_customer_filings.py"""
from __future__ import annotations

import asyncio
import sys
from typing import Any, Iterable, List

sys.path[:0] = ["/app"]

_READ_SQL = "SELECT DISTINCT task_id FROM model_job_checks WHERE job = 'customer_links_job'"


def to_reread(done: Iterable[Any], read: Iterable[str], year: str = "") -> List[str]:
    """Accessions marked read with no model reading on record; with a year ("2026"), only those filed in it."""
    names = {v.decode() if isinstance(v, bytes) else str(v) for v in done} - set(read)
    return sorted(a for a in names if not year or a.split("-")[1:2] == [year[-2:]])


def filed_year(args: List[str]) -> str:
    """The four digits after --year, or "" for every year. Anything else stops the run, so a slip can't mean every year."""
    if "--year" not in args:
        return ""
    value = "".join(args[args.index("--year") + 1:][:1])
    if len(value) != 4 or not value.isdigit():
        raise SystemExit("--year needs four digits, such as --year 2026")
    return value


async def main(apply: bool, year: str) -> int:
    from services.agents import customer_links_job as job
    from shared.db import get_redis, get_timescale
    from shared.utils import switches

    db, redis = await get_timescale(), await get_redis()
    raw = getattr(redis, "raw", redis)
    done = await raw.smembers(job.DONE_KEY)
    again = to_reread(done, [str(r["task_id"]) for r in await db.query(_READ_SQL) or []], year)
    checked = [k async for k in raw.scan_iter(match=job.CHECKED_KEY.format(ticker="*"), count=1000)]
    print(f"{len(done)} reports marked read, {len(again)} with no model reading on record{f' filed in {year}' if year else ''}, {len(checked)} companies marked checked")
    if not apply:
        print("Nothing was written. Add --apply to write.")
        return 0
    if not switches.set_on(switches.CUSTOMER_FILINGS_RETRY):
        print("CUSTOMER_FILINGS_RETRY is not 1 here, so nothing was written.")
        return 1
    print(f"-- Taken off {job.DONE_KEY}:")
    print("\n".join(again), flush=True)                     # before the write, so there is always a way back
    for keys, remove in ((again, lambda part: raw.srem(job.DONE_KEY, *part)), (checked, lambda part: raw.delete(*part))):
        for k in range(0, len(keys), 500):
            await remove(keys[k:k + 500])
    print(f"{len(again)} reports are back in line.")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main("--apply" in sys.argv, filed_year(sys.argv))))
