"""Read-only. Fetches the T1(b) filings from SEC EDGAR (free, paced by sec_slot) and prints one JSON line per filing, prefixed "ROW ".

The sample is registered in reports/Agent retool plan - 27 Nov.md, note 4. No model call and no database or Redis write beyond the shared SEC pacing key.
Run: docker exec -i -w /app sentinel-agents-heavy python - < scripts/fetch_reader_test_filings.py > out.txt
"""
import asyncio
import json
import random
import sys

sys.path.insert(0, "/app")
import aiohttp  # noqa: E402

from services.agents.filing_extractor import SEC_HEADERS  # noqa: E402
from shared.db import get_timescale  # noqa: E402
from shared.utils import filing_extract as fx  # noqa: E402
from shared.utils import reader as rd  # noqa: E402
from shared.utils.form4 import index_json_url  # noqa: E402
from shared.utils.sec_rate import sec_slot  # noqa: E402

SEED = 20261127
OTHERS = 200
_SQL = """
    SELECT DISTINCT ON (filing_data->>'accession_number') filing_data, primary_entity_id AS ticker, created_at
    FROM events WHERE type = 'filing' AND summary LIKE 'Material 8-K Event%' AND headline NOT LIKE '%8-K/A%'
      AND filing_data->>'primary_doc_url' IS NOT NULL AND filing_data->>'accession_number' IS NOT NULL
    ORDER BY filing_data->>'accession_number', created_at
"""


async def get(session: aiohttp.ClientSession, url: str):
    await sec_slot()
    async with session.get(url, headers=SEC_HEADERS, timeout=aiohttp.ClientTimeout(total=45)) as resp:
        return resp.status, await resp.text(errors="replace")


async def main() -> None:
    db = await get_timescale()
    rows = []
    for r in await db.query(_SQL):
        fd = r["filing_data"]
        fd = json.loads(fd) if isinstance(fd, str) else fd
        rows.append((r, fd))
    tested = [x for x in rows if rd.true_types(x[1].get("items"))]
    others = sorted((x for x in rows if not rd.true_types(x[1].get("items")) and x[1].get("items")), key=lambda x: x[1]["accession_number"])
    sample = tested + random.Random(SEED).sample(others, OTHERS)
    print(f"SAMPLE tested={len(tested)} others={OTHERS} of {len(others)}", flush=True)
    failed = 0
    async with aiohttp.ClientSession() as session:
        for r, fd in sample:
            acc = str(fd["accession_number"])
            out = {"accession": acc, "ticker": str(fd.get("ticker") or r["ticker"] or ""), "cik": str(fd.get("cik") or ""),
                   "company": str(fd.get("company_name") or ""), "filed": str(fd.get("filing_date") or "")[:10], "items": list(fd.get("items") or []),
                   "url": str(fd.get("primary_doc_url"))}
            try:
                status, listing = await get(session, index_json_url(out["url"]) or "")
                if status != 200:
                    raise RuntimeError(f"listing {status}")
                items = ((json.loads(listing).get("directory") or {}).get("item")) or []
                names = [str(i.get("name")) for i in items]
                body_name = fx.pick_documents(names, acc).get("body")
                if not body_name:
                    raise RuntimeError("no 8-K document in the listing")
                base = out["url"].rsplit("/", 1)[0]
                status, document = await get(session, f"{base}/{body_name}")
                if status != 200:
                    raise RuntimeError(f"document {status}")
                out.update(document=body_name, body=rd.masked_body(fx.text_of(document)))
                if not out["body"]:
                    raise RuntimeError("empty body")
            except Exception as exc:          # one filing's failure is that filing's
                failed += 1
                out["error"] = f"{type(exc).__name__}: {exc}"[:200]
            print("ROW " + json.dumps(out), flush=True)
    print(f"DONE fetched={len(sample) - failed} failed={failed}", flush=True)


asyncio.run(main())
