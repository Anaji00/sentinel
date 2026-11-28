"""Read-only. T1(c): 100 earnings releases for the owner to label by hand (reports/Agent retool plan - 27 Nov.md). No model call.

Draws stored original 8-K item 2.02 filings in a seeded random order, fetches each earnings-release exhibit from SEC (free, paced by sec_slot) and keeps the
first 100 whose text mentions guidance or outlook. It shows the passage, never any reader's answer, so the labels are independent of what is being judged.
Prints one JSON line per release, prefixed "ROW ".
Run: docker exec -i -w /app sentinel-agents-heavy python - < scripts/make_t1c_labelling_file.py > out.txt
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
from shared.utils.form4 import index_json_url  # noqa: E402
from shared.utils.sec_rate import sec_slot  # noqa: E402

SEED = 20261127
WANTED = 100
MAX_TRIED = 600
_SQL = """
    SELECT DISTINCT ON (filing_data->>'accession_number') filing_data, primary_entity_id AS ticker
    FROM events WHERE type = 'filing' AND summary LIKE 'Material 8-K Event%' AND summary LIKE '%2.02:%' AND headline NOT LIKE '%8-K/A%'
      AND filing_data->>'primary_doc_url' IS NOT NULL AND filing_data->>'accession_number' IS NOT NULL
    ORDER BY filing_data->>'accession_number', created_at
"""


async def get(session: aiohttp.ClientSession, url: str):
    await sec_slot()
    async with session.get(url, headers=SEC_HEADERS, timeout=aiohttp.ClientTimeout(total=60)) as resp:
        return resp.status, await resp.text(errors="replace")


async def main() -> None:
    db = await get_timescale()
    rows = await db.query(_SQL)
    order = list(range(len(rows)))
    random.Random(SEED).shuffle(order)
    kept = tried = failed = 0
    async with aiohttp.ClientSession() as session:
        for i in order[:MAX_TRIED]:
            if kept >= WANTED:
                break
            fd = rows[i]["filing_data"]
            fd = json.loads(fd) if isinstance(fd, str) else fd
            url, acc = str(fd["primary_doc_url"]), str(fd["accession_number"])
            tried += 1
            try:
                status, listing = await get(session, index_json_url(url) or "")
                if status != 200:
                    raise RuntimeError(f"listing {status}")
                names = [str(x.get("name")) for x in ((json.loads(listing).get("directory") or {}).get("item")) or []]
                release = fx.pick_documents(names, acc).get("release")
                if not release:
                    continue
                link = f"{url.rsplit('/', 1)[0]}/{release}"
                status, document = await get(session, link)
                if status != 200:
                    raise RuntimeError(f"release {status}")
                text = fx.text_of(document)
                passage = fx.guidance_passages(text)
                if not passage:
                    continue
            except Exception as exc:
                failed += 1
                print(f"FAILED {acc} {type(exc).__name__}: {exc}"[:200], flush=True)
                continue
            kept += 1
            print("ROW " + json.dumps({"accession": acc, "ticker": str(fd.get("ticker") or rows[i]["ticker"] or ""), "cik": str(fd.get("cik") or ""),
                                       "company": str(fd.get("company_name") or ""), "filed": str(fd.get("filing_date") or "")[:10],
                                       "release_url": link, "passage": passage}), flush=True)
    print(f"DONE kept={kept} tried={tried} failed={failed} stored={len(rows)}", flush=True)


asyncio.run(main())
