"""Delete the old Wikipedia page-view rows from retail_attention_daily (tracking was removed on 26 Nov 2026). A dry run by default.

    MSYS_NO_PATHCONV=1 docker exec -w /app -e PYTHONPATH=/app sentinel-social python /tmp/delete_wikipedia_rows.py [--apply --backup /tmp/wikipedia_views.jsonl]

--apply first writes every matched row to --backup (JSON lines, never over an existing file), reads it back and checks the count, then deletes only
source = 'wikipedia_views' rows collected up to the newest one backed up. A container's /tmp is lost when it is recreated, so copy the backup to the
host right after: docker cp sentinel-social:/tmp/wikipedia_views.jsonl reports/wikipedia_views_backup_27nov.jsonl"""

import argparse
import asyncio
import json
from datetime import datetime
from pathlib import Path
from typing import Any, Dict

_COUNTS_SQL = "SELECT source, count(*) AS n, min(day) AS first, max(day) AS last, count(DISTINCT ticker) AS names FROM retail_attention_daily GROUP BY source ORDER BY source"
_ROWS_SQL = "SELECT day, ticker, source, metrics, collected_at FROM retail_attention_daily WHERE source = 'wikipedia_views' ORDER BY day, ticker"
_DELETE_SQL = "DELETE FROM retail_attention_daily WHERE source = 'wikipedia_views' AND collected_at <= $1"


async def _print_counts(db: Any, title: str) -> Dict[str, int]:
    rows = await db.query(_COUNTS_SQL) or []
    print(title)
    for r in rows:
        extra = f"  {r['names']} names, {r['first']} to {r['last']}" if "names" in r.keys() else ""
        print(f"  {r['source']:18} {r['n']:6}{extra}")
    return {r["source"]: int(r["n"]) for r in rows}


async def run(db: Any, apply: bool, backup: Path) -> Dict[str, int]:
    await _print_counts(db, "rows now")
    rows = [dict(r) for r in await db.query(_ROWS_SQL) or []]
    out = {"matched": len(rows), "backed_up": 0, "deleted": 0}
    if not apply:
        print(f"dry run: {len(rows)} wikipedia_views rows would be backed up to {backup} and deleted; nothing was written or changed")
        return out
    if not rows:
        print("no wikipedia_views rows: nothing to do")
        return out
    with open(backup, "x", encoding="utf-8") as handle:              # "x": an earlier backup is never overwritten
        for r in rows:
            handle.write(json.dumps(r, default=str) + "\n")
    written = sum(1 for line in backup.read_text(encoding="utf-8").splitlines() if json.loads(line)["source"] == "wikipedia_views")
    if written != len(rows):
        raise RuntimeError(f"backup holds {written} of {len(rows)} rows: nothing deleted")
    out["backed_up"] = written
    # The pool hands timestamps back as text, and asyncpg will not bind text to timestamptz (code review: --apply could never delete).
    newest = max(datetime.fromisoformat(r["collected_at"]) if isinstance(r["collected_at"], str) else r["collected_at"] for r in rows)
    await db.execute(_DELETE_SQL, newest)
    left = (await _print_counts(db, "rows after")).get("wikipedia_views", 0)
    out["deleted"] = len(rows) - left
    print(f"backed up {written} rows to {backup}; deleted {out['deleted']}; {left} wikipedia_views rows left. Copy the backup to the host now.")
    return out


async def _main() -> None:
    from shared.db import get_timescale

    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--backup", type=Path, default=Path("/tmp/wikipedia_views.jsonl"))
    args = ap.parse_args()
    await run(await get_timescale(), args.apply, args.backup)


if __name__ == "__main__":
    asyncio.run(_main())
