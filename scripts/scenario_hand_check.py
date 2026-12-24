"""Read-only: 60 random items for a person to read. `trail` (the default) prints statements with the evidence they were matched to;
`claims` prints predictions with the rule each was turned into, without saying whether they came true. The same 60 are drawn each time
from the same rows. More than 3 wrong of 60 fails either check.
Run: docker exec -i -w /app sentinel-reasoning python - trail < scripts/scenario_hand_check.py"""
import asyncio
import json
import random
import sys
from typing import Any, List

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils import scenario_record  # noqa: E402
from shared.utils.scenario_claims import VERSION as CLAIMS_VERSION  # noqa: E402

SAMPLE = 60
_TRAILS = "SELECT scenario_id::text AS id, trail FROM scenario_trails ORDER BY scenario_id"
_CLAIMS = ("SELECT ticker, text, kind, form, threshold, bound, negated, sessions, compiled_by FROM scenario_claims "
           "WHERE version = $1 AND kind IS NOT NULL ORDER BY scenario_id, n")


def drawn(rows: List[Any]) -> List[Any]:
    return random.Random(60).sample(rows, min(SAMPLE, len(rows)))


async def main(what: str) -> None:
    db = await get_timescale()
    if what == "claims":
        rows = await db.query(_CLAIMS, CLAIMS_VERSION) or []
        print(f"{len(rows)} compiled predictions stored")
        for i, r in enumerate(drawn(rows), 1):
            print(f"\n{i}. {r['ticker']}: \"{r['text']}\"\n   read as: {scenario_record.measure(r)} (by {r['compiled_by']})")
        return
    pairs = []
    for r in await db.query(_TRAILS) or []:
        trail = json.loads(r["trail"]) if isinstance(r["trail"], str) else r["trail"]
        pairs += [(s, [trail["items"][i] for i in s["items"]]) for s in trail["statements"] if s["items"]]
    print(f"{len(pairs)} statements with evidence stored")
    for i, (s, items) in enumerate(drawn(pairs), 1):
        print(f"\n{i}. [{s['status']}] {s['text']}" + (f"\n   not found: {', '.join(s['missing'])}" if s["missing"] else ""))
        for item in items:
            print(f"   - {item['kind']}: {item['text']}")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "trail"))
