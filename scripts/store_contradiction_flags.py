"""Record-only: write each agent call's contradiction flags to agent_predictions.contradiction_flags (migration 0107).

Computes flags with shared.utils.call_contradictions.flag_contradictions over directional calls of the last --days days and stores them. Nothing reads
the column and no vote changes. Calls with no flag get an empty array (computed), calls outside the window stay NULL (not computed). Siblings made
before the claim-key fix are stored as 'sibling_pre_fix_artifact', as the module marks them. Dry run unless --apply; rerunning is idempotent.
Run: docker exec -i -w /app sentinel-api_gateway python - --days 90 [--apply] < scripts/store_contradiction_flags.py
"""
import argparse
import asyncio
import sys
from datetime import datetime
from typing import Any, Dict, List, Mapping, Sequence, Tuple

sys.path.insert(0, "/app")

from shared.utils.call_contradictions import flag_contradictions, summarize  # noqa: E402

_SQL = """SELECT id, agent_name, ticker, direction, occurred_at FROM agent_predictions
          WHERE occurred_at > NOW() - make_interval(days => $1) AND ticker IS NOT NULL AND direction IS NOT NULL AND agent_name IS NOT NULL"""
_UPDATE = "UPDATE agent_predictions SET contradiction_flags = $2 WHERE id = $1 AND contradiction_flags IS DISTINCT FROM $2"


def calls_from_rows(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """The module's call shape; a timestamp may arrive as text (the pool returns timestamps as strings)."""
    out = []
    for r in rows:
        at = r["occurred_at"]
        at = datetime.fromisoformat(at.replace("Z", "+00:00")) if isinstance(at, str) else at
        out.append({"id": r["id"], "agent_name": r["agent_name"], "ticker": r["ticker"], "direction": r["direction"], "day": at.date(), "at": at})
    return out


def updates_for(calls: Sequence[Mapping[str, Any]]) -> Tuple[List[Tuple[Any, List[str]]], Dict[str, int]]:
    """[(call id, flags)] for every call (empty list when none) and the summary counts."""
    flags = flag_contradictions(calls)
    return [(c["id"], list(flags.get(c["id"], []))) for c in calls], summarize(flags, len(calls))


async def main(days: int, apply: bool) -> None:
    from shared.db import get_timescale

    db = await get_timescale()
    rows = await db.query(_SQL, days) or []
    updates, summary = updates_for(calls_from_rows(rows))
    print(f"calls in {days} days: {len(rows)}; summary {summary}")
    if not apply:
        print("dry run: nothing written (pass --apply)")
        return
    for cid, fl in updates:
        await db.execute(_UPDATE, cid, fl)
    print(f"stored flags for {len(updates)} calls")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    asyncio.run(main(a.days, a.apply))
