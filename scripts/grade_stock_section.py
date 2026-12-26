"""Read-only: did the stock facts improve scenario signals? Prints counts until the registered size is reached, then the one reading
(reports/Stock facts in scenario prompts pre-registration - 23 Dec.md).
Run: MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-reasoning python - < scripts/grade_stock_section.py"""
import asyncio
import json
import sys
from typing import Any, Dict, List

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils import stock_section_trial as trial  # noqa: E402
from shared.utils.scenario_claims import VERSION as CLAIMS_VERSION  # noqa: E402

_SQL = """
    SELECT s.scenario_id::text AS id, s.initial_state->'stock_section'->>'arm' AS arm, s.research->'stocks' AS stocks,
           c.ticker, c.kind, c.bound, c.threshold, c.sessions
    FROM scenarios s JOIN scenario_claims c ON c.scenario_id = s.scenario_id AND c.version = $1
    WHERE s.initial_state->'stock_section'->>'arm' IN ('shown', 'held_out')
      AND (s.initial_state->'stock_section'->>'version')::int = $2
      AND s.research->'provenance'->'writer_switches' IS NULL      -- another prompt (SCENARIO_CITE_EVIDENCE, SCENARIO_MATCH_RECORD)
"""


def usual_moves(stocks: Any) -> Dict[str, Any]:
    rows = json.loads(stocks) if isinstance(stocks, str) else stocks
    return {r["ticker"]: (r.get("price") or {}).get("usual_daily_move") for r in rows or []}


async def main() -> None:
    db = await get_timescale()
    found: Dict[str, Dict[str, Any]] = {}
    rows: List[Any] = await db.query(_SQL, CLAIMS_VERSION, trial.VERSION) or []
    for r in rows:
        s = found.setdefault(r["id"], {"arm": r["arm"], "claims": [], "usual": usual_moves(r["stocks"])})
        s["claims"].append({k: r[k] for k in ("ticker", "kind", "bound", "threshold", "sessions")})
    print(json.dumps(trial.grade(list(found.values())), indent=2))


if __name__ == "__main__":
    asyncio.run(main())
