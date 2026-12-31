r"""What NEWS_NEEDS_A_MOVE=1 would have left of the last days' "Headline Market Impact Convergence" alerts, at three sizes of move. Changes nothing.

An alert stores its strongest pieces of evidence only, so one kept by weaker evidence is counted as lost.

The container does not hold scripts/, so it is piped in. From the repository, in cmd; the number is how many days:

    docker exec -i -w /app sentinel-correlation python - 7 < scripts\news_move_effect.py"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from typing import Any, Dict, List, Mapping, Sequence

sys.path.insert(0, str(Path.cwd()))

from shared.models.events import move_pct_sql  # noqa: E402
from shared.utils.equities import instrument_identity  # noqa: E402
from shared.utils.news_move import RULE_ID, can_be_the_reaction  # noqa: E402

SIZES = (1.0, 1.5, 3.0)


def kept(news: Mapping[str, Any], evidence: Sequence[Mapping[str, Any]], size: float) -> bool:
    """Whether two kinds of reading, or two subjects, are left: what the rule asks of its one clause."""
    subject = instrument_identity(str(news["about"] or ""))
    left = [e for e in evidence if can_be_the_reaction(e["type"], e["tags"], e["move"], tone=news["tone"], min_move=size,
                                                       own_stock=bool(subject) and instrument_identity(str(e["entity"] or "")) == subject)]
    return max(len({e["type"] for e in left}), len({e["entity"] for e in left})) >= 2


async def main(days: int = 7) -> int:
    from shared.db import get_timescale

    db = await get_timescale()
    alerts = await db.query("SELECT trigger_event_id::text AS trigger, supporting_event_ids::text[] AS evidence, alert_tier AS tier FROM correlations "
                            "WHERE rule_id = $1 AND detected_at > NOW() - make_interval(days => $2)", RULE_ID, days) or []
    wanted = sorted({i for a in alerts for i in (a["trigger"], *(a["evidence"] or ())) if i})
    events: Dict[str, Dict[str, Any]] = {}
    for k in range(0, len(wanted), 500):
        for r in await db.query("SELECT event_id::text AS id, type, primary_entity_id AS entity, coalesce(tags, '{}') AS tags, "
                                "(source_details->'story'->>'tone')::int AS tone, source_details->'story'->'facts'->0->>'ticker' AS about, "
                                f"{move_pct_sql()} AS move FROM events "
                                "WHERE event_id = ANY($1::uuid[]) AND occurred_at > NOW() - make_interval(days => $2)", wanted[k:k + 500], days + 3) or []:
            events[r["id"]] = dict(r)
    read: List[tuple] = [(events[a["trigger"]], [events[i] for i in a["evidence"] or () if i in events]) for a in alerts if a["trigger"] in events]
    print(f"{len(alerts)} alerts in {days} days, {len(read)} with their headline still stored")
    for size in (0.0, *SIZES):
        print(f"  kept with moves from {size}%: {sum(kept(news, found, size) for news, found in read)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].isdigit() else 7)))
