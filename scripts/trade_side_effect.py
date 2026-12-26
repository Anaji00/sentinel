r"""What CORRELATION_SAME_SIDE=1 and BLOCK_BUYS_AS_SALES=1 would have changed in the last days' stored alerts and trades. Changes nothing.

Same side: of the stored alerts of the two rules, how many keep evidence that points the way the trigger does. An alert stores its ten strongest pieces
of evidence, so one kept only by weaker evidence is counted as lost. Purchases: each stored large purchase's score as a sale of its size would have been
raised. Purchases under the store's floor of 0.35 were never kept, so those a higher score would let in are not counted.

The container does not hold scripts/, so it is piped in. From the repository, in cmd; the number is how many days:

    docker exec -i -w /app sentinel-correlation python - 60 < scripts\trade_side_effect.py"""
from __future__ import annotations

import asyncio
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Mapping, Sequence

sys.path.insert(0, str(Path.cwd()))

from shared.models.events import move_pct_sql  # noqa: E402
from shared.utils.trade_side import side_of  # noqa: E402

# The kinds of evidence each rule needs, one set for each of its clauses.
NEEDS = {"rule_informed_trading_sequence": ({"insider_trade"}, {"options_flow"}),
         "rule_options_darkpool_surge": ({"dark_pool", "equity_block", "market_anomaly", "price_anomaly", "insider_trade"},)}
MAX_SHARE = 0.55                        # MAX_TOTAL_LIFT_SHARE in services/enrichment/enrichers/tradfi.py
FIXED = {"watchlist_boost": 0.15, "institutional_flow_x1.15": 0.15, "accumulation_sweep_x1.1": 0.1}
FLOORS = (0.5, 0.65, 0.8)


def verdict(rule_id: str, trigger: Mapping[str, Any], evidence: Sequence[Mapping[str, Any]]) -> str:
    """kept, or why the alert would not have been raised."""
    side = side_of(trigger["type"], trigger["tags"], trigger["move"])
    if not side:
        return "trigger does not say which way"
    for kinds in NEEDS[rule_id]:
        sides = [side_of(e["type"], e["tags"], e["move"]) for e in evidence if e["type"] in kinds]
        if side not in sides:
            return "evidence points the other way" if -side in sides else "evidence does not say which way, or is not stored"
    return "kept"


def as_a_sale(score: float, tags: Sequence[str], notional: float, adjustments: Sequence[Mapping[str, Any]]) -> float:
    """A stored purchase's score, raised as a sale of its size is. The extra comes off the room left, inside the same allowance."""
    spent = sum(float(a.get("delta") or 0.0) if a.get("reason") == "frequency_boost" else FIXED.get(str(a.get("reason")), 0.0) for a in adjustments)
    extra = (0.0 if "dark_pool_print" in tags else 0.2) + (0.2 if notional > 5_000_000 else 0.0)
    return score + (1.0 - score) * min(max(0.0, MAX_SHARE - spent), extra)


def _loaded(value: Any) -> List[Dict[str, Any]]:
    got = json.loads(value) if isinstance(value, str) else value
    return got if isinstance(got, list) else []


async def main(days: int = 60) -> int:
    from shared.db import get_timescale

    db = await get_timescale()
    alerts = await db.query("SELECT rule_id, trigger_event_id::text AS trigger, supporting_event_ids::text[] AS evidence FROM correlations "
                            "WHERE rule_id = ANY($1::text[]) AND detected_at > NOW() - make_interval(days => $2)", list(NEEDS), days) or []
    wanted = sorted({i for a in alerts for i in (a["trigger"], *(a["evidence"] or ())) if i})
    events: Dict[str, Dict[str, Any]] = {}
    for k in range(0, len(wanted), 500):
        for r in await db.query(f"SELECT event_id::text AS id, type, coalesce(tags, '{{}}') AS tags, {move_pct_sql()} AS move FROM events "
                                "WHERE event_id = ANY($1::uuid[]) AND occurred_at > NOW() - make_interval(days => $2)", wanted[k:k + 500], days + 10) or []:
            events[r["id"]] = dict(r)
    for rule_id in NEEDS:
        rows = [a for a in alerts if a["rule_id"] == rule_id]
        read = [a for a in rows if a["trigger"] in events]
        said = Counter(verdict(rule_id, events[a["trigger"]], [events[i] for i in a["evidence"] or () if i in events]) for a in read)
        print(f"{rule_id}: {len(rows)} alerts in {days} days, {len(read)} with their trigger still stored")
        for what, n in said.most_common():
            print(f"  {n:5d}  {what}")

    blocks = await db.query("SELECT anomaly_score AS score, tags, financial_data->>'premium_usd' AS premium, score_adjustments AS adj, "
                            "financial_data->>'notional_usd' AS notional FROM events WHERE type = 'equity_block' AND tags && ARRAY['aggressor_buy', 'aggressor_sell'] "
                            "AND occurred_at > NOW() - make_interval(days => $1)", days) or []
    buys = [b for b in blocks if "aggressor_buy" in b["tags"]]
    sales = [b for b in blocks if "aggressor_sell" in b["tags"]]
    now = [float(b["score"]) for b in buys]
    then = [as_a_sale(float(b["score"]), b["tags"], float(b["notional"] or b["premium"] or 0), _loaded(b["adj"])) for b in buys]
    print(f"Large trades in {days} days: {len(buys)} purchases, {len(sales)} sales")
    for floor in FLOORS:
        sold = sum(float(b["score"]) >= floor for b in sales)
        print(f"  scored {floor} or more: purchases {sum(x >= floor for x in now)} -> {sum(x >= floor for x in then)}, sales {sold}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].isdigit() else 60)))
