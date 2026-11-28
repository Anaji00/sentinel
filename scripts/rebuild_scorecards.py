"""Rebuild agent scorecards only where they can be reproduced exactly (B5; owner approval, 27 Nov 2026). DRY RUN unless --apply.

Each live global card (Redis `sentinel:agents:scorecard:<agent>`) is rebuilt in memory from that agent's resolved rows in `agent_predictions`, in resolution order, with
the live code's own fold (prediction_scoring.fold_outcome, and a stored confidence of 0 or none read as 0.5, as rebuild_scorecard_if_missing does). "Reproduced
exactly" means the same made, correct and wrong counts and the same Brier and mean convictions. Only those cards may be rewritten; every other card is left as it is and
listed with what differs. Strategy and regime partitions are not touched: the rows do not store the regime. Outcomes come from the live resolver, not from daily bars,
so re-grading repaired bars does not change them: with unchanged outcomes, rewriting an exactly reproduced card changes only its derived weight and timestamp.
On --apply the old JSON of every card it rewrites is first saved to --backup, with its remaining TTL.
    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-api_gateway python - [--apply] [--backup /tmp/scorecards_backup.json] < scripts/rebuild_scorecards.py
"""
import argparse
import asyncio
import json
import sys

sys.path.insert(0, "/app")
from services.agents.prediction_scoring import AgentScorecard, fold_outcome  # noqa: E402
from shared.db import get_redis, get_timescale  # noqa: E402
from shared.utils.regrade_compare import card_mismatches  # noqa: E402

PREFIX = "sentinel:agents:scorecard:"
_ROWS = """
    SELECT confidence, outcome_correct FROM agent_predictions
    WHERE agent_name = $1 AND resolved_at IS NOT NULL AND outcome_correct IS NOT NULL ORDER BY resolved_at
"""


def rebuild(agent: str, rows) -> AgentScorecard:
    card = AgentScorecard(agent_name=agent)
    for r in rows:
        conf = r["confidence"]
        conviction = float(conf) if conf is not None and float(conf) > 0 else 0.5
        fold_outcome(card, bool(r["outcome_correct"]), max(0.0, min(1.0, conviction)))
    return card


async def main(apply: bool, backup: str) -> None:
    db, raw = await get_timescale(), (await get_redis()).raw
    keys = sorted([k.decode() if isinstance(k, bytes) else k async for k in raw.scan_iter(match=PREFIX + "*", count=500)])
    keys = [k for k in keys if ":" not in k[len(PREFIX):]]                 # global cards only
    exact, other = [], []
    for key in keys:
        agent = key[len(PREFIX):]
        stored = await raw.get(key)
        if not stored:
            continue
        live = json.loads(stored)
        card = rebuild(agent, await db.query(_ROWS, agent) or [])
        diff = card_mismatches(live, card.model_dump())
        (other if diff else exact).append((key, agent, stored, live, card, diff))
    print(f"global scorecards {len(exact) + len(other)}; reproduced exactly {len(exact)}; not reproducible {len(other)}; apply={apply}")
    for _, agent, _, live, card, _ in exact:
        print(f"  exact  {agent}: made {card.predictions_made} correct {card.predictions_correct} brier {card.brier_score:.4f} weight {live.get('consensus_weight')} -> {card.consensus_weight}")
    for _, agent, _, live, card, diff in other:
        print(f"  differs {agent}: live made {live.get('predictions_made')} correct {live.get('predictions_correct')} brier {float(live.get('brier_score') or 0):.4f}; "
              f"rows made {card.predictions_made} correct {card.predictions_correct} brier {card.brier_score:.4f}; {diff}")
    if not apply or not exact:
        return
    saved = {key: {"value": stored.decode() if isinstance(stored, bytes) else stored, "ttl": await raw.ttl(key)} for key, _, stored, _, _, _ in exact}
    with open(backup, "x", encoding="utf-8") as fh:                    # a second apply must not save rewritten cards over the originals
        json.dump(saved, fh)
    print(f"saved {len(saved)} cards to {backup}")
    for key, _, _, live, card, _ in exact:
        ttl = saved[key]["ttl"]
        card.last_calibrated_at = live.get("last_calibrated_at") or card.last_calibrated_at
        await raw.set(key, card.model_dump_json(), ex=ttl if ttl and ttl > 0 else None)
    print(f"rewrote {len(exact)} cards")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--backup", default="/tmp/scorecards_backup.json")
    args = parser.parse_args()
    asyncio.run(main(args.apply, args.backup))
