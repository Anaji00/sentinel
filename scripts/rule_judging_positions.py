"""Read-only: which paper positions would change size with RULES_JUDGED_ONCE=1, and how far each model-written rule is from its judgement.

The change has two parts, shown apart: (1) a model-written rule is graded under its own id instead of the name the model gave it, and (2) it is
judged once at 40 alert days instead of daily from day 10, and passes only if it also holds up with each day counted once. It grades three times from the live data and records nothing. Results of rules still
on trial are not shown. Needs migration 0171. Run it with the switch still off, and not during the nightly model run (it loads the grader's prices):
    docker exec -i -w /app sentinel-factor-model python - < scripts/rule_judging_positions.py > rule_judging_positions.txt"""
import asyncio
import json
import logging
import os
import sys
from types import SimpleNamespace
from typing import Any, Dict

sys.path.insert(0, "/app")
logging.disable(logging.WARNING)
from services.agents import auto_trader as tr  # noqa: E402
from services.agents.grader import Grader  # noqa: E402
from shared.db import get_redis, get_timescale  # noqa: E402
from shared.utils import producer_grades as pg, switches  # noqa: E402

SETTINGS = (("today", {}), ("by_id", {switches.GRADE_SYNTH_RULES_BY_ID: "1"}), ("once", {switches.RULES_JUDGED_ONCE: "1"}))


async def weights(db: Any, redis: Any, names: list, env: Dict[str, str]) -> tuple:
    """(the size factor per name, the strong rules, the grades) as the trader would set them from today's data under these settings."""
    for name in (switches.GRADE_SYNTH_RULES_BY_ID, switches.RULES_JUDGED_ONCE):
        os.environ[name] = env.get(name, "")
    grades = json.loads(json.dumps(await Grader(db, redis, store_rule_results=False).producers(), default=str))

    async def get(_key: str) -> str:
        return json.dumps(grades)

    rw = await tr.AutoTrader._risk_weights(SimpleNamespace(raw=SimpleNamespace(get=get), db=db), names)     # type: ignore[arg-type]
    return {n: (rw or {}).get(n, 1.0) for n in names}, pg.strong_move_families(grades), grades


def changes(before: Dict[str, float], after: Dict[str, float], sides: Dict[str, str]) -> list:
    """Names whose factor changes, with their share of their side before and after."""
    def share(w: Dict[str, float], n: str) -> float:
        return w[n] / (sum(x for m, x in w.items() if sides[m] == sides[n]) or 1.0)
    return [{"ticker": n, "side": sides[n], "size": f"{before[n]:g} -> {after[n]:g}",
             "share_of_side": f"{share(before, n):.2%} -> {share(after, n):.2%}"} for n in sorted(before) if before[n] != after[n]]


async def main() -> None:
    db, redis = await get_timescale(), await get_redis()
    book = json.loads(await redis.raw.get(tr.BOOK_KEY) or "{}")
    sides = {str(n).upper(): side for side in ("long", "short") for n in book.get(side) or []}
    print(f"Paper book: {len(sides)} names, rebuilt on {book.get('rebalanced_on')}, sizes last set on {book.get('risk_weights_set_on')}")
    print("Sizes are set when the book is rebuilt and hold for five sessions, so a change below happens at the next rebuild, on that day's alerts.")
    got = {}
    for label, env in SETTINGS:
        got[label] = await weights(db, redis, list(sides), env)
        print(f"{label}: {sum(w != 1.0 for w in got[label][0].values())} names held smaller; rules behind it: {sorted(got[label][1])}")
    for title, a, b in (("1. Caused by grading a rule under its own id", "today", "by_id"), ("2. Caused by judging it once", "by_id", "once"),
                        ("Both together", "today", "once")):
        rows = changes(got[a][0], got[b][0], sides)
        print(f"\n== {title}: {len(rows)} positions")
        for row in rows:
            print(json.dumps(row))
    stored = {(k.decode() if isinstance(k, bytes) else str(k)): json.loads(v)
              for k, v in (await redis.raw.hgetall("sentinel:correlation:dynamic_rules") or {}).items()}
    recent = await db.query(tr._RECENT_ALERTS_SQL, list(sides)) or []
    print("\n== Each model-written rule: where it stands (no_stock: set off by ships, aircraft or the like, so never judged), and the positions it would make smaller if it had passed by today")
    for rid, t in sorted((got["once"][2].get("rule_trials") or {}).items()):
        named = sorted({str(r["ticker"]).upper() for r in recent if r["rule_id"] == rid})
        print(json.dumps({"rule_id": rid, "name": stored.get(rid, {}).get("rule_name"), **t, "positions": named}))


if __name__ == "__main__":
    asyncio.run(main())
