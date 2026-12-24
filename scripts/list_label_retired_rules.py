"""Read-only: correlation rules that are retired but would not be on people's verdicts alone, so the scenario tracker's old labels did it.

Rules the synthesiser wrote are deleted when retired and are not on this list. Reinstating one is the owner's decision
(shared/utils/rule_feedback.py reinstate_rule). Run it after the correlation service has restarted once, which records earlier retirements:
    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-correlation python - < scripts/list_label_retired_rules.py"""
import asyncio
import json
import sys
from collections import Counter

sys.path.insert(0, "/app")
from shared.db import get_redis  # noqa: E402
from shared.utils import rule_feedback as rf  # noqa: E402

LOG_KEY = "sentinel:feedback:log"


def _text(v) -> str:
    return v.decode() if isinstance(v, bytes) else str(v)


async def main() -> None:
    raw = (await get_redis()).raw
    said: Counter = Counter()
    against: Counter = Counter()
    for line in await raw.lrange(LOG_KEY, 0, -1) or []:
        entry = json.loads(_text(line))
        said[entry.get("rule_id")] += 1
        against[entry.get("rule_id")] += entry.get("verdict") != "useful"
    retired = {_text(k): json.loads(_text(v)) for k, v in (await raw.hgetall(rf.RETIRED_RULES_KEY) or {}).items()}
    print(f"{len(retired)} retired rule(s) on file")
    for rule_id, entry in sorted(retired.items()):
        live = rf.split_counts(await raw.hgetall(f"{rf.RULE_FEEDBACK_KEY}:{rule_id}") or {})
        old_labels = rf.retired_without_people(entry, (said[rule_id], against[rule_id]), live)
        print(f"{'OLD LABELS' if old_labels else 'people':10} {rule_id}: {entry.get('negative')} negative of {entry.get('total')} when retired "
              f"{str(entry.get('at'))[:10]}; people said {against[rule_id]} negative of {said[rule_id]} in the feedback log")


if __name__ == "__main__":
    asyncio.run(main())
