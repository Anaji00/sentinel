"""Fills the record of followed Polymarket tokens from the last day's raw trades, so the first start that reads it does not begin with 60 markets.

Run once in collector-prediction after the code is in place and BEFORE that service is recreated. Without --apply it only counts. Writes one Redis key
(shared/utils/followed_markets.py) and never replaces a token already there. Kafka is read without a group, so no service's position moves.

    docker exec -i -w /app sentinel-prediction python - --apply < scripts/seed_followed_tokens.py
"""
import asyncio
import json
import os
import sys
import time
from typing import Dict

sys.path.insert(0, os.getcwd())

from shared.db import get_redis  # noqa: E402
from shared.kafka import Topics  # noqa: E402
from shared.utils import followed_markets  # noqa: E402

HOURS = 24
READ_FOR_SEC = 240


async def read_trades() -> Dict[str, str]:
    from aiokafka import AIOKafkaConsumer
    found: Dict[str, str] = {}
    consumer = AIOKafkaConsumer(Topics.RAW_PREDICTION, bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), group_id=None,
                                enable_auto_commit=False, fetch_max_bytes=2_000_000, max_partition_fetch_bytes=1_048_576)
    await consumer.start()
    try:
        parts = list(consumer.assignment())
        ends = await consumer.end_offsets(parts)
        starts = await consumer.offsets_for_times({p: int((time.time() - HOURS * 3600) * 1000) for p in parts})
        for p in parts:
            consumer.seek(p, starts[p].offset if starts.get(p) else ends[p])
        left = {p for p in parts if await consumer.position(p) < ends[p]}
        deadline = time.monotonic() + READ_FOR_SEC
        while left and time.monotonic() < deadline:
            for messages in (await consumer.getmany(*left, timeout_ms=3000, max_records=1000)).values():
                for m in messages:
                    try:
                        event = json.loads(m.value)
                    except ValueError:
                        continue
                    kept = followed_markets.from_trade(event.get("raw_payload") or {}, m.timestamp / 1000) if event.get("source") == "polymarket" else None
                    if kept:
                        found[kept[0]] = kept[1]
            left = {p for p in left if await consumer.position(p) < ends[p]}
        if left:
            print("The time ran out before every trade was read: the record will be partial.")
    finally:
        await consumer.stop()
    return found


async def main(apply: bool) -> None:
    usable, _ = followed_markets.read_back(found := await read_trades(), time.time())
    markets = {row["meta"]["slug"] for row in usable.values()}
    print(f"{len(found)} tokens traded in {HOURS} hours; {len(usable)} still open, in {len(markets)} markets.")
    if not apply:
        print("Nothing written. Add --apply to write them.")
        return
    raw = (await get_redis()).raw
    written = 0
    for token in usable:
        written += int(await raw.hsetnx(followed_markets.KEY, token, found[token]))
    print(f"{written} tokens written, {len(usable) - written} were there already.")


if __name__ == "__main__":
    asyncio.run(main("--apply" in sys.argv[1:]))
