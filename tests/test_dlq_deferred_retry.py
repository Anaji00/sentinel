"""4 Dec 2026: graph updates were given up during short DNS failures, after retries 2, 4 and 8 seconds apart."""

import asyncio
import importlib.util
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("dlq_main_deferred", ROOT / "services/dlq-worker/main.py")
worker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(worker)


class _Raw:
    def __init__(self):
        self.z = {}

    async def zcard(self, key):
        return len(self.z)

    async def zadd(self, key, mapping):
        self.z.update(mapping)

    async def zrangebyscore(self, key, low, high, start=0, num=100):
        return [m for m, s in sorted(self.z.items(), key=lambda kv: kv[1]) if s <= high][:num]

    async def zrem(self, key, member):
        self.z.pop(member, None)


class _Redis:
    def __init__(self):
        self.raw = _Raw()


class _Producer:
    def __init__(self, fail=False):
        self.fail, self.sent = fail, []

    async def send(self, topic, raw):
        if self.fail:
            raise ConnectionError("down")
        self.sent.append((topic, raw))


def test_the_dns_errors_seen_are_temporary() -> None:
    for error in ("Couldn't connect to neo4j:7687", "Cannot resolve address neo4j:7687", "gaierror: Temporary failure in name resolution"):
        assert worker.is_temporary(error) and not worker.is_poison_pill(error, {"entity_id": "x"}), error
    assert not worker.is_temporary("field required")


def test_a_retry_waits_its_turn_and_leaves_the_list_only_once_sent() -> None:
    redis, raw = _Redis(), {"entity_id": "x"}
    assert asyncio.run(worker._defer(redis, "t", raw, 2, "fp", 1000.0))
    assert asyncio.run(worker._send_due(_Producer(), redis, 1119.0)) == 0
    assert asyncio.run(worker._send_due(_Producer(fail=True), redis, 1120.0)) == 0 and len(redis.raw.z) == 1
    producer = _Producer()
    assert asyncio.run(worker._send_due(producer, redis, 1120.0)) == 1 and producer.sent == [("t", raw)] and not redis.raw.z


def test_the_waits_fit_inside_the_retry_counter_and_a_full_or_broken_list_falls_back() -> None:
    assert len(worker.TRANSIENT_DELAYS_SEC) == worker.MAX_RETRIES and sum(worker.TRANSIENT_DELAYS_SEC) < worker.RETRY_COUNTER_TTL_SEC
    full = _Redis()
    full.raw.z = {str(k): 0.0 for k in range(worker.DEFERRED_MAX)}
    assert not asyncio.run(worker._defer(full, "t", {}, 1, "fp", 0.0))
    assert not asyncio.run(worker._defer(object(), "t", {}, 1, "fp", 0.0))
