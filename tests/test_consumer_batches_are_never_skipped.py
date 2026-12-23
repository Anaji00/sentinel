"""The correlator and the enricher read several partitions per poll. A partition that fails must be read again, together with every later one of the
same poll, and a batch the dead-letter topic already holds must not be read again (review of 23 Dec 2026).

Both service loops run here against a small in-memory broker: each partition has a position (what the next poll reads) and a committed offset."""
from __future__ import annotations

import asyncio
import json
from collections import namedtuple
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Dict, List
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiokafka.errors import IllegalStateError, KafkaConnectionError, MessageSizeTooLargeError

from shared.kafka import SentinelConsumer, Topics
from shared.utils.dlq_payload import park

TP = namedtuple("TP", "topic partition")


class _Broker:
    """Stands in for aiokafka's consumer, under the real SentinelConsumer."""

    def __init__(self, logs: Dict[TP, List[bytes]]):
        self.logs, self.position, self.committed, self.paused = logs, {tp: 0 for tp in logs}, {}, set()
        self.idle = 0

    def assignment(self):
        return set(self.logs)

    def _known(self, tps):
        for tp in tps:
            if tp not in self.logs:
                raise IllegalStateError(f"No current assignment for partition {tp}")

    def pause(self, *tps):
        self._known(tps)
        self.paused |= set(tps)

    def resume(self, *tps):
        self._known(tps)
        self.paused -= set(tps)

    def seek(self, tp, offset):
        self._known([tp])
        self.position[tp] = offset

    async def getmany(self, timeout_ms=0):
        await _real_sleep(0)
        out = {}
        for tp, log in self.logs.items():
            if tp not in self.paused and self.position[tp] < len(log):
                out[tp] = [SimpleNamespace(offset=o, value=log[o], topic=tp.topic) for o in range(self.position[tp], len(log))]
                self.position[tp] = len(log)
        if not out and not self.paused:
            self.idle += 1
            if self.idle > 3:
                raise asyncio.CancelledError          # nothing left to read: end the service loop
        return out

    async def commit(self, offsets):
        self._known(offsets)
        self.committed.update(offsets)


_real_sleep = asyncio.sleep


def _consumer(broker: _Broker) -> SentinelConsumer:
    c = SentinelConsumer.__new__(SentinelConsumer)
    c._c, c._started, c.batch_logger = broker, True, MagicMock()
    c.start, c.close = AsyncMock(), AsyncMock()
    return c


class _Producer:
    """The first `refusals` dead letters fail, as they do while the broker is away."""

    def __init__(self, refusals: int = 0):
        self.sent: List[Any] = []
        self.refusals = refusals
        self.start, self.close = AsyncMock(), AsyncMock()

    async def send(self, topic, data=None, key=None, headers=None):
        if topic == Topics.DLQ and self.refusals and "raw" in (data or {}):
            self.refusals -= 1
            raise KafkaConnectionError("broker away")
        self.sent.append((topic, data))

    def topic(self, name):
        return [d for t, d in self.sent if t == name]


def _patch(monkeypatch, mod, broker, producer, keep=()):
    def _tasks(coro, *a, **kw):
        if getattr(coro, "__name__", "") in keep:
            return asyncio.ensure_future(coro)
        if asyncio.iscoroutine(coro):
            coro.close()                               # the service's background loops play no part here
        return asyncio.ensure_future(_real_sleep(0))

    monkeypatch.setattr(mod, "SentinelConsumer", lambda *a, **kw: _consumer(broker))
    monkeypatch.setattr(mod, "SentinelProducer", lambda *a, **kw: producer)
    monkeypatch.setattr(mod, "safe_create_task", _tasks)
    for name in ("get_redis", "get_timescale", "get_neo4j"):
        monkeypatch.setattr(mod, name, AsyncMock(return_value=MagicMock()))
    monkeypatch.setattr(mod, "start_heartbeat_task", MagicMock(), raising=False)

    async def _no_wait(_sec=0):
        await _real_sleep(0)

    monkeypatch.setattr(mod.asyncio, "sleep", _no_wait)


def _run(coro) -> None:
    try:
        asyncio.run(asyncio.wait_for(coro, 30))
    except asyncio.CancelledError:
        pass


def _raw(n: int) -> bytes:
    return json.dumps({"source": "test", "occurred_at": datetime.now(timezone.utc).isoformat(), "raw_payload": {"n": n}}).encode()


def _enrichment(monkeypatch, broker, producer, write, enricher=None):
    import services.enrichment.main as em
    from shared.models.events import NormalizedEvent

    _patch(monkeypatch, em, broker, producer)
    monkeypatch.setattr(em, "bootstrap_database", AsyncMock())

    class _Enricher:
        async def enrich_batch(self, raws):
            return [NormalizedEvent(event_id=r.event_id, type="headline", occurred_at=r.occurred_at, source=r.source, headline="h",
                                    primary_entity=_entity(), anomaly_score=0.9, url=str(r.raw_payload["n"])) for r in raws]

    for name in ("_company_names", "_home_ticker_set", "add_peer_tags", "_attach_cross_domain_signals"):
        monkeypatch.setattr(em, name, AsyncMock(return_value={}))
    for name in ("MaritimeEnricher", "AviationEnricher", "NewsEnricher", "TradFiEnricher", "CryptoEnricher", "PredictionEnricher"):
        monkeypatch.setattr(em, name, lambda *a, **kw: enricher or _Enricher())
    scorer = MagicMock(restore_detector_state=AsyncMock(return_value={}))
    monkeypatch.setattr(em, "DynamicAnomalyScorer", lambda *a, **kw: scorer)
    monkeypatch.setattr(em, "DBWriter", lambda *a: write)
    monkeypatch.setattr(em, "VesselGapDetector", lambda *a: MagicMock())
    _run(em.main())


def _entity():
    from shared.models.events import Entity
    return Entity(id="ACME", type="company", name="Acme")


class _Writer:
    def __init__(self, down: bool = False):
        self.down, self.rows, self.calls = down, [], 0
        self.write_vessel_positions_batch = AsyncMock()

    async def write_events_batch(self, events):
        self.calls += 1
        if self.down:
            raise RuntimeError("database down")
        self.rows += [int(e.url) for e in events]


def test_a_failed_database_write_parks_the_batch_once_and_commits(monkeypatch: pytest.MonkeyPatch) -> None:
    tp = TP(Topics.RAW_NEWS, 0)
    broker, producer, writer = _Broker({tp: [_raw(0), _raw(1)]}), _Producer(), _Writer(down=True)
    _enrichment(monkeypatch, broker, producer, writer)
    assert len(producer.topic(Topics.DLQ)) == 2 and writer.calls == 3      # three attempts of one batch, one dead letter an event
    assert broker.committed == {tp: 2}
    assert not producer.topic(Topics.ENRICHED_EVENTS)                       # never published without a row


def test_an_enrichment_batch_is_read_again_until_its_dead_letter_is_taken(monkeypatch: pytest.MonkeyPatch) -> None:
    bad, good = TP(Topics.RAW_NEWS, 0), TP(Topics.RAW_NEWS, 1)
    broker, producer, writer = _Broker({bad: [b"not json", _raw(1)], good: [_raw(2)]}), _Producer(refusals=2), _Writer()
    _enrichment(monkeypatch, broker, producer, writer)
    assert broker.committed == {bad: 2, good: 1}
    assert len(producer.topic(Topics.DLQ)) == 1
    assert sorted(writer.rows) == [1, 2]                                     # the readable neighbour is stored once, not once per try


@pytest.mark.parametrize("batched", [True, False])
def test_one_failed_item_of_a_batch_is_parked_with_its_own_body(monkeypatch: pytest.MonkeyPatch, batched: bool) -> None:
    """Only the ids of the whole batch were parked until 23 Dec 2026, so the failed event could not be replayed after its offset was committed."""
    from services.enrichment.item_failures import gather_items
    from shared.models import RawEvent

    async def _one(raw):
        if raw.raw_payload["n"] == 1:
            raise ConnectionError("cache away")

    class _Batched:
        async def enrich_batch(self, raws):
            return await gather_items([(r, _one(r)) for r in raws])

    class _Single:
        enrich = staticmethod(_one)

    tp = TP(Topics.RAW_NEWS, 0)
    broker, producer = _Broker({tp: [_raw(0), _raw(1), _raw(2)]}), _Producer()
    _enrichment(monkeypatch, broker, producer, _Writer(), _Batched() if batched else _Single())
    (parked,) = producer.topic(Topics.DLQ)
    assert parked["topic"] == Topics.RAW_NEWS and "ConnectionError" in parked["error"]        # the worker tells a temporary failure by its type
    assert RawEvent(**parked["raw"]).raw_payload == {"n": 1}
    assert broker.committed == {tp: 3}


@pytest.mark.parametrize("module, cls, method, source, payload", [
    ("crypto", "CryptoEnricher", "_enrich_whale_transfer", "base_rpc", {}),
    ("tradfi", "TradFiEnricher", "enrich", "sec_edgar", {}),
    ("maritime", "MaritimeEnricher", "_chokepoint_reading", "sar", {"instrument": "sentinel-1-sar"}),
    ("maritime", "MaritimeEnricher", "_static", "ais", {"MessageType": "ShipStaticData"}),
])
def test_each_batch_enricher_says_which_event_failed(monkeypatch: pytest.MonkeyPatch, module, cls, method, source, payload) -> None:
    import importlib

    from services.enrichment.item_failures import ItemFailure
    from shared.models import RawEvent

    enricher_cls = getattr(importlib.import_module(f"services.enrichment.enrichers.{module}"), cls)
    monkeypatch.setattr(enricher_cls, method, AsyncMock(side_effect=ValueError("bad")))
    raws = [RawEvent(source=source, raw_payload={**payload, "n": n}) for n in range(2)]
    failures = asyncio.run(enricher_cls.__new__(enricher_cls).enrich_batch(raws))
    assert all(isinstance(f, ItemFailure) for f in failures) and [f.raw for f in failures] == raws


def _enriched(n: int) -> bytes:
    from shared.models.events import NormalizedEvent
    e = NormalizedEvent(type="headline", occurred_at=datetime.now(timezone.utc), source="test", headline=f"h{n}", primary_entity=_entity(),
                        anomaly_score=0.0, url=str(n))
    return e.model_dump_json().encode()


def test_the_correlator_reads_again_the_failed_partition_and_every_later_one(monkeypatch: pytest.MonkeyPatch) -> None:
    import services.correlation.main as cm

    tps = [TP(Topics.ENRICHED_EVENTS, i) for i in range(3)]
    broker = _Broker({tps[0]: [_enriched(0)], tps[1]: [b"not json", _enriched(1)], tps[2]: [_enriched(2)]})
    producer = _Producer(refusals=2)
    seen: List[int] = []
    _patch(monkeypatch, cm, broker, producer, keep=("_run_tasks",))
    store = MagicMock(save_correlation=AsyncMock(return_value=False), add_event=AsyncMock(side_effect=lambda e: seen.append(int(e.url))))
    monkeypatch.setattr(cm, "EventStore", lambda *a, **kw: store)
    soft = MagicMock(embed_events=AsyncMock(return_value={}))
    monkeypatch.setattr(cm, "SoftCorrelator", lambda *a, **kw: soft)
    for name in ("StatisticalDiscoveryEngine", "CrossDomainHawkesCorrelator", "GeopoliticalCascadeEngine", "ThemeWatch", "OllamaClient"):
        monkeypatch.setattr(cm, name, lambda *a, **kw: MagicMock())
    _run(cm.main())
    assert broker.committed == {tps[0]: 1, tps[1]: 2, tps[2]: 1}
    assert sorted(seen) == [0, 1, 2]                                         # nothing passed over, nothing correlated twice
    assert not broker.paused


def test_records_of_a_partition_gained_while_waiting_are_put_back() -> None:
    old, new = TP("t", 0), TP("t", 1)
    broker = _Broker({old: [b"a"]})
    consumer = _consumer(broker)

    async def go() -> Dict[TP, list]:
        await consumer.get_batch()

        async def work():
            await _real_sleep(0)
            broker.logs[new], broker.position[new] = [b"b"], 0               # a rebalance hands over a second partition, unpaused
            for _ in range(5):
                await _real_sleep(0)

        await consumer.poll_while(asyncio.ensure_future(work()))
        assert not broker.paused
        return await consumer.get_batch()

    assert [r.value for r in asyncio.run(go())[new]] == [b"b"]


def test_waiting_raises_what_the_work_raised_and_still_resumes() -> None:
    broker = _Broker({TP("t", 0): []})

    async def boom():
        raise RuntimeError("encoder")

    async def go():
        await _consumer(broker).poll_while(asyncio.ensure_future(boom()))

    with pytest.raises(RuntimeError, match="encoder"):
        asyncio.run(go())
    assert not broker.paused


def test_a_revoked_partition_does_not_stop_the_others_from_being_rewound() -> None:
    mine, revoked = TP("t", 0), TP("t", 1)
    broker = _Broker({mine: [b"a"]})
    broker.position[mine] = 1
    _consumer(broker).rewind({revoked: [SimpleNamespace(offset=4)], mine: [SimpleNamespace(offset=0)]})
    assert broker.position == {mine: 0}


def test_a_message_the_dead_letter_topic_can_never_take_is_parked_short() -> None:
    class _Small(_Producer):
        async def send(self, topic, data=None, key=None, headers=None):
            if len(json.dumps(data)) > 200_000:
                raise MessageSizeTooLargeError()
            await super().send(topic, data)

    p = _Small()
    asyncio.run(park(p, Topics.DLQ, {"error": "e", "topic": "t", "raw": {"body": "x" * 300_000}}))
    (kept,) = p.topic(Topics.DLQ)
    assert kept["error"] == "e" and kept["raw"]["truncated"] and kept["raw"]["reason"] == "MessageSizeTooLargeError"
    with pytest.raises(KafkaConnectionError):                                # an absent broker is worth trying again, so it is raised
        asyncio.run(park(_Producer(refusals=1), Topics.DLQ, {"raw": "x"}))
