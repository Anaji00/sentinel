"""The developments register: nothing uncited gets in, a change is reported once, and the subject is never fixed in code."""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone

from shared.utils import developments as dv
from shared.utils import wallet_flows as wf

NOW = datetime(2026, 12, 13, tzinfo=timezone.utc)
THREAT = "Quantum computer breaks a test Bitcoin key faster than expected"
FIX = "Bitcoin developers activate quantum-resistant signatures"


def _dev(**kw) -> dv.Development:
    base = {"id": "Quantum threat to Bitcoin", "title": "Quantum threat to Bitcoin signatures", "effect": "more_risk", "status": "new",
            "affects": ["btc", "NOTREAL"], "words": ["quantum computer", "quantum-resistant signatures", "bitcoin"], "evidence": [1]}
    return dv.Development(**{**base, **kw})


def test_an_entry_needs_a_cited_headline_and_known_symbols() -> None:
    register, changes = dv.apply({}, dv.Update(developments=[_dev(), _dev(id="uncited", evidence=[9])]), [THREAT], [], NOW)
    assert list(register) == ["quantum-threat-to-bitcoin-signatures"] and [c["kind"] for c in changes] == ["new"]
    assert register["quantum-threat-to-bitcoin-signatures"]["affects"] == ["BTC"]
    assert "bitcoin" not in register["quantum-threat-to-bitcoin-signatures"]["words"], "a single word would match almost anything"
    assert {dv.SHIFT_TAG, dv.NEW_TAG, "exposes:BTC"} <= set(dv.tags_of(changes[0]))


def test_a_threat_being_removed_is_reported_as_a_turn_and_only_once() -> None:
    register, _ = dv.apply({}, dv.Update(developments=[_dev()]), [THREAT], [], NOW)
    over = dv.Update(developments=[_dev(effect="less_risk", status="resolved", evidence=[1])])
    register, changes = dv.apply(register, over, [FIX], [], NOW)
    assert [c["kind"] for c in changes] == ["turn"] and dv.TURN_TAG in dv.tags_of(changes[0])
    assert dv.headline_of(changes[0]).startswith("Resolved: Quantum threat")
    # The same headline again cannot flip it back.
    assert dv.apply(register, dv.Update(developments=[_dev()]), [FIX], [], NOW)[1] == []


def test_a_later_headline_is_recognised_and_old_entries_leave() -> None:
    register, _ = dv.apply({}, dv.Update(developments=[_dev()]), [THREAT], [], NOW)
    assert "exposes:BTC" in dv.recognise(register, "Lab unveils a new quantum computer")
    assert dv.recognise(register, "Quantum leap in sales") == []
    assert dv.prune(register, NOW + timedelta(days=dv.QUIET_DAYS + 1)) == {}
    assert dv.lines(register, {"BTC"}) and dv.lines(register, {"XLE"}) == []


def test_numbered_names_do_not_collide_and_an_empty_affects_is_read_from_the_words() -> None:
    oil = dv.Development(id="dev1", title="US naval blockade of Iran", effect="more_risk", status="new", evidence=[1])
    ban = dv.Development(id="dev1", title="Exchange withdrawals frozen", effect="more_risk", status="new", evidence=[1])
    register, _ = dv.apply({}, dv.Update(developments=[oil]), ["US naval blockade against Iran could trigger escalation"], [], NOW)
    register, changes = dv.apply(register, dv.Update(developments=[ban]), ["Binance freezes bitcoin withdrawals"], [], NOW)
    assert len(register) == 2 and [c["kind"] for c in changes] == ["new"] and "BTC" in changes[0]["affects"]
    assert "USO" in register["us-naval-blockade-of-iran"]["affects"], "nothing could join an entry that affects nothing"


def test_a_damaged_register_reads_as_empty() -> None:
    assert dv.parse("not json") == {} and dv.parse(json.dumps({"a": 1})) == {} and dv.parse(None) == {}


class _Redis:
    def __init__(self):
        self.store: dict = {}
        self.raw = self

    async def get(self, key):
        return self.store.get(key)

    async def set(self, key, value, **kw):
        self.store[key] = value

    async def incr(self, key):
        self.store[key] = int(self.store.get(key, 0)) + 1
        return self.store[key]

    async def expire(self, key, seconds):
        return True


def test_a_reading_publishes_each_change_as_a_headline(monkeypatch) -> None:
    from services.agents import development_watch as job
    from shared.kafka import Topics

    class Db:
        async def query(self, sql, *args):
            if "factor_scores_daily" in sql:
                return [{"ticker": "COIN"}]
            return [{"headline": f"{THREAT} {i}"} for i in range(6)]

    class Llm:
        # The reading checks the circuit first: a failing hosted model must not become a local call.
        def is_circuit_open(self, model):
            return False

        async def infer(self, *args, **kw):
            return dv.Update(developments=[_dev()])

    class Producer:
        sent: list = []

        async def send(self, topic, payload, key=None):
            self.sent.append((topic, payload))

    async def yes(*a, **k):
        return True

    monkeypatch.setattr(job.hosted_llm, "has_capacity", yes)
    redis, producer = _Redis(), Producer()
    watch = job.DevelopmentWatch(Db(), redis, producer)
    assert asyncio.run(watch.run_once(Llm(), NOW)) == 1
    topic, payload = producer.sent[0]
    assert topic == Topics.RAW_NEWS and payload["source"] == dv.SOURCE and dv.SHIFT_TAG in payload["raw_payload"]["tags"]
    assert dv.parse(redis.store[dv.REGISTER_KEY])


def test_co_signers_of_an_exchange_payment_join_its_list_unless_it_is_a_coinjoin() -> None:
    known = "34xp4vRoCGJym3xR7yCVPFHoCNxv4Twseo"
    senders = {known, "1" + "f" * 30}
    plain = {"out": [{"value": 5}, {"value": 9}]}
    assert wf.co_spenders(plain, senders, wf.EXCHANGE_WALLETS) == {"1" + "f" * 30: "Binance"}
    assert wf.co_spenders({"out": [{"value": 7}] * 6}, senders, wf.EXCHANGE_WALLETS) == {}
    assert wf.co_spenders(plain, {"1" + "f" * 30}, wf.EXCHANGE_WALLETS) == {}
