"""Unit tests for PR-3: bridge dedupe/rollback, dlq-worker bounds/self-loop, Phase-5 relation_type, and watched:wallets."""
from __future__ import annotations

import asyncio
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from shared.kafka import Topics
from shared.models.ontology import VALID_PREDICATES
from shared.utils import courts as ct
from shared.utils import entity_resolution as er
from shared.utils import federal_register as fr
from shared.utils import lobbying as lb
from shared.utils import procurement as pr

ROOT = Path(__file__).resolve().parents[1]


def _load(rel: str, name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


def test_public_bridge_pass_post_dedupe_cap_and_rollback(monkeypatch: pytest.MonkeyPatch) -> None:
    pw4 = _load("services/collector-civic/public_wave4.py", "pw4_pr3_test")

    # 205 emissions where the first 200 are already seen -> #201..205 must still be sent!
    emissions = [(Topics.RAW_NEWS, f"k{i}", {"event_id": f"ev-{i}"}) for i in range(205)]
    monkeypatch.setattr(pw4.peb, "build_sec_red_flag_emissions", lambda _rows: emissions)
    for fn in (
        "build_cyber_breach_emissions",
        "build_cloud_outage_emissions",
        "build_recall_and_grant_emissions",
        "build_alt_reading_emissions",
        "build_aviation_and_hazard_emissions",
    ):
        monkeypatch.setattr(pw4.peb, fn, lambda *a, **kw: [])
    for fn in (
        "proposals_from_congress_trades",
        "proposals_from_fec_pacs",
        "proposals_from_fara",
        "proposals_from_muni_contracts_and_grants",
        "proposals_from_aviation_and_cyber",
    ):
        monkeypatch.setattr(pw4.pgp, fn, lambda *a, **kw: [])

    store = {f"sentinel:pub_bridge:ev:ev-{i}": "1" for i in range(200)}
    deleted: list[str] = []

    class FakeRedis:
        async def set(self, k, v, nx=False, ex=None):
            if nx and k in store:
                return False
            store[k] = v
            return True

        async def delete(self, k):
            deleted.append(k)
            store.pop(k, None)

    sent: list[str] = []

    class FakeProducer:
        async def send(self, _topic, payload, key=None):
            if payload["event_id"] == "ev-202":
                raise RuntimeError("kafka down")
            sent.append(payload["event_id"])

    db = SimpleNamespace(query=AsyncMock(return_value=[]))
    sent_ev, sent_pr = asyncio.run(pw4.public_bridge_pass(db, None, producer=FakeProducer(), raw_redis=FakeRedis()))
    assert sent_ev == 4 and sent_pr == 0
    assert sent == ["ev-200", "ev-201", "ev-203", "ev-204"]
    assert "sentinel:pub_bridge:ev:ev-202" in deleted


def test_public_bridge_proposal_dedupe_keys_are_distinct() -> None:
    pw4 = _load("services/collector-civic/public_wave4.py", "pw4_pr3_propkey")
    p1 = {"entity_id": "MSFT", "source": "cisa", "data": {"relation_type": "FLAGGED_BY", "target_id": "CISA", "properties": {"event_id": "CVE-1"}}}
    p2 = {"entity_id": "MSFT", "source": "cisa", "data": {"relation_type": "FLAGGED_BY", "target_id": "CISA", "properties": {"event_id": "CVE-2"}}}
    assert pw4._proposal_dedupe_key(p1) != pw4._proposal_dedupe_key(p2)


def test_dlq_worker_local_fallback_caps_retries_during_redis_outage() -> None:
    dlq = _load("services/dlq-worker/main.py", "dlq_worker_pr3_test")
    dlq._LOCAL_RETRY_COUNTS.clear()

    class BrokenRaw:
        async def get(self, _k):
            raise ConnectionError("redis down")

        async def set(self, _k, _v, ex=None):
            raise ConnectionError("redis down")

    fake_redis = SimpleNamespace(raw=BrokenRaw())
    key = "sentinel:dlq:retry:test-pr3"
    assert asyncio.run(dlq._get_retry_count(fake_redis, key)) == 0
    asyncio.run(dlq._set_retry_count(fake_redis, key, 2))
    assert asyncio.run(dlq._get_retry_count(fake_redis, key)) == 2


def test_dlq_worker_forbids_self_loop_and_rewinds_outer_errors() -> None:
    src = (ROOT / "services/dlq-worker/main.py").read_text(encoding="utf-8")
    assert "is_self_loop = original_topic == Topics.DLQ" in src
    assert "or is_self_loop" in src
    assert "if batches:\n                consumer.rewind(batches)" in src


def test_all_five_phase5_builders_emit_valid_relation_type() -> None:
    idx = er.CorporateGraphIndex(load_default_overrides=True)
    idx.add_subsidiary_links([er.SubsidiaryLink("Acme Cloud LLC", "MSFT", ownership_pct=100.0)])
    er_props = idx.build_graph_proposals()

    fr_docs = fr.parse_public_inspection({
        "results": [{
            "document_number": "2026-99901",
            "type": "Rule",
            "title": "Additional Semiconductor Export Controls impacting NVIDIA Corporation",
            "agencies": [{"name": "Bureau of Industry and Security", "slug": "industry-and-security-bureau"}],
        }]
    }, resolver=idx)
    fr_props = fr.build_regulatory_graph_proposals(fr_docs)

    docket = ct.classify_docket_materiality({
        "docket_id": 8801,
        "caseName": "United States of America v. Google LLC",
        "suitNature": "410 Anti-Trust",
    }, resolver=idx)
    ct_props = ct.build_docket_graph_proposals([docket])

    lb_props = lb.build_lobbying_graph_proposals([
        lb.LobbyingShock("AMZN", "AMZN", 2026, 1, 300_000, 100_000, 3.0, True, ("Defense",), ("DOD",), 0.9)
    ])
    pr_props = pr.build_contract_graph_proposals([
        pr.ContractShock(
            award_id="A1",
            recipient_name="Sikorsky",
            parent_ticker="LMT",
            awarding_agency="DOD",
            sub_agency="Army",
            award_usd=1e9,
            annual_revenue_usd=7e10,
            revenue_ratio=0.014,
            revenue_pct=1.4,
            tier="moderate",
            shock_score=0.7,
            is_material=True,
            start_date=None,
            description="Airframe contract",
            source="usaspending",
        )
    ])

    for group in (er_props, fr_props, ct_props, lb_props, pr_props):
        assert group
        for prop in group:
            data = prop["data"]
            assert "relation_type" in data and "relation" not in data
            assert data["relation_type"] in VALID_PREDICATES


def test_anomaly_scorer_uses_sismember_for_wallets_and_zscore_for_equities() -> None:
    from services.enrichment.anomaly_scorer import DynamicAnomalyScorer

    calls: list[tuple[str, str, str]] = []

    class FakeRaw:
        async def sismember(self, key, member):
            calls.append(("sismember", key, member))
            return 1

        async def zscore(self, key, member):
            calls.append(("zscore", key, member))
            return 1.0

    scorer = object.__new__(DynamicAnomalyScorer)
    scorer.redis = SimpleNamespace(raw=FakeRaw())
    assert asyncio.run(scorer.check_watchlist("0xabc", "wallets")) is True
    assert asyncio.run(scorer.check_watchlist("NVDA", "equities")) is True
    assert calls == [
        ("sismember", "sentinel:watched:wallets", "0xabc"),
        ("zscore", "sentinel:watched:equities", "NVDA"),
    ]


def test_retry_ceiling_holds_when_redis_reads_but_refuses_writes() -> None:
    """A full Redis (noeviction) still answers GET, so the stale stored count won over the local one and the message retried for ever."""
    dlq = _load("services/dlq-worker/main.py", "dlq_full_redis_test")
    raw = SimpleNamespace(get=AsyncMock(return_value="1"), set=AsyncMock(side_effect=RuntimeError("OOM command not allowed")))
    redis = SimpleNamespace(raw=raw)

    async def go() -> int:
        attempts = 0
        while (count := await dlq._get_retry_count(redis, "k")) < dlq.MAX_RETRIES and attempts < 10:
            await dlq._set_retry_count(redis, "k", count + 1)
            attempts += 1
        return attempts

    assert asyncio.run(go()) == dlq.MAX_RETRIES - 1

    # Once Redis takes the count again the local copy goes, so it cannot outlive the stored counter's expiry.
    raw.set = AsyncMock()
    asyncio.run(dlq._set_retry_count(redis, "k", 1))
    raw.get = AsyncMock(return_value=None)
    assert asyncio.run(dlq._get_retry_count(redis, "k")) == 0
