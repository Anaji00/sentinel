"""Unit tests for PR-4: LLM overload/quota gates, Hawkes scores, pattern judges, and dead pipelines."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import BaseModel

ROOT = Path(__file__).resolve().parents[1]


def _load_service_module(name: str, rel_path: str):
    svc_dir = str((ROOT / rel_path).parent)
    if svc_dir not in sys.path:
        sys.path.insert(0, svc_dir)
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def test_inference_budget_contextvar_isolates_concurrent_claims():
    from shared.utils.inference_budget import InferenceBudget

    state = {"holder": None}

    class _Raw:
        async def set(self, key, val, ex=None, nx=False):
            if nx and state["holder"] is not None:
                return False
            state["holder"] = val
            return True

        async def get(self, key):
            return state["holder"]

        async def exists(self, key):
            return 1 if state["holder"] is not None else 0

        async def zrevrange(self, *a, **kw):
            return []

        async def zcard(self, *a, **kw):
            return 0

        async def zrem(self, *a, **kw):
            return 1

        async def hdel(self, *a, **kw):
            return 1

        async def delete(self, key):
            state["holder"] = None

    budget = InferenceBudget(redis_client=_Raw(), model="qwen3:0.6b", cooldown_sec=60, owner="w1")

    async def _run():
        assert await budget.try_acquire(score=1.0, skip_bar=True) is True
        first_claim = state["holder"]
        # Simulate another task overwriting Redis and acquiring on the same budget instance.
        async def _other_task():
            state["holder"] = None
            assert await budget.try_acquire(score=1.0, skip_bar=True) is True
            assert state["holder"] != first_claim
            assert await budget._held_by_another(budget.redis) is False

        await asyncio.create_task(_other_task())
        # Original task's ContextVar still holds first_claim, so it recognizes someone else owns the slot.
        assert await budget._held_by_another(budget.redis) is True

    asyncio.run(_run())


def test_ollama_allow_hosted_false_skips_hosted_route_and_blocks_hosted_only(monkeypatch):
    from shared.utils import hosted_llm
    from shared.utils.ollama import InferenceError, OllamaClient

    called = {"route": 0, "complete": 0}

    def _route(model, site=None):
        called["route"] += 1
        return [("groq", "llama")]

    async def _complete(*a, **kw):
        called["complete"] += 1
        return ("{}", ("groq", "llama"), {})

    monkeypatch.setattr(hosted_llm, "route_for", _route)
    monkeypatch.setattr(hosted_llm, "complete", _complete)
    monkeypatch.setattr(hosted_llm, "is_hosted", lambda m: "/" in str(m))

    client = OllamaClient(session=MagicMock(), model="groq/llama-test")

    with pytest.raises(InferenceError, match="unavailable"):
        asyncio.run(client._call_ollama("prompt", 0.0, "groq/llama-test", allow_hosted=False))

    assert called["route"] == 0
    assert called["complete"] == 0


def test_base_agent_sheds_hosted_only_without_try_acquire_and_does_not_retry_timeout(monkeypatch):
    from services.agents.base import SentinelAgent
    from shared.utils import hosted_llm
    from shared.utils.inference_budget import InferenceShed
    from shared.utils.ollama import InferenceError, InferenceTimeout, SchemaViolationError

    class _DummyAgent(SentinelAgent):
        output_topic = "test.out"

        async def handle(self, message):
            return None

    class _Out(BaseModel):
        answer: str

    def _make_agent(model_name: str, infer_side_effect):
        agent = _DummyAgent.__new__(_DummyAgent)
        agent.name = "test_agent"
        agent.model = model_name
        agent.fallback_model = None
        agent.logger = MagicMock()
        agent.redis = None
        agent.redis_client = None
        agent._producer = SimpleNamespace(_started=True, send=AsyncMock())
        agent._session = None
        agent._log_gate = MagicMock()
        agent._budget_weight = AsyncMock(return_value=1.0)
        agent._hosted_turn = AsyncMock(return_value=False)
        agent._hosted_share_left = AsyncMock(return_value=False)
        agent._budget_instance = SimpleNamespace(
            try_acquire=AsyncMock(return_value=True),
            passes_bar=AsyncMock(return_value=True),
            finish=AsyncMock(),
            release=AsyncMock(),
            mark_admitted=MagicMock(),
            last_pass="above_bar",
            last_refusal="",
        )
        agent._llm = SimpleNamespace(infer=AsyncMock(side_effect=infer_side_effect))
        return agent

    monkeypatch.setattr(hosted_llm, "is_hosted", lambda m: "/" in str(m))
    monkeypatch.setattr(hosted_llm, "has_capacity", AsyncMock(return_value=False))

    # 1. Hosted-only model without capacity sheds immediately without touching local try_acquire.
    a1 = _make_agent("groq/model-a", _Out(answer="ok"))
    with pytest.raises(InferenceShed):
        asyncio.run(a1._execute_with_telemetry({"event_id": "e1"}, "sys", "usr", _Out))
    a1._inference_budget.try_acquire.assert_not_awaited()
    a1._llm.infer.assert_not_awaited()

    # 2. InferenceTimeout on local model is NOT retried.
    monkeypatch.setattr(hosted_llm, "is_hosted", lambda m: False)
    a2 = _make_agent("qwen3:0.6b", InferenceTimeout("saturated"))
    with pytest.raises(InferenceTimeout):
        asyncio.run(a2._execute_with_telemetry({"event_id": "e2"}, "sys", "usr", _Out))
    assert a2._llm.infer.await_count == 1

    # 3. Non-schema InferenceError (e.g. 429) is NOT retried.
    a3 = _make_agent("qwen3:0.6b", InferenceError("429"))
    with pytest.raises(InferenceError):
        asyncio.run(a3._execute_with_telemetry({"event_id": "e3"}, "sys", "usr", _Out))
    assert a3._llm.infer.await_count == 1

    # 4. SchemaViolationError IS retried and forwards cache_ttl, fallback_model, allow_hosted.
    a4 = _make_agent("qwen3:0.6b", [SchemaViolationError("bad"), _Out(answer="fixed")])
    a4.fallback_model = "gemma:2b"
    out = asyncio.run(a4._execute_with_telemetry({"event_id": "e4"}, "sys", "usr", _Out, cache_ttl=0))
    assert out.answer == "fixed"
    assert a4._llm.infer.await_count == 2
    retry_kwargs = a4._llm.infer.await_args_list[1].kwargs
    assert retry_kwargs["cache_ttl"] == 0
    assert retry_kwargs["fallback_model"] == "gemma:2b"
    assert retry_kwargs["allow_hosted"] is False


def test_scenario_generator_does_not_retry_timeout_and_retries_schema(monkeypatch):
    import services.reasoning.scenario_generator as sg
    from shared.utils.ollama import InferenceTimeout, SchemaViolationError

    gen = sg.ScenarioGenerator.__new__(sg.ScenarioGenerator)
    gen.model = "qwen3:0.6b"
    gen.redis = None
    gen._get_session = lambda: MagicMock()
    gen._fetch_events = AsyncMock(return_value=[])
    gen._developments_block = AsyncMock(return_value="")
    gen._build_user_prompt = lambda *a, **kw: "prompt"

    cluster = SimpleNamespace(
        correlation_id="12345678-abcd",
        rule_id="RULE_1",
        rule_name="Test Rule",
        alert_tier=SimpleNamespace(name="HIGH"),
        trigger_event_id=None,
        supporting_event_ids=[],
    )

    sleep_mock = AsyncMock()
    monkeypatch.setattr(sg.asyncio, "sleep", sleep_mock)

    gen._limiter = asyncio.Semaphore(1)
    # Timeout: single call, no sleep, returns None.
    infer_timeout = AsyncMock(side_effect=InferenceTimeout("overload"))
    monkeypatch.setattr(sg, "OllamaClient", lambda *a, **kw: SimpleNamespace(infer=infer_timeout, learn_context_window=AsyncMock()))
    assert asyncio.run(gen.generate(cluster, {}, [])) is None
    assert infer_timeout.await_count == 1
    sleep_mock.assert_not_awaited()

    # SchemaViolationError: retried once with backoff, then returns None.
    infer_schema = AsyncMock(side_effect=SchemaViolationError("bad json"))
    monkeypatch.setattr(sg, "OllamaClient", lambda *a, **kw: SimpleNamespace(infer=infer_schema, learn_context_window=AsyncMock()))
    assert asyncio.run(gen.generate(cluster, {}, [])) is None
    assert infer_schema.await_count == 2
    assert sleep_mock.await_count == 1


def test_hawkes_loads_withscores_and_disambiguates_market_anomaly_db():
    from services.correlation.hawkes_correlator import CrossDomainHawkesCorrelator

    calls = []

    class _Raw:
        async def zrange(self, key, hi, lo, **kw):
            calls.append(kw)
            if kw.get("offset"):
                return []
            return [
                (json.dumps({"type": "market_anomaly", "domain": "crypto"}), 1700000001.0),
                (json.dumps({"type": "market_anomaly", "domain": "tradfi"}), 1700000010.0),
            ]

    h = CrossDomainHawkesCorrelator.__new__(CrossDomainHawkesCorrelator)
    h._redis = SimpleNamespace(raw=_Raw())
    h._db = None
    h.FIT_WINDOW_HOURS = 1
    h.MIN_EVENTS_FOR_FIT = 1

    streams = asyncio.run(h._load_historical_events())
    assert calls[0].get("withscores") is True
    assert streams["crypto"] == [1700000001.0]
    assert streams["tradfi"] == [1700000010.0]

    # DB fallback disambiguates crypto vs tradfi market_anomaly.
    class _Db:
        async def query(self, sql, *args):
            assert "source" in sql and "tags" in sql and "primary_entity_type" in sql
            return [
                {
                    "event_type": "market_anomaly",
                    "occurred_at": datetime(2026, 1, 1, 0, 0, 1, tzinfo=timezone.utc),
                    "source": "binance_ws",
                    "tags": ["crypto"],
                    "primary_entity_type": "crypto_asset",
                },
                {
                    "event_type": "market_anomaly",
                    "occurred_at": datetime(2026, 1, 1, 0, 0, 2, tzinfo=timezone.utc),
                    "source": "polygon_equities",
                    "tags": ["equity"],
                    "primary_entity_type": "equity",
                },
            ]

    h2 = CrossDomainHawkesCorrelator.__new__(CrossDomainHawkesCorrelator)
    h2._redis = None
    h2._db = _Db()
    h2.FIT_WINDOW_HOURS = 1
    h2.MIN_EVENTS_FOR_FIT = 10
    streams_db = asyncio.run(h2._load_historical_events())
    assert len(streams_db["crypto"]) == 1
    assert len(streams_db["tradfi"]) == 1


def test_all_six_pub_patterns_return_verdict_from_synthetic_closes():
    from shared.patterns import discover
    from shared.patterns.base import Check, Finding, Inputs, Verdict

    pub_ids = {
        "pub_accounting_distress",
        "pub_bank_fragility_pulse",
        "pub_barge_grain_chokepoint",
        "pub_cyber_cloud_shock",
        "pub_grid_nuclear_squeeze",
        "pub_policy_insider_trifecta",
    }
    patterns = {p.id: p for p in discover()[0] if p.id in pub_ids}
    assert set(patterns) == pub_ids

    start = date(2026, 1, 1)
    days = [start + timedelta(days=i) for i in range(60)]
    spy = {d: 100.0 for d in days}
    stock_series = {d: 100.0 + (0.1 if i % 2 == 0 else -0.1) for i, d in enumerate(days)}
    # Create a large post-session move on the finding day (days[45]).
    session = days[45]
    for i in range(46, 60):
        stock_series[days[i]] = 115.0

    closes = {"SPY": spy, "AAPL": stock_series, "CEG": stock_series, "ADM": stock_series}
    inputs = Inputs(now=datetime(2026, 2, 1, tzinfo=timezone.utc), rows={}, closes=closes)

    for pid, pat in patterns.items():
        assert pat.judge is not None, pid
        assert pat.needs_closes is True, pid
        tk = "CEG" if pid == "pub_grid_nuclear_squeeze" else ("ADM" if pid == "pub_barge_grain_chokepoint" else "AAPL")
        finding = Finding(
            subject=tk,
            session=session,
            headline="test",
            cause=["test"],
            stocks=[tk],
            checks=[Check(sessions=5, what="move")],
        )
        verdict = pat.judge(finding.checks[0], finding, inputs)
        assert isinstance(verdict, Verdict), f"{pid} returned {verdict!r}"
        assert verdict.held is True


def test_regulatory_uses_tuple_params_and_rotates_keywords():
    reg = _load_service_module("reg_pr4_test", "services/collector-macro/regulatory.py")
    reg._KEYWORD_CURSOR = 0
    seen_params = []

    class _Resp:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def json(self):
            return {"results": []}

    class _Session:
        def get(self, url, params=None, headers=None, timeout=None):
            seen_params.append(params)
            return _Resp()

    dedup = SimpleNamespace(is_seen=AsyncMock(return_value=False), mark_seen=AsyncMock())
    producer = SimpleNamespace(send=AsyncMock())
    asyncio.run(reg.poll_federal_register(_Session(), producer, dedup))
    asyncio.run(reg.poll_federal_register(_Session(), producer, dedup))

    assert len(seen_params) == 8
    for p in seen_params:
        assert isinstance(p, list)
        type_vals = [v for k, v in p if k == "conditions[type][]"]
        assert type_vals == ["RULE", "PRORULE", "NOTICE"]
    kws = [dict(p)["conditions[term]"] for p in seen_params]
    assert kws[:4] == reg.TARGET_KEYWORDS[:4]
    assert kws[4:8] == reg.TARGET_KEYWORDS[4:8]


def test_treasury_dts_paginates_and_drops_partial_oldest_boundary_day():
    macro = _load_service_module("macro_w4_pr4_test", "services/collector-macro/public_macro_wave4.py")
    calls = []

    class _Resp:
        status = 200

        def __init__(self, payload):
            self._payload = payload

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def json(self, content_type=None):
            return self._payload

    class _Session:
        def get(self, url, params=None, timeout=None):
            calls.append((url, dict(params)))
            page = int(params["page[number]"])
            if "operating_cash_balance" in url:
                return _Resp({"data": [], "meta": {"total-pages": 1}})
            if "deposits_withdrawals_operating_cash" in url:
                day = f"2026-12-{20 - page:02d}"
                rows = [
                    {
                        "record_date": day,
                        "transaction_catg": "Withheld Income and Employment Taxes",
                        "transaction_today_amt": "10",
                    }
                    for _ in range(500)
                ]
                return _Resp({"data": rows, "meta": {"total-pages": 10}})
            return _Resp({})

    written_points = []

    async def _store(db, feed, pts, backfill=False):
        written_points.extend(pts)
        return len(pts)

    macro.store_points = _store
    asyncio.run(macro.poll_treasury_and_nyfed(SimpleNamespace(), _Session()))
    flow_dates = {p.obs_date.isoformat() for p in written_points}
    assert "2026-12-19" in flow_dates
    assert "2026-12-15" not in flow_dates  # page 5 truncated boundary day dropped


def test_cfpb_rotation_and_boundary_drop_and_exec_comp_size_cap():
    exp = _load_service_module("corp_exp_pr4_test", "services/collector-filings/public_corp_expansion.py")
    exp._CFPB_CURSOR = 0
    store = {}

    class _Redis:
        async def get(self, k):
            return store.get(k)

        async def set(self, k, v):
            store[k] = v

    seen_companies = []

    class _Resp:
        status = 200
        headers = {}

        def __init__(self, payload):
            self._payload = payload

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def json(self, content_type=None):
            return self._payload

    class _Session:
        def get(self, url, params=None, headers=None, timeout=None):
            if "consumerfinance.gov" in url:
                if params["size"] == "0":       # the per-day counts of a full page (24 Dec 2026); this test is about the page itself
                    return _Resp({})
                seen_companies.append(params["company"])
                hits = [
                    {"_source": {"company": params["company"], "date_received": "2026-12-10", "product": "Card", "timely": "Yes"}}
                    for _ in range(499)
                ] + [
                    {"_source": {"company": params["company"], "date_received": "2026-12-01", "product": "Card", "timely": "Yes"}}
                ]
                return _Resp({"hits": {"hits": hits}})
            return _Resp({})

    db = SimpleNamespace(execute_many=AsyncMock())
    redis = _Redis()
    asyncio.run(exp.poll_cfpb_complaints(db, _Session(), raw_redis=redis))
    asyncio.run(exp.poll_cfpb_complaints(db, _Session(), raw_redis=redis))
    all_companies = list(exp.pcc.CFPB_COMPANY_TICKERS.keys())
    assert seen_companies[:16] == all_companies[:16]
    assert len(set(seen_companies)) == len(all_companies)
    # Verify boundary day 2026-12-01 was dropped.
    for call in db.execute_many.await_args_list:
        for row in call.args[1]:
            assert row[0].isoformat() != "2026-12-01"

    # Test 12 MiB cap on companyfacts in poll_exec_comp_xbrl.
    class _OversizeResp:
        status = 200
        headers = {"Content-Length": str(exp.MAX_COMPANYFACTS_BYTES + 1)}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class _SecSession:
        def get(self, url, headers=None, timeout=None):
            return _OversizeResp()

    db2 = SimpleNamespace(execute_many=AsyncMock())
    exp.sec_slot = AsyncMock()
    stored = asyncio.run(exp.poll_exec_comp_xbrl(db2, _SecSession(), {"User-Agent": "t"}, {"1045810": "NVDA"}))
    assert stored == 0
    db2.execute_many.assert_not_awaited()


def test_sec_slot_called_for_form4_and_company_facts_registry():
    tradfi = _load_service_module("tradfi_pr4_test", "services/collector-tradfi/main.py")
    cf = _load_service_module("cf_pr4_test", "services/collector-filings/company_facts.py")

    tradfi_slot = AsyncMock()
    tradfi.sec_slot = tradfi_slot

    class _JsonResp:
        def __init__(self, status, data=None, body=b""):
            self.status = status
            self._data = data
            self._body = body

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def json(self, content_type=None):
            return self._data

        async def read(self):
            return self._body

    class _Form4Session:
        def get(self, url, **kw):
            if url.endswith("index.json"):
                return _JsonResp(200, {"directory": {"item": [{"name": "doc4.xml"}]}})
            return _JsonResp(200, body=b"<ownershipDocument/>")

    tradfi.parse_form4 = lambda b: {"parsed": True}
    out = asyncio.run(
        tradfi._fetch_form4_document(
            _Form4Session(),
            "https://www.sec.gov/Archives/edgar/data/1234/000123456726000001/0001234567-26-000001-index.htm",
        )
    )
    assert out == {"parsed": True}
    assert tradfi_slot.await_count == 2

    cf_slot = AsyncMock()
    cf.sec_slot = cf_slot

    class _RegSession:
        def get(self, url, **kw):
            return _JsonResp(404)

    db = SimpleNamespace(query=AsyncMock(return_value=[]), execute_many=AsyncMock())
    asyncio.run(cf.sync(_RegSession(), {"User-Agent": "t"}, db))
    assert cf_slot.await_count == 1
