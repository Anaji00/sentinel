"""Unit tests for PR-7: grading truthfulness, trial registry audit, OSINT evidence fail-closed, and agent integrity."""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import numpy as np
import pytest

from scripts import audit_osint_alpha as audit
from services.agents import adversarial_wargamer as aw
from services.agents import analyst_agent as aa
from services.agents import development_watch as dw
from services.agents import filing_extractor as fe
from services.agents import grades_v2_job as g2j
from services.agents import knowledge_graph_engine as kg
from services.agents import osint_evidence_job as oej
from services.agents import radar_agent as ra
from services.agents.base import InferenceShed
from services.agents.grader import Grader
from shared.utils import osint_features as of
from shared.utils import stock_features as sf
from shared.utils import track_record as tr

ROOT = Path(__file__).resolve().parents[1]


def test_track_record_grade_never_substitutes_zero_for_missing_spy() -> None:
    for spy_in, spy_out in ((None, 400.0), (400.0, None), (0.0, 400.0), (400.0, float("nan"))):
        res = tr.grade(1, 100.0, 110.0, spy_in, spy_out)
        assert res["ret"] == pytest.approx(0.10)
        assert res["spy_ret"] is None
        assert res["excess"] is None
        assert res["signed_excess"] is None
        assert res["hit"] is None


@pytest.mark.asyncio
async def test_grader_loads_spy_prior_week_skips_missing_spy_and_isolates_timers() -> None:
    days = [date(2026, 10, 1) + timedelta(days=k) for k in range(10)]
    seen_since: list[date] = []
    executed: list[tuple] = []

    class _Db:
        async def query(self, sql: str, *args):
            if "FROM recommendation_log" in sql and "created_at" in sql:
                return []
            if "FROM recommendation_log" in sql:
                return [{
                    "day": days[2], "horizon": "weekly", "ticker": "AAA",
                    "direction": 1, "entry_price": 100.0, "spy_entry_price": None,
                }]
            if "FROM signal_matrix_log" in sql or "FROM paper_trades" in sql:
                return []
            if "FROM daily_bars" in sql:
                seen_since.append(args[1])
                # No SPY bars -> must skip grading rather than assuming spy_ret=0.
                return [{"ticker": "AAA", "day": d, "close": 100.0 + i} for i, d in enumerate(days)]
            return []

        async def execute(self, sql: str, *args):
            executed.append((sql, args))

    class _Raw:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}

        async def set(self, k: str, v: str, **kw) -> None:
            self.kv[k] = v

    raw = _Raw()
    grader = Grader(_Db(), redis=raw)
    grader.producers = AsyncMock(side_effect=RuntimeError("boom"))
    grader.anomaly_calibration = AsyncMock(return_value={"producers": {"p1": {}}})
    grader._grade_options = AsyncMock(return_value=0)
    grader.ledger = AsyncMock(return_value={})

    with patch("services.agents.excess_grading.grade_pending", new=AsyncMock(return_value={"graded": 2})), \
         patch("services.agents.excess_grading.grade_beta_pending", new=AsyncMock(return_value={"graded": 1})), \
         patch("services.agents.excess_grading.grade_after_call_pending", new=AsyncMock(return_value={"graded": 1})), \
         patch("services.agents.call_horizons_job.grade_horizons_pending", new=AsyncMock(return_value={"graded": 1})):
        out = await grader.run_once()

    assert seen_since and seen_since[0] == days[2] - timedelta(days=7)
    assert out["ideas"] == 0
    assert executed == []
    assert grader._producers_at == 0.0
    assert grader._excess_at > 0.0
    assert grader._cal_at > 0.0
    assert out["excess_graded"] == 2
    assert out["calibrated_producers"] == 1


def test_public_and_alt_features_registered_in_trial_registry_only() -> None:
    expected = set(of.PUBLIC_TRIAL_FEATURE_NAMES) | {
        "alt_wiki_attention",
        "alt_retail_rel_yoy",
        "alt_transit_yoy",
    }
    assert expected.issubset(sf.TRIAL_REGISTRY.keys())
    assert expected.isdisjoint(sf.REGISTRY.keys())


def test_audit_osint_alpha_causal_deduped_and_cli() -> None:
    T, N = 50, 6
    panel = np.zeros((T, N), dtype=np.float64)
    fwd = np.full((T, N), 0.01, dtype=np.float64)
    # Seed 30 decreasing initial onsets across t=0..9 so only t=15 spikes clear the causal 80th percentile cutoff.
    for t in range(10):
        for j in range(3):
            panel[t, j] = 2.0 - 0.1 * t
    # Flat TTL forward-fill repeat on t=10..14 must NOT create new onsets.
    for t in range(10, 15):
        for j in range(3):
            panel[t, j] = panel[9, j]
    panel[15, 0] = 5.0
    panel[15, 1] = 5.0

    base = audit.event_study_excess_returns(panel, fwd, expected_sign=-1, min_history=10)
    # Mutating future rows after t=15 must not change earlier cutoff/event results if we slice before mutation.
    panel_future = panel.copy()
    panel_future[20:, :] = 999.0
    fwd_future = fwd.copy()
    fwd_future[20:, :] = -0.50
    sub_base = audit.event_study_excess_returns(panel[:20], fwd[:20], expected_sign=-1, min_history=10)
    sub_mut = audit.event_study_excess_returns(panel_future[:20], fwd_future[:20], expected_sign=-1, min_history=10)
    assert sub_base == sub_mut
    assert base["event_excess_bps"] == pytest.approx(-100.0)
    # Only the onset at t=15 (2 cells), not flat repeats at t=10..14.
    assert base["event_n"] == 2

    # purged_walk_forward_rank_ic deduplicates flat TTL repeats in n_obs.
    rng = np.random.default_rng(7)
    feat_flat = np.tile(rng.normal(size=(1, 10)), (40, 1))
    fwd_rand = rng.normal(size=(40, 10))
    wf = audit.purged_walk_forward_rank_ic(feat_flat, fwd_rand, horizon_days=2, n_folds=3)
    assert wf["n_obs"] <= 10 * wf["n_folds"] + 10  # only onset at fold start counted, not all 40*10 cells

    # audit_osint_features accepts feature_names=PUBLIC_TRIAL_FEATURE_NAMES
    dates = [date(2026, 1, 1) + timedelta(days=i) for i in range(60)]
    tickers = [f"T{j:02d}" for j in range(10)]
    closes = np.full((60, 10), 100.0)
    spy = np.full(60, 400.0)
    rep = audit.audit_osint_features({}, dates, tickers, closes, spy, feature_names=of.PUBLIC_TRIAL_FEATURE_NAMES, horizons=(1, 5), n_folds=3)
    assert set(rep["verdicts"].keys()) == set(of.PUBLIC_TRIAL_FEATURE_NAMES)

    args = audit.parse_args(["--group", "public", "--since-days", "180", "--json"])
    assert args.group == "public" and args.since_days == 180 and args.json is True
    assert set(audit._resolve_feature_group("all")) == set(of.OSINT_FEATURE_NAMES) | set(of.PUBLIC_TRIAL_FEATURE_NAMES)


@pytest.mark.asyncio
async def test_osint_evidence_job_preserves_cache_and_filters_packets() -> None:
    grant_sql = next(sql for fn, sql in oej._QUERIES if fn is oej.oe.federal_grant_events)
    assert "start_date <= CURRENT_DATE" in grant_sql

    class _FailingDb:
        async def query(self, sql: str, *args):
            raise RuntimeError("db down")

    raw = MagicMock()
    raw.pipeline = MagicMock()
    job = oej.OsintEvidenceJob(_FailingDb(), redis=raw)
    await job.run_once()
    raw.pipeline.assert_not_called()

    cutoff = date(2026, 12, 10)
    evs = [
        {"ticker": "AAPL", "source": "federal_register", "family": "federal_register", "observed_at": "2026-12-09", "materiality_score": 0.8, "horizon": "5d", "value": 1.0},
        {"ticker": "AAPL", "source": "federal_register", "family": "federal_register", "observed_at": "2026-12-12", "materiality_score": 0.8, "horizon": "5d", "value": 1.0},
        {"ticker": "AAPL", "source": "federal_register", "family": "federal_register", "observed_at": "2026-12-09", "materiality_score": 0.2, "horizon": "5d", "value": 1.0},
        {"ticker": "XOM", "source": "nasa_firms", "family": "firms_thermal", "is_flare": True, "observed_at": "2026-12-09", "horizon": "5d", "value": 1.0},
        {"ticker": "MSFT", "source": "federal_register", "family": "corpjet_cluster", "routine": True, "observed_at": "2026-12-09", "horizon": "5d", "value": 1.0},
    ]
    packets = of.build_high_grade_osint_packets(evs, as_of=cutoff)
    assert list(packets.keys()) == ["AAPL"]
    assert len(packets["AAPL"]) == 1


@pytest.mark.asyncio
async def test_radar_agent_surprise_pct_and_prune_fallback() -> None:
    agent = ra.RadarAgent.__new__(ra.RadarAgent)
    agent.name = "radar_agent"
    agent.logger = logging.getLogger("t")
    with patch.object(ra, "llm_disabled_for", return_value=True):
        out = await agent._decide_batch([("NVDA", {"ticker": "NVDA", "z_score": 0.0, "notional_usd": 0.0, "surprise_pct": 25.0})])
    assert out["NVDA"].investigate is True
    assert "25.0%" in out["NVDA"].rationale

    raw = MagicMock()
    raw.zcard = AsyncMock(return_value=ra.WATCHLIST_PRUNE_AT + 10)
    raw.zrange = AsyncMock(side_effect=[[(b"AAA", 1.0), (b"BBB", 2.0)], [b"OLD1", b"OLD2"]])
    raw.zrem = AsyncMock(return_value=2)
    agent.redis = SimpleNamespace(raw=raw)
    agent._execute_with_telemetry = AsyncMock(return_value=None)

    with patch.object(ra, "llm_disabled_for", return_value=True):
        await agent.prune_watchlist_if_needed()
    raw.zrem.assert_awaited_with(ra.WATCHED_EQUITIES_KEY, "OLD1", "OLD2")

    raw.zrem.reset_mock()
    raw.zrange = AsyncMock(side_effect=[[(b"AAA", 1.0), (b"BBB", 2.0)], [b"OLD3"]])
    with patch.object(ra, "llm_disabled_for", return_value=False):
        await agent.prune_watchlist_if_needed()
    raw.zrem.assert_awaited_with(ra.WATCHED_EQUITIES_KEY, "OLD3")


@pytest.mark.asyncio
async def test_filing_extractor_fails_closed_and_uses_budget() -> None:
    db = MagicMock()
    db.query = AsyncMock(return_value=[])
    raw = MagicMock()
    ext = fe.FilingExtractor(db, redis=raw)
    ext._ranked = AsyncMock(return_value=set())
    res = await ext.run_once(MagicMock(), MagicMock())
    assert res == {"filings": 0, "written": 0}
    db.query.assert_not_awaited()

    ext._documents = AsyncMock(return_value=[{"name": "ex991.htm", "url": "https://sec.gov/ex991.htm"}])
    ext._text = AsyncMock(return_value="Management discussed future outlook without a clear raise word.")
    ext._budget = MagicMock()
    ext._budget.try_acquire = AsyncMock(return_value=False)
    ext._budget.finish = AsyncMock()
    llm = MagicMock()
    llm.infer = AsyncMock()
    with patch.object(fe.fx, "pick_documents", return_value={"release": "ex991.htm", "body": None}), \
         patch.object(fe.fx, "guidance_passages", return_value="future outlook discussed"), \
         patch.object(fe.fx, "clear_direction", return_value=None):
        done, out = await ext._read(MagicMock(), llm, {"items": ["2.02"], "primary_doc_url": "https://sec.gov/idx"}, "AAPL", "0001")
    assert done is False and out is None
    assert ext._llm_calls == []
    llm.infer.assert_not_awaited()

    ext._budget.try_acquire = AsyncMock(return_value=True)
    llm.infer = AsyncMock(side_effect=RuntimeError("model err"))
    with patch.object(fe.fx, "pick_documents", return_value={"release": "ex991.htm", "body": None}), \
         patch.object(fe.fx, "guidance_passages", return_value="future outlook discussed"), \
         patch.object(fe.fx, "clear_direction", return_value=None):
        with pytest.raises(RuntimeError, match="model err"):
            await ext._read(MagicMock(), llm, {"items": ["2.02"], "primary_doc_url": "https://sec.gov/idx"}, "AAPL", "0001")
    ext._budget.finish.assert_awaited_once()


@pytest.mark.asyncio
async def test_development_watch_checks_get_cap_and_circuit_before_incr() -> None:
    raw = MagicMock()
    raw.get = AsyncMock(return_value=str(dw.DAILY_CAP))
    raw.incr = AsyncMock()
    watch = dw.DevelopmentWatch(MagicMock(), redis=SimpleNamespace(raw=raw), producer=MagicMock())
    llm = MagicMock()
    llm.is_circuit_open = MagicMock(return_value=False)
    with patch.object(dw.hosted_llm, "has_capacity", new=AsyncMock(return_value=True)):
        assert await watch._admitted("2026-12-22", llm) is None
    raw.incr.assert_not_awaited()

    raw.get = AsyncMock(return_value="0")
    llm.is_circuit_open = MagicMock(return_value=True)
    with patch.object(dw.hosted_llm, "has_capacity", new=AsyncMock(return_value=True)):
        assert await watch._admitted("2026-12-22", llm) is None
    raw.incr.assert_not_awaited()


@pytest.mark.asyncio
async def test_kg_engine_checks_both_caps_before_incr_and_refunds_on_shed() -> None:
    class _Raw:
        def __init__(self, kv: dict[str, str]) -> None:
            self.kv = dict(kv)
            self.incrs: list[str] = []
            self.decrs: list[str] = []

        async def get(self, k: str):
            return self.kv.get(k)

        async def incr(self, k: str) -> int:
            self.incrs.append(k)
            val = int(self.kv.get(k, "0")) + 1
            self.kv[k] = str(val)
            return val

        async def decr(self, k: str) -> int:
            self.decrs.append(k)
            val = int(self.kv.get(k, "0")) - 1
            self.kv[k] = str(val)
            return val

        async def expire(self, k: str, s: int) -> bool:
            return True

    now = datetime.now(timezone.utc)
    day_key = kg.KG_CALLS_KEY.format(day=now.date().isoformat())
    raw_full = _Raw({day_key: str(kg.KG_DAILY_CALL_CAP)})
    agent = kg.KnowledgeGraphEngine.__new__(kg.KnowledgeGraphEngine)
    agent.redis = SimpleNamespace(raw=raw_full)
    agent.model = "groq/openai/gpt-oss-20b"
    agent.fallback_model = "gemini/gemini-3.5-flash-lite"
    with patch.object(kg.hosted_llm, "has_capacity", new=AsyncMock(return_value=True)):
        assert await agent._may_call() is False
    assert raw_full.incrs == []

    raw_ok = _Raw({})
    agent.redis = SimpleNamespace(raw=raw_ok)
    agent.fetch_global_context = AsyncMock(return_value="")
    agent.get_cross_agent_context = AsyncMock(return_value="")
    agent._developments_block = AsyncMock(return_value="")
    agent._execute_with_telemetry = AsyncMock(side_effect=InferenceShed("shed"))
    items = [("k1", {"headline": "Test headline", "summary": "S", "anomaly_score": 0.9, "source": "news", "message": {"tags": []}})]
    with patch.object(kg.hosted_llm, "has_capacity", new=AsyncMock(return_value=True)):
        with pytest.raises(InferenceShed):
            await agent._extract_batch(items)
    assert len(raw_ok.incrs) == 2
    assert set(raw_ok.decrs) == set(raw_ok.incrs)


@pytest.mark.asyncio
async def test_analyst_agent_verifies_correlation_and_releases_slot() -> None:
    raw = MagicMock()
    raw.get = AsyncMock(return_value=json.dumps({"NVDA": {"percentile": 0.9}}))
    raw.hget = AsyncMock(return_value="1e11")
    raw.scard = AsyncMock(return_value=0)
    raw.sismember = AsyncMock(return_value=False)
    raw.sadd = AsyncMock()
    raw.srem = AsyncMock()
    raw.expire = AsyncMock()

    db = MagicMock()
    db.query_one = AsyncMock(return_value=None)
    agent = aa.AnalystAgent.__new__(aa.AnalystAgent)
    agent.redis = SimpleNamespace(raw=raw)
    agent.db = db
    agent.model = "qwen2.5:3b"
    agent.name = "analyst_agent"
    agent.logger = logging.getLogger("t")

    msg = {"primary_entity_id": "NVDA", "correlation_id": "00000000-0000-0000-0000-000000000001"}
    assert await agent.analyse(msg) is None
    raw.sadd.assert_not_awaited()

    db.query_one = AsyncMock(return_value={"?column?": 1})
    agent._view = AsyncMock(return_value=None)
    assert await agent.analyse(msg) is None
    raw.srem.assert_awaited()

    raw.srem.reset_mock()
    agent._view = AsyncMock(side_effect=InferenceShed("shed"))
    with pytest.raises(InferenceShed):
        await agent.analyse(msg)
    raw.srem.assert_awaited()


@pytest.mark.asyncio
async def test_wargamer_checks_rows_caps_before_incr_and_refunds_on_shed() -> None:
    class _Raw:
        def __init__(self, kv: dict[str, str]) -> None:
            self.kv = dict(kv)
            self.incrs: list[str] = []
            self.decrs: list[str] = []

        async def get(self, k: str):
            return self.kv.get(k)

        async def incr(self, k: str) -> int:
            self.incrs.append(k)
            val = int(self.kv.get(k, "0")) + 1
            self.kv[k] = str(val)
            return val

        async def decr(self, k: str) -> int:
            self.decrs.append(k)
            val = int(self.kv.get(k, "0")) - 1
            self.kv[k] = str(val)
            return val

        async def expire(self, k: str, s: int) -> bool:
            return True

    day_key = aw.DAILY_CAP_KEY.format(agent=aw.WARGAMER_V2_NAME, day=datetime.now(timezone.utc).strftime("%Y%m%d"))
    agent = aw.AdversarialWargamerAgent.__new__(aw.AdversarialWargamerAgent)
    agent.name = aw.WARGAMER_V2_NAME
    agent.model = "groq/qwen/qwen3.8-27b"
    agent.logger = logging.getLogger("t")

    with patch.dict("os.environ", {"WARGAMER_DAILY_CAP": "2"}):
        raw_full = _Raw({day_key: "2"})
        agent.redis = SimpleNamespace(raw=raw_full)
        assert await agent._within_daily_cap() is False
        assert raw_full.incrs == []

        raw_ok = _Raw({})
        agent.redis = SimpleNamespace(raw=raw_ok)
        db = MagicMock()
        db.query_one = AsyncMock(return_value=None)
        agent.db = db
        msg = {
            "primary_entity_id": "NVDA",
            "alert_tier": "CRITICAL",
            "description": "Severe disruption",
            "correlation_id": "00000000-0000-0000-0000-000000000002",
        }
        assert await agent.handle(msg) is None
        assert raw_ok.incrs == []

        db.query_one = AsyncMock(return_value={"?column?": 1})
        agent._fetch_subgraph_context = AsyncMock(return_value="")
        agent.get_cross_agent_context = AsyncMock(return_value="")
        agent._execute_wargame = AsyncMock(side_effect=InferenceShed("shed"))
        with pytest.raises(InferenceShed):
            await agent.handle(msg)
        assert raw_ok.incrs == [day_key]
        assert raw_ok.decrs == [day_key]


def test_grades_v2_sql_and_compose_d6_flags() -> None:
    import re
    import yaml

    match = re.search(r"~ '([^']+)'", g2j._SQL)
    assert match is not None
    pat = re.compile(match.group(1))
    assert pat.match("BRK.B") is not None
    assert pat.match("AAPL") is not None
    assert "ORDER BY detected_at ASC" in g2j._SQL

    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    for svc in ("agents-fast", "agents-heavy"):
        env = compose["services"][svc]["environment"]
        env_map = {item.split("=", 1)[0]: item.split("=", 1)[1] for item in env}
        assert env_map["EXCESS_ALIGNED_WINDOWS"] == "${EXCESS_ALIGNED_WINDOWS:-1}"
        # Off unless .env turns it on (owner, 24 Dec 2026): on by default, the next deploy would have started a new record unasked.
        assert env_map["AGENT_GRADE_RULE"] == "${AGENT_GRADE_RULE:-off}"
