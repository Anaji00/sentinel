"""
tests/test_osint_phase6_loop_closure.py

Comprehensive unit tests for Phase 6 of the SENTINEL OSINT overhaul:
  1. Strict NATO/Admiralty provenance grading (A1-F6), freshness, corroboration,
     ProvenanceBadge payloads, and `pravda`-style SHA-256 immutable evidence chains.
  2. Hard bar-less entity isolation in `ConsensusEngine` (situational_consensus vs
     equity consensus_signals + verified exposure-matrix projection) and
     `prediction_scoring.record_prediction`.
  3. Point-in-time 7-feature OSINT feature store (strict no-lookahead truncation
     invariance, TRIAL_REGISTRY isolation) + A1-B2 gating into SignalMatrix,
     CaseFile, and AnalystAgent.
  4. Purged walk-forward RankIC + multi-horizon event study ablation auditor
     (`scripts/audit_osint_alpha.py`).
"""
from __future__ import annotations

import asyncio
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.audit_osint_alpha import audit_osint_features, benjamini_hochberg
from services.agents.analyst_agent import AnalystAgent
from services.agents.base import AgentBulletin
from services.agents.consensus_engine import ConsensusEngine, SITUATIONAL_CONSENSUS_KEY
from services.agents.prediction_scoring import PredictionScoringMixin
from shared.utils import case_file as cf
from shared.utils import signal_matrix as sm
from shared.utils.osint_features import (
    OSINT_FEATURE_NAMES,
    build_high_grade_osint_packets,
    build_osint_feature_rows,
)
from shared.utils.osint_provenance import (
    EvidenceChain,
    attach_osint_provenance,
    grade_osint_event,
)
from shared.utils.stock_features import REGISTRY, TRIAL_REGISTRY


# ── 1. ADMIRALTY PROVENANCE & PRAVDA EVIDENCE CHAINS ─────────────────────────


def test_admiralty_canonical_grades_and_freshness():
    obs = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    ing = datetime(2026, 12, 1, 12, 2, 30, tzinfo=timezone.utc)

    a1 = grade_osint_event("federal_register", observed_at=obs, ingested_at=ing, primary_ref="FR-2026-12345")
    b2 = grade_osint_event("sar_ais_fused", observed_at=obs, ingested_at=ing, primary_ref="S1A_IW_GRDH_1SDV")
    c3 = grade_osint_event("adsb_corpjet", observed_at=obs, ingested_at=ing)
    d4 = grade_osint_event("gdelt_velocity", observed_at=obs, ingested_at=ing)
    f6 = grade_osint_event("mystery_feed", observed_at=obs, ingested_at=ing)

    assert (a1.code, a1.is_high_grade, a1.freshness_sec) == ("A1", True, 150.0)
    assert (b2.code, b2.is_high_grade) == ("B2", True)
    assert (c3.code, c3.is_high_grade) == ("C3", False)
    assert (d4.code, d4.is_high_grade) == ("D4", False)
    assert (f6.code, f6.is_high_grade) == ("F6", False)

    badge = a1.to_provenance_badge()
    assert badge["admiraltyGrade"] == "A1"
    assert badge["sourceType"] == "live_measurement"
    assert badge["freshnessSec"] == 150.0
    assert badge["primaryRef"] == "FR-2026-12345"


def test_admiralty_corroboration_conservative_upgrade():
    # Corroborating D4 with a B2 source improves credibility by 1 (D4 -> D3), never reliability letter
    d3 = grade_osint_event("gdelt_velocity", corroborating_sources=["nasa_firms"])
    assert d3.code == "D3"
    assert not d3.is_high_grade

    # Corroborating C3 with an A1 primary source upgrades credibility to C2, keeping reliability C
    c2 = grade_osint_event("adsb_corpjet", corroborating_sources=["sec_edgar"])
    assert c2.code == "C2"
    assert not c2.is_high_grade


def test_pravda_evidence_chain_integrity_and_tamper_detection():
    chain = EvidenceChain(alert_id="osint-alert-001")
    a1 = grade_osint_event("portwatch", primary_ref="portwatch:hormuz:2026-12-01", primary_url="https://portwatch.imf.org/")
    b2 = grade_osint_event("sar_ais_fused", primary_ref="S1A_20261201T040000")

    chain.append(
        kind="primary_source",
        source="portwatch",
        ref_id="portwatch:hormuz:2026-12-01",
        summary="Hormuz tanker transit z-score -2.8",
        grade=a1,
    )
    chain.append(
        kind="fusion",
        source="sar_ais_fused",
        ref_id="S1A_20261201T040000",
        summary="2 verified dark tanker detections in Hormuz approach",
        grade=b2,
    )
    chain.append(
        kind="exposure_mapping",
        source="domain_bridges",
        ref_id="XOM:revenue_share:0.22:5d",
        summary="Mapped Hormuz stress to XOM via verified exposure matrix",
        admiralty_code="B2",
    )

    assert chain.verify() is True
    payload = chain.as_explainability_payload()
    assert payload["chain_verified"] is True
    assert len(payload["primary_sources"]) == 1
    assert payload["primary_sources"][0]["ref_id"] == "portwatch:hormuz:2026-12-01"

    # Tamper with link 1 summary -> hash chain verification MUST fail
    tampered_dict = chain.as_dict()
    tampered_dict["links"][1]["summary"] = "Forged dark vessel count: 99"
    tampered = EvidenceChain.from_dict(tampered_dict)
    assert tampered.verify() is False

    enriched = attach_osint_provenance(
        {"id": "ev-1", "source": "portwatch", "occurred_at": "2026-12-01T10:00:00Z"},
        evidence_chain=chain,
    )
    assert enriched["admiralty_provenance"]["admiralty_code"] == "A1"
    assert enriched["provenance_badge"]["admiraltyGrade"] == "A1"
    assert enriched["evidence_chain"]["chain_verified"] is True


# ── 2. BAR-LESS ENTITY ISOLATION (CONSENSUS + PREDICTION SCORING) ────────────


class _FakeRawRedis:
    def __init__(self) -> None:
        self.kv: Dict[str, Any] = {}
        self.hashes: Dict[str, Dict[str, str]] = {}

    async def get(self, key: str) -> Any:
        return self.kv.get(key)

    async def set(self, key: str, value: Any, ex: int | None = None, nx: bool = False) -> bool:
        if nx and key in self.kv:
            return False
        self.kv[key] = value
        return True

    async def hget(self, key: str, field: str) -> Any:
        return self.hashes.get(key, {}).get(field)

    async def hmget(self, key: str, *fields: str) -> List[Any]:
        h = self.hashes.get(key, {})
        return [h.get(f) for f in fields]

    async def scan(self, cursor: int = 0, match: str = "*", count: int = 50):
        return 0, []

    async def mget(self, keys: List[str]):
        return [self.kv.get(k) for k in keys]


class _FakeRedis:
    def __init__(self) -> None:
        self.raw = _FakeRawRedis()


def test_consensus_engine_isolates_barless_entities_and_projects_verified_exposures(monkeypatch):
    redis = _FakeRedis()
    engine = ConsensusEngine(redis_client=redis)

    # Mark our test agent as proven/influencing
    monkeypatch.setattr("services.agents.consensus_engine.influences", lambda _name: True)

    async def _identity_resolve(_r, sym: str) -> str:
        return sym

    monkeypatch.setattr("services.agents.consensus_engine.resolve_entity", _identity_resolve)

    bulletins = [
        AgentBulletin(
            agent_name="geopolitical_analyst",
            bulletin_type="signal",
            ticker="ETD8MY",
            expected_direction="down",
            conviction=0.75,
            summary="Flight ETD8MY diverted near conflict zone",
            payload={"entity_kind": "aircraft", "admiralty_grade": "C3"},
        ),
        AgentBulletin(
            agent_name="maritime_analyst",
            bulletin_type="signal",
            ticker="SAMANYOLU",
            expected_direction="down",
            conviction=0.80,
            summary="Vessel SAMANYOLU dark gap + draft change",
            payload={
                "entity_kind": "vessel",
                "admiralty_grade": "B2",
                "osint_exposures": [
                    # Valid verified exposure -> SHOULD project to XOM
                    {"ticker": "XOM", "revenue_share": 0.25, "horizon": "5d", "verified": True},
                    # Unverified exposure -> MUST be ignored
                    {"ticker": "CVX", "revenue_share": 0.30, "horizon": "5d", "verified": False},
                    # Invalid horizon -> MUST be ignored
                    {"ticker": "BP", "revenue_share": 0.20, "horizon": "1d", "verified": True},
                    # Bar-less target -> MUST be ignored
                    {"ticker": "RAGNAR", "revenue_share": 0.50, "horizon": "5d", "verified": True},
                ],
            },
        ),
        AgentBulletin(
            agent_name="quant_agent",
            bulletin_type="signal",
            ticker="NVDA",
            expected_direction="up",
            conviction=0.70,
            summary="NVDA momentum breakout",
        ),
        # 24 Dec 2026: a combined view needs two independent agents on the stock, so each subject has a second one.
        *(AgentBulletin(agent_name="macro_agent", bulletin_type="signal", ticker=t, expected_direction=d, conviction=0.95)
          for t, d in (("NVDA", "up"), ("XOM", "down"), ("CVX", "down"), ("BP", "down"))),
    ]

    async def _read_bulletins():
        return bulletins

    async def _read_scorecards():
        return []

    async def _detect_stale():
        return []

    monkeypatch.setattr(engine, "_read_all_bulletins", _read_bulletins)
    monkeypatch.setattr(engine, "_read_all_scorecards", _read_scorecards)
    monkeypatch.setattr(engine, "_detect_stale_agents", _detect_stale)

    report = asyncio.run(engine.analyze())

    eq_tickers = {s.ticker for s in report.consensus_signals}
    sit_entities = {s.entity_id for s in report.situational_consensus}

    # Bar-less entities MUST be in situational_consensus and NEVER in equity consensus_signals
    assert "ETD8MY" in sit_entities
    assert "SAMANYOLU" in sit_entities
    assert "ETD8MY" not in eq_tickers
    assert "SAMANYOLU" not in eq_tickers
    assert "RAGNAR" not in eq_tickers

    # Verified exposure projected to XOM with scaled conviction (0.80 * 0.25 = 0.20); NVDA preserved
    assert "NVDA" in eq_tickers
    assert "XOM" in eq_tickers
    assert "CVX" not in eq_tickers                          # only the second agent is left on these two: nothing was projected
    assert "BP" not in eq_tickers
    xom_sig = next(s for s in report.consensus_signals if s.ticker == "XOM")
    assert xom_sig.asset_class == "equity"
    assert abs(next(b for b in xom_sig.bulletins if b.agent_name == "maritime_analyst").conviction - 0.20) < 1e-6
    assert abs(xom_sig.weighted_conviction - 0.575) < 1e-6  # default scorecard weight 0.5 x (0.20 + 0.95)

    # Situational consensus persisted to dedicated Redis key
    saved = json.loads(redis.raw.kv[SITUATIONAL_CONSENSUS_KEY])
    assert {s["entity_id"] for s in saved["signals"]} == {"ETD8MY", "SAMANYOLU"}


def test_prediction_scoring_refuses_barless_entities_for_price_predictions():
    import logging

    class _DummyAgent(PredictionScoringMixin):
        def __init__(self) -> None:
            self.name = "test_agent"
            self.redis = _FakeRedis()
            self.db = None
            self.logger = logging.getLogger("test_agent")

    agent = _DummyAgent()
    for barless in ("ETD8MY", "SAMANYOLU", "STRAIT_OF_HORMUZ", "PENTAGON"):
        pred_id = asyncio.run(
            agent.record_prediction(
                ticker=barless,
                direction="down",
                conviction=0.8,
                entry_price=100.0,
                prediction_kind="price",
            )
        )
        assert pred_id == "", f"Bar-less entity {barless} should be rejected from price predictions"


# ── 3. POINT-IN-TIME OSINT FEATURE STORE & A1-B2 DOSSIER/CASE INJECTION ──────


def test_osint_features_registered_only_in_trial_registry():
    for feat in OSINT_FEATURE_NAMES:
        assert feat in TRIAL_REGISTRY, f"{feat} missing from TRIAL_REGISTRY"
        assert feat not in REGISTRY, f"{feat} must NOT enter live REGISTRY before walk-forward ablation"


def test_osint_feature_store_is_strictly_point_in_time_and_filtered():
    grid = [date(2026, 11, 1) + timedelta(days=i) for i in range(15)]
    cutoff = date(2026, 11, 7)

    exposure_matrix = {
        "chokepoint:hormuz": [{"ticker": "XOM", "revenue_share": 0.25, "horizon": "5d"}],
        "facility:refinery_1": [{"ticker": "CVX", "capacity_share": 0.40, "horizon": "5d"}],
        "country:IRN": [{"ticker": "XOM", "revenue_share": 0.15, "horizon": "21d"}],
    }

    events = [
        # Pre-cutoff events
        {"family": "portwatch_anomaly", "chokepoint_id": "chokepoint:hormuz", "zscore": -2.4, "occurred_at": "2026-11-03T08:00:00Z"},
        {"family": "firms_thermal", "facility_id": "facility:refinery_1", "anomaly_z": 3.5, "is_flare": False, "occurred_at": "2026-11-04T09:00:00Z"},
        # Routine flare -> MUST be ignored
        {"family": "firms_thermal", "facility_id": "facility:refinery_1", "anomaly_z": 9.9, "is_flare": True, "occurred_at": "2026-11-04T10:00:00Z"},
        {"family": "corpjet_cluster", "ticker": "NVDA", "convergence_score": 2.0, "routine": False, "occurred_at": "2026-11-02"},
        # Routine flight -> MUST be ignored
        {"family": "corpjet_cluster", "ticker": "NVDA", "convergence_score": 9.0, "routine": True, "occurred_at": "2026-11-02"},
        {"family": "pacer_docket", "ticker": "GOOGL", "nature_of_suit": "410", "severity": 1.0, "filing_date": "2026-11-05"},
        # Material contract (2% of revenue) vs noise contract (0.1% of revenue)
        {"family": "usaspending_award", "ticker": "LMT", "award_usd": 200_000_000, "annual_revenue_usd": 10_000_000_000, "award_date": "2026-11-05"},
        {"family": "usaspending_award", "ticker": "LMT", "award_usd": 10_000_000, "annual_revenue_usd": 10_000_000_000, "award_date": "2026-11-05"},
        # Pre-publication Federal Register rule stamped on public_inspection_at
        {"family": "fedreg_public_inspection", "ticker": "NVDA", "impact_score": -1.5, "public_inspection_at": "2026-11-06"},
        # Country conflict risk
        {"family": "acled_conflict", "country_iso": "country:IRN", "conflict_intensity": 10.0, "occurred_at": "2026-11-05"},
        # Bar-less entity -> MUST NEVER emit feature rows
        {"family": "pacer_docket", "ticker": "SAMANYOLU", "nature_of_suit": "410", "severity": 1.0, "filing_date": "2026-11-05"},
        # Future events AFTER cutoff -> MUST NOT affect any day <= cutoff
        {"family": "portwatch_anomaly", "chokepoint_id": "chokepoint:hormuz", "zscore": -5.0, "occurred_at": "2026-11-10T08:00:00Z"},
        {"family": "fedreg_public_inspection", "ticker": "NVDA", "impact_score": -4.0, "public_inspection_at": "2026-11-11"},
    ]

    full_rows = build_osint_feature_rows(events, grid, exposure_matrix=exposure_matrix)
    trunc_events = [
        e for e in events
        if (e.get("public_inspection_at") or e.get("filing_date") or e.get("award_date") or e.get("occurred_at"))[:10] <= cutoff.isoformat()
    ]
    trunc_rows = build_osint_feature_rows(trunc_events, [d for d in grid if d <= cutoff], exposure_matrix=exposure_matrix)

    full_up_to_cutoff = sorted([r for r in full_rows if r[1] <= cutoff])
    assert full_up_to_cutoff == sorted(trunc_rows), "Future OSINT events leaked backward into earlier feature rows!"

    # All 7 feature families produced; bar-less SAMANYOLU never emitted
    produced_features = {r[2] for r in full_rows}
    assert produced_features == set(OSINT_FEATURE_NAMES)
    assert all(r[0] != "SAMANYOLU" for r in full_rows)

    # Noise contract (0.1%) excluded; only 2% award counted for LMT
    lmt_vals = [r[3] for r in full_rows if r[0] == "LMT" and r[2] == "osint_contract_rev_pct" and r[1] == date(2026, 11, 5)]
    assert lmt_vals == [0.02]


def test_only_high_grade_a1_b2_osint_enters_signal_matrix_case_file_and_analyst():
    raw_events = [
        {"ticker": "XOM", "source": "portwatch", "feature": "osint_chokepoint_stress_5d", "headline": "Hormuz stress z=-2.5", "value": 2.5, "direction": -1, "horizon": "5d", "observed_at": "2026-12-01", "primary_ref": "PW-001"},
        {"ticker": "XOM", "source": "sar_ais_fused", "feature": "osint_dark_tankers", "headline": "3 dark VLCCs verified", "value": 3.0, "direction": -1, "horizon": "5d", "observed_at": "2026-12-01", "corroborating_sources": ["gfw"]},
        {"ticker": "XOM", "source": "adsb_corpjet", "feature": "osint_corpjet_cluster_21d", "headline": "Jet spotted", "value": 1.0, "direction": 1, "horizon": "21d", "observed_at": "2026-12-01"},
        {"ticker": "XOM", "source": "gdelt_velocity", "feature": "gdelt_spike", "headline": "Media chatter spike", "value": 4.0, "direction": -1, "horizon": "5d", "observed_at": "2026-12-01"},
        {"ticker": "ETD8MY", "source": "portwatch", "feature": "barless_event", "headline": "Should drop", "value": 1.0, "direction": 0, "horizon": "5d", "observed_at": "2026-12-01"},
    ]

    packets = build_high_grade_osint_packets(raw_events)
    assert "ETD8MY" not in packets
    assert len(packets["XOM"]) == 2
    assert {p["admiralty_code"] for p in packets["XOM"]} == {"A1", "B2"}

    # SignalMatrix: strictly context (0 votes), rejects injected C3/D4 packets
    m = sm.Matrix("XOM")
    sm.osint_signals(m, packets["XOM"] + [{"admiralty_code": "D4", "feature": "noise", "headline": "drop", "value": 9.0, "horizon": "5d"}])
    assert len(m.signals) == 2
    assert all(s.status == "context" and s.direction == 0 for s in m.signals)
    assert m.tally()["weighted_votes"] == 0.0

    # CaseFile: emits kind="osint" strictly for A1-B2
    case = cf.build(
        "XOM",
        osint=packets["XOM"] + [{"admiralty_code": "C3", "feature": "noise", "headline": "drop", "value": 1.0, "horizon": "5d"}],
    )
    osint_facts = [f for f in case["facts"] if f["kind"] == "osint"]
    assert len(osint_facts) == 2
    assert {f["admiralty_code"] for f in osint_facts} == {"A1", "B2"}
    assert any(f.get("primary_ref") == "PW-001" for f in osint_facts)

    # AnalystAgent._case_facts surfaces verified OSINT facts
    raw_redis = _FakeRawRedis()
    raw_redis.kv[cf.CASE_KEY.format(ticker="XOM")] = json.dumps(case)
    analyst = object.__new__(AnalystAgent)
    lines = asyncio.run(analyst._case_facts(raw_redis, "XOM"))
    assert any("OSINT [A1, 5d]" in line for line in lines)


# ── 4. PURGED WALK-FORWARD ABLATION AUDITOR ──────────────────────────────────


def test_audit_osint_alpha_promotes_edge_retires_noise_and_flags_unmeasurable():
    rng = np.random.default_rng(42)
    T, N = 160, 20
    dates = [date(2026, 1, 1) + timedelta(days=i) for i in range(T)]
    tickers = [f"T{j:02d}" for j in range(N)]

    # Simulate SPY + stock returns with known predictable component for osint_fedreg_exposure_5d
    spy_rets = rng.normal(0.0003, 0.008, size=T)
    spy_closes = 100.0 * np.cumprod(1.0 + spy_rets)

    signal_grid = rng.normal(0.0, 1.0, size=(T, N))
    noise_grid = rng.normal(0.0, 1.0, size=(T, N))

    stock_rets = np.zeros((T, N), dtype=np.float64)
    for t in range(1, T):
        # 5-day forward return correlates strongly with yesterday's signal_grid
        stock_rets[t] = spy_rets[t] + 0.006 * signal_grid[t - 1] + rng.normal(0.0, 0.008, size=N)
    close_panel = 50.0 * np.cumprod(1.0 + stock_rets, axis=0)

    good_rows = [
        (tickers[j], dates[t], float(signal_grid[t, j]))
        for t in range(T)
        for j in range(N)
    ]
    noise_rows = [
        (tickers[j], dates[t], float(noise_grid[t, j]))
        for t in range(T)
        for j in range(N)
    ]

    report = audit_osint_features(
        {
            "osint_fedreg_exposure_5d": good_rows,
            "osint_corpjet_cluster_21d": noise_rows,
            # Remaining 5 features left empty -> UNMEASURABLE_RETIRE_CANDIDATE
        },
        dates,
        tickers,
        close_panel,
        spy_closes,
        horizons=(1, 5, 21),
        n_folds=4,
        min_obs=20,
    )

    assert report["live_b1_mutated"] is False
    assert report["verdicts"]["osint_fedreg_exposure_5d"]["verdict"] == "PROMOTE_CANDIDATE"
    assert report["verdicts"]["osint_corpjet_cluster_21d"]["verdict"] in ("RETIRE", "KEEP_TRIAL")
    assert report["verdicts"]["osint_chokepoint_stress_5d"]["verdict"] == "UNMEASURABLE_RETIRE_CANDIDATE"

    # BH FDR preserves None and monotonicity
    q = benjamini_hochberg([0.001, None, 0.04, 0.50])
    assert q[1] is None
    assert q[0] <= q[2] <= q[3]
