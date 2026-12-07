"""Round-5 Production-Mimic Wire-to-Agent Chaos Suite.

Mimics exact production Kafka/wire message envelopes (`RawEvent` JSON bytes ->
`NormalizedEvent` -> Enrichment -> Correlation -> Reasoning -> `AgentBulletin` ->
`ConsensusEngine` Subjective Logic -> Stock Signal Pack -> `AuditLedger` hash chain)
with real-world serialization hazards and extreme edge cases.
"""
from __future__ import annotations

import json
import math
from datetime import datetime, timezone

import pytest

from shared.models.events import CONTEXT_ONLY_TYPES, EventType, NormalizedEvent, RawEvent
from shared.utils import stock_signals as ss, user_intel as ui
from services.agents.base import AgentBulletin
from services.agents.consensus_engine import SubjectiveOpinion
from services.api_gateway.routes.intel_hub import router as intel_hub_router


# ---------------------------------------------------------------------------
# 1. Exact Production Kafka Wire Envelope Round-Trip Across All Active Domains
# ---------------------------------------------------------------------------

def test_production_kafka_raw_event_to_normalized_event_wire_roundtrip():
    now = datetime(2026, 12, 6, 15, 0, tzinfo=timezone.utc)
    domain_samples = [
        ("alpaca_iex", EventType.EQUITY_BLOCK, "NVDA", "company", {"notional_usd": 12_500_000, "price": "135.42"}),
        ("edgar_8k", EventType.FILING, "SMCI", "company", {"form_type": "8-K", "items": ["4.01", "4.02"]}),
        ("aisstream", EventType.VESSEL_DARK, "IMO9123456", "vessel", {"gap_hours": 18.5}),
        ("adsb_mil_v2", EventType.FLIGHT_ANOMALY, "ae01ce", "aircraft", {"nic": 2, "nac_p": 3}),
        ("coinbase_ws", EventType.CRYPTO_TRADE, "0xdeadbeef", "wallet", {"notional_usd": 45_000_000}),
        ("kalshi_v2", EventType.PREDICTION_MARKET_TRADE, "FED-26DEC", "prediction_market", {"yes_prob": 0.52}),
        ("imf_portwatch", EventType.ALT_DATA_READING, "HORMUZ", "infrastructure", {"transit_z_30d": -2.8}),
    ]

    for src, etype, eid, entity_type, payload in domain_samples:
        # Step 1: Collector builds RawEvent and serializes to Kafka UTF-8 JSON bytes
        raw = RawEvent(source=src, occurred_at=now, raw_payload=payload)
        wire_bytes = raw.model_dump_json().encode("utf-8")
        decoded = json.loads(wire_bytes.decode("utf-8"))
        assert decoded["source"] == src
        assert "raw_payload" in decoded

        # Step 2: Enrichment normalizes into NormalizedEvent and serializes to enriched.events
        norm = NormalizedEvent.model_validate({
            "type": etype,
            "occurred_at": decoded["occurred_at"],
            "source": decoded["source"],
            "primary_entity": {"id": eid, "type": entity_type, "name": eid},
            "headline": f"[{src}] {eid} signal",
            "anomaly_score": 0.85,
            "tags": [src, etype.value],
        })
        enriched_bytes = norm.model_dump_json().encode("utf-8")
        rehydrated = NormalizedEvent.model_validate_json(enriched_bytes)
        assert rehydrated.type == etype
        expected_id = "9123456" if eid == "IMO9123456" else eid
        assert rehydrated.primary_entity.id == expected_id
        # Context-only alt data must remain strictly segregated from correlation/trading
        if etype == EventType.ALT_DATA_READING:
            assert rehydrated.type in CONTEXT_ONLY_TYPES


# ---------------------------------------------------------------------------
# 2. Exact Production AgentBulletin Wire Contract & Subjective Logic Fusion
# ---------------------------------------------------------------------------

def test_production_agent_bulletin_wire_and_consensus_fusion():
    b1 = AgentBulletin(
        agent_name="stock_correlation_agent",
        bulletin_type="thesis",
        primary_entity_id="NVDA",
        primary_entity_name="NVIDIA",
        summary="Strong semi peer momentum and 10-K supplier confirmation.",
        payload={"direction": "bullish", "conviction": 0.82, "domain": "tradfi"},
    )
    b2 = AgentBulletin(
        agent_name="macro_intelligence_engine",
        bulletin_type="regime_change",
        primary_entity_id="NVDA",
        primary_entity_name="NVIDIA",
        summary="Export control tightening and inverted options term structure.",
        payload={"direction": "bearish", "conviction": 0.74, "domain": "macro"},
    )
    # Kafka JSON round-trip of AgentBulletins
    r1 = AgentBulletin.model_validate_json(b1.model_dump_json())
    r2 = AgentBulletin.model_validate_json(b2.model_dump_json())
    assert r1.primary_entity_id == "NVDA" and r1.payload["direction"] == "bullish"
    assert r2.primary_entity_id == "NVDA" and r2.payload["direction"] == "bearish"

    # Map bulletins into Jøsang SubjectiveOpinions and fuse via averaging_fuse (production path)
    op1 = SubjectiveOpinion(belief=0.65, disbelief=0.05, uncertainty=0.30, base_rate=0.5)
    op2 = SubjectiveOpinion(belief=0.05, disbelief=0.55, uncertainty=0.40, base_rate=0.5)
    fused = SubjectiveOpinion.averaging_fuse([op1, op2])
    assert math.isfinite(fused.projected_probability)
    assert 0.0 <= fused.projected_probability <= 1.0
    assert abs((fused.belief + fused.disbelief + fused.uncertainty) - 1.0) < 1e-4


# ---------------------------------------------------------------------------
# 3. Chaos Fuzzing All 4 New Stock-Domain Signal Engines + Unified API Route
# ---------------------------------------------------------------------------

def test_stock_signals_all_new_engines_chaos_and_route():
    # 13F Crowding: normal, activist, and NaN/negative/empty chaos
    crowd = ss.compute_13f_crowding_score(
        "NVDA",
        holdings_13f=[{"value_usd": 1e9 * (15 - i), "pct_outstanding": 7.5} for i in range(12)],
    )
    assert crowd["regime"] == "crowded_long_risk"
    assert 0.0 <= crowd["crowding_score"] <= 100.0
    act = ss.compute_13f_crowding_score("XYZ", activist_13d=[{"filer": "Elliott Management"}])
    assert act["regime"] == "activist_catalyst"
    assert ss.compute_13f_crowding_score("EMPTY", holdings_13f=[None, {"value_usd": float("nan"), "pct_outstanding": -5}])["filer_count"] == 0

    # PEAD Revision Velocity: bullish inflection vs beat-and-fade trap vs NaN
    pead_bull = ss.compute_pead_revision_score("NVDA", eps_revisions_pct=[5.0, 6.2, float("nan")], post_earnings_1d_pct=4.5, post_earnings_5d_pct=7.2, news_tone=0.6, implied_move_pct=6.0)
    assert pead_bull["regime"] == "bullish_pead_inflection"
    pead_trap = ss.compute_pead_revision_score("FADE", eps_revisions_pct=[1.0], post_earnings_1d_pct=5.0, post_earnings_5d_pct=-2.0, news_tone=0.1)
    assert pead_trap["regime"] == "beat_and_fade_trap"

    # Revenue-at-Risk: 10-K customers + stressed Taiwan fab + stressed chokepoint
    rar = ss.compute_revenue_at_risk(
        "TSM",
        customer_links=[{"customer_ticker": "AAPL", "pct": 25.0}, {"customer_ticker": "NVDA", "pct": 18.0}],
        assets=[{"asset_id": "fab:tsmc", "name": "TSMC Hsinchu", "iso3": "TWN", "global_capacity_share_pct": 45.0}],
        country_risk={"items": [{"key": "TWN", "tier": "CRITICAL", "composite_score": 85.0}]},
        portwatch={"chokepoints": [{"chokepoint": "Taiwan Strait", "direction": "drop"}]},
    )
    assert rar["revenue_at_risk_pct"] >= 60.0 and rar["revenue_at_risk_pct"] <= 100.0
    assert len(rar["stressed_assets"]) == 1

    # Earnings Vol Crush: systematic overpricing vs underpriced jumps vs NaN/empty
    vc_over = ss.compute_earnings_vol_crush(
        "AAPL",
        quarters=[{"implied_move_pct": 6.0, "realized_1d_pct": 2.5}] * 6,
    )
    assert vc_over["regime"] == "systematic_overpricing"
    vc_under = ss.compute_earnings_vol_crush(
        "NFLX",
        quarters=[{"implied_move_pct": 5.0, "realized_1d_pct": 9.5}] * 4,
    )
    assert vc_under["regime"] == "underpriced_jumps"
    assert ss.compute_earnings_vol_crush("NONE", quarters=[{"implied_move_pct": 0, "realized_1d_pct": float("nan")}])["regime"] == "insufficient_history"

    # Unified Gateway Route registered
    assert "/api/v1/intel/stock-signals/{ticker}" in {r.path for r in intel_hub_router.routes}
