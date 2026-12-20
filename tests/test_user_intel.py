"""
tests/test_user_intel.py

Unit tests for all 7 Desk Hub pure builders in `shared/utils/user_intel.py`
plus route registration in `services/api_gateway/routes/intel_hub.py`.
"""
from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.api_gateway.routes import intel_hub
from shared.utils.infra_assets import get_asset_index
from shared.utils.user_intel import (
    build_catalyst_calendar,
    build_energy_freight_dashboard,
    build_morning_brief,
    build_receipts_summary,
    build_ticker_timeline,
    compute_blast_radius,
    simulate_shock_ripple,
)


def test_blast_radius_identifies_shared_chokepoints_and_filters_barless():
    assets = get_asset_index().assets
    res = compute_blast_radius(
        ["NVDA", "TSM", "AAPL", "XOM", "SAMANYOLU"],
        assets=assets,
        osint_packets={
            "XOM": [
                {"admiralty_code": "A1", "headline": "Hormuz stress", "horizon": "5d"},
                {"admiralty_code": "D4", "headline": "GDELT chatter", "horizon": "5d"},
            ]
        },
        dockets=[{"docket_id": "D1", "parent_ticker": "AAPL", "case_name": "US v. Apple", "nos_code": "410", "date_filed": "2026-12-01"}],
        rules=[{"document_number": "FR-1", "title": "Export Controls", "publication_date": "2026-12-05", "affected_tickers": ["NVDA"]}],
        contracts=[{"award_id": "AW-1", "parent_ticker": "XOM", "awarding_agency": "DoD", "award_usd": 5e8, "revenue_ratio": 0.02, "start_date": "2026-11-20"}],
    )
    assert "SAMANYOLU" not in res["tickers"]
    assert res["total_tickers"] == 4
    # NVDA, TSM, AAPL all share TSMC Hsinchu / Taiwan Strait concentration
    assert any("TSMC" in n["node"] or "Taiwan" in n["node"] for n in res["concentrated_nodes"])
    xom = next(i for i in res["items"] if i["ticker"] == "XOM")
    assert len(xom["verified_osint"]) == 1  # D4 excluded


def test_shock_ripple_traces_1hop_and_2hop_contagion():
    assets = get_asset_index().assets
    res = simulate_shock_ripple(
        "fab:tsmc_hsinchu",
        assets=assets,
        customers=[{"supplier": "NVDA", "customer_ticker": "MSFT", "pct": 18.0}],
        peers=[{"source": "AMD", "target": "INTC", "correlation": 0.65}],
        sector_summary={"Technology": {"top_exciting_sectors": [{"source": "Energy", "ratio": 0.42}]}},
    )
    assert res["origin"]["id"] == "fab:tsmc_hsinchu"
    hop1_targets = {h["target"] for h in res["hop1"]}
    assert {"TSM", "NVDA", "AAPL"} <= hop1_targets
    hop2_targets = {h["target"] for h in res["hop2"]}
    assert {"MSFT", "INTC"} <= hop2_targets
    assert len(res["sector_spillovers"]) == 1


def test_morning_brief_combines_a1_b2_osint_hotspots_and_trust_strip():
    brief = build_morning_brief(
        osint_packets={
            "NVDA": [{"admiralty_code": "A1", "headline": "BIS rule", "horizon": "5d", "source": "fedreg"}],
            "XOM": [{"admiralty_code": "D4", "headline": "Noise", "horizon": "5d"}],
        },
        country_risk={"items": [{"key": "IRN", "name": "Iran", "tier": "ELEVATED", "composite_score": 68.0}]},
        sector_summary={"Energy": {"top_exciting_sectors": [{"source": "Industrials", "ratio": 0.35}]}},
        model_inventory={"domains": {"tradfi": {"drift_status": "NORMAL"}, "crypto": {"drift_status": "DRIFTED"}}},
        drift_report={"drift_detected": False, "psi": 0.07, "current_count": 1000, "timestamp": "2026-12-18T06:09:21+00:00"},
        portwatch={"chokepoints": [{"chokepoint": "Strait of Hormuz", "direction": "quieter_than_usual", "transit_z_30d": -2.4, "obs_date": "2026-12-04"}]},
    )
    assert len(brief["top_osint"]) == 1
    assert brief["top_osint"][0]["ticker"] == "NVDA"
    assert len(brief["elevated_hotspots"]) == 1
    assert len(brief["notable_chokepoints"]) == 1
    # 18 Dec 2026: the brief reads the telemetry worker's drift report. The CUSUM flag it replaced was true on any input.
    strip = brief["trust_strip"]
    assert (strip["score_drift_detected"], strip["score_drift_psi"], strip["score_samples"]) == (False, 0.07, 1000)
    assert strip["drifted_domains"] == ["crypto"]
    assert build_morning_brief()["trust_strip"]["score_drift_detected"] is None


def test_ticker_timeline_computes_kalman_and_merges_markers():
    bars = [{"day": f"2026-11-{d:02d}", "close": 100.0 + d, "volume": 1e6} for d in range(1, 15)]
    tl = build_ticker_timeline(
        "NVDA",
        bars=bars,
        osint_packets=[{"admiralty_code": "B2", "headline": "Fab alert", "observed_at": "2026-11-12"}],
        dockets=[{"docket_id": "D1", "case_name": "Patent Suit", "nos_code": "830", "date_filed": "2026-11-10"}],
        rules=[{"document_number": "FR-9", "title": "Export Rule", "publication_date": "2026-11-13"}],
    )
    assert tl["ticker"] == "NVDA"
    assert tl["series"][-1]["kalman"] is not None
    assert len(tl["markers"]) == 3
    assert tl["markers"][0]["day"] == "2026-11-13"


def test_energy_freight_catalyst_calendar_and_receipts():
    assets = get_asset_index().assets
    ef = build_energy_freight_dashboard(
        portwatch={"chokepoints": [{"chokepoint": "Strait of Hormuz", "transit_z_30d": -2.6, "direction": "quieter_than_usual", "obs_date": "2026-12-04"}]},
        firms_events=[{"occurred_at": "2026-12-04", "headline": "Abqaiq thermal spike", "iso3": "SAU", "reliability_grade": "B2"}],
        assets=assets,
    )
    assert ef["stressed_chokepoint_count"] == 1
    assert ef["thermal_alert_count"] == 1
    assert "CL=F" in ef["exposed_commodities"]

    cal = build_catalyst_calendar(
        fedreg_rules=[{"document_number": "FR-1", "title": "Tariff Rule", "publication_date": "2026-12-10", "affected_tickers": ["XOM"]}],
        sec_actions=[{"doc_id": "LR-1", "kind": "litigation_release", "title": "SEC v. Acme", "published": "2026-12-01", "credited_ticker": "AAPL"}],
        kalshi_markets=[{"indicator": "cpi", "close_time": "2026-12-12T13:30:00Z", "median": 2.7}],
        now=datetime(2026, 12, 5, tzinfo=timezone.utc),
    )
    assert cal["upcoming_count"] == 2
    assert cal["recent_count"] == 1

    strict = build_receipts_summary(
        scorecards=[
            {"agent_name": "proven_agent", "resolved_predictions": 40, "accuracy": 0.62, "standing": "proven"},
            {"agent_name": "new_agent", "resolved_predictions": 3, "accuracy": 0.33, "standing": "unproven"},
        ],
        pattern_followups=[
            {"family": "insider_cluster", "sessions": 5, "n": 25, "held": 16},
            {"family": "tiny_trial", "sessions": 5, "n": 2, "held": 1},
        ],
        include_context=False,
    )
    assert [a["agent_name"] for a in strict["agents"]] == ["proven_agent"]
    assert [p["family"] for p in strict["patterns"]] == ["insider_cluster"]

    # Router exposes all 7 endpoints
    paths = {r.path for r in intel_hub.router.routes}
    assert {
        "/api/v1/intel/blast-radius",
        "/api/v1/intel/ripple",
        "/api/v1/intel/morning-brief",
        "/api/v1/intel/timeline/{ticker}",
        "/api/v1/intel/energy-freight",
        "/api/v1/intel/catalysts",
        "/api/v1/intel/receipts",
    } <= paths
