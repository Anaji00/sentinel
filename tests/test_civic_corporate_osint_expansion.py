"""Unit tests for expanded Watchlight Civic & Corporate OSINT capabilities."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from shared.db.migrate import MIGRATIONS
from shared.models.ontology import VALID_PREDICATES
from shared.utils.civic_intel import (
    compute_agency_oversight_score,
    compute_device_velocity,
    summarize_vendor_footprint,
)
from shared.utils.corporate_dossier import (
    compute_corporate_pressure,
    summarize_sanction_exposure,
)
from shared.utils.entity_resolution import CanonicalEntityRecord, CorporateGraphIndex


def test_corporate_pressure_separates_sanction_tiers_and_scores_convergence():
    # Legally sanctioned via control_50pct + SEC enforcement + DOJ docket + lobbying spike + FedReg rule
    profile = compute_corporate_pressure(
        "ACME",
        dockets=[
            {"docket_id": 1, "is_enforcement": True, "materiality_score": 0.9},
            {"docket_id": 2, "is_enforcement": False, "materiality_score": 0.4},
        ],
        sec_enforcements=[{"doc_id": "lr-1", "title": "SEC charges ACME"}],
        federal_rules=[{"document_number": "2026-1234", "is_material": True, "materiality_score": 0.8}],
        lobbying_shocks=[{"is_spend_spike": True, "spike_ratio": 2.4}],
        contracts=[{"award_usd": 250_000_000.0, "revenue_pct": 4.2}],
        subsidiaries=[
            {"subsidiary_name": "ACME Controlled Shipping", "ownership_pct": 65.0, "sanction_tier": "control_50pct"},
            {"subsidiary_name": "ACME Minority JV", "ownership_pct": 20.0, "sanction_tier": "linked"},
        ],
    )
    assert profile["ticker"] == "ACME"
    assert profile["converging_fronts_count"] == 5
    assert profile["pressure_score"] >= 80.0
    assert profile["sanctions"]["highest_tier"] == "control_50pct"
    assert profile["sanctions"]["legally_sanctioned"] is True
    assert profile["scores"]["contract_catalyst"] > 0.0
    assert profile["total_contract_usd"] == pytest.approx(250_000_000.0)
    assert len(profile["highlights"]) >= 4

    # Linked-only exposure must NOT be flagged legally_sanctioned
    linked_only = summarize_sanction_exposure([
        {"subsidiary_name": "Advisory Affiliate", "ownership_pct": 15.0, "sanction_tier": "linked"}
    ])
    assert linked_only["highest_tier"] == "linked"
    assert linked_only["legally_sanctioned"] is False


def test_agency_oversight_score_and_device_velocity():
    high_risk = compute_agency_oversight_score(
        "Metro Police Dept",
        "tx",
        technologies=["Automated License Plate Readers", "Cell-Site Simulator", "Face Recognition", "Drones"],
        vendors=["Flock Safety", "Clearview AI"],
        has_ice_287g=True,
        audit_log_present=False,
        out_of_state_shares=18,
        state_has_alpr_retention_cap=False,
        state_requires_audit=False,
    )
    assert high_risk["oversight_grade"] in ("D", "F")
    assert high_risk["footprint_score"] >= 80.0
    assert len(high_risk["flags"]) >= 3

    guarded = compute_agency_oversight_score(
        "Civic Oversight PD",
        "ca",
        technologies=["Body-Worn Cameras"],
        vendors=["Axon"],
        has_ice_287g=False,
        audit_log_present=True,
        out_of_state_shares=0,
        state_has_alpr_retention_cap=True,
        state_requires_audit=True,
    )
    assert guarded["oversight_grade"] == "A"
    assert guarded["transparency_score"] == 100.0

    now = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
    vel = compute_device_velocity(
        [
            {"kind": "alpr", "manufacturer": "Flock Safety", "last_seen": (now - timedelta(days=5)).isoformat()},
            {"kind": "alpr", "manufacturer": "Flock Safety", "last_seen": (now - timedelta(days=60)).isoformat()},
            {"kind": "gunshot", "manufacturer": "ShotSpotter", "last_seen": (now - timedelta(days=2)).isoformat()},
        ],
        now=now,
        stale_days=30,
    )
    assert vel["total"] == 3
    assert vel["active"] == 2
    assert vel["stale_or_removed"] == 1
    assert vel["retention_rate"] == pytest.approx(2 / 3, rel=1e-3)


def test_vendor_footprint_and_migration_and_valid_ontology_predicates():
    fp = summarize_vendor_footprint(
        "Flock Safety",
        device_count=4200,
        agency_rows=[
            {"agency": "City A PD", "state": "TX", "technology": "ALPR"},
            {"agency": "City B PD", "state": "CA", "technology": "ALPR"},
        ],
        federal_contracts=[{"award_id": "A1", "amount_usd": 1_250_000}],
        lobbying_rows=[{"year": 2026, "amount_usd": 320_000}],
        court_rows=[{"docket_id": 99, "case_name": "Doe v. City A"}],
    )
    assert fp["mapped_devices"] == 4200
    assert fp["agency_count"] == 2
    assert fp["state_count"] == 2
    assert fp["federal_contracts_usd"] == pytest.approx(1_250_000.0)
    assert fp["lobbying_usd"] == pytest.approx(320_000.0)

    # Migration 0129_sanction_tiers is registered
    assert any(m["version"] == "0129_sanction_tiers" for m in MIGRATIONS)

    # Graph proposals for linked sanction entities must use VALID_PREDICATES
    idx = CorporateGraphIndex(load_default_overrides=False)
    idx.register_entity(
        CanonicalEntityRecord(
            canonical_id="linked-person",
            name="Linked Director",
            entity_type="Person",
            sanctioned=False,
            sanction_tier="linked",
            sanction_programs=("US_OFAC_SDN",),
        )
    )
    proposals = idx.build_graph_proposals()
    assert proposals
    for p in proposals:
        # GraphSupervisor reads data["relation_type"]; "relation" silently fell back to RELATED_TO.
        assert p["data"]["relation_type"] in VALID_PREDICATES
        assert p["data"]["properties"]["sanction_tier"] == "linked"


def test_civic_new_api_routes_registered():
    from services.api_gateway.routes.civic import router

    paths = {r.path for r in router.routes}
    for expected in (
        "/api/v1/civic/corporate-osint/leaderboard",
        "/api/v1/civic/corporate-osint/{ticker}",
        "/api/v1/civic/vendor/{vendor}",
        "/api/v1/civic/growth",
        "/api/v1/civic/agency-scorecard",
    ):
        assert expected in paths
