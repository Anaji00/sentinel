"""
tests/test_osint_phase5_civic_entity_graph.py

Phase 5 OSINT overhaul verification:
  1. FollowTheMoney / rigour-style entity typing, identifier normalization,
     Unicode transliteration, datapatch overrides, SEC 10-K Exhibit 21,
     GLEIF LEI parent-child chains, OpenSanctions FtM parsing, and subsidiary-to-parent
     ticker resolution + Neo4j graph proposals.
  2. CourtListener API v4 high-materiality Nature-of-Suit filtering, federal
     enforcement detection, subsidiary caption resolution, and citation lookup.
  3. Federal Register Public Inspection pre-publication parsing & NAICS/SIC/ticker routing.
  4. Lobbying (lda.gov) quarterly spend-spike (>2x trailing 4Q avg) & new-issue detection.
  5. USASpending / SAM.gov revenue-normalized contract shock scoring (>=0.5% floor).
"""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from shared.models.ontology import ALLOWED_NODE_LABELS, VALID_PREDICATES
from shared.utils import courts as ct
from shared.utils import entity_resolution as er
from shared.utils import federal_register as fr
from shared.utils import lobbying as lb
from shared.utils import procurement as pr


# ── 1. Entity Typing, Identifiers, Normalization & Subsidiary Graph ──────────

def test_canonical_ftm_types_and_ontology_allowlist() -> None:
    from shared.models.ontology import NODE_LABELS_BY_DOMAIN, resolve_node_label
    from shared.models.events import graph_node_id

    for label in ("Company", "Person", "Vessel", "Aircraft", "GovernmentAgency", "LegalCase", "Contract", "Sanction"):
        assert label in er.CANONICAL_ENTITY_TYPES
        assert label in ALLOWED_NODE_LABELS
    # Domain-expanded labels across markets, prediction, maritime/infra, OSINT, and legal/civic
    for label in (
        "ETF", "Instrument", "Exchange", "Filing", "Theme",
        "PredictionMarket", "Port", "Chokepoint", "Airport", "Infrastructure",
        "ConflictZone", "MediaSource", "Court", "Lobbyist", "Law", "SurveillanceTech",
    ):
        assert label in ALLOWED_NODE_LABELS
        assert resolve_node_label(label, f"sample-{label}", source="test") == label
    assert set().union(*NODE_LABELS_BY_DOMAIN.values()) == ALLOWED_NODE_LABELS
    assert graph_node_id("will-fed-cut-2026", "PredictionMarket") == "will-fed-cut-2026"
    assert graph_node_id("strait of hormuz", "Chokepoint") == "STRAIT OF HORMUZ"
    assert graph_node_id("spy", "ETF") == "SPY"
    assert er.canonical_entity_type("LegalEntity") == "Company"
    assert er.canonical_entity_type("regulator") == "GovernmentAgency"
    assert er.canonical_entity_type("docket") == "LegalCase"
    assert er.canonical_entity_type("procurement") == "Contract"
    assert er.canonical_entity_type("designation") == "Sanction"
    assert er.canonical_entity_type("chokepoint") == "Chokepoint"
    assert er.canonical_entity_type("prediction_market") == "PredictionMarket"
    for pred in ("SUBSIDIARY_OF", "PARTY_TO", "AWARDED_TO", "AWARDED_BY", "LOBBIED", "SANCTIONED_BY"):
        assert pred in VALID_PREDICATES


def test_identifier_normalization_and_checksums() -> None:
    # CIK zero-padded to 10 digits
    assert er.normalize_identifier("CIK", "320193") == "0000320193"
    assert er.normalize_identifier("CIK", "CIK 0001045810") == "0001045810"
    assert er.normalize_identifier("CIK", "abc") is None

    # LEI ISO 17442 MOD-97-10 (Apple Inc. real LEI: HWUPKR0MPOU8FGXBT394)
    assert er.validate_lei("HWUPKR0MPOU8FGXBT394") is True
    assert er.validate_lei("HWUPKR0MPOU8FGXBT395") is False
    assert er.normalize_identifier("LEI", "hwupkr0mpou8fgxbt394", strict=True) == "HWUPKR0MPOU8FGXBT394"
    assert er.normalize_identifier("LEI", "HWUPKR0MPOU8FGXBT395", strict=True) is None

    # IMO check digit (IMO 9074729 -> 9*7+0*6+7*5+4*4+7*3+2*2 = 139 -> check digit 9)
    assert er.validate_imo("IMO 9074729") is True
    assert er.validate_imo("IMO 9074728") is False
    assert er.normalize_identifier("IMO", "9074729", strict=True) == "IMO9074729"
    assert er.normalize_identifier("IMO", "9074728", strict=True) is None

    # ICAO24, DUNS, UEI, ticker
    assert er.normalize_identifier("ICAO24", "A4B1C9") == "a4b1c9"
    assert er.normalize_identifier("DUNS", "00-136-8083") == "001368083"
    assert er.normalize_identifier("UEI", "k7g9m2x4p1q8") == "K7G9M2X4P1Q8"
    assert er.normalize_identifier("ticker", "NASDAQ:NVDA") == "NVDA"
    assert er.normalize_identifier("ticker", "$BRK.B") == "BRK.B"


def test_unicode_transliteration_token_fingerprint_and_phonetic() -> None:
    assert er.normalize_name("Société Générale S.A.") == "SOCIETE GENERALE"
    assert er.normalize_name("Ørsted A/S") == "ORSTED"
    assert er.normalize_name("ПАО Газпром") == "GAZPROM"
    assert er.normalize_name("Müller GmbH") == "MULLER"
    assert er.token_fingerprint("Chase Bank JPMorgan") == er.token_fingerprint("JPMorgan Chase Bank")
    assert er.phonetic_key("Raytheon Technologies") == er.phonetic_key("Raitheon Technologies")


def test_exhibit_21_gleif_opensanctions_and_subsidiary_resolution(tmp_path: Path) -> None:
    # 1. SEC 10-K Exhibit 21 HTML table
    ex21_html = """
    <table>
      <tr><th>Name of Subsidiary</th><th>State or Jurisdiction of Incorporation</th></tr>
      <tr><td>Cloudflare Federal Services, LLC</td><td>Delaware</td></tr>
      <tr><td>Area 1 Security, Inc.</td><td>Delaware</td></tr>
      <tr><td>Note: Certain subsidiaries omitted</td><td></td></tr>
    </table>
    """
    ex21_links = er.parse_exhibit_21(ex21_html, "NET", parent_cik="1477333")
    assert {l.subsidiary_name for l in ex21_links} == {"Cloudflare Federal Services, LLC", "Area 1 Security, Inc."}
    assert all(l.parent_ticker == "NET" and l.parent_cik == "0001477333" for l in ex21_links)

    # 2. GLEIF Level 2 multi-hop LEI parent chain (Sub -> MidHoldCo -> AAPL)
    aapl_lei = "HWUPKR0MPOU8FGXBT394"
    mid_lei = "5493001KJTIIGC8Y1R12"
    sub_lei = "54930088123456789012"
    gleif_rels = [
        {"start_lei": sub_lei, "end_lei": mid_lei, "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY"},
        {"start_lei": mid_lei, "end_lei": aapl_lei, "relationship_type": "IS_ULTIMATELY_CONSOLIDATED_BY"},
    ]
    gleif_entities = {
        sub_lei: {"legal_name": "Braeburn Capital Inc.", "jurisdiction": "US-NV"},
        mid_lei: {"legal_name": "Apple Operations International", "jurisdiction": "IE"},
    }
    gleif_links = er.parse_gleif_relationships(gleif_rels, gleif_entities, {aapl_lei: "AAPL"})
    assert any(l.subsidiary_name == "Braeburn Capital Inc." and l.parent_ticker == "AAPL" for l in gleif_links)

    # 3. OpenSanctions FtM bulk records (vessel + sanctioned maritime owner)
    os_records = [
        {
            "id": "os-company-1",
            "schema": "Company",
            "datasets": ["us_ofac_sdn"],
            "target": True,
            "properties": {"name": ["SCF Primorye LLC"], "topics": ["sanction"]},
        },
        {
            "id": "os-vessel-1",
            "schema": "Vessel",
            "datasets": ["us_ofac_sdn"],
            "target": True,
            "properties": {"name": ["NS CENTURY"], "imoNumber": ["9306782"], "topics": ["sanction"]},
        },
        {
            "id": "os-own-1",
            "schema": "Ownership",
            "properties": {"owner": ["os-company-1"], "asset": ["os-vessel-1"]},
        },
        {
            "id": "os-sanc-1",
            "schema": "Sanction",
            "properties": {"entity": ["os-company-1"], "program": ["OFAC-RUSSIA-EO14024"]},
        },
    ]

    # 4. Datapatch custom override + CorporateGraphIndex resolution
    idx = er.CorporateGraphIndex(load_default_overrides=True)
    idx.add_subsidiary_links(ex21_links)
    idx.add_subsidiary_links(gleif_links)
    idx.add_opensanctions(os_records)

    # Default datapatch override resolves subsidiary to parent ticker
    m_aws = idx.resolve_to_parent("Amazon Web Services, Inc.")
    assert m_aws is not None and m_aws.parent_ticker == "AMZN"

    # Exhibit 21 subsidiary resolves to NET
    m_ex21 = idx.resolve_to_parent("Area 1 Security LLC")
    assert m_ex21 is not None and m_ex21.parent_ticker == "NET"

    # GLEIF child LEI resolves multi-hop to AAPL
    m_gleif = idx.resolve_to_parent("Braeburn Capital", identifiers={"LEI": sub_lei})
    assert m_gleif is not None and m_gleif.parent_ticker == "AAPL"

    # OpenSanctions vessel resolves by IMO and propagates sanction status
    m_vessel = idx.resolve_to_parent("NS Century", identifiers={"IMO": "IMO 9306782"})
    assert m_vessel is not None and m_vessel.entity_type == "Vessel" and m_vessel.sanctioned is True

    # Governed Neo4j proposals emitted cleanly (GraphSupervisor reads data["relation_type"], not "relation").
    proposals = idx.build_graph_proposals()
    assert any(p["data"]["relation_type"] == "SUBSIDIARY_OF" and p["data"]["target_id"] == "NET" for p in proposals)
    assert any(p["data"]["relation_type"] == "SANCTIONED_BY" and p["data"]["target_label"] == "Sanction" for p in proposals)

    # Custom JSON override file loading
    custom_file = tmp_path / "custom_overrides.json"
    custom_file.write_text(json.dumps({"overrides": [{"alias": "Acme Robotics", "parent_ticker": "TER"}]}), encoding="utf-8")
    loaded = er.load_overrides(custom_file)
    assert len(loaded) == 1 and loaded[0].parent_ticker == "TER"


@pytest.mark.anyio
async def test_yente_reconcile_unconfigured_returns_empty() -> None:
    assert await er.query_yente_reconcile(MagicMock(), "Gazprom", yente_url="") == []


# ── 2. CourtListener API v4 NOS Materiality & Citation Verification ──────────

def test_courtlistener_nos_materiality_and_subsidiary_resolution() -> None:
    idx = er.CorporateGraphIndex(load_default_overrides=True)

    # Antitrust (410) + DOJ enforcement against Google LLC subsidiary -> GOOGL
    antitrust = ct.classify_docket_materiality({
        "docket_id": 9001,
        "caseName": "United States of America v. Google LLC",
        "court_id": "dcd",
        "dateFiled": "2026-11-15",
        "suitNature": "410 Anti-Trust",
    }, resolver=idx)
    assert antitrust.is_material is True
    assert antitrust.nos_code == "410" and antitrust.category == "antitrust"
    assert antitrust.is_enforcement is True and antitrust.enforcement_agency == "DOJ"
    assert antitrust.parent_ticker == "GOOGL"
    assert antitrust.materiality_score == 1.0

    # Patent (830) naming subsidiary Mellanox Technologies -> NVDA
    patent = ct.classify_docket_materiality({
        "docket_id": 9002,
        "caseName": "OptiChip Labs Inc. v. Mellanox Technologies, Ltd.",
        "court_id": "txed",
        "dateFiled": "2026-11-20",
        "suitNature": "830 Patent",
    }, resolver=idx)
    assert patent.is_material is True and patent.nos_code == "830" and patent.parent_ticker == "NVDA"

    # Securities (850), Bankruptcy (422), Environmental (893), Product Liability (367)
    for code, expected_cat in (("850", "securities_commodities"), ("422", "bankruptcy_appeal"),
                               ("893", "environmental"), ("367", "product_liability_pharma")):
        d = ct.classify_docket_materiality({
            "docket_id": 9100 + int(code),
            "caseName": "Shareholders v. Janssen Pharmaceuticals, Inc.",
            "suitNature": f"{code} Test",
        }, resolver=idx)
        assert d.is_material is True and d.category == expected_cat and d.parent_ticker == "JNJ"

    # FTC enforcement even when suitNature is absent
    ftc = ct.classify_docket_materiality({
        "docket_id": 9003,
        "caseName": "Federal Trade Commission v. Activision Blizzard, Inc.",
        "suitNature": None,
    }, resolver=idx)
    assert ftc.is_material is True and ftc.enforcement_agency == "FTC" and ftc.parent_ticker == "MSFT"

    # Routine non-material slip-and-fall (360) filtered out
    noise = ct.classify_docket_materiality({
        "docket_id": 9004,
        "caseName": "Jane Doe v. Whole Foods Market, Inc.",
        "suitNature": "360 P.I.: Other",
    }, resolver=idx)
    assert noise.is_material is False and noise.materiality_score == 0.0

    # Neo4j proposals
    props = ct.build_docket_graph_proposals([antitrust, noise])
    assert any(p["entity_id"] == "GOOGL" and p["data"]["target_label"] == "LegalCase" for p in props)
    assert all(p["data"]["target_id"] != "DOCKET:9004" for p in props)


def test_courtlistener_citation_verification_parser() -> None:
    body = [
        {
            "citation": "347 U.S. 483",
            "status": 200,
            "normalized_citations": ["347 U.S. 483"],
            "clusters": [{"case_name": "Brown v. Board of Education", "absolute_url": "/opinion/105221/brown-v-board/"}],
        },
        {
            "citation": "999 F.3d 9999",
            "status": 404,
            "normalized_citations": [],
            "clusters": [],
        },
    ]
    res = ct.parse_citation_verification(body)
    assert res["total"] == 2
    assert res["verified_count"] == 1
    assert res["unverified_count"] == 1
    assert res["all_verified"] is False
    assert res["verified"][0]["case_names"] == ["Brown v. Board of Education"]
    assert res["unverified"][0]["citation"] == "999 F.3d 9999"


# ── 3. Federal Register Public Inspection Parsing ────────────────────────────

def test_federal_register_public_inspection_parsing_and_routing() -> None:
    idx = er.CorporateGraphIndex(load_default_overrides=True)
    body = {
        "results": [
            {
                "document_number": "2026-28101",
                "type": "Rule",
                "title": "Implementation of Additional Export Controls on Advanced Computing Semiconductors and Entity List Additions",
                "publication_date": "2026-12-06",
                "filed_at": "2026-12-04T13:45:00-05:00",
                "agencies": [{"name": "Bureau of Industry and Security", "slug": "industry-and-security-bureau"}],
                "pdf_url": "https://www.federalregister.gov/d/2026-28101.pdf",
            },
            {
                "document_number": "2026-28102",
                "type": "Proposed Rule",
                "title": "Medicare Advantage Reimbursement Rate Adjustments for 2027",
                "publication_date": "2026-12-06",
                "agencies": [{"name": "Centers for Medicare & Medicaid Services", "slug": "centers-for-medicare-medicaid-services"}],
            },
            {
                "document_number": "2026-28103",
                "type": "Notice",
                "title": "Sunshine Act Meeting Announcement for Advisory Board",
                "publication_date": "2026-12-06",
                "agencies": [{"name": "National Park Service", "slug": "national-park-service"}],
            },
        ]
    }
    docs = fr.parse_public_inspection(body, resolver=idx, sic_to_tickers={"3674": ["NVDA", "AMD"], "6324": ["UNH", "HUM"]})
    assert len(docs) == 3
    bis_doc, cms_doc, park_doc = docs

    assert bis_doc.is_material is True and bis_doc.is_prepublication is True
    assert bis_doc.category == "export_controls" and bis_doc.doc_type == "RULE"
    assert "NVDA" in bis_doc.affected_tickers and "AMD" in bis_doc.affected_tickers
    assert "3344" in bis_doc.naics_codes and "3674" in bis_doc.sic_codes

    assert cms_doc.is_material is True and cms_doc.category == "fda_cms" and cms_doc.doc_type == "PRORULE"
    assert "UNH" in cms_doc.affected_tickers

    assert park_doc.is_material is False

    proposals = fr.build_regulatory_graph_proposals(docs)
    assert any(p["entity_id"] == "NVDA" and p["data"]["relation_type"] == "REGULATORY_EXPOSURE" for p in proposals)
    assert all(p["data"]["target_id"] != "FR:2026-28103" for p in proposals)


# ── 4. Lobbying Spend-Spike & New-Issue Detection ────────────────────────────

def test_lobbying_quarterly_spike_and_new_issue_detection() -> None:
    idx = er.CorporateGraphIndex(load_default_overrides=True)
    filings = [
        {"vendor": "AWS", "client_name": "Amazon Web Services, Inc.", "year": 2025, "filing_type": "Q1", "amount": 100_000, "issues": ["Technology"], "entities": ["SENATE"]},
        {"vendor": "AWS", "client_name": "Amazon Web Services, Inc.", "year": 2025, "filing_type": "Q2", "amount": 110_000, "issues": ["Technology"], "entities": ["SENATE"]},
        {"vendor": "AWS", "client_name": "Amazon Web Services, Inc.", "year": 2025, "filing_type": "Q3", "amount": 95_000, "issues": ["Technology"], "entities": ["SENATE"]},
        {"vendor": "AWS", "client_name": "Amazon Web Services, Inc.", "year": 2025, "filing_type": "Q4", "amount": 95_000, "issues": ["Technology"], "entities": ["SENATE"]},
        # Q1 2026: $320k (>3x trailing 4Q avg $100k) + brand-new Defense & Trade issues
        {"vendor": "AWS", "client_name": "Amazon Web Services, Inc.", "year": 2026, "filing_type": "Q1", "amount": 320_000, "issues": ["Technology", "Defense", "Trade"], "entities": ["SENATE", "DOD"]},
    ]
    quarterly = lb.aggregate_quarterly_lobbying(filings, resolver=idx)
    assert all(q.parent_ticker == "AMZN" for q in quarterly)

    shocks = lb.detect_lobbying_shocks(quarterly, spike_multiple=2.0)
    assert len(shocks) == 1
    s = shocks[0]
    assert s.parent_ticker == "AMZN" and s.year == 2026 and s.quarter == 1
    assert s.is_spend_spike is True and s.spike_ratio == 3.2
    assert s.new_issues == ("Defense", "Trade")
    assert s.shock_score >= 0.8

    proposals = lb.build_lobbying_graph_proposals(shocks)
    assert any(p["entity_id"] == "AMZN" and p["data"]["relation_type"] == "LOBBIED" and p["data"]["target_id"] == "DOD" for p in proposals)


# ── 5. Revenue-Normalized Federal Contract Shock Scoring ─────────────────────

def test_revenue_normalized_contract_shock_scoring_and_noise_filter() -> None:
    idx = er.CorporateGraphIndex(load_default_overrides=True)

    # Boundary check around 0.5% threshold
    ratio_lo, pct_lo, tier_lo, score_lo, mat_lo = pr.score_contract_materiality(4_900_000, 1_000_000_000)
    assert mat_lo is False and tier_lo == "noise" and score_lo == 0.0 and pct_lo == 0.49

    ratio_hi, pct_hi, tier_hi, score_hi, mat_hi = pr.score_contract_materiality(5_000_000, 1_000_000_000)
    assert mat_hi is True and tier_hi == "moderate" and score_hi >= 0.4 and pct_hi == 0.5

    _, _, tier_tr, score_tr, mat_tr = pr.score_contract_materiality(80_000_000, 1_000_000_000)
    assert mat_tr is True and tier_tr == "transformative" and score_tr >= 0.85

    # End-to-end USASpending + SAM.gov parsing with subsidiary resolution
    usa_body = {
        "results": [
            {
                # Sikorsky Aircraft -> LMT: $1.2B / $70B = 1.71% -> material (moderate)
                "Award ID": "W58RGZ-26-C-0001",
                "Recipient Name": "Sikorsky Aircraft Corporation",
                "Award Amount": 1_200_000_000,
                "Awarding Agency": "Department of Defense",
                "Awarding Sub Agency": "Department of the Army",
                "Start Date": "2026-12-01",
                "Description": "Black Hawk multi-year airframe contract",
            },
            {
                # Amazon Web Services -> AMZN: $50M / $600B = 0.0083% -> noise (<0.5%), ignored!
                "Award ID": "GS-35F-0002",
                "Recipient Name": "Amazon Web Services, Inc.",
                "Award Amount": 50_000_000,
                "Awarding Agency": "General Services Administration",
                "Start Date": "2026-12-02",
            },
        ]
    }
    sam_body = {
        "opportunitiesData": [
            {
                # TASER International -> AXON: $60M / $2.0B = 3.0% -> high materiality
                "noticeId": "SAM-AXON-2026-99",
                "department": "Department of Homeland Security",
                "title": "Body-worn camera enterprise refresh",
                "award": {"number": "70CMSD26C00000099", "amount": 60_000_000, "date": "2026-12-03",
                          "awardee": {"name": "TASER International, Inc."}},
            }
        ]
    }
    awards = pr.parse_usaspending_corporate_awards(usa_body) + pr.parse_sam_awards(sam_body)
    revs = {"LMT": 70_000_000_000, "AMZN": 600_000_000_000, "AXON": 2_000_000_000}

    shocks = pr.evaluate_procurement_awards(awards, revs, resolver=idx)
    assert {c.parent_ticker for c in shocks} == {"LMT", "AXON"}  # AMZN noise award dropped!
    by_ticker = {c.parent_ticker: c for c in shocks}
    assert by_ticker["LMT"].tier == "moderate" and by_ticker["LMT"].revenue_pct == pytest.approx(1.7143, abs=1e-3)
    assert by_ticker["AXON"].tier == "high" and by_ticker["AXON"].revenue_pct == pytest.approx(3.0, abs=1e-3)

    proposals = pr.build_contract_graph_proposals(shocks)
    assert any(p["data"]["source_label"] == "Contract" and p["data"]["relation_type"] == "AWARDED_TO" and p["data"]["target_id"] == "LMT" for p in proposals)
    assert any(p["entity_id"] == "AXON" and p["data"]["relation_type"] == "CONTRACTED_BY" for p in proposals)


@pytest.mark.anyio
async def test_async_courtlistener_citation_lookup_and_supervisor_identifiers() -> None:
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "collector_civic_corporate_osint_test",
        Path(__file__).resolve().parents[1] / "services" / "collector-civic" / "corporate_osint.py",
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    class _FakeResp:
        status = 200
        async def __aenter__(self): return self
        async def __aexit__(self, *a): return False
        async def json(self, content_type=None):
            return [{"citation": "410 U.S. 113", "status": 200, "clusters": [{"case_name": "Roe v. Wade", "absolute_url": "/opinion/108713/roe-v-wade/"}]}]

    fake_session = MagicMock()
    fake_session.post = MagicMock(return_value=_FakeResp())
    client = mod.AsyncCourtListener(fake_session, None, "test-token", pause_sec=0.0)
    res = await client.verify_citations("See 410 U.S. 113.")
    assert res["all_verified"] is True and res["verified_count"] == 1

    from services.agents.supervisor import _node_identifiers
    ids = _node_identifiers({
        "identifiers": {"CIK": "0000320193", "LEI": "HWUPKR0MPOU8FGXBT394", "ignored_bad_key": "x"},
        "ticker": "AAPL",
    })
    assert ids == {"cik": "0000320193", "lei": "HWUPKR0MPOU8FGXBT394", "ticker": "AAPL"}

