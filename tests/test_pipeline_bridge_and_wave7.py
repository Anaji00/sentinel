"""Tests for the 6-Layer Pipeline Bridge, 6 new auto-graded patterns, House PTR PDF parser, and Wave 7 feeds."""
from __future__ import annotations

import asyncio
import importlib.util
import sys
import zlib
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

from services.enrichment.enrichers.tradfi import PASSTHROUGH_SOURCES
from shared.kafka import Topics
from shared.models.events import EventType, NormalizedEvent, RawEvent
from shared.models.ontology import ALLOWED_NODE_LABELS, VALID_PREDICATES
from shared.patterns import (
    Inputs,
    discover,
    pub_accounting_distress,
    pub_bank_fragility_pulse,
    pub_barge_grain_chokepoint,
    pub_cyber_cloud_shock,
    pub_grid_nuclear_squeeze,
    pub_policy_insider_trifecta,
)
from shared.utils import osint_evidence as oe
from shared.utils import osint_features as of
from shared.utils import public_accountability as pa
from shared.utils import public_consumer_corp as pcc
from shared.utils import public_cyber_health_infra as pchi
from shared.utils import public_event_bridge as peb
from shared.utils import public_graph_proposals as pgp
from shared.utils import public_physical_dev as ppd
from shared.utils import public_subsidies_trade as pst
from shared.utils import public_wave7 as pw7
from shared.utils.edge_proposals import default_source, refusal_reason

ROOT = Path(__file__).resolve().parents[1]


def _load_module(name: str, rel_path: str) -> Any:
    folder = str((ROOT / rel_path).parent)
    if folder not in sys.path:
        sys.path.append(folder)      # a collector runs as a script, so its own folder is on the path
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _assert_valid_passthrough_emission(emission: peb.Emission) -> NormalizedEvent:
    topic, key, payload = emission
    assert topic == Topics.RAW_TRADFI
    assert key
    raw = RawEvent(**payload)
    assert raw.source in PASSTHROUGH_SOURCES
    norm = NormalizedEvent.model_validate(raw.raw_payload.get("normalized_event") or {})
    assert norm.event_id == raw.event_id
    return norm


# ---------------------------------------------------------------------------
# Phase B: Layer 1 (Passthrough Kafka Emitter) & Layer 2 (GraphSupervisor LINK_ENTITY)
# ---------------------------------------------------------------------------


def test_event_bridge_passthrough_contract_and_uuid5_determinism() -> None:
    sec_em = peb.build_sec_red_flag_emissions([
        {
            "accession": "0001-26-000123",
            "ticker": "NVDA",
            "form": "NT 10-K",
            "flag_type": "late_filing",
            "severity": "critical",
            "filed_date": date(2026, 12, 18),
            "summary": "Late annual filing",
            "source_url": "https://sec.gov/example",
        }
    ])
    assert len(sec_em) == 1
    norm = _assert_valid_passthrough_emission(sec_em[0])
    assert norm.type == EventType.FILING
    assert norm.primary_entity.id == "NVDA"
    # Deterministic uuid5 across repeated runs
    sec_em2 = peb.build_sec_red_flag_emissions([
        {
            "accession": "0001-26-000123",
            "ticker": "NVDA",
            "form": "NT 10-K",
            "flag_type": "late_filing",
            "severity": "critical",
            "filed_date": date(2026, 12, 18),
            "summary": "Late annual filing",
        }
    ])
    assert sec_em[0][2]["event_id"] == sec_em2[0][2]["event_id"]

    # Cyber: non-critical KEV and small HIPAA breach should be filtered out
    cyber_em = peb.build_cyber_breach_emissions([
        {"event_id": "kev:1", "source": "cisa_kev", "ticker": "MSFT", "entity_name": "Microsoft", "severity": "high", "event_date": date(2026, 12, 18)},
        {"event_id": "kev:2", "source": "cisa_kev", "ticker": "MSFT", "entity_name": "Microsoft", "severity": "critical", "event_date": date(2026, 12, 18)},
        {"event_id": "hipaa:1", "source": "hhs_hipaa", "ticker": "UNH", "entity_name": "UnitedHealth", "individuals_affected": 5000, "severity": "high", "event_date": date(2026, 12, 18)},
        {"event_id": "hipaa:2", "source": "hhs_hipaa", "ticker": "UNH", "entity_name": "UnitedHealth", "individuals_affected": 250000, "severity": "critical", "event_date": date(2026, 12, 18)},
    ])
    assert len(cyber_em) == 2
    cyber_norms = [_assert_valid_passthrough_emission(e) for e in cyber_em]
    assert all(n.type == EventType.INFRASTRUCTURE_DEGRADED for n in cyber_norms)
    assert {p["raw_payload"]["sub_kind"] for _, _, p in cyber_em} == {"kev_vulnerability", "hipaa_breach"}

    # Cloud: operational should be skipped, active outage emitted
    cloud_em = peb.build_cloud_outage_emissions([
        {"outage_id": "c1", "provider": "Cloudflare", "ticker": "NET", "indicator": "none", "active_incidents": 0, "observed_date": date(2026, 12, 18)},
        {"outage_id": "c2", "provider": "Cloudflare", "ticker": "NET", "indicator": "major", "active_incidents": 2, "headline": "Edge routing issue", "observed_date": date(2026, 12, 18)},
    ])
    assert len(cloud_em) == 1
    assert _assert_valid_passthrough_emission(cloud_em[0]).type == EventType.INFRASTRUCTURE_DEGRADED

    # Recalls & grants thresholds
    rg_em = peb.build_recall_and_grant_emissions(
        recalls=[
            {"recall_id": "r1", "source": "nhtsa", "ticker": "TSLA", "affected_units": 500, "severity": "low", "recall_date": date(2026, 12, 18)},
            {"recall_id": "r2", "source": "nhtsa", "ticker": "TSLA", "affected_units": 120000, "severity": "medium", "recall_date": date(2026, 12, 18)},
        ],
        grants=[
            {"award_id": "g1", "ticker": "INTC", "agency": "DOC", "amount_usd": 5_000_000, "start_date": date(2026, 12, 18)},
            {"award_id": "g2", "ticker": "INTC", "agency": "DOC", "amount_usd": 150_000_000, "start_date": date(2026, 12, 18)},
        ],
    )
    assert len(rg_em) == 2
    assert all(_assert_valid_passthrough_emission(e).type == EventType.REGULATORY_EVENT for e in rg_em)

    # Alt readings: CFPB >= 3.0z & >=10 complaints, FDIC elevated/failed, Congress with conflict
    alt_em = peb.build_alt_reading_emissions(
        cfpb_rows=[
            {"day": date(2026, 12, 18), "ticker": "JPM", "product": "Checking", "complaint_count": 25, "velocity_z": 3.8},
            {"day": date(2026, 12, 18), "ticker": "JPM", "product": "Card", "complaint_count": 30, "velocity_z": 1.2},
        ],
        fdic_rows=[
            {"cert": "123", "report_date": date(2026, 9, 30), "ticker": "WAL", "bank_name": "Western Alliance", "stress_flag": "elevated", "uninsured_dep_pct": 58.0},
            {"cert": "124", "report_date": date(2026, 9, 30), "ticker": "JPM", "bank_name": "JPMorgan", "stress_flag": "normal", "uninsured_dep_pct": 25.0},
        ],
        congress_rows=[
            {"doc_id": "d1", "member": "Rep Test", "ticker": "LMT", "side": "buy", "committee_conflict": "Armed Services -> Defense", "filed_date": date(2026, 12, 18)},
            {"doc_id": "d2", "member": "Rep Routine", "ticker": "AAPL", "side": "buy", "committee_conflict": None, "filed_date": date(2026, 12, 18)},
        ],
    )
    assert len(alt_em) == 3
    alt_norms = [_assert_valid_passthrough_emission(e) for e in alt_em]
    assert alt_norms[0].anomaly_score == 0.0  # ALT_DATA_READING context-only invariant
    assert alt_norms[1].anomaly_score == 0.0
    assert alt_norms[2].type == EventType.INSIDER_TRADE

    # Aviation & hurricane
    av_em = peb.build_aviation_and_hazard_emissions(
        aviation_rows=[
            {"sighting_id": "s1", "kind": "corporate_jet", "tail_number": "N628TS", "ticker": "TSLA", "lat": 30.2, "lon": -97.7, "alt_ft": 41000, "observed_date": date(2026, 12, 18)},
            {"sighting_id": "s2", "kind": "military", "tail_number": "RCH01", "ticker": None, "observed_date": date(2026, 12, 18)},
        ],
        hazard_rows=[
            {"hazard_id": "h1", "source": "nhc_hurricane", "title": "Hurricane Delta", "region": "Gulf", "severity": "critical", "lat": 27.5, "lon": -90.1, "event_date": date(2026, 12, 18)},
        ],
    )
    assert len(av_em) == 2
    assert _assert_valid_passthrough_emission(av_em[0]).type == EventType.FLIGHT_ANOMALY
    assert _assert_valid_passthrough_emission(av_em[1]).type == EventType.HEADLINE


def test_graph_proposals_match_graph_supervisor_link_entity_contract() -> None:
    props = []
    props.extend(pgp.proposals_from_congress_trades([{"member": "Rep Jane", "ticker": "NVDA", "side": "buy", "chamber": "House"}]))
    props.extend(pgp.proposals_from_fec_pacs([{"ticker": "LMT", "recipient_name": "Sen Smith", "committee_id": "C001", "amount_usd": 5000, "cycle": 2026}]))
    props.extend(pgp.proposals_from_fara([{"reg_num": "7001", "registrant_name": "DC Group", "foreign_principal": "Ministry X", "country": "Exampleland"}]))
    props.extend(pgp.proposals_from_muni_contracts_and_grants(
        muni_contracts=[{"ticker": "AXON", "agency": "Chicago PD", "city": "Chicago", "state": "IL", "amount_usd": 1200000}],
        federal_grants=[{"award_id": "CHIPS-1", "ticker": "INTC", "agency": "Commerce", "award_kind": "grant", "amount_usd": 500_000_000}],
    ))
    props.extend(pgp.proposals_from_aviation_and_cyber(
        aviation=[{"ticker": "TSLA", "tail_number": "N628TS", "aircraft_type": "G650"}],
        cyber=[{"ticker": "MSFT", "source": "cisa_kev", "event_id": "CVE-2026-0001", "severity": "critical", "summary": "RCE"}],
        sanctions=[{"ticker": "BABA", "source": "trade_sanctions", "category": "Entity List", "event_id": "csl:1"}],
    ))
    assert len(props) == 8
    for p in props:
        assert p["action"] == "LINK_ENTITY"
        assert p["entity_id"]
        data = p["data"]
        assert data["target_id"]
        assert data["relation_type"] in VALID_PREDICATES
        assert data["source_label"] in ALLOWED_NODE_LABELS
        assert data["target_label"] in ALLOWED_NODE_LABELS
        assert 0.1 <= data["confidence"] <= 1.0
        assert default_source(p) != "proposal:LINK_ENTITY"
        # Every proposal must pass GraphSupervisor's refusal_reason check (no CVE artefact nodes, no self-loops).
        assert refusal_reason(data["relation_type"], p["entity_id"], data["target_id"], data.get("relationship", "")) is None


# ---------------------------------------------------------------------------
# Phase B: Layer 4-5 Golden Spine (osint_evidence + osint_features PIT + Admiralty)
# ---------------------------------------------------------------------------


def test_osint_evidence_and_pit_public_features() -> None:
    assert "PUBLIC_TRIAL_FEATURE_NAMES" in of.__all__
    events: List[Dict[str, Any]] = []
    events.extend(oe.sec_red_flag_events([{"accession": "a1", "ticker": "AAPL", "form": "NT 10-K", "severity": "critical", "filed_date": date(2026, 12, 10), "summary": "Late 10-K"}]))
    events.extend(oe.fdic_stress_events([{"cert": "1", "ticker": "JPM", "bank_name": "JPM", "report_date": date(2026, 12, 10), "stress_flag": "elevated", "uninsured_dep_pct": 55.0}]))
    events.extend(oe.cfpb_spike_events([{"ticker": "JPM", "day": date(2026, 12, 10), "product": "Checking", "complaint_count": 40, "velocity_z": 3.4}]))
    events.extend(oe.cyber_breach_events([{"event_id": "kev:1", "source": "cisa_kev", "ticker": "MSFT", "entity_name": "Microsoft", "event_date": date(2026, 12, 12), "severity": "critical", "summary": "Zero-day"}]))
    events.extend(oe.recall_events([{"recall_id": "r1", "source": "nhtsa", "ticker": "TSLA", "recall_date": date(2026, 12, 11), "severity": "high", "category": "vehicle", "hazard_summary": "Brakes"}]))
    events.extend(oe.congress_trade_events([{"doc_id": "c1", "ticker": "NVDA", "member": "Rep A", "side": "buy", "filed_date": date(2026, 12, 12)}]))
    events.extend(oe.federal_grant_events([{"award_id": "g1", "ticker": "INTC", "agency": "DOC", "award_kind": "grant", "amount_usd": 250_000_000, "start_date": date(2026, 12, 12)}]))
    events.extend(oe.corpjet_events([{"sighting_id": "j1", "kind": "corporate_jet", "ticker": "TSLA", "tail_number": "N628TS", "observed_date": date(2026, 12, 12)}]))

    # Strictly point-in-time: nothing visible on 2026-12-09, all 8 features visible on 2026-12-13
    grid = [date(2026, 12, 9), date(2026, 12, 13)]
    rows = of.build_osint_feature_rows(events, grid)
    assert all(day == date(2026, 12, 13) for _, day, _, _ in rows)
    features_seen = {feat for _, _, feat, _ in rows}
    for expected in of.PUBLIC_TRIAL_FEATURE_NAMES:
        assert expected in features_seen, f"Missing PIT trial feature {expected}"
    assert "osint_corpjet_cluster_21d" in features_seen

    # Admiralty high-grade A1-B2 packet check: official government records pass; single-source ADS-B stays C3 situational
    packets = of.build_high_grade_osint_packets(events)
    assert "AAPL" in packets and packets["AAPL"][0]["admiralty_code"] == "A1"
    assert "JPM" in packets and len(packets["JPM"]) == 2
    assert "MSFT" in packets and packets["MSFT"][0]["admiralty_code"] == "A1"
    assert "NVDA" in packets and packets["NVDA"][0]["admiralty_code"] == "A1"
    assert "INTC" in packets and packets["INTC"][0]["admiralty_code"] == "A1"
    # TSLA should contain the NHTSA recall (A1) but NOT the uncorroborated C3 airplanes_live corpjet packet
    assert "TSLA" in packets
    assert all(p["feature"] != "osint_corpjet_cluster_21d" for p in packets["TSLA"])


# ---------------------------------------------------------------------------
# Phase C: 6 Auto-Graded Convergence Patterns & House PTR PDF Parser
# ---------------------------------------------------------------------------


def test_six_new_public_patterns_auto_discovered() -> None:
    found, wrong = discover()
    assert not wrong, f"Pattern discovery errors: {wrong}"
    patterns = {p.id: p for p in found}
    direct_modules = (
        pub_accounting_distress,
        pub_policy_insider_trifecta,
        pub_bank_fragility_pulse,
        pub_grid_nuclear_squeeze,
        pub_cyber_cloud_shock,
        pub_barge_grain_chokepoint,
    )
    now = datetime(2026, 12, 19, 15, 0, tzinfo=timezone.utc)
    for mod in direct_modules:
        pid = mod.PATTERN.id
        assert pid in patterns
        p = patterns[pid]
        assert p.queries and all("$1" in q.sql and q.days > 0 for q in p.queries)
        assert p.detect(Inputs(now=now, rows={q.name: [] for q in p.queries}, closes={})) == []

    # Trigger pub_accounting_distress with synthetic data
    distress = pub_accounting_distress.PATTERN.detect(
        Inputs(
            now=now,
            rows={
                "red_flags": [{"accession": "0001-26-1", "ticker": "ACME", "form": "NT 10-K", "flag_type": "late_filing", "filed_date": "2026-12-18", "summary": "Late 10-K"}],
                "borrow": [{"ticker": "ACME", "fee_rate": 6.5, "taken_at": "2026-12-18"}],
            },
            closes={},
        )
    )
    assert len(distress) == 1
    assert distress[0].stocks == ["ACME"]
    assert not distress[0].evidence_ids

    # Trigger pub_barge_grain_chokepoint
    barge = pub_barge_grain_chokepoint.PATTERN.detect(
        Inputs(
            now=now,
            rows={
                "water": [{"feed": "usgs_water", "series": "mississippi_memphis_ft", "value": -6.5, "obs_date": "2026-12-18"}],
            },
            closes={},
        )
    )
    assert len(barge) == 1
    assert "ADM" in barge[0].stocks


def test_house_ptr_pdf_multi_cell_extractor_and_auto_committee_conflict() -> None:
    # Real House PTR PDFs split table columns across multiple `(...) Tj` strings separated by `T*` per row.
    pdf_stream_plain = (
        b"BT (NVIDIA Corporation (NVDA)) Tj (P) Tj (12/01/2026) Tj (12/15/2026) Tj ($50,001 - $100,000) Tj T* "
        b"(Lockheed Martin Corp (LMT)) Tj (S) Tj (12/02/2026) Tj (12/15/2026) Tj ($15,001 - $50,000) Tj ET"
    )
    fake_pdf = b"%PDF-1.4\nstream\n" + zlib.compress(pdf_stream_plain) + b"\nendstream\n%%EOF"
    extracted = pa.extract_pdf_text_stdlib(fake_pdf)
    assert "NVDA" in extracted and "LMT" in extracted

    # Committees are given: guessing them from a surname was removed on 24 Dec 2026 (shared/utils/congress_committees.py).
    trades = pa.parse_house_ptr_pdf_text(
        extracted,
        doc_id="house:2026:20025555",
        member="Rep Ro Khanna",
        state="CA",
        filed_date=date(2026, 12, 16),
        source_url="https://disclosures-clerk.house.gov/public_disc/ptr-pdfs/2026/20025555.pdf",
        committees=("House Committee on Armed Services",),
    )
    assert len(trades) == 2
    by_tk = {t["ticker"]: t for t in trades}
    assert by_tk["NVDA"]["side"] == "buy"
    assert by_tk["NVDA"]["amount_range"] == "$50,001 - $100,000"
    assert by_tk["LMT"]["side"] == "sell"
    assert by_tk["LMT"]["committee_conflict"] is not None


# ---------------------------------------------------------------------------
# Phase D: Wave 7 Free Public Feeds & Collector Rotation / sec_slot()
# ---------------------------------------------------------------------------


def test_wave7_parsers_and_false_positive_guards() -> None:
    # 1. TSA daily HTML
    tsa_html = """
    <table>
      <tr><th>Date</th><th>2026</th><th>2025</th></tr>
      <tr><td>12/19/2026</td><td>2,640,120</td><td>2,400,000</td></tr>
      <tr><td>12/18/2026</td><td>2,510,000</td><td>2,500,000</td></tr>
    </table>
    """
    tsa_pts = pw7.parse_tsa_passenger_html(tsa_html)
    assert len(tsa_pts) == 4
    yoy = [p for p in tsa_pts if p.series == "tsa:checkpoint_yoy_pct" and p.obs_date == date(2026, 12, 19)]
    assert len(yoy) == 1 and abs(yoy[0].value - 10.0) < 0.05

    # 2. STB Freight Rail CSV
    rail_csv = "Railroad,Date,Carloads,Train_Speed\nUnion Pacific,2026-12-12,165400,25.4\nCSX,2026-12-12,118200,22.1\n"
    rail_pts = pw7.parse_stb_rail_csv(rail_csv)
    assert {p.series for p in rail_pts} == {
        "rail:UNP:carloads",
        "rail:UNP:speed_mph",
        "rail:CSX:carloads",
        "rail:CSX:speed_mph",
    }

    # 3. ERCOT LMP HTML: latest interval in usd_mwh, earlier intraday spike in peak_usd_mwh
    ercot_html = """
    <table>
      <tr><th>Oper Day</th><th>Interval Ending</th><th>HB_NORTH</th><th>HB_HOUSTON</th></tr>
      <tr><td>12/19/2026</td><td>1415</td><td>195.00</td><td>48.20</td></tr>
      <tr><td>12/19/2026</td><td>1430</td><td>62.50</td><td>88.40</td></tr>
    </table>
    """
    lmp_pts = pw7.parse_ercot_lmp_html(ercot_html)
    lmp_map = {p.series: p.value for p in lmp_pts}
    assert lmp_map["lmp:ERCOT:HB_NORTH:usd_mwh"] == 62.50
    assert lmp_map["lmp:ERCOT:HB_NORTH:peak_usd_mwh"] == 195.00
    assert lmp_map["lmp:ERCOT:HB_HOUSTON:usd_mwh"] == 88.40
    assert "lmp:ERCOT:HB_HOUSTON:peak_usd_mwh" not in lmp_map

    # 4. DOJ Antitrust RSS
    doj_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel><item>
      <title>Justice Department Sues Alphabet Google Over Ad Tech Monopoly</title>
      <link>https://www.justice.gov/opa/pr/google-antitrust-case</link>
      <description>Antitrust division files civil complaint against Google.</description>
      <pubDate>Fri, 18 Dec 2026 14:00:00 +0000</pubDate>
    </item></channel></rss>
    """
    doj_rows = pw7.parse_doj_antitrust_rss(doj_xml)
    assert len(doj_rows) == 1
    assert doj_rows[0]["category"] == "DOJ Antitrust"
    assert doj_rows[0]["ticker"] == "GOOGL"
    assert doj_rows[0]["event_date"] == date(2026, 12, 18)

    # 5. SEC Capital Events (Form D / S-1 / 424B5 / SC 13E-3)
    sec_sub = {
        "filings": {
            "recent": {
                "form": ["10-Q", "424B5", "S-1", "SC 13E-3", "D"],
                "accessionNumber": ["0001-26-001", "0001-26-002", "0001-26-003", "0001-26-004", "0001-26-005"],
                "filingDate": ["2026-12-01", "2026-12-10", "2026-12-12", "2026-12-14", "2026-12-15"],
                "primaryDocDescription": ["10-Q", "ATM Equity Offering", "IPO Registration", "Going Private", "Reg D Notice"],
            }
        }
    }
    cap_rows = pw7.parse_sec_capital_events(sec_sub, ticker="NVDA", cik="1045810")
    assert len(cap_rows) == 4
    assert {r["event_kind"] for r in cap_rows} == {
        "shelf_dilution_424b",
        "ipo_registration_s1",
        "going_private_13e3",
        "private_raise_form_d",
    }

    # 6. Steam & Apple App Store (must NOT false-positive CarMax/Newsmax/T.J.Maxx as WBD!)
    steam_pts = pw7.parse_steam_current_players({"response": {"player_count": 912345}}, game_slug="cs2", ticker="MSFT", obs_date=date(2026, 12, 19))
    assert len(steam_pts) == 1 and steam_pts[0].value == 912345.0

    app_pts = pw7.parse_apple_appstore_rss(
        {
            "feed": {
                "results": [
                    {"name": "ChatGPT", "artistName": "OpenAI"},
                    {"name": "CarMax — Used Cars for Sale", "artistName": "CarMax"},
                    {"name": "Newsmax TV", "artistName": "Newsmax Media"},
                    {"name": "Max: Stream HBO, TV, & Movies", "artistName": "WarnerMedia"},
                    {"name": "Robinhood: Investing for All", "artistName": "Robinhood Markets"},
                ]
            }
        },
        obs_date=date(2026, 12, 19),
    )
    series_map = {p.series: p.value for p in app_pts}
    assert len(app_pts) == 3
    assert series_map["appstore:MSFT:chatgpt:rank"] == 1.0
    assert series_map["appstore:WBD:max_stream_hbo_tv_movies:rank"] == 4.0
    assert series_map["appstore:HOOD:robinhood_investing_for_all:rank"] == 5.0


def test_sec_cik_rotation_avoids_starvation_and_enforces_sec_slot(monkeypatch: Any) -> None:
    exp_mod = _load_module("public_corp_expansion_rot", "services/collector-filings/public_corp_expansion.py")
    cik_map = {str(1000 + i): f"TK{i:02d}" for i in range(10)}
    cik_map["1045810"] = "NVDA"
    cik_map["320193"] = "AAPL"
    b1, c1 = exp_mod.select_rotating_cik_batch(cik_map, 4, 0)
    b2, c2 = exp_mod.select_rotating_cik_batch(cik_map, 4, c1)
    b3, _ = exp_mod.select_rotating_cik_batch(cik_map, 4, c2)
    # Priority mega-caps appear first, and 3 rotating passes cover the entire 12-company universe.
    assert [tk for _, tk in b1[:2]] == ["AAPL", "NVDA"]
    covered = {tk for batch in (b1, b2, b3) for _, tk in batch}
    assert len(covered) == 12

    mod = _load_module("public_corp_wave4_mod", "services/collector-filings/public_corp_wave4.py")
    slot_calls = 0

    async def _fake_slot() -> None:
        nonlocal slot_calls
        slot_calls += 1

    monkeypatch.setattr(mod, "sec_slot", _fake_slot)

    class _FakeResp:
        status = 200

        async def __aenter__(self) -> "_FakeResp":
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def json(self, content_type: Any = None) -> Dict[str, Any]:
            return {
                "filings": {
                    "recent": {
                        "form": ["424B5"],
                        "accessionNumber": ["0001-26-999999"],
                        "filingDate": ["2026-12-18"],
                        "primaryDocDescription": ["Prospectus Supplement"],
                    }
                }
            }

    class _FakeSession:
        def get(self, url: str, **kwargs: Any) -> _FakeResp:
            return _FakeResp()

    class _FakeDB:
        def __init__(self) -> None:
            self.rows: List[Any] = []

        async def execute_many(self, sql: str, rows: List[Any]) -> None:
            self.rows.extend(rows)

    db = _FakeDB()
    stored = asyncio.run(
        mod.poll_sec_capital_events(
            db,
            _FakeSession(),
            {"User-Agent": "Sentinel test@example.com"},
            {"0001045810": "NVDA"},
        )
    )
    assert slot_calls == 1
    assert stored == 1
    assert len(db.rows) == 1


# ---------------------------------------------------------------------------
# Pass-2 Review Regressions: Dedupe, Accurate Tickers, OGC USGS, Loans, Order-Independent PKs
# ---------------------------------------------------------------------------


def test_pass2_defillama_dedupe_and_usgs_ogc_geojson() -> None:
    today = date(2026, 12, 21)
    # Duplicate USDE assets (Ethena USDe vs minor USDE) must produce a single stable:USDE:circulating_usd row.
    stables = ppd.parse_defillama_stablecoins(
        {
            "peggedAssets": [
                {"symbol": "USDE", "circulating": {"peggedUSD": 1_200_000}, "circulatingPrevWeek": {"peggedUSD": 1_100_000}},
                {"symbol": "USDe", "circulating": {"peggedUSD": 5_800_000_000}, "circulatingPrevWeek": {"peggedUSD": 5_500_000_000}},
            ]
        },
        obs_date=today,
    )
    usde_circ = [p for p in stables if p.series == "stable:USDE:circulating_usd"]
    assert len(usde_circ) == 1 and usde_circ[0].value == 5_800_000_000.0
    usde_net = [p for p in stables if p.series == "stable:USDE:net_7d_usd"]
    assert len(usde_net) == 1 and usde_net[0].value == 300_000_000.0

    # Duplicate protocol slugs in DeFiLlama fees must be deduplicated cleanly.
    fees = ppd.parse_defillama_fees(
        {
            "total24h": 10_000_000,
            "protocols": [
                {"slug": "tether", "total24h": 6_000_000},
                {"slug": "tether", "total24h": 4_000_000},
                {"slug": "circle", "total24h": 3_000_000},
            ],
        },
        obs_date=today,
    )
    tether_pts = [p for p in fees if p.series == "defi:protocol:tether:fees_24h_usd"]
    assert len(tether_pts) == 1 and tether_pts[0].value == 6_000_000.0

    # Official USGS OGC GeoJSON `features` format (replaces deprecated NWIS).
    usgs = ppd.parse_usgs_water_iv(
        {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {
                        "monitoring_location_id": "USGS-07032000",
                        "parameter_code": "00065",
                        "time": "2026-12-21T16:00:00Z",
                        "value": "-4.35",
                    },
                },
                {
                    "type": "Feature",
                    "properties": {
                        "monitoring_location_id": "USGS-07032000",
                        "parameter_code": "00060",
                        "time": "2026-12-21T16:00:00Z",
                        "value": "215000",
                    },
                },
            ],
        }
    )
    by_s = {p.series: p.value for p in usgs}
    assert by_s["mississippi_memphis_ft"] == -4.35
    assert by_s["mississippi_memphis_ft_00060"] == 215000.0


def test_pass2_ticker_accuracy_word_boundaries_and_stable_pks() -> None:
    # Citrix (private) and D-Link (not NTGR) must NOT receive bogus public tickers; HP word-boundary must not match PHP.
    kev = pchi.parse_cisa_kev(
        {
            "vulnerabilities": [
                {"cveID": "CVE-2026-1", "vendorProject": "Citrix", "product": "NetScaler", "dateAdded": "2026-12-10"},
                {"cveID": "CVE-2026-2", "vendorProject": "D-Link", "product": "DIR-882", "dateAdded": "2026-12-10"},
                {"cveID": "CVE-2026-3", "vendorProject": "PHP Group", "product": "PHP", "dateAdded": "2026-12-10"},
                {"cveID": "CVE-2026-4", "vendorProject": "HP Inc.", "product": "LaserJet", "dateAdded": "2026-12-10"},
            ]
        }
    )
    by_id = {r["event_id"]: r["ticker"] for r in kev}
    assert by_id["cisa:CVE-2026-1"] is None
    assert by_id["cisa:CVE-2026-2"] is None
    assert by_id["cisa:CVE-2026-3"] is None
    assert by_id["cisa:CVE-2026-4"] == "HPQ"

    # Stripe is private (ticker=None, never PYPL).
    stripe_entry = [entry for entry in pchi.TRACKED_STATUSPAGES if entry[0] == "Stripe"]
    assert stripe_entry and stripe_entry[0][1] is None
    snap = pchi.parse_statuspage_summary(
        {"status": {"indicator": "minor", "description": "Minor issue"}, "incidents": []},
        provider="Stripe",
        ticker=None,
        observed_on=date(2026, 12, 21),
    )
    assert snap["ticker"] is None

    # USAspending Direct Loan (`Loan Value` field + BlueOval SK -> Ford F).
    loans = pst.parse_usaspending_grants(
        {
            "results": [
                {
                    "Award ID": "DE-LG-000001",
                    "Recipient Name": "BLUEOVAL SK, LLC",
                    "Loan Value": 17_700_000_000,
                    "Awarding Agency": "Department of Energy",
                    "Award Type": "Direct Loan",
                    "Start Date": "2026-12-01",
                    "Description": "EV battery manufacturing facility loan",
                }
            ]
        }
    )
    assert len(loans) == 1
    assert loans[0]["ticker"] == "F"
    assert loans[0]["award_kind"] == "loan"
    assert loans[0]["amount_usd"] == 17_700_000_000.0

    # CMS Medicare drug record_id must be order-independent (no list-index suffix).
    r_a = {"Brnd_Name": "Ozempic", "Gnrc_Name": "Semaglutide", "Mftr_Name": "Novo Nordisk", "Tot_Spndng_2024": "9100000000"}
    r_b = {"Brnd_Name": "Eliquis", "Gnrc_Name": "Apixaban", "Mftr_Name": "Bristol-Myers Squibb", "Tot_Spndng_2024": "18000000000"}
    ids_fwd = {r["drug_or_product"]: r["record_id"] for r in pst.parse_cms_medicare_drugs([r_a, r_b])}
    ids_rev = {r["drug_or_product"]: r["record_id"] for r in pst.parse_cms_medicare_drugs([r_b, r_a])}
    assert ids_fwd == ids_rev

    # HHS breaches & WARN notices must produce order-independent deterministic IDs (even when date is missing).
    hhs_1 = (
        "Name of Covered Entity,Individuals Affected,Breach Submission Date,Type of Breach\n"
        "Alpha Health,1000,01/05/2026,Hacking\nBeta Health,2000,01/06/2026,Hacking\n"
    )
    hhs_2 = (
        "Name of Covered Entity,Individuals Affected,Breach Submission Date,Type of Breach\n"
        "Beta Health,2000,01/06/2026,Hacking\nAlpha Health,1000,01/05/2026,Hacking\n"
    )
    assert {r["entity_name"]: r["event_id"] for r in pchi.parse_hhs_breaches_csv(hhs_1)} == {
        r["entity_name"]: r["event_id"] for r in pchi.parse_hhs_breaches_csv(hhs_2)
    }

    warn_1 = "Company,City,No. of Employees,Effective Date\nIntel Corporation,Folsom,420,\nTesla Inc,Fremont,120,\n"
    warn_2 = "Company,City,No. of Employees,Effective Date\nTesla Inc,Fremont,120,\nIntel Corporation,Folsom,420,\n"
    assert {r["company_name"]: r["record_id"] for r in pcc.parse_warn_notices_csv(warn_1, state="CA")} == {
        r["company_name"]: r["record_id"] for r in pcc.parse_warn_notices_csv(warn_2, state="CA")
    }


def test_pass2_cfpb_subsidiary_bucket_def14a_sct_precedence_and_wave7_bounds() -> None:
    # Two CFPB subsidiary spellings resolving to JPM on the same day+product must sum into ONE row (matches PK).
    cfpb = pcc.parse_cfpb_complaints(
        {
            "hits": {
                "hits": [
                    {"_source": {"company": "JPMORGAN CHASE & CO.", "date_received": "2026-12-20", "product": "Credit card", "timely": "Yes"}},
                    {"_source": {"company": "CHASE BANK USA", "date_received": "2026-12-20", "product": "Credit card", "timely": "No"}},
                ]
            }
        }
    )
    assert len(cfpb) == 1
    assert cfpb[0]["ticker"] == "JPM"
    assert cfpb[0]["complaint_count"] == 2
    assert cfpb[0]["timely_pct"] == 50.0

    # DEF 14A: PeoActuallyPaidCompAmt (CAP) must NOT overwrite Summary Compensation Table PeoTotalCompAmt.
    facts = {
        "facts": {
            "ecd": {
                "PeoTotalCompAmt": {"units": {"USD": [{"fy": 2025, "val": 25_000_000, "filed": "2026-04-15", "accn": "0001-26-1"}]}},
                "PeoActuallyPaidCompAmt": {"units": {"USD": [{"fy": 2025, "val": 180_000_000, "filed": "2026-04-15", "accn": "0001-26-1"}]}},
                "MedianEmployeeCompAmt": {"units": {"USD": [{"fy": 2025, "val": 100_000, "filed": "2026-04-15", "accn": "0001-26-1"}]}},
            }
        }
    }
    pay = pcc.parse_def14a_exec_pay(facts, ticker="NVDA", cik="1045810")
    assert len(pay) == 1
    assert pay[0]["ceo_comp_usd"] == 25_000_000.0
    assert pay[0]["pay_ratio"] == 250.0

    # Steam tracked games must not map private Valve (cs2) or Facepunch (rust) to MSFT/NVDA.
    steam_slugs = {slug for _, slug, _ in pw7.TRACKED_STEAM_APPS}
    assert "cs2" not in steam_slugs and "rust" not in steam_slugs
    assert "civ6" in steam_slugs and "battlefield2042" in steam_slugs

    # SEC capital events max_events cap prevents decade-old shelf dilution history bloat.
    sec_many = {
        "filings": {
            "recent": {
                "form": ["424B5"] * 5,
                "accessionNumber": [f"0001-26-00{i}" for i in range(5)],
                "filingDate": [f"2026-12-1{i}" for i in range(5)],
                "primaryDocDescription": ["Prospectus Supplement"] * 5,
            }
        }
    }
    capped = pw7.parse_sec_capital_events(sec_many, ticker="NVDA", cik="1045810", max_events=2)
    assert len(capped) == 2


def test_pass2_usaspending_split_grants_loans_and_store_points_batch_dedupe() -> None:
    filings_mod = _load_module("public_corp_wave4_pass2", "services/collector-filings/public_corp_wave4.py")
    posted_payloads: List[Dict[str, Any]] = []

    class _FakePostResp:
        status = 200

        def __init__(self, body: Dict[str, Any]) -> None:
            self._body = body

        async def __aenter__(self) -> "_FakePostResp":
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def json(self, content_type: Any = None) -> Dict[str, Any]:
            return self._body

    class _FakePostSession:
        def post(self, url: str, json: Dict[str, Any], **kwargs: Any) -> _FakePostResp:
            posted_payloads.append(json)
            codes = json["filters"]["award_type_codes"]
            if "07" in codes:
                return _FakePostResp({
                    "results": [{
                        "Award ID": "DE-LOAN-1",
                        "Recipient Name": "BLUEOVAL SK, LLC",
                        "Loan Value": 17_700_000_000,
                        "Awarding Agency": "Department of Energy",
                        "Award Type": "Direct Loan",
                        "Start Date": "2026-12-01",
                    }]
                })
            return _FakePostResp({
                "results": [{
                    "Award ID": "CHIPS-GRANT-1",
                    "Recipient Name": "INTEL CORPORATION",
                    "Award Amount": 7_865_000_000,
                    "Awarding Agency": "Department of Commerce",
                    "Award Type": "Project Grant",
                    "Start Date": "2026-12-02",
                }]
            })

    class _FakeDB:
        def __init__(self) -> None:
            self.rows: List[Any] = []

        async def query(self, sql: str, *args: Any) -> List[Dict[str, Any]]:
            return []

        async def execute_many(self, sql: str, rows: List[Any]) -> None:
            self.rows.extend(rows)

    db = _FakeDB()
    stored = asyncio.run(filings_mod.poll_usaspending_grants(db, _FakePostSession()))
    assert len(posted_payloads) == 2
    assert posted_payloads[0]["sort"] == "Award Amount"
    assert posted_payloads[1]["sort"] == "Loan Value"
    assert stored == 2

    # store_points must deduplicate identical (series, obs_date) within the same batch.
    macro_mod = _load_module("public_macro_exp_pass2", "services/collector-macro/public_macro_expansion.py")
    db2 = _FakeDB()
    dup_pts = [
        ppd.Point(series="stable:USDE:circulating_usd", obs_date=date(2026, 12, 21), value=100.0),
        ppd.Point(series="stable:USDE:circulating_usd", obs_date=date(2026, 12, 21), value=200.0),
    ]
    written = asyncio.run(macro_mod.store_points(db2, "defillama_stables", dup_pts))
    assert written == 1
    assert len(db2.rows) == 1
    assert db2.rows[0][3] == 200.0

