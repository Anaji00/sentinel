"""
tests/test_osint_wiring_5_dec.py

The parts of the 5 Dec OSINT upgrade that ran and delivered nothing: aircraft findings the enricher dropped, ship warnings
and ground-truth readings nobody stored, a fire baseline that restarts forgot, three lookups against columns that never
existed, and evidence packets with readers and no writer.
"""
from __future__ import annotations

import asyncio
import json
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from shared.models import EventType, RawEvent
from shared.utils import osint_evidence as oe
from shared.utils.aviation_findings import FINDING_SCORE, is_finding, parse_finding
from shared.utils.company_registry import registry_companies, rotation
from shared.utils.geo_ground_truth import FirmsDetection, ground_truth_key, normalize_usgs_quake, site_totals
from shared.utils.infra_assets import SpatialAssetIndex
from shared.utils.maritime_osint import ais_warning_tags
from shared.utils.osint_features import build_high_grade_osint_packets, build_osint_feature_rows
from services.enrichment.enrichers.ground_truth import ground_truth_event

ROOT = Path(__file__).resolve().parents[1]

DIVERSION = {
    "anomaly_kind": "airspace_diversion",
    "airspace_diversion": {"corridor_name": "Black Sea", "baseline_commercial_count": 40.0,
                           "observed_commercial_count": 8, "drop_ratio": 0.8,
                           "airline_impacts": [{"ticker": "rya"}]},
}


def test_an_aggregate_finding_is_read_and_stays_under_the_airspace_rule():
    finding = parse_finding(DIVERSION)
    assert is_finding(DIVERSION) and finding is not None
    assert finding.related_tickers == ["RYA"] and not any(t.startswith("exposes:") for t in finding.tags)
    assert FINDING_SCORE < 0.60, "an ungraded detector must not count toward Airspace Disruption"
    assert parse_finding({"anomaly_kind": "airspace_diversion", "airspace_diversion": {}}) is None
    assert not is_finding({"icao24": "abc123"})


def test_the_enricher_stores_a_finding_once_per_repeat_window():
    from services.enrichment.enrichers.aviation import AviationEnricher

    redis = MagicMock()
    redis.raw.set = AsyncMock(side_effect=[True, None])
    enricher = AviationEnricher(MagicMock(), redis, MagicMock())
    raw = RawEvent(source="adsb", occurred_at=datetime(2026, 12, 5, tzinfo=timezone.utc), raw_payload=DIVERSION)
    first = asyncio.run(enricher._finding_event(raw, DIVERSION))
    assert first.type == EventType.FLIGHT_ANOMALY and first.anomaly_score == FINDING_SCORE
    assert asyncio.run(enricher._finding_event(raw, DIVERSION)) is None


def test_a_ground_truth_reading_is_context_only():
    quake = {"is_ground_truth": True, "headline": "M6.1 quake near Hsinchu", "event_type": "earthquake", "iso3": "TWN",
             "lat": 24.8, "lon": 121.0, "severity": 0.7, "reliability_grade": "A2", "impacted_tickers": ["TSM"],
             "asset_ids": ["fab:hsinchu"]}
    event = ground_truth_event(RawEvent(source="usgs", raw_payload=quake))
    assert event.type == EventType.ALT_DATA_READING and event.anomaly_score == 0.0
    assert "exposes:TSM" in event.tags and "admiralty:A2" in event.tags
    assert ground_truth_event(RawEvent(source="usgs", raw_payload={"is_ground_truth": True})) is None


def test_ship_warnings_become_tags_and_a_clean_message_gets_none():
    tags = ais_warning_tags({"spoof_alerts": [{"kind": "overland"}], "flag_hopped": True})
    assert tags == ["ais_warning:flag_hopped", "ais_warning:overland", "admiralty:C3"]
    assert ais_warning_tags({}) == [] and ais_warning_tags(None) == []


def test_a_site_sample_counts_every_site_and_a_repeat_reading_keeps_its_key():
    index = SpatialAssetIndex()
    totals = site_totals([FirmsDetection(lat=0.0, lon=0.0, frp=5.0, confidence="h", satellite="N20", acquired_at="2026-12-05T00:00:00Z")], index)
    assert set(totals) == set(index.by_id) and all(v == (0.0, 0) for v in totals.values())
    feature = {"properties": {"mag": 6.2, "time": 1796400000000, "place": "x", "url": "https://earthquake.usgs.gov/e"},
               "geometry": {"coordinates": [121.0, 24.8, 10]}}
    first, again = normalize_usgs_quake(feature, index=index), normalize_usgs_quake(feature, index=index)
    if first is not None:
        assert ground_truth_key(first) == ground_truth_key(again)


def test_company_names_come_from_the_sec_list_one_per_issuer():
    payload = {"0": {"cik_str": 320193, "ticker": "aapl", "title": "Apple Inc."},
               "1": {"cik_str": 320193, "ticker": "APPLP", "title": "Apple Inc."},
               "2": {"cik_str": None, "ticker": "X", "title": "No number"}}
    assert [(c.ticker, c.cik, c.name) for c in registry_companies(payload)] == [("AAPL", "320193", "Apple Inc.")]
    assert rotation([1, 2, 3], 2, 2) == [3, 1] and rotation([], 5, 2) == []


def test_court_targets_are_the_largest_priced_companies_in_turn():
    import importlib.util

    spec = importlib.util.spec_from_file_location("corporate_osint_wiring", ROOT / "services/collector-civic/corporate_osint.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    companies = registry_companies({str(i): {"cik_str": i + 1, "ticker": t, "title": t} for i, t in enumerate("ABC")})
    redis = MagicMock()
    redis.mget = AsyncMock(return_value=["2000000000", "5000000", "9000000000"])
    redis.incrby = AsyncMock(return_value=1)
    assert asyncio.run(module.court_targets(companies, redis, 1)) == [("C", "C")]


def test_no_company_lookup_asks_for_a_column_that_does_not_exist():
    source = (ROOT / "services/collector-civic/corporate_osint.py").read_text(encoding="utf-8")
    assert "name, cik FROM company_profile" not in source and "market_cap FROM company_profile" not in source
    assert "revenue FROM fundamentals" not in source


def test_stored_rows_become_todays_features_and_graded_packets():
    day = date(2026, 12, 4)
    events = oe.docket_events([{"docket_id": 1, "case_name": "SEC v. X", "date_filed": day, "nos_code": "850",
                                "is_enforcement": True, "parent_ticker": "AAPL", "materiality_score": 0.8, "url": None}])
    events += oe.contract_events([{"award_id": "a", "parent_ticker": "LMT", "awarding_agency": "DoD",
                                   "award_usd": 2e9, "revenue_ratio": 0.03, "start_date": day.isoformat()}])    # the database helper returns text
    events += oe.rule_events([{"document_number": "n", "title": "t", "publication_date": day, "filed_at": None,
                               "html_url": None, "affected_tickers": ["XOM"], "materiality_score": 0.7}])
    rows = build_osint_feature_rows(events, [date(2026, 12, 5)])
    assert {(r[0], r[2]) for r in rows} == {("AAPL", "osint_litigation_shock_5d"), ("LMT", "osint_contract_rev_pct"),
                                            ("XOM", "osint_fedreg_exposure_5d")}
    assert set(oe.newest_packets(build_high_grade_osint_packets(events))) == {"AAPL", "LMT", "XOM"}


def test_the_evidence_job_replaces_the_stored_packets_and_is_scheduled():
    from services.agents.osint_evidence_job import OsintEvidenceJob
    from shared.utils.osint_features import OSINT_EVIDENCE_KEY

    today = datetime.now(timezone.utc).date()
    db = MagicMock()
    db.query = AsyncMock(side_effect=[
        [{"docket_id": 1, "case_name": "SEC v. X", "date_filed": today, "nos_code": "850", "is_enforcement": True,
          "parent_ticker": "AAPL", "materiality_score": 0.8, "url": None}], [], []])
    db.execute_many = AsyncMock()
    pipe = MagicMock()
    pipe.execute = AsyncMock()
    redis = MagicMock()
    redis.raw.pipeline.return_value = pipe
    out = asyncio.run(OsintEvidenceJob(db, redis).run_once())
    assert out == {"events": 1, "features": 1, "tickers_with_evidence": 1}
    pipe.delete.assert_called_once_with(OSINT_EVIDENCE_KEY)
    assert json.loads(pipe.hset.call_args.kwargs["mapping"]["AAPL"])[0]["admiralty_code"]
    assert "OsintEvidenceJob(db, redis).run()" in (ROOT / "services/agents/factor_engine.py").read_text(encoding="utf-8")


def test_the_geo_collector_is_a_known_service():
    from shared.utils.heartbeat import ALL_KNOWN_COMPONENTS

    assert "collector-geo" in ALL_KNOWN_COMPONENTS
    assert "SENTINEL_SERVICE=collector-geo" in (ROOT / "docker-compose.yml").read_text(encoding="utf-8")


def test_a_caption_or_title_word_is_not_a_ticker_and_a_sector_rule_names_nobody():
    from shared.utils import courts as ct
    from shared.utils import entity_resolution as er
    from shared.utils import federal_register as fr

    index = er.CorporateGraphIndex(load_default_overrides=False)
    for ticker, name in (("COOK", "Traeger Inc"), ("ET", "Energy Transfer LP"), ("WMT", "Walmart Inc."), ("NVDA", "NVIDIA CORP")):
        index.register_entity(er.CanonicalEntityRecord(canonical_id=ticker, name=name, entity_type="Company",
                                                       identifiers={"ticker": ticker}, parent_ticker=ticker))
    assert ct.classify_docket_materiality({"docket_id": 1, "case_name": "Rosen v. Cook"}, resolver=index).parent_ticker is None
    assert ct.classify_docket_materiality({"docket_id": 2, "case_name": "Schneider v. Segway Inc. et al."}, resolver=index).parent_ticker is None
    assert ct.classify_docket_materiality({"docket_id": 3, "case_name": "Amuzu v. Walmart, Inc."}, resolver=index).parent_ticker == "WMT"
    doc = fr.parse_public_inspection({"results": [{"document_number": "1", "type": "Rule", "title": "Additions to the Entity List"}]},
                                     resolver=index)[0]
    assert doc.affected_tickers and doc.named_tickers == ()


def test_the_larger_issuer_keeps_a_shared_company_name():
    import importlib.util

    spec = importlib.util.spec_from_file_location("corporate_osint_names", ROOT / "services/collector-civic/corporate_osint.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    companies = registry_companies({"0": {"cik_str": 1, "ticker": "TGT", "title": "Target Corporation"},
                                    "1": {"cik_str": 2, "ticker": "CBDY", "title": "Target Corporation"}})
    module.sec_companies = AsyncMock(return_value=companies)
    db = MagicMock()
    db.query = AsyncMock(return_value=[])
    index = asyncio.run(module.load_resolver_from_db(db, MagicMock()))
    assert index.resolve_to_parent("Target Corporation", allow_ticker=False).parent_ticker == "TGT"
