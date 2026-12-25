"""Regression tests for PR-10: event-loop offload, memory bounds, and signal precision."""
from __future__ import annotations

import asyncio
import importlib.util
import io
import json
import sys
import threading
import time
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parents[1]


def _load(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_public_expansion_zip_bomb_rejected():
    mod = _load("pr10_public_expansion", "services/collector-civic/public_expansion.py")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("huge.xml", b"A" * (65 * 1024 * 1024))
    with pytest.raises(ValueError):
        mod._extract_first_zip_member(buf.getvalue(), ".xml")


def test_corporate_osint_streams_opensanctions_and_wires_gleif_lei(tmp_path, monkeypatch):
    mod = _load("pr10_corporate_osint", "services/collector-civic/corporate_osint.py")
    from shared.utils import entity_resolution as er

    os_file = tmp_path / "opensanctions.jsonl"
    os_file.write_text(
        "\n".join([
            json.dumps({
                "id": "os-1",
                "schema": "Company",
                "caption": "Bad Shell Ltd",
                "properties": {"name": ["Bad Shell Ltd"], "topics": ["sanction"]},
                "datasets": ["us_ofac_sdn"],
            }),
            "{bad json line",
        ]),
        encoding="utf-8",
    )

    parent_lei = "5493001KJTIIGC8Y1R12"
    child_lei = "5493002KJTIIGC8Y1R99"
    gleif_file = tmp_path / "gleif.json"
    gleif_file.write_text(
        json.dumps({
            "data": [{
                "attributes": {
                    "relationship": {
                        "relationshipType": "IS_DIRECTLY_CONSOLIDATED_BY",
                        "startNode": {"id": child_lei},
                        "endNode": {"id": parent_lei},
                    }
                }
            }],
            "entities": {
                child_lei: {"legal_name": "Acme Sub GmbH", "jurisdiction": "DE"},
            },
        }),
        encoding="utf-8",
    )

    monkeypatch.setenv("OPENSANCTIONS_BULK_PATH", str(os_file))
    monkeypatch.setenv("GLEIF_RELATIONSHIPS_PATH", str(gleif_file))
    monkeypatch.delenv("BIS_CSL_PATH", raising=False)

    idx = er.CorporateGraphIndex(load_default_overrides=False)
    idx.register_entity(er.CanonicalEntityRecord(
        canonical_id="AAPL",
        name="Apple Inc.",
        entity_type="Company",
        identifiers={"LEI": parent_lei, "ticker": "AAPL"},
        parent_ticker="AAPL",
        source="test",
    ))

    stored, emitted = asyncio.run(mod.entity_graph_pass(db=None, session=None, producer=None, resolver=idx))
    assert stored == 0 and emitted == 0
    assert idx.resolve_to_parent("Bad Shell Ltd").sanctioned is True
    match = idx.resolve_to_parent("Acme Sub GmbH")
    assert match is not None and match.parent_ticker == "AAPL"


def test_vessel_state_tracker_lru_ttl_and_last_known_draft():
    from shared.utils import maritime_osint as mo

    tracker = mo.VesselStateTracker(max_vessels=2, ttl_sec=3600.0)
    t0 = 1_000_000.0

    # Type 5 static sets draught; intermediate position fixes omit draught.
    tracker.register_static(imo="9123456", mmsi="111111111", draft_m=8.0)
    tracker.ingest_fix(mo.AisFix("imo:9123456", "111111111", 26.0, 56.0, t0, imo="9123456", draft_m=None))
    res = tracker.ingest_fix(mo.AisFix("imo:9123456", "111111111", 26.1, 56.1, t0 + 7 * 3600, imo="9123456", draft_m=10.0))
    assert res["dark_gap_draft"] is not None
    assert res["dark_gap_draft"].draft_before_m == 8.0
    assert res["dark_gap_draft"].draft_after_m == 10.0

    # Max vessels LRU bound holds.
    t2 = t0 + 7 * 3600
    tracker.ingest_fix(mo.AisFix("222222222", "222222222", 25.0, 55.0, t2 + 1))
    tracker.ingest_fix(mo.AisFix("333333333", "333333333", 25.1, 55.1, t2 + 2))
    assert len(tracker._last_seen) <= 2


def test_cascade_engine_bounds_keys():
    from services.correlation.cascade import GeopoliticalCascadeEngine

    eng = GeopoliticalCascadeEngine(window_seconds=60, cooldown_seconds=0, max_keys=5)
    now = time.time()
    for i in range(12):
        eng._count_hour(f"key-{i}", now + i)
    assert len(eng._hourly) <= 5
    assert len(eng._first_hour) <= 5


def test_collector_sar_daily_bucketed_gfw_seen():
    mod = _load("pr10_sar_feeds", "services/collector-sar/feeds.py")

    class _FakeRaw:
        def __init__(self):
            self.sets = {}
            self.ttls = {}

        async def sismember(self, key, member):
            return member in self.sets.get(key, set())

        async def sadd(self, key, member):
            self.sets.setdefault(key, set()).add(member)

        async def expire(self, key, sec):
            self.ttls[key] = sec

    raw = _FakeRaw()
    today = datetime.now(timezone.utc).date()
    today_key = f"{mod.GFW_SEEN_KEY}:{today.isoformat()}"
    yesterday_key = f"{mod.GFW_SEEN_KEY}:{(today - timedelta(days=1)).isoformat()}"
    raw.sets[yesterday_key] = {"evt-old"}
    bucket_keys = [f"{mod.GFW_SEEN_KEY}:{(today - timedelta(days=i)).isoformat()}" for i in range(mod.GFW_SEEN_DAYS)]
    assert asyncio.run(mod._gfw_was_seen(raw, "evt-old", bucket_keys)) is True
    assert asyncio.run(mod._gfw_was_seen(raw, "evt-new", bucket_keys)) is False
    assert today_key not in raw.sets


def test_news_and_public_word_boundaries_and_side_normalization():
    news_mod = _load("pr10_news_enricher", "services/enrichment/enrichers/news.py")
    matched = {cat for pat, cat in news_mod._FINANCIAL_KEYWORD_PATTERNS if pat.search("The minister said a second shopping trip began")}
    assert "tech" not in matched
    assert "regulatory" not in matched
    assert "macro" not in matched
    assert any(pat.search("SEC investigates AI chipmakers after PPI spike") for pat, cat in news_mod._FINANCIAL_KEYWORD_PATTERNS if cat == "regulatory")

    from shared.utils import house_ptr
    from shared.utils import public_accountability as pa
    from shared.utils import public_wave7 as pw7

    assert pa._normalize_side("Disposal") == "sell"
    assert pa._normalize_side("Purchase") == "buy"
    assert pa._normalize_side("P") == "buy"
    assert pa._normalize_side("S") == "sell"
    assert pa.match_company_ticker("unprecedented upsurge") is None
    assert pa.match_company_ticker("UPS reports earnings") == "UPS"
    # The report reader moved to shared/utils/house_ptr.py on 25 Dec 2026; the same two rows, the same answers.
    assert house_ptr.parse_trades("Some Fund (abc) P 01/02/2026 01/03/2026 $1,001 - $15,000")[0].ticker is None
    assert house_ptr.parse_trades("Apple Inc (AAPL) P 01/02/2026 01/03/2026 $1,001 - $15,000")[0].ticker == "AAPL"

    xml = """<rss><channel><item>
        <title>Second section announced for sector review</title>
        <link>https://example.com/1</link>
        <description>General notice.</description>
        <pubDate>Fri, 18 Dec 2026 14:00:00 +0000</pubDate>
    </item></channel></rss>"""
    rows = pw7.parse_doj_antitrust_rss(xml)
    assert len(rows) == 1 and rows[0]["category"] == "DOJ Notice"


def test_aviation_as_float_and_country_iso2():
    av = _load("pr10_aviation_enricher", "services/enrichment/enrichers/aviation.py")
    assert av._as_float("nan") is None
    assert av._as_float("bad") is None
    assert av._as_float("250.5") == 250.5
    assert av._country_to_iso2("United States") == "US"
    assert av._country_to_iso2("Germany") == "DE"
    assert av._country_to_iso2("fr") == "FR"
    assert av._country_to_iso2("Unknownland") is None


def test_aviation_findings_orbit_loitering():
    from shared.utils.aviation_findings import is_finding, parse_finding

    payload = {
        "anomaly_kind": "orbit_loitering",
        "zone_name": "Eastern Mediterranean",
        "aircraft_category": "military",
        "aircraft_role": "isr",
        "orbit": {
            "icao24": "AE1234",
            "callsign": "FORTE11",
            "category": "military",
            "role": "isr",
            "theater": "Black Sea",
            "center_lat": 43.2,
            "center_lon": 31.5,
            "bounding_radius_km": 18.0,
            "cumulative_turn_deg": 720.0,
            "duration_sec": 3600.0,
        },
    }
    assert is_finding(payload) is True
    f = parse_finding(payload)
    assert f is not None
    assert f.entity_id == "ae1234"
    assert f.region == "Black Sea"
    assert "orbit_loitering" in f.tags


def test_tradfi_13f_ttl_passed_to_dynamic_normalize_batch():
    from services.enrichment.anomaly_scorer import DynamicAnomalyScorer, DYNAMIC_NORMALIZE_LUA

    assert "ARGV[4]" in DYNAMIC_NORMALIZE_LUA
    seen = []

    class _FakePipe:
        def eval(self, *args):
            seen.append(args)

        async def execute(self):
            return ["0.5"] * len(seen)

    class _FakeRaw:
        def pipeline(self):
            return _FakePipe()

    scorer = DynamicAnomalyScorer(redis_client=SimpleNamespace(raw=_FakeRaw()))
    asyncio.run(scorer._dynamic_normalize_batch([("13f:brk", "total_value_usd", 1e9)], ttl_sec=180 * 86400))
    assert seen[0][-1] == 180 * 86400


def test_refresh_rollups_chunks_large_windows():
    mod = _load("pr10_collector_tradfi_main", "services/collector-tradfi/main.py")
    calls = []

    class _Db:
        async def execute_without_transaction(self, sql, params, timeout=None):
            calls.append((sql.split("'")[1], params[0], params[1]))

    start = datetime.now(timezone.utc) - timedelta(days=5)
    asyncio.run(mod.refresh_rollups(_Db(), start, views=("tradfi_bars_5m",)))
    assert len(calls) >= 5
    for view, c_start, c_end in calls:
        assert view == "tradfi_bars_5m"
        assert (c_end - c_start) <= timedelta(days=1, minutes=10)


def test_country_risk_merges_and_collector_geo_none_start():
    from shared.utils import country_risk as cr

    class _FakeRaw:
        def __init__(self):
            self.kv = {}

        async def get(self, k):
            return self.kv.get(k)

        async def set(self, k, v, ex=None):
            self.kv[k] = v

    raw = _FakeRaw()
    s1 = cr.compute_country_risk_index(key="IRN", name="Iran", conflict_events_30d=25, conflict_fatalities_30d=50)
    s2 = cr.compute_country_risk_index(key="TWN", name="Taiwan", maritime_zscore=3.0)
    asyncio.run(cr.persist_country_risk(raw, [s1]))
    asyncio.run(cr.persist_country_risk(raw, [s2]))
    snap = json.loads(raw.kv[cr.COUNTRY_RISK_KEY])
    assert {i["key"] for i in snap["items"]} == {"IRN", "TWN"}
    assert snap["count"] == 2

    geo_mod = _load("pr10_collector_geo", "services/collector-geo/main.py")
    called = []

    async def _fake_pw(session, redis_client=None):
        called.append(True)
        return []

    geo_mod.poll_portwatch_chokepoints = _fake_pw
    res = asyncio.run(geo_mod.poll_portwatch_if_due(None, raw, None, 10.0))
    assert res == 10.0 and called == [True]


def test_public_graph_proposals_raises_value_error():
    from shared.utils import public_graph_proposals as pgp

    with pytest.raises(ValueError):
        pgp._proposal(
            source_id="A",
            source_label="Company",
            predicate="NOT_A_REAL_PREDICATE",
            target_id="B",
            target_label="Company",
            confidence=0.8,
            provenance="test",
        )


def test_soft_correlator_has_threading_lock():
    from services.correlation.soft_correlator import SoftCorrelator

    sc = SoftCorrelator(ollama_client=None)
    assert isinstance(sc._encode_lock, type(threading.Lock()))


def test_collector_macro_sofr_returns_none_without_fake_fallback(monkeypatch):
    mod = _load("pr10_collector_macro", "services/collector-macro/main.py")

    async def _no_yf(_sym):
        return None

    monkeypatch.setattr(mod, "fetch_yfinance_single", _no_yf)

    class _FailResp:
        status = 503

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class _Session:
        def get(self, *args, **kwargs):
            return _FailResp()

    assert asyncio.run(mod.fetch_live_sofr_rate(_Session())) is None


def test_graph_supervisor_batch_add_tags_identifiers_and_dual_locks():
    from services.agents.supervisor import GraphSupervisor, _node_identifiers

    ids = _node_identifiers({
        "imo": "9123456",
        "vessel_type": "Tanker",
        "flag_state": "PA",
        "callsign": "ABCD",
        "origin_country": "US",
        "flags": ["dark_ais", "dark_ais", "sanctioned"],
        "watchlist_tags": ["hormuz"],
    })
    assert ids["vessel_type"] == "Tanker"
    assert ids["flag_state"] == "PA"
    assert ids["flags"] == ["dark_ais", "sanctioned"]
    assert ids["watchlist_tags"] == ["hormuz"]

    sup = object.__new__(GraphSupervisor)
    sup.name = "sup"
    sup.neo4j = SimpleNamespace(execute=AsyncMock())
    sup.redis = None
    lock_events = []

    async def _acq(eid):
        lock_events.append(("acq", eid))
        return f"tok-{eid}"

    async def _rel(eid, tok):
        lock_events.append(("rel", eid))

    sup.acquire_lock = _acq
    sup.release_lock = _rel
    sup._renew_locks = AsyncMock()

    written = asyncio.run(sup.execute_batch_proposals([
        {"entity_id": "AAPL", "action": "ADD_TAGS", "data": {"label": "Company", "tags": ["flagged"]}},
    ]))
    assert written == 1
    assert any("row.new_tags" in call.args[0] for call in sup.neo4j.execute.await_args_list)

    lock_events.clear()
    ok = asyncio.run(sup.execute_proposal({
        "entity_id": "MSFT",
        "action": "LINK_ENTITY",
        "source": "test",
        "data": {"target_id": "AAPL", "relation_type": "RELATED_TO", "source_label": "Company", "target_label": "Company"},
    }))
    assert ok is True
    assert [e for e in lock_events if e[0] == "acq"] == [("acq", "AAPL"), ("acq", "MSFT")]
    assert len([e for e in lock_events if e[0] == "rel"]) == 2


def test_hits_by_named_subject_preserves_clause_tags():
    from services.correlation import main as corr_main

    class _Store:
        def __init__(self):
            self.kwargs = None

        async def get_recent(self, **kwargs):
            self.kwargs = kwargs
            return [
                {"event_id": "1", "named_entities": ["AAPL"], "tags": ["subject:stock:AAPL"]},
                {"event_id": "2", "named_entities": ["AAPL"], "tags": ["subject:stock:AAPL", "catalyst:fda_trial"]},
            ]

    store = _Store()
    ev = SimpleNamespace(type=SimpleNamespace(value="market_anomaly"), named_entities=[], tags=[])
    hits, ticker = asyncio.run(corr_main._hits_by_named_subject(
        store,
        {"event_types": ["headline"], "tags": ["catalyst:fda_trial"]},
        ev,
        "AAPL",
    ))
    assert ticker is None
    assert [h["event_id"] for h in hits] == ["2"]


def test_collector_prediction_settles_bare_kalshi_ticker():
    mod = _load("pr10_collector_prediction", "services/collector-prediction/main.py")
    from services.reasoning.market_calibration import FORECAST_KEY, RESOLVED_KEY

    class _FakePipe:
        def __init__(self, raw):
            self.raw = raw
            self.ops = []

        def hdel(self, k, f):
            self.ops.append(("hdel", k, f))

        def hset(self, k, f, v):
            self.ops.append(("hset", k, f, v))

        def expire(self, k, s):
            pass

        async def execute(self):
            for op in self.ops:
                if op[0] == "hdel":
                    self.raw.hashes.get(op[1], {}).pop(op[2], None)
                elif op[0] == "hset":
                    self.raw.hashes.setdefault(op[1], {})[op[2]] = op[3]

    class _FakeRaw:
        def __init__(self):
            self.hashes = {
                FORECAST_KEY: {
                    "KXFED-26DEC": json.dumps({
                        "market_id": "KXFED-26DEC",
                        "question": "Will Fed cut in Dec?",
                        "sentinel_probability": 0.75,
                        "market_probability": 0.60,
                    })
                }
            }

        async def hkeys(self, k):
            return list(self.hashes.get(k, {}).keys())

        async def hget(self, k, f):
            return self.hashes.get(k, {}).get(f)

        def pipeline(self):
            return _FakePipe(self)

    requested_urls = []

    class _Resp:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def json(self):
            return {"market": {"ticker": "KXFED-26DEC", "status": "settled", "result": "yes"}}

    class _Session:
        def get(self, url, **kwargs):
            requested_urls.append(url)
            return _Resp()

    raw = _FakeRaw()
    orig_spacing = mod.KALSHI_REQUEST_SPACING_SEC
    mod.KALSHI_REQUEST_SPACING_SEC = 0.0
    try:
        graded = asyncio.run(mod.settle_pending_forecasts(SimpleNamespace(raw=raw), _Session()))
    finally:
        mod.KALSHI_REQUEST_SPACING_SEC = orig_spacing

    assert graded == 1
    assert any(u.endswith("/markets/KXFED-26DEC") for u in requested_urls)
    assert "KXFED-26DEC" in raw.hashes.get(RESOLVED_KEY, {})


def test_collector_macro_treasury_prior_year_fallback():
    mod = _load("pr10_collector_macro_ty", "services/collector-macro/main.py")
    current_year = datetime.now(timezone.utc).year
    urls = []

    class _Resp:
        def __init__(self, url):
            self.url = url
            self.status = 404 if str(current_year) in url else 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def text(self):
            return "Date,10 Yr,10 YR\n12/31/2025,4.25,2.10\n"

    class _Session:
        def get(self, url, **kwargs):
            urls.append(url)
            return _Resp(url)

    stored = {}

    class _Raw:
        async def set(self, k, v, ex=None):
            stored[k] = v

    written = asyncio.run(mod.fetch_treasury_yields(_Session(), SimpleNamespace(raw=_Raw())))
    assert any(str(current_year - 1) in u for u in urls)
    assert "US10Y" in written and written["US10Y"] == 4.25
    assert "TIPS_YIELD" in written and written["TIPS_YIELD"] == 2.10


def test_pattern_runner_atomic_usual_rename_and_step_isolation():
    mod = _load("pr10_pattern_runner", "services/pattern-runner/main.py")
    from shared.utils import pattern_followup as pf

    events = []

    class _Raw:
        def __init__(self):
            self.data = {}

        async def hset(self, key, mapping=None):
            events.append(("hset", key))
            self.data[key] = dict(mapping or {})

        async def expire(self, key, sec):
            events.append(("expire", key))

        async def rename(self, src, dst):
            events.append(("rename", src, dst))
            self.data[dst] = self.data.pop(src)

        async def delete(self, key):
            events.append(("delete", key))
            self.data.pop(key, None)

    runner = object.__new__(mod.Runner)
    runner.raw = _Raw()
    runner.db = SimpleNamespace(query=AsyncMock(return_value=[
        {"family": "f1", "sessions": 5, "subject": "AAPL", "from_day": "2026-12-01", "held": True}
    ]))
    runner._universe = set()
    runner._ordinary = {}

    orig_lines = pf.usual_lines
    orig_line = pf.usual_line
    orig_same = pf.same_days
    pf.usual_line = lambda *a, **k: True
    pf.same_days = lambda *a, **k: {}
    pf.usual_lines = lambda *a, **k: {"f1:5": "line"}
    try:
        lines = asyncio.run(runner.publish_usual(datetime.now(timezone.utc), {}))
    finally:
        pf.usual_lines = orig_lines
        pf.usual_line = orig_line
        pf.same_days = orig_same

    assert lines == {"f1:5": "line"}
    assert events[-1][0] == "rename" and events[-1][2] == pf.USUAL_KEY
    assert pf.USUAL_KEY in runner.raw.data

    # Per-step isolation: failing retry/enrol must not block later steps.
    called = []

    async def _boom(*a, **k):
        called.append("boom")
        raise RuntimeError("transient")

    async def _closes(now):
        called.append("closes")
        return {}

    async def _judge(now, closes):
        called.append("judge")
        return {"judged": 3}

    async def _patterns(now, closes):
        called.append("patterns")
        return 2

    async def _usual(now, closes):
        called.append("usual")
        return {"a": "b"}

    async def _digest(now, closes):
        called.append("digest")
        return True

    runner.retry = _boom
    runner.enrol = _boom
    runner.closes = _closes
    runner.judge = _judge
    runner.run_patterns = _patterns
    runner.publish_usual = _usual
    runner.digest = _digest
    out = asyncio.run(runner.run_once(datetime.now(timezone.utc)))
    assert called == ["boom", "boom", "closes", "judge", "patterns", "usual", "digest"]
    assert out["enrolled"] == 0 and out["judged"] == 3 and out["found"] == 2 and out["usual"] == 1 and out["digest"] is True


def test_tradfi_quant_radar_checks_watchlist_before_zadd():
    from services.enrichment.enrichers.tradfi import TradFiEnricher
    from shared.models import RawEvent

    order = []

    class _Raw:
        async def zadd(self, key, mapping):
            order.append("zadd")

        async def zremrangebyrank(self, key, a, b):
            pass

    class _Scorer:
        async def check_watchlist(self, ticker, kind):
            order.append("check_watchlist")
            return False

        async def track_frequency(self, ticker, kind):
            return 0.0

    enr = object.__new__(TradFiEnricher)
    enr.redis_client = SimpleNamespace(raw=_Raw())
    enr.scorer = _Scorer()
    raw = RawEvent(
        source="quant_radar",
        occurred_at=datetime.now(timezone.utc),
        raw_payload={"ticker": "NEWCO", "z_score": 3.5, "volume": 100000, "close_price": 50.0, "notional_usd": 5_000_000},
    )
    asyncio.run(enr._enrich_quant_radar(raw, raw.raw_payload))
    assert order[:2] == ["check_watchlist", "zadd"]
