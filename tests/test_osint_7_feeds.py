"""Unit tests for all 7 newly integrated free OSINT feeds:
1. GPSJam / GNSS EW Interference (manifest + daily H3 CSV + readsb NIC/NACp)
2. Georgia Tech IODA Internet Outage Alerts
3. GDACS Multi-Hazard Disasters
4. NOAA SWPC Space Weather (Scales, Kp, Alerts, solar vs EW confounder flag)
5. NASA EONET v3 Natural Events GeoJSON
6. UN OCHA ReliefWeb v2 Disasters
7. U.S. Trade.gov BIS Consolidated Screening List (Entity List, MEU, Unverified List)
"""
from __future__ import annotations

import asyncio
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from shared.utils.aviation_behavior import parse_readsb_v2_aircraft
from shared.utils.entity_resolution import CorporateGraphIndex, parse_bis_csl_records
from shared.utils.osint_feeds import (
    OSINT_FEEDS_REDIS_KEY,
    classify_jamming_tier,
    detect_readsb_gnss_degradation,
    is_geomagnetic_interference_active,
    parse_eonet_geojson,
    parse_gdacs_geojson,
    parse_gpsjam_daily_csv,
    parse_gpsjam_manifest,
    parse_ioda_alerts,
    parse_reliefweb_disasters,
    parse_swpc_alerts,
    parse_swpc_kp_index,
    parse_swpc_scales,
)


def test_gpsjam_manifest_daily_csv_and_readsb_gnss_degradation():
    assert classify_jamming_tier(1.5) == "green"
    assert classify_jamming_tier(5.0) == "yellow"
    assert classify_jamming_tier(15.0) == "red"

    dates = parse_gpsjam_manifest("date,suspect\n2026-12-04,10\n2026-12-05,14\n")
    assert dates == ["2026-12-04", "2026-12-05"]

    csv_body = (
        "hex,count_good_aircraft,count_bad_aircraft\n"
        "841f1d2ffffffff,40,12\n"   # 23.08% -> red
        "841f1d3ffffffff,95,5\n"    # 5.0% -> yellow
        "841f1d4ffffffff,100,1\n"   # 0.99% -> green (filtered out)
        "841f1d5ffffffff,1,1\n"     # total 2 < min_reports=5 (filtered out)
    )
    zones = parse_gpsjam_daily_csv(csv_body)
    assert len(zones) == 2
    assert zones[0]["h3_index"] == "841f1d2ffffffff"
    assert zones[0]["tier"] == "red"
    assert zones[1]["tier"] == "yellow"

    # Live readsb /v2/mil NIC/NACp passthrough + degradation check
    parsed = parse_readsb_v2_aircraft({
        "now": 1700000000.0,
        "ac": [
            {"hex": "ae0001", "flight": "FORTE11", "lat": 43.0, "lon": 34.0, "nic": 2, "nac_p": 3},
            {"hex": "ae0002", "flight": "REACH01", "lat": 44.0, "lon": 35.0, "nic": 9, "nac_p": 10},
        ],
    })
    assert parsed[0]["nic"] == 2
    assert parsed[0]["nac_p"] == 3
    gnss = detect_readsb_gnss_degradation(parsed)
    assert gnss["evaluated"] == 2
    assert gnss["degraded_count"] == 1
    assert gnss["tier"] == "red"


def test_ioda_gdacs_swpc_eonet_reliefweb_parsers():
    # 2. IODA
    ioda = parse_ioda_alerts({
        "data": [
            {
                "datasource": "bgp",
                "entity": {"type": "country", "code": "IR", "name": "Iran"},
                "level": "critical",
                "time": 1700000000,
                "value": 120.0,
                "historyValue": 400.0,
            },
            {
                "datasource": "ping-slash24",
                "entity": {"type": "country", "code": "US", "name": "United States"},
                "level": "normal",
                "time": 1700000000,
                "value": 99.0,
                "historyValue": 100.0,
            },
        ]
    })
    assert len(ioda) == 1
    assert ioda[0]["entity_code"] == "IR"
    assert ioda[0]["drop_pct"] == pytest.approx(70.0)

    # 3. GDACS
    gdacs = parse_gdacs_geojson({
        "features": [
            {
                "geometry": {"type": "Point", "coordinates": [121.5, 24.0]},
                "properties": {
                    "eventid": 1001,
                    "eventtype": "TC",
                    "name": "Typhoon Example",
                    "alertlevel": "Red",
                    "alertscore": 2.8,
                    "country": "Taiwan",
                    "iso3": "TWN",
                },
            },
            {
                "geometry": {"type": "Point", "coordinates": [10.0, 20.0]},
                "properties": {"eventid": 1002, "eventtype": "FL", "alertlevel": "Green"},
            },
        ]
    })
    assert len(gdacs) == 1
    assert gdacs[0]["event_label"] == "Tropical Cyclone"
    assert gdacs[0]["iso3"] == "TWN"

    # 4. NOAA SWPC
    scales = parse_swpc_scales({
        "0": {
            "DateStamp": "2026-12-06",
            "G": {"Scale": "3", "Text": "strong"},
            "R": {"Scale": "1", "Text": "minor"},
            "S": {"Scale": "0", "Text": "none"},
        }
    })
    kp = parse_swpc_kp_index([
        ["time_tag", "Kp", "a_running", "station_count"],
        ["2026-12-06 00:00:00.000", "5.33", "56", "8"],
        ["2026-12-06 03:00:00.000", "7.33", "154", "8"],
    ])
    alerts = parse_swpc_alerts([{"product_id": "K07W", "issue_datetime": "2026-12-06 03:10", "message": "WARNING: Geomagnetic K-index of 7\nDetails"}])
    assert scales["G"] == 3
    assert kp["latest_kp"] == pytest.approx(7.33)
    assert is_geomagnetic_interference_active(scales, kp_summary=kp) is True
    assert is_geomagnetic_interference_active({"G": 1, "R": 0}, kp_summary={"latest_kp": 3.0, "max_kp_24h": 4.0}) is False
    assert alerts[0]["headline"].startswith("WARNING:")

    # 5. NASA EONET
    eonet = parse_eonet_geojson({
        "features": [
            {
                "geometry": {"type": "Point", "coordinates": [-120.5, 38.2]},
                "properties": {
                    "id": "EONET_9999",
                    "title": "Sierra Wildfire",
                    "categories": [{"id": "wildfires", "title": "Wildfires"}],
                    "date": "2026-12-05T12:00:00Z",
                },
            }
        ]
    })
    assert len(eonet) == 1
    assert eonet[0]["categories"] == ["Wildfires"]
    assert eonet[0]["latitude"] == pytest.approx(38.2)

    # 6. UN OCHA ReliefWeb v2
    rw = parse_reliefweb_disasters({
        "data": [
            {
                "id": "52001",
                "fields": {
                    "name": "Red Sea Shipping Crisis",
                    "glide": "CE-2026-0001-YEM",
                    "status": "ongoing",
                    "country": [{"name": "Yemen", "iso3": "YEM"}],
                    "type": [{"name": "Complex Emergency"}],
                    "date": {"event": "2026-12-01T00:00:00+00:00"},
                },
            }
        ]
    })
    assert len(rw) == 1
    assert rw[0]["iso3"] == ["YEM"]
    assert rw[0]["glide"] == "CE-2026-0001-YEM"


def test_bis_consolidated_screening_list_entity_resolution():
    records = [
        {
            "id": "bis-1",
            "name": "Yangtze Microelectronics Corp",
            "alt_names": ["YMTC Holdings", "Yangtze Semi"],
            "source": "Entity List (EL) - Bureau of Industry and Security",
            "programs": ["EAR Export Controls"],
            "type": "Entity",
        },
        {
            "id": "bis-2",
            "name": "Shenzhen Component Traders Ltd",
            "source": "Unverified List (UVL) - Bureau of Industry and Security",
            "type": "Entity",
        },
    ]
    ents = parse_bis_csl_records(records)
    assert len(ents) == 2

    idx = CorporateGraphIndex(load_default_overrides=False)
    assert idx.add_bis_csl(records) == 2

    # Entity List -> direct legal export-control designation
    el_hit = idx.resolve_to_parent("YMTC Holdings")
    assert el_hit is not None
    assert el_hit.sanctioned is True
    assert el_hit.sanction_tier == "direct"

    # Unverified List -> linked due-diligence tier (not full blocking sanction)
    uvl_hit = idx.resolve_to_parent("Shenzhen Component Traders Ltd")
    assert uvl_hit is not None
    assert uvl_hit.sanctioned is False
    assert uvl_hit.sanction_tier == "linked"


def test_collector_geo_poll_global_osint_feeds_and_api_route():
    geo_path = Path(__file__).resolve().parents[1] / "services" / "collector-geo" / "main.py"
    spec = importlib.util.spec_from_file_location("collector_geo_main_7feeds", geo_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    class _FakeResp:
        def __init__(self, status: int, body=None, text_val: str = ""):
            self.status = status
            self._body = body
            self._text = text_val

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def json(self, content_type=None):
            return self._body

        async def text(self):
            return self._text

    class _FakeSession:
        def get(self, url, params=None, timeout=None):
            if "ioda" in url:
                asked.update(params)
                return _FakeResp(200, {"data": [{"level": "critical", "entity": {"type": "country", "code": "SD", "name": "Sudan"}, "value": 10, "historyValue": 100}]})
            if "gdacs" in url:
                return _FakeResp(200, {"features": [{"geometry": {"coordinates": [120, 23]}, "properties": {"eventid": 1, "eventtype": "EQ", "alertlevel": "Orange", "iso3": "TWN"}}]})
            if "noaa-scales" in url:
                return _FakeResp(200, {"0": {"G": {"Scale": "0", "Text": "none"}, "R": {"Scale": "0", "Text": "none"}, "S": {"Scale": "0", "Text": "none"}}})
            if "planetary-k-index" in url:
                return _FakeResp(200, [["time_tag", "Kp"], ["2026-12-06 00:00", "2.0"]])
            if "alerts.json" in url:
                return _FakeResp(200, [])
            if "eonet" in url:
                return _FakeResp(200, {"features": [{"geometry": {"coordinates": [-118, 34]}, "properties": {"id": "E1", "title": "Fire", "categories": [{"title": "Wildfires"}]}}]})
            if "reliefweb" in url:
                assert params["appname"] == "approved-name"
                return _FakeResp(200, {"data": [{"id": "1", "fields": {"name": "Flood", "country": [{"name": "Kenya", "iso3": "KEN"}], "type": [{"name": "Flood"}]}}]})
            if "manifest.csv" in url:
                return _FakeResp(200, text_val="date\n2026-12-05\n")
            if "h3_4.csv" in url:
                return _FakeResp(200, text_val="hex,count_good_aircraft,count_bad_aircraft\n841f1d2ffffffff,20,10\n")
            return _FakeResp(404, {})

    saved = {}
    asked: dict = {}
    mod.RELIEFWEB_APPNAME = "approved-name"

    class _FakeRedis:
        async def get(self, k):
            return None

        async def set(self, k, v, ex=None):
            saved[k] = json.loads(v)

    snap = asyncio.run(mod.poll_global_osint_feeds(_FakeSession(), redis_client=SimpleNamespace(raw=_FakeRedis())))
    assert snap["counts"]["ioda"] == 1
    assert snap["counts"]["gdacs"] == 1
    assert snap["counts"]["eonet"] == 1
    assert snap["counts"]["reliefweb"] == 1
    assert snap["counts"]["gpsjam_elevated"] == 1
    assert snap["gpsjam"]["red_count"] == 1
    assert snap["space_weather"]["geomagnetic_gnss_interference"] is False
    assert OSINT_FEEDS_REDIS_KEY in saved
    # IODA answers 400 without a window.
    assert int(asked["until"]) - int(asked["from"]) == 86400
    assert {s["state"] for s in snap["feeds"].values()} == {"ok"}

    # Verify /api/v1/intel/osint-feeds route is mounted
    from services.api_gateway.routes.intel_hub import router
    assert "/api/v1/intel/osint-feeds" in {r.path for r in router.routes}


def test_collector_geo_keeps_beating_between_sweeps(monkeypatch):
    """The heartbeat expires after 120s and sweeps are 900s apart; the container read unhealthy for most of every wait."""
    import asyncio

    geo_path = Path(__file__).resolve().parents[1] / "services" / "collector-geo" / "main.py"
    spec = importlib.util.spec_from_file_location("collector_geo_main_beat", geo_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    events: list = []

    async def _beat(redis_client, component, metadata=None):
        events.append(component)

    async def _sleep(seconds):
        events.append(seconds)

    monkeypatch.setattr(mod, "touch_heartbeat", _beat)
    monkeypatch.setattr(mod.asyncio, "sleep", _sleep)
    asyncio.run(mod.wait_beating(None, 150))
    assert events == ["collector-geo", 60.0, "collector-geo", 60.0, "collector-geo", 30.0]
