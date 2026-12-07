"""Unit tests for the 3 open-source OSINT upgrades:
1. Free unfiltered /v2/mil ADS-B fallback parser (adsb.lol / airplanes.live / adsb.fi)
2. Global Fishing Watch 3 km / 4 km port & anchorage hysteresis filter
3. OpenSanctions sanction_tier (direct / control_50pct / linked) propagation
"""

from __future__ import annotations

import asyncio
import importlib.util
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from shared.utils.aviation_behavior import (
    MIL_FEED_URLS,
    parse_readsb_v2_aircraft,
)
from shared.utils.entity_resolution import (
    CanonicalEntityRecord,
    CorporateGraphIndex,
    SANCTION_TIERS,
    SubsidiaryLink,
    resolve_sanction_tier,
)
from shared.utils.port_zones import (
    PORT_ENTER_KM,
    PORT_EXIT_KM,
    PORT_ZONES,
    PortHysteresisTracker,
    moored_in_port,
    port_of,
)


# ---------------------------------------------------------------------------
# 1. Free /v2/mil ADS-B fallback (adsb.lol / airplanes.live / adsb.fi)
# ---------------------------------------------------------------------------

def test_parse_readsb_v2_aircraft_normalizes_mil_payload():
    assert len(MIL_FEED_URLS) >= 2
    assert any("adsb.lol" in u for u in MIL_FEED_URLS)
    assert any("airplanes.live" in u for u in MIL_FEED_URLS)

    payload = {
        "now": 1700000000.0,
        "ac": [
            {
                "hex": "ae01ce",
                "flight": "FORTE11 ",
                "r": "10-2045",
                "t": "RQ4",
                "lat": 43.25,
                "lon": 34.50,
                "alt_baro": 52000,  # feet -> ~15849.6 m
                "gs": 320.0,  # knots -> ~164.62 m/s
                "track": 115.5,
                "squawk": "1234",
                "seen_pos": 2.0,
                "dbFlags": 1,
            },
            {
                "hex": "ae01cf",
                "flight": "REACH01",
                "lat": 38.90,
                "lon": -77.04,
                "alt_baro": "ground",
                "gs": 5.0,
                "track": 90.0,
            },
            {
                # Missing lat/lon -> should be skipped cleanly
                "hex": "ae9999",
                "flight": "NOPOS",
            },
        ],
    }

    parsed = parse_readsb_v2_aircraft(payload)
    assert len(parsed) == 2

    forte = parsed[0]
    assert forte["icao24"] == "ae01ce"
    assert forte["callsign"] == "FORTE11"
    assert forte["registration"] == "10-2045"
    assert forte["icao_type"] == "RQ4"
    assert forte["on_ground"] is False
    assert forte["baro_altitude"] == pytest.approx(52000 * 0.3048, rel=1e-3)
    assert forte["velocity"] == pytest.approx(320.0 * 0.514444, rel=1e-3)
    assert forte["is_mil_feed"] is True
    assert forte["time_position"] == pytest.approx(1699999998.0)

    grounded = parsed[1]
    assert grounded["icao24"] == "ae01cf"
    assert grounded["on_ground"] is True
    assert grounded["baro_altitude"] == 0.0


def test_collector_adsb_poll_military_v2_falls_back_on_error():
    adsb_path = Path(__file__).resolve().parents[1] / "services" / "collector-adsb" / "main.py"
    spec = importlib.util.spec_from_file_location("collector_adsb_main_test", adsb_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    class _FakeResp:
        def __init__(self, status: int, body: dict):
            self.status = status
            self._body = body

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def json(self, content_type=None):
            return self._body

    class _FakeSession:
        def __init__(self):
            self.calls = []

        def get(self, url, headers=None, timeout=None):
            self.calls.append(url)
            if "fail.example" in url:
                return _FakeResp(503, {})
            return _FakeResp(
                200,
                {
                    "now": 1700000500.0,
                    "ac": [
                        {
                            "hex": "ae1234",
                            "flight": "LAGR220",
                            "t": "K35R",
                            "lat": 26.5,
                            "lon": 56.2,  # inside strait_of_hormuz bbox
                            "alt_baro": 26000,
                            "gs": 410.0,
                            "track": 270.0,
                        }
                    ],
                },
            )

    producer = MagicMock()
    session = _FakeSession()
    mil_extra = asyncio.run(
        mod.poll_military_v2(
            session,
            producer,
            urls=("https://fail.example/v2/mil", "https://ok.example/v2/mil"),
        )
    )
    assert session.calls == ["https://fail.example/v2/mil", "https://ok.example/v2/mil"]
    assert "ae1234" in mil_extra
    lat, lon, cls = mil_extra["ae1234"]
    assert lat == pytest.approx(26.5)
    assert lon == pytest.approx(56.2)
    assert cls.is_military is True
    # Single ping should not spam raw.aviation until an orbit is detected
    assert not producer.send.called


# ---------------------------------------------------------------------------
# 2. GFW 3 km / 4 km port & anchorage hysteresis filter
# ---------------------------------------------------------------------------

def test_port_zones_expanded_anchorages_and_hysteresis():
    assert PORT_ENTER_KM == pytest.approx(3.0)
    assert PORT_EXIT_KM == pytest.approx(4.0)
    names = {z[0] for z in PORT_ZONES}
    for expected in ("Fujairah Anchorage", "Rotterdam Europort", "Ras Tanura", "Port Said"):
        assert expected in names

    # Fujairah Anchorage center is (25.18, 56.45) with radius 18.0 km.
    # Point at ~18.5 km north of center: outside base radius (18.0 km), inside exit band (19.0 km).
    # 1 deg lat ~= 111.195 km -> 18.5 km ~= 0.1664 deg
    lat_enter = 25.18
    lon_center = 56.45
    lat_band = 25.18 + (18.5 / 111.195)
    lat_far = 25.18 + (20.0 / 111.195)

    assert port_of(lat_enter, lon_center) == "Fujairah Anchorage"
    assert port_of(lat_band, lon_center) is None
    assert port_of(lat_band, lon_center, hysteresis_extra_km=1.0) == "Fujairah Anchorage"
    assert port_of(lat_far, lon_center, hysteresis_extra_km=1.0) is None

    # Backwards-compatible moored_in_port with was_in_port hysteresis flag
    assert moored_in_port(lat_band, lon_center, speed_knots=0.5, was_in_port=False) is None
    assert moored_in_port(lat_band, lon_center, speed_knots=0.5, was_in_port=True) == "Fujairah Anchorage"
    assert moored_in_port(lat_band, lon_center, speed_knots=8.0, was_in_port=True) is None


def test_port_hysteresis_tracker_prevents_boundary_chatter():
    tracker = PortHysteresisTracker()
    mmsi = "477123456"
    lon = 56.45
    lat_in = 25.18
    lat_band = 25.18 + (18.5 / 111.195)  # inside +1 km exit buffer
    lat_out = 25.18 + (20.0 / 111.195)  # outside +1 km exit buffer

    # Enter Fujairah Anchorage
    assert tracker.update(mmsi, lat_in, lon, 0.4, 1700000000.0) == (True, "Fujairah Anchorage")
    assert tracker.is_in_port(mmsi) is True

    # Drift into the +1 km hysteresis buffer -> stays in port (no false dark-vessel exit!)
    assert tracker.update(mmsi, lat_band, lon, 0.6, 1700000600.0) == (True, "Fujairah Anchorage")
    assert tracker.is_in_port(mmsi) is True

    # Sail past the +1 km exit boundary -> exits port
    assert tracker.update(mmsi, lat_out, lon, 9.0, 1700001200.0) == (False, None)
    assert tracker.is_in_port(mmsi) is False

    # Re-approaching into the +1 km buffer from open sea does NOT trigger port entry yet
    assert tracker.update(mmsi, lat_band, lon, 0.5, 1700001800.0) == (False, None)
    assert tracker.is_in_port(mmsi) is False


# ---------------------------------------------------------------------------
# 3. OpenSanctions sanction_tier (direct / control_50pct / linked) propagation
# ---------------------------------------------------------------------------

def test_resolve_sanction_tier_pure_ofac_50pct_rule():
    assert SANCTION_TIERS == ("none", "linked", "control_50pct", "direct")

    # Direct designation always wins
    assert resolve_sanction_tier("direct", "none") == (True, "direct")
    assert resolve_sanction_tier("direct", "linked") == (True, "direct")

    # >= 50% ownership or unspecified control relationship -> control_50pct (legally sanctioned)
    assert resolve_sanction_tier("none", "direct", relationship="OWNED_BY", ownership_pct=50.0) == (
        True,
        "control_50pct",
    )
    assert resolve_sanction_tier("none", "direct", relationship="SUBSIDIARY_OF", ownership_pct=None) == (
        True,
        "control_50pct",
    )

    # < 50% minority ownership -> linked (reputational risk only, NOT legally sanctioned)
    assert resolve_sanction_tier("none", "direct", relationship="OWNED_BY", ownership_pct=49.9) == (
        False,
        "linked",
    )

    # Director / affiliate / associate -> linked (NOT legally sanctioned)
    assert resolve_sanction_tier("none", "direct", relationship="AFFILIATED_WITH") == (False, "linked")
    assert resolve_sanction_tier("none", "direct", relationship="DIRECTOR_OF") == (False, "linked")


def test_corporate_graph_index_propagates_sanction_tiers():
    idx = CorporateGraphIndex(load_default_overrides=False)

    # Directly sanctioned parent company
    idx.register_entity(
        CanonicalEntityRecord(
            canonical_id="SANC",
            name="Sanctioned Parent Holdings",
            entity_type="Company",
            identifiers={"ticker": "SANC"},
            parent_ticker="SANC",
            sanctioned=True,
            sanction_programs=("US_OFAC_SDN",),
            sanction_tier="direct",
            source="opensanctions",
        )
    )

    # 1) 60% owned subsidiary -> control_50pct (legally sanctioned under OFAC 50% rule)
    # 2) 25% minority JV -> linked (reputational risk only, sanctioned=False)
    # 3) Director / affiliate -> linked (reputational risk only, sanctioned=False)
    idx.add_subsidiary_links(
        [
            SubsidiaryLink(
                subsidiary_name="Majority Controlled Shipping Ltd",
                parent_ticker="SANC",
                relationship="OWNED_BY",
                ownership_pct=60.0,
            ),
            SubsidiaryLink(
                subsidiary_name="Minority Joint Venture Corp",
                parent_ticker="SANC",
                relationship="OWNED_BY",
                ownership_pct=25.0,
            ),
            SubsidiaryLink(
                subsidiary_name="Adjacent Advisory Partners",
                parent_ticker="SANC",
                relationship="AFFILIATED_WITH",
            ),
        ]
    )

    parent_hit = idx.resolve_to_parent("SANC")
    assert parent_hit is not None
    assert parent_hit.sanctioned is True
    assert parent_hit.sanction_tier == "direct"

    maj_hit = idx.resolve_to_parent("Majority Controlled Shipping Ltd")
    assert maj_hit is not None
    assert maj_hit.sanctioned is True
    assert maj_hit.sanction_tier == "control_50pct"
    assert "US_OFAC_SDN" in maj_hit.sanction_programs

    min_hit = idx.resolve_to_parent("Minority Joint Venture Corp")
    assert min_hit is not None
    assert min_hit.sanctioned is False
    assert min_hit.sanction_tier == "linked"
    assert "US_OFAC_SDN" in min_hit.sanction_programs

    adj_hit = idx.resolve_to_parent("Adjacent Advisory Partners")
    assert adj_hit is not None
    assert adj_hit.sanctioned is False
    assert adj_hit.sanction_tier == "linked"
    assert "US_OFAC_SDN" in adj_hit.sanction_programs


def test_opensanctions_ftm_topics_and_ownership_percentage_parsing():
    idx = CorporateGraphIndex(load_default_overrides=False)
    records = [
        {
            "id": "ent-parent",
            "schema": "Company",
            "properties": {"name": ["Red Star Energy"], "topics": ["sanction"]},
            "datasets": ["us_ofac_sdn"],
        },
        {
            "id": "ent-vessel-maj",
            "schema": "Vessel",
            "properties": {"name": ["MV Shadow Carrier"], "imoNumber": ["IMO 9123456"]},
        },
        {
            "id": "ent-vessel-min",
            "schema": "Vessel",
            "properties": {"name": ["MV Minority Charter"], "imoNumber": ["IMO 9654321"]},
        },
        {
            "id": "ent-linked-only",
            "schema": "Person",
            "properties": {"name": ["Ivan Director"], "topics": ["sanction.linked"]},
            "datasets": ["us_ofac_sdn"],
        },
        {
            "id": "own-1",
            "schema": "Ownership",
            "properties": {"owner": ["ent-parent"], "asset": ["ent-vessel-maj"], "percentage": ["75%"]},
        },
        {
            "id": "own-2",
            "schema": "Ownership",
            "properties": {"owner": ["ent-parent"], "asset": ["ent-vessel-min"], "percentage": ["20%"]},
        },
    ]

    idx.add_opensanctions(records)

    maj = idx.resolve_to_parent("MV Shadow Carrier")
    assert maj is not None
    assert maj.sanctioned is True
    assert maj.sanction_tier == "control_50pct"

    minority = idx.resolve_to_parent("MV Minority Charter")
    assert minority is not None
    assert minority.sanctioned is False
    assert minority.sanction_tier == "linked"

    linked_person = idx.resolve_to_parent("Ivan Director")
    assert linked_person is not None
    assert linked_person.sanctioned is False
    assert linked_person.sanction_tier == "linked"
