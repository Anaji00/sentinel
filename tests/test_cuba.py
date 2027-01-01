"""Cuba after the US strike of 28 December 2026: its conflict zone, its waters, its bets, and what stays off until CUBA_IN_SIGNALS is set."""
import ast
from datetime import date
from pathlib import Path

import pytest

from shared.utils import conflict_zones, gdelt_files, headline_mapping, regions
from shared.utils.maritime_behaviour import implausible_position
from shared.utils.prediction_markets import FOLLOWED_UNTIL, followed_on, is_relevant_market, slug_is_relevant
from shared.utils.switches import CUBA_IN_SIGNALS
from shared.utils.vessel_feeds import gfw_event

ROOT = Path(__file__).resolve().parents[1]
COLLECTOR = (ROOT / "services/collector-prediction/main.py").read_text(encoding="utf-8")
CUBAN = {"Havana harbour": (23.14, -82.35), "Mariel": (23.02, -82.76), "Cienfuegos": (22.1, -80.45), "Santiago": (19.98, -75.87),
         "Guantanamo Bay": (19.92, -75.15), "Moa": (20.67, -74.92), "off Cape San Antonio": (21.87, -85.05), "Isle of Youth": (21.7, -82.8)}
NOT_CUBAN = {"Key West": (24.55, -81.78), "Miami": (25.77, -80.18), "mid Florida Straits": (23.9, -81.6), "Cay Sal Bank": (23.8, -80.2),
             "Nassau": (25.06, -77.35), "Great Inagua": (21.0, -73.5), "Cap-Haitien": (19.78, -72.2), "Mole Saint-Nicolas": (19.8, -73.38),
             "Montego Bay": (18.48, -77.93), "George Town": (19.3, -81.38), "Cayman Brac": (19.72, -79.8), "Cancun": (21.16, -86.8)}
STRIKE = "US launches precision strike on Cuba shipyard in Havana"


@pytest.fixture
def on(monkeypatch):
    monkeypatch.setenv(CUBA_IN_SIGNALS, "1")


@pytest.fixture
def off(monkeypatch):
    monkeypatch.delenv(CUBA_IN_SIGNALS, raising=False)


@pytest.mark.parametrize("text", [STRIKE, "Havana says it is ready for serious talks", "Díaz-Canel addresses the nation", "Cuban airspace partly reopened"])
def test_news_of_cuba_reaches_its_zone(text):
    assert conflict_zones.zones_for_text(text) == ["cuba"]


@pytest.mark.parametrize("text", ["Mark Cuban sells his stake in the Mavericks", "The best Cuban sandwich in Tampa", "Cubans in Miami vote early"])
def test_the_word_cuban_alone_is_not_the_zone(text):
    assert conflict_zones.zones_for_text(text) == []


def test_gdelt_counts_havana_and_not_a_town_in_missouri():
    assert gdelt_files._zones_at("Havana, La Habana, Cuba", "23.13", "-82.38") == {"cuba"}
    assert gdelt_files._zones_at("Cuba", "22", "-79.5") == {"cuba"}
    assert gdelt_files._zones_at("Cuba, Missouri, United States", "38.06", "-91.4") == set()
    assert gdelt_files._zones_at("Key West, Florida, United States", "24.55", "-81.78") == set()


def test_without_the_switch_no_alert_or_score_sees_cuba(off):
    assert "zone:cuba" not in headline_mapping.zone_tags(STRIKE)
    assert {regions.classify_region(*p) for p in CUBAN.values()} == {"Caribbean Sea", "Gulf of Mexico"}


def _silent_ship(lat, lon):
    return {"id": "g1", "type": "gap", "start": "2027-01-01T00:00:00Z", "position": {"lat": lat, "lon": lon}, "vessel": {"ssvid": "422000001"},
            "gap": {"intentionalDisabling": True, "durationHours": 20.0}}


def test_satellite_reports_of_silent_ships_off_cuba_wait_for_the_switch(monkeypatch):
    monkeypatch.delenv(CUBA_IN_SIGNALS, raising=False)
    assert gfw_event(_silent_ship(22.5, -82.0)) is None
    assert gfw_event(_silent_ship(26.4, 56.4))["type"] == "vessel_dark"
    monkeypatch.setenv(CUBA_IN_SIGNALS, "1")
    assert gfw_event(_silent_ship(22.5, -82.0))["type"] == "vessel_dark"


def test_few_ships_off_cuba_move_no_stock_score(monkeypatch):
    from types import SimpleNamespace

    from services.api_gateway.routes import intel_hub
    monkeypatch.setattr(intel_hub.sp, "is_low", lambda counts: True)
    monkeypatch.setattr(intel_hub.sp, "highest", lambda counts: 0.5)
    assert intel_hub.low_waters([SimpleNamespace(key=k, counts=[]) for k in ("hormuz", "cuba")]) == {"hormuz": 0.5}


def test_with_the_switch_a_strike_carries_the_zone_and_no_stock(on):
    assert headline_mapping.zone_tags(STRIKE) == ["zone:cuba"]
    assert headline_mapping.zone_tags("Cuba opens a book fair") == []
    assert not conflict_zones.ZONES_BY_ID["cuba"].instruments, "every story of the strike would be tied to it"


def test_with_the_switch_only_cuban_waters_are_cuban(on, monkeypatch):
    before = {}
    for name, p in NOT_CUBAN.items():
        monkeypatch.delenv(CUBA_IN_SIGNALS)
        before[name] = regions.classify_region(*p)
        monkeypatch.setenv(CUBA_IN_SIGNALS, "1")
        assert regions.classify_region(*p) == before[name] != "Cuban Territorial", name
    assert {n: regions.classify_region(*p) for n, p in CUBAN.items()} == dict.fromkeys(CUBAN, "Cuban Territorial")
    assert regions.is_sensitive_region("Cuban Territorial") and conflict_zones.region_zone_tags("Cuban Territorial") == ["zone:cuba"]


def test_a_ship_in_havana_harbour_is_not_on_dry_land(on):
    assert implausible_position(*CUBAN["Havana harbour"]) is None


def test_every_followed_market_passes_the_filter_and_leaves_after_its_last_day():
    assert all(slug_is_relevant(s) for s in FOLLOWED_UNTIL)
    assert len(followed_on(date(2027, 1, 2))) == len(FOLLOWED_UNTIL) < 20
    assert "cuban-airspace-closed-by-january-31-2027" not in followed_on(date(2027, 2, 2))
    assert followed_on(date(2028, 1, 2)) == []


def test_mark_cuban_is_not_cuba():
    assert not is_relevant_market({"question": "Will Mark Cuban buy a team?", "slug": "will-mark-cuban-buy-a-team"})
    assert not is_relevant_market({"question": "Will Mark Cuban run for office?", "description": "Resolves to Yes if Cuban announces it."})
    assert is_relevant_market({"question": "Will Mark Cuban visit Cuba?"})
    assert is_relevant_market({"question": "Will the Cuban regime fall by June 30?", "slug": "cuban-regime-falls-by-june-30-2027"})


def test_kalshi_keeps_only_cubas_market_of_the_mixed_series():
    only = next(ast.literal_eval(n.value) for n in ast.parse(COLLECTOR).body
                if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "KALSHI_ONLY")
    assert [t for t in ("KXSTATE51-29-CU", "KXSTATE51-29-GL") if t.endswith(only["KXSTATE51"])] == ["KXSTATE51-29-CU"]
    assert "KXMEXCUBOIL".endswith(only.get("KXMEXCUBOIL", ""))
