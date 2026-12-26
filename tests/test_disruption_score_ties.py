"""HAZARDS_NEED_ASSETS and STRAITS_NEED_TIES: a disaster or a stressed strait counts only for the companies it touches. Off until the owner approves."""
import importlib.util
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from shared.utils import place_exposure, stock_signals as ss, switches
from shared.utils.chokepoints import PORTWATCH_CHOKEPOINTS
from shared.utils.infra_assets import get_asset_index
from shared.utils.user_intel import compute_physical_disruption_beta

NOW = datetime(2026, 12, 25, 21, tzinfo=timezone.utc)


def _quake(country: str, ended: str) -> dict:
    return {"name": f"Earthquake in {country}", "iso3": country, "to_date": ended}


# GDACS's own answer on 25 Dec 2026.
FEED = [_quake("IDN", "2026-08-14T21:58:21"), _quake("COL", "2026-08-10T12:34:28"),
        _quake("VEN", "2026-06-24T22:05:12"), _quake("VEN", "2026-06-24T22:04:32")]


def _score(ticker: str, feed: list, needs: bool, *isos: str) -> float:
    return compute_physical_disruption_beta(ticker, assets=[{"iso3": i} for i in isos], gdacs_disasters=feed, hazards_need_assets=needs,
                                            now=NOW)["disruption_score"]


def test_the_switches_are_off_unless_set(monkeypatch):
    for name in (switches.HAZARDS_NEED_ASSETS, switches.STRAITS_NEED_TIES, switches.STRAITS_BELOW_NORMAL, switches.STRAITS_ONLY_FALLS):
        monkeypatch.delenv(name, raising=False)
        assert not switches.set_on(name)


def _straits(ticker: str, ties: bool, *names: str) -> list:
    assets = [{"asset_id": a.asset_id, "iso3": a.iso3} for a in get_asset_index().assets if ticker in a.operator_tickers]
    portwatch = {"chokepoints": [{"chokepoint": n, "direction": "drop"} for n in names]}
    return compute_physical_disruption_beta(ticker, assets=assets, portwatch=portwatch, straits_need_ties=ties)["stressed_chokepoints"]


def test_a_strait_counts_only_for_the_stocks_it_hurts():
    every = ("strait_of_hormuz", "suez_canal", "bosporus_strait")
    assert _straits("KO", False, *every) == list(every), "switched off, every company is charged with every strait"
    assert _straits("KO", True, *every) == []
    assert _straits("DAL", True, *every) == ["strait_of_hormuz"], "on the sourced list, with no mapped asset"
    assert _straits("FDX", True, *every) == ["suez_canal"], "a mapped asset only"
    # Ship owners earn more when ships detour, so the list overrules the mapped assets there. FRO used to be charged with Suez, STNG with all three.
    red_sea = ("strait_of_hormuz", "bab_el_mandeb_strait", "suez_canal")
    assert {t: _straits(t, True, *red_sea) for t in ("FRO", "STNG", "ZIM")} == {"FRO": [], "STNG": [], "ZIM": []}
    assert _straits("STNG", False, *red_sea) == list(red_sea), "switched off, nothing changes"
    assert _straits("XOM", True, *red_sea) == ["strait_of_hormuz", "bab_el_mandeb_strait"], "not a ship owner: its assets still decide"
    assert _straits("ZIM", True, "panama_canal", "malacca_strait") == ["panama_canal", "malacca_strait"], "no source there, so its assets decide"
    assert _straits("TSM", True, "Taiwan Strait") == ["Taiwan Strait"]


def test_a_strait_shut_for_months_is_normal_to_the_monthly_reading_and_counts_by_its_level():
    from datetime import date, timedelta

    from shared.utils.chokepoints import assess_portwatch_chokepoints
    days = [{"entity_id": "chokepoint6", "name": "Strait of Hormuz", "obs_date": date(2026, 12, 20) - timedelta(days=i), "n_total": 28 + i % 3}
            for i in range(35)]                                                                 # about 100 a day before the crisis
    portwatch = {"chokepoints": [a.__dict__ for a in assess_portwatch_chokepoints(days)]}
    assert [c["direction"] for c in portwatch["chokepoints"]] == ["normal"]

    def beta(ticker: str, low: dict, ties: bool = False, reading: dict = portwatch) -> dict:
        return compute_physical_disruption_beta(ticker, portwatch=reading, low_straits=low, straits_need_ties=ties)

    low = {"hormuz": 0.29}
    assert beta("DAL", {})["disruption_score"] == 0.0
    assert (beta("DAL", low)["disruption_score"], beta("DAL", low)["stressed_chokepoints"]) == (18.0, ["Strait of Hormuz"])
    assert [beta(t, low, ties=True)["disruption_score"] for t in ("DAL", "KO", "FRO")] == [18.0, 0.0, 0.0]
    dropped = {"chokepoints": [{"chokepoint": "strait_of_hormuz", "direction": "quieter_than_usual"}]}
    assert beta("DAL", low, reading=dropped)["disruption_score"] == 18.0, "one strait counts once"
    assert _tied_low("TSM", "taiwan") == ["Taiwan Strait"]


def _tied_low(ticker: str, place: str) -> list:
    return compute_physical_disruption_beta(ticker, low_straits={place: 0.5}, straits_need_ties=True)["stressed_chokepoints"]


@pytest.mark.asyncio
async def test_the_page_reads_the_levels_only_with_the_switch(monkeypatch):
    from services.api_gateway.routes import intel_hub
    from tests.test_crisis_place_levels import _card, _Redis
    cards = [_card("hormuz", 0.29), _card("suez", 0.9)]

    async def read(_db, _redis):
        assert switches.set_on(switches.STRAITS_BELOW_NORMAL), "read while the switch is off"
        return cards
    monkeypatch.setattr(intel_hub, "_place_cards", read)
    for name in (switches.HAZARDS_NEED_ASSETS, switches.STRAITS_NEED_TIES, switches.CRISIS_PLACE_LEVELS):
        monkeypatch.delenv(name, raising=False)

    async def page() -> dict:
        answer = await intel_hub.get_stock_signals("DAL", db=None, redis=_Redis({}), _user={})
        rar[os.environ[switches.STRAITS_BELOW_NORMAL]] = answer["revenue_at_risk"]["stressed_chokepoints"]
        return answer["physical_disruption"]
    rar: dict = {}
    monkeypatch.setenv(switches.STRAITS_BELOW_NORMAL, "0")
    off = await page()
    monkeypatch.setenv(switches.STRAITS_BELOW_NORMAL, "1")
    on = await page()
    assert (rar["0"], rar["1"]) == ([], ["Strait of Hormuz"]), "the revenue at risk sees the same strait"
    assert (off["disruption_score"], on["disruption_score"], on["stressed_chokepoints"]) == (0.0, 18.0, ["Strait of Hormuz"])
    cards.clear()
    assert off["straits_read"] and on["straits_read"] and not (await page())["straits_read"], "a gap is not an open strait"


def test_a_strait_busier_than_last_month_is_not_a_closure():
    busy = {"chokepoints": [{"chokepoint": "suez_canal", "direction": "busier_than_usual"},
                            {"chokepoint": "strait_of_hormuz", "direction": "busier_than_usual"}]}

    def straits(low: dict, **kwargs) -> list:
        return compute_physical_disruption_beta("DAL", portwatch=busy, low_straits=low, **kwargs)["stressed_chokepoints"]
    assert straits({}) == ["suez_canal", "strait_of_hormuz"], "switched off, any move counts"
    assert straits({}, only_falls=True) == []
    # Ships coming back to a strait that is still nearly shut: busier than last month, far below normal.
    assert straits({"hormuz": 0.29}, only_falls=True) == ["Strait of Hormuz"]
    fewer = {"chokepoints": [{"chokepoint": "suez_canal", "direction": "quieter_than_usual"}]}
    assert compute_physical_disruption_beta("DAL", portwatch=fewer, only_falls=True)["disruption_score"] == 18.0


def test_revenue_at_risk_counts_the_straits_the_score_counts():
    held = [{"customer": "ACME", "pct": 20.0}]
    moved = {"chokepoints": [{"chokepoint": "suez_canal", "direction": "quieter_than_usual"}]}
    before = ss.compute_revenue_at_risk("DAL", customer_links=held, portwatch=moved)
    assert ss.compute_revenue_at_risk("DAL", customer_links=held, portwatch=moved, stressed_straits=["suez_canal"]) == before
    assert before["revenue_at_risk_pct"] == 12.0
    assert ss.compute_revenue_at_risk("DAL", customer_links=held, portwatch=moved, stressed_straits=[])["revenue_at_risk_pct"] == 7.0


def test_every_strait_portwatch_watches_is_known_or_has_no_mapped_asset():
    mapped = {a.asset_id for a in get_asset_index().assets if a.category == "chokepoint"}
    assert {asset for _, asset in place_exposure._STRAITS.values()} == mapped
    unknown = {s for s in PORTWATCH_CHOKEPOINTS if not any(word in s for word in place_exposure._STRAITS)}
    assert unknown == {"bosporus_strait", "danish_straits"}


def test_a_company_with_nothing_mapped_is_not_charged_with_the_world():
    assert _score("KO", FEED, False) == 80.0
    assert _score("KO", FEED, True) == 0.0


def test_a_recent_disaster_where_the_company_has_a_plant_still_counts():
    fresh = [_quake("TWN", "2026-12-20T01:00:00"), _quake("JPN", "2026-12-20T01:00:00")]
    assert _score("TSM", fresh, True, "TWN") == _score("TSM", fresh, False, "TWN") == 20.0


def test_an_old_one_stops_counting_and_an_undated_one_does_not():
    assert _score("FCX", FEED, True, "IDN") == 0.0 and _score("FCX", FEED, False, "IDN") == 20.0
    assert _score("FCX", [_quake("IDN", "")], True, "IDN") == 20.0
    assert _score("FCX", [_quake("IDN", "2026-11-25T22:00:00")], True, "IDN") == 20.0
    assert _score("FCX", [_quake("IDN", "2026-11-25T20:00:00")], True, "IDN") == 0.0


def test_what_the_old_charge_does_to_a_stock_with_no_other_signal():
    def page(needs: bool) -> dict:
        beta = compute_physical_disruption_beta("KO", gdacs_disasters=FEED, hazards_need_assets=needs, now=NOW)
        return ss.synthesize_stock_conviction("KO", physical_beta=beta)

    assert (page(False)["conviction_score"], page(True)["conviction_score"]) == (-14.0, 0.0)


def _script() -> Any:
    path = Path(__file__).parents[1] / "scripts" / "disruption_score_effect.py"
    spec = importlib.util.spec_from_file_location("disruption_score_effect", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_measurement_reads_the_page_and_counts_what_moved():
    m = _script()

    def page(disruption: float, conviction: float, direction: str) -> dict:
        return {"physical_disruption": {"disruption_score": disruption}, "conviction": {"conviction_score": conviction, "direction": direction},
                "early_warning": {"lead_score": 20.0, "warning_level": "quiet"}, "revenue_at_risk": {"revenue_at_risk_pct": 0.0}}

    rows = [("KO", m.reading(page(80, -20, "bearish")), m.reading(page(0, -6, "neutral"))),
            ("TSM", m.reading(page(20, 5, "neutral")), m.reading(page(20, 5, "neutral")))]
    out = "\n".join(m.summary(rows))
    assert "disruption: 1 changed, by -80.0 to -80.0" in out and "bearish -> neutral: 1" in out and "warning_level: 0 changed" in out
    assert not hasattr(m.ReadOnly(None), "set")
