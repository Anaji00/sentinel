"""CRISIS_CHECK_PLACE_LEVELS: the crisis playbooks may count a strait its place page shows below normal, and do not until switched on."""
import importlib.util
import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, List

import pytest

from services.api_gateway.routes import intel_hub
from services.api_gateway.routes.places import PlaceCard
from shared.utils import place_exposure as pe
from shared.utils import sensitive_places as sp
from shared.utils import stock_signals as ss
from shared.utils import switches
from shared.utils import user_intel as ui
from shared.utils.osint_feeds import OSINT_FEEDS_REDIS_KEY

JAMMED = {"gpsjam": {"red_count": 14}}


def _script() -> Any:
    spec = importlib.util.spec_from_file_location("crisis_level_effect", Path(__file__).parents[1] / "scripts" / "crisis_level_effect.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _card(key: str, ratio: float) -> PlaceCard:
    place = sp.PLACES[key]
    count = sp.Count(source=sp.PORTWATCH, label="PortWatch", per_day=ratio * 100, normal_per_day=100, ratio=ratio,
                     newest=date.today() - timedelta(days=5), fresh=True)
    return PlaceCard(key=key, name=place.name, why=place.why, counts=[count], attacks_7d=0, **sp.judge(place, [count], 0).model_dump())


def _hormuz(**kwargs: Any) -> Dict[str, Any]:
    return next((p for p in ui.evaluate_crisis_playbooks(**kwargs)["playbooks"] if p["playbook_id"] == "hormuz_maritime_escalation"), {})


@pytest.mark.asyncio
async def test_off_by_default_and_the_places_are_not_even_read(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _cards(db: Any, redis: Any) -> List[PlaceCard]:
        assert switches.set_on(switches.CRISIS_PLACE_LEVELS), "read while the switch is off"
        return [_card("hormuz", 0.04), _card("taiwan", 0.86)]

    monkeypatch.setattr(intel_hub, "_place_cards", _cards)
    monkeypatch.delenv(switches.CRISIS_PLACE_LEVELS, raising=False)
    assert await intel_hub._crisis_waters(None, None) == {}
    monkeypatch.setenv(switches.CRISIS_PLACE_LEVELS, "1")
    assert await intel_hub._crisis_waters(None, None) == {"hormuz": 0.04}


def test_an_empty_strait_is_one_signal_and_two_make_a_crisis() -> None:
    low = {"hormuz": 0.04}
    assert _hormuz(osint_feeds=JAMMED)["status"] == "watch"
    assert _hormuz(low_waters=low)["status"] == "watch"
    both = _hormuz(osint_feeds=JAMMED, low_waters=low)
    assert both["status"] == "active" and "Strait of Hormuz at 4% of normal ship traffic" in both["matched_signals"]


def test_a_drop_and_a_low_level_are_the_same_ships_and_count_once() -> None:
    drop = {"chokepoints": [{"chokepoint": "Strait of Hormuz", "direction": "drop"}]}
    assert _hormuz(portwatch=drop, low_waters={"hormuz": 0.04}) == _hormuz(portwatch=drop)


def _active(*ids: str) -> Dict[str, Any]:
    return {"active_count": len(ids), "debunked_count": 0,
            "playbooks": [{"playbook_id": i, "status": "active", "short_or_hedge_exposures": [], "long_beneficiaries": []} for i in ids]}


def test_a_crisis_at_a_place_touches_only_the_stocks_that_depend_on_it() -> None:
    both = _active("hormuz_maritime_escalation", "taiwan_strait_semi_shock")
    steps = {t: pe.range_steps(both, t) for t in ("DAL", "FRO", "XOM", "NVDA", "KO")}
    assert steps == {"DAL": (1, 0), "FRO": (0, 1), "XOM": (1, 1), "NVDA": (1, 0), "KO": (0, 0)}
    assert pe.range_steps(both, "GSL") == (0, 0), "listed for the Red Sea only"
    assert pe.for_stock(both, "KO")["active_count"] == 0 and pe.for_stock(both, "dal")["active_count"] == 1
    # A pattern about one company still counts for that company, wherever it is.
    assert pe.range_steps(_active("short_squeeze_liquidity_trap"), "KO") == (1, 0)
    watch = _active("hormuz_maritime_escalation")
    watch["playbooks"][0]["status"] = "watch"
    assert pe.range_steps(watch, "DAL") == (0, 0)


def test_the_portfolio_box_and_the_stock_page_name_the_same_stocks() -> None:
    p = pe.with_listed_stocks(_active("hormuz_maritime_escalation"))["playbooks"][0]
    assert {"DAL", "XOM", "MOS"} <= set(p["short_or_hedge_exposures"]) and {"FRO", "LNG"} <= set(p["long_beneficiaries"])
    assert not set(p["short_or_hedge_exposures"]) & set(p["long_beneficiaries"])


def test_every_link_names_a_real_place_and_a_source_once() -> None:
    # The Red Sea has listed ship owners and no crisis pattern, so it can explain a stock on its page but never move a range.
    assert {e.place for e in pe.EXPOSURES} == {*pe.PLAYBOOK_PLACE.values(), "bab-el-mandeb"} <= set(sp.PLACES)
    assert len({(e.ticker, e.place) for e in pe.EXPOSURES}) == len(pe.EXPOSURES)
    assert all(e.source.scheme == "https" and e.reason.endswith(".") for e in pe.EXPOSURES)


def test_the_gain_side_widens_by_the_same_step_and_leaves_the_downside() -> None:
    plain = ss.compute_regime_conditioned_move_band("FRO", realized_vol_pct=40.0)
    gain = ss.compute_regime_conditioned_move_band("FRO", realized_vol_pct=40.0, upside_crisis_count=1)
    assert gain["expected_downside_pct"] == plain["expected_downside_pct"]
    assert gain["expected_upside_pct"] == pytest.approx(plain["expected_upside_pct"] * 1.1, abs=0.01)


class _Redis:
    def __init__(self, store: Dict[str, Any]) -> None:
        self.store, self.raw = store, self

    async def get(self, key: str) -> Any:
        return json.dumps(self.store[key]) if key in self.store else None


# FRO is listed for the Red Sea too, which has no crisis pattern: that line is shown and never widens anything.
@pytest.mark.asyncio
@pytest.mark.parametrize("ticker,on_down,on_up,widened", [("DAL", 1.1, 1.0, [True]), ("FRO", 1.0, 1.1, [True, False]), ("KO", 1.0, 1.0, [])])
async def test_the_stock_page_off_and_on(monkeypatch: pytest.MonkeyPatch, ticker: str, on_down: float, on_up: float, widened: List[bool]) -> None:
    async def _cards(db: Any, redis: Any) -> List[PlaceCard]:
        return [_card("hormuz", 0.04)]

    monkeypatch.setattr(intel_hub, "_place_cards", _cards)
    pages = {}
    for value in ("0", "1"):
        monkeypatch.setenv(switches.CRISIS_PLACE_LEVELS, value)
        pages[value] = await intel_hub.get_stock_signals(ticker, db=None, redis=_Redis({OSINT_FEEDS_REDIS_KEY: JAMMED}), _user={})
    off, on = pages["0"], pages["1"]
    assert [e["range_widened"] for e in off["place_exposure"]] == [False] * len(widened)      # the reason is shown either way
    assert [e["range_widened"] for e in on["place_exposure"]] == widened
    assert on["expected_move_band"]["expected_downside_pct"] == pytest.approx(off["expected_move_band"]["expected_downside_pct"] * on_down, abs=0.01)
    assert on["expected_move_band"]["expected_upside_pct"] == pytest.approx(off["expected_move_band"]["expected_upside_pct"] * on_up, abs=0.01)
    assert on["conviction"] == off["conviction"]
    # The measuring script must foretell what the switch does.
    then = ui.evaluate_crisis_playbooks(osint_feeds=JAMMED, low_waters={"hormuz": 0.04})
    foretold = _script().ranges(off, then, ticker)[2:]
    assert foretold == pytest.approx((on["expected_move_band"]["expected_downside_pct"], on["expected_move_band"]["expected_upside_pct"]), abs=0.02)


def test_the_measurement_takes_its_steps_from_the_formula() -> None:
    assert [round(_script().multiplier(n), 2) for n in range(5)] == [1.0, 1.1, 1.2, 1.3, 1.3]
