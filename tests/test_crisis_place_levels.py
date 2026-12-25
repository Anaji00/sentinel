"""CRISIS_CHECK_PLACE_LEVELS: the crisis playbooks may count a strait its place page shows below normal, and do not until switched on."""
import importlib.util
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, List

import pytest

from services.api_gateway.routes import intel_hub
from services.api_gateway.routes.places import PlaceCard
from shared.utils import sensitive_places as sp
from shared.utils import switches
from shared.utils import user_intel as ui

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


def test_the_measurement_widens_only_the_downside_the_formula_would() -> None:
    script = _script()
    assert [round(script.multiplier(n), 2) for n in range(5)] == [1.0, 1.1, 1.2, 1.3, 1.3]
    page = {"expected_move_band": {"expected_downside_pct": -5.0}, "active_playbooks": {"active_count": 0}}
    assert script.widened(page, 1) == (-5.0, -5.5) and script.widened(page, 0) == (-5.0, -5.0)
    page["active_playbooks"]["active_count"] = 3                    # already at the cap
    assert script.widened(page, 1) == (-5.0, -5.0)
