"""Crises as they really arrive, run through the shipped rules (tests/integration/messy_crises.py)."""
from __future__ import annotations

import asyncio

import pytest

from tests.integration import messy_crises as M

# What no rule says yet. Listed so that closing one, or losing a found one, fails here and is looked at.
KNOWN_GAPS: dict = {}


@pytest.mark.parametrize("crisis", M.CRISES, ids=[c.name for c in M.CRISES])
def test_a_crisis_is_said_and_noise_is_not(crisis) -> None:
    fired = asyncio.run(M.replay(crisis))
    if crisis.quiet or crisis.name in KNOWN_GAPS:
        assert not fired, f"{crisis.name}: {fired}"
    else:
        assert fired, f"{crisis.name} ({crisis.mess}): nothing was said"


def test_a_move_under_the_bar_is_not_a_shock() -> None:
    small = M.Crisis("small move", "", [M._b("headline", "ZZZ", 120, 0.8), M._b("market_anomaly", "ZZZ", 60, 0.9, move_pct=2.0)])
    assert not asyncio.run(M.replay(small))


def test_a_bare_abbreviation_is_not_a_company() -> None:
    from shared.utils.subjects import AMBIGUOUS_BARE_WORDS

    assert {"HR", "PM"} <= AMBIGUOUS_BARE_WORDS and "NVDA" not in AMBIGUOUS_BARE_WORDS


@pytest.mark.parametrize("crisis", [
    M.Crisis("oil news, no move", "", [M._news("Druzhba pipeline", 60, 0.8, "Explosion reported on Druzhba pipeline")]),
    M.Crisis("sale, then a rise", "", [M._b("market_anomaly", "UPUP", 120, 0.8, move_pct=15), M._sale("UPUP", 5 * M.DAY, "sale")]),
    M.Crisis("planned sale, then a fall", "", [M._b("market_anomaly", "PLAN", 120, 0.8, move_pct=-15),
                                               M._sale("PLAN", 5 * M.DAY, "sale", "planned_10b5_1")]),
], ids=lambda c: c.name)
def test_the_new_rules_stay_quiet_without_their_reason(crisis) -> None:
    assert not asyncio.run(M.replay(crisis))


@pytest.mark.parametrize("name, evidence_rule", [
    ("pipeline explosion", "rule_trial_asset_move_with_news"),
    ("tanker strike in Hormuz", "rule_trial_asset_move_with_ships"),
    ("insiders sell, then the gap", "rule_trial_insider_sale_and_fall"),
    ("war odds jump", "rule_trial_asset_move_with_odds"),
    ("sovereign default", "rule_trial_asset_move_with_news"),
])
def test_each_former_miss_is_joined_to_its_cause(name: str, evidence_rule: str) -> None:
    """Not only "a price moved": the alert that names why."""
    crisis = next(c for c in M.CRISES if c.name == name)
    assert evidence_rule in asyncio.run(M.replay(crisis))
