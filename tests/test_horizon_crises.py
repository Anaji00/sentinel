"""Crises over minutes, days and weeks through the shipped rules, one store per case (tests/integration/horizon_crises.py).

Written 17 Dec 2026; the expected results were fixed before the replay in reports/Horizon crisis replays pre-registration -
17 Dec.md, and where the replay differed it is recorded below as it came out. Sets are pinned exactly, so closing a gap or opening
one both fail here and are looked at.
"""
from __future__ import annotations

import asyncio
from functools import lru_cache

import pytest

from tests.integration import horizon_crises as H

PEER, LEG = H.NEW_RULES
BY_NAME = {c.name: c for c in H.HORIZONS}


@lru_cache(maxsize=None)
def _run(name: str):
    return asyncio.run(H.run(BY_NAME[name]))


# Which stocks each new rule names, per case. Differences from the pre-registered expectation:
# - bank run: D1 also names First Republic on 10 Mar (24 hours after SVB) and Zions on 13 Mar (on Western Alliance's list), and D2
#   names First Republic on 10 Mar as well as 13 Mar;
# - First Republic: the case carries the real 17 and 20 Mar falls (-33%, -47%), so the 25 Apr fall is 39 days after 17 Mar and D2
#   names it. The expectation counted from 13 Mar only;
# - Credit Suisse: D2 also names the 17 Mar fall (-8%, two days after 15 Mar);
# - Silvergate: the real dates are 2 Mar (not 1 Mar) for the second fall and 9 Mar (not 8 Mar) for the third.
NEW_CALLS = {
    "regional bank run": {(PEER, "FRC"), (PEER, "SBNY"), (PEER, "WAL"), (PEER, "PACW"), (PEER, "ZION"), (LEG, "FRC")},
    "Credit Suisse's last week": {(LEG, "CS")},
    "faulty update, second day": {(LEG, "CRWD")},
    "First Republic, seven weeks": {(LEG, "FRC")},
    "Super Micro, two months": {(LEG, "SMCI")},
    "Silvergate, nine weeks": {(LEG, "SI")},
}

# Stocks a case is about that nothing names, with why.
UNSAID = {
    # rule_crypto_sharp_move_cause lists five kinds of cause in one clause, and the convergence gate holds a one-clause rule that
    # matched one kind from one subject: a liquidation burst alone cannot explain a crash. Proposal C (18 Dec) let one kind count and
    # named BTCUSDT here, but failed its count on stored data (every stored sharp ETH candle named), so it was not shipped.
    "crypto flash crash on a tariff threat": {"BTCUSDT"},
    # More than 72 hours after Credit Suisse's last fall; no story names Deutsche Bank.
    "Credit Suisse's last week": {"DB"},
    # Every move is up and no story names either stock. Upside contagion is not covered, by design.
    "short squeeze": {"GME", "AMC"},
}

# Said more than a day after the stock's first sharp move.
LATE = {
    # The 5 Jan deposit-run fall carries no story in the case; the first alert is the late filing eight weeks on.
    ("Silvergate, nine weeks", "SI"),
}
# 18 Dec 2026 (W): Boeing left this set. The door blew out on a Friday night and the stock fell on Monday, 58.6 hours after the
# story; windows on US stock triggers now skip the weekend, and "Sharp Move After Its Own News" names BA on the Monday fall.


@pytest.mark.parametrize("case", H.HORIZONS, ids=[c.name for c in H.HORIZONS])
def test_new_rules_name_what_was_expected(case) -> None:
    said, _ = _run(case.name)
    got = {(r, e) for r, e, _, _ in H.new_rule_calls(said)}
    assert got == NEW_CALLS.get(case.name, set()), (case.name, sorted(got))


@pytest.mark.parametrize("case", [c for c in H.HORIZONS if c.quiet], ids=lambda c: c.name)
def test_quiet_cases_stay_silent(case) -> None:
    said, _ = _run(case.name)
    assert not said, (case.name, [(s.rule_id, s.entity) for s in said])


@pytest.mark.parametrize("case", [c for c in H.HORIZONS if c.tickers], ids=lambda c: c.name)
def test_unsaid_stocks_are_the_known_ones(case) -> None:
    _, cov = _run(case.name)
    assert {t for t, v in cov.items() if not v.said} == UNSAID.get(case.name, set())


def test_late_alerts_are_the_known_ones() -> None:
    late = set()
    for case in H.HORIZONS:
        _, cov = _run(case.name)
        late |= {(case.name, t) for t, v in cov.items() if v.lag_hours is not None and v.lag_hours > 24.0}
    assert late == LATE


def test_evidence_stays_inside_each_rule_window() -> None:
    for case in H.HORIZONS:
        said, _ = _run(case.name)
        for rule, stock, _, age in H.new_rule_calls(said):
            if rule == PEER:
                assert age <= 72.0, (case.name, stock, age)
            else:
                assert 18.0 <= age <= 1008.0, (case.name, stock, age)


def test_second_legs_link_the_falls_they_should() -> None:
    def legs(name):
        # In calendar order: the most hours before the case's end first.
        return sorted(((h, a) for r, _, h, a in H.new_rule_calls(_run(name)[0]) if r == LEG), key=lambda x: -x[0])
    # Super Micro: 26 Sep back to 28 Aug (29 days), 30 Oct back to 26 Sep (34 days).
    assert [round(a / 24) for _, a in legs("Super Micro, two months")] == [29, 34]
    # Silvergate: 9 Mar back to 2 Mar only; 2 Mar is 56 days after 5 Jan and is not linked.
    assert [round(a / 24) for _, a in legs("Silvergate, nine weeks")] == [7]
    # Credit Suisse: 17 Mar and 20 Mar, both back to 15 Mar.
    assert [round(a / 24) for _, a in legs("Credit Suisse's last week")] == [2, 5]


def test_peer_falls_come_after_the_peer() -> None:
    said, _ = _run("regional bank run")
    first = {}
    for r, stock, hours_ago, age in H.new_rule_calls(said):
        if r == PEER:
            first.setdefault(stock, (hours_ago, age))
    assert all(age > 0 for _, age in first.values())
    # Western Alliance, PacWest and Zions follow First Republic's Monday fall inside the hour.
    assert all(first[t][1] < 1.0 for t in ("WAL", "PACW", "ZION"))


def test_boeing_is_named_on_the_monday_fall() -> None:
    _, cov = _run("Boeing, a slow story")
    assert cov["BA"].lag_hours is not None and cov["BA"].lag_hours <= 1.0
    assert 58.0 <= cov["BA"].oldest_evidence_hours <= 59.0


def test_escalation_is_still_a_known_gap() -> None:
    """Every alert in every case is WATCH. Escalation (18 Dec, E) was built switched off: it failed its count on stored alerts."""
    tiers = {s.tier for c in H.HORIZONS for s in _run(c.name)[0]}
    assert tiers == {"WATCH"}
