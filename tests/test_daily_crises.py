"""Everyday shocks and real past crises, built as the live enrichers build them, through the shipped rules
(tests/integration/daily_crises.py). Stress test of 16 Dec 2026; fixes and pass marks in
reports/Stock shock coverage pre-registration - 16 Dec.md."""
from __future__ import annotations

import asyncio

import pytest

from tests.integration import daily_crises as D

SMALL = "the move is under the 8% bar and the headline's subject is the other party (the bank, the fund), not the stock"

# What no rule says, with why. Listed so that closing one, or losing a found one, fails here and is looked at.
KNOWN_GAPS: dict = {
    "analyst downgrade": SMALL,
    "activist stake": SMALL,
    "factory strike": SMALL,
    "stablecoin breaks peg on bank exposure": "no free stablecoin price feed: the depeg itself is never seen",
    "forced selling by one fund": "blocks and the fall are not joined, and the story names the seller, not the stocks",
    "hot inflation print": "no rule joins a macro surprise to a broad move",
}

# Silent before 16 Dec 2026, when the radar event carried no move and a volume-only score. Kept as the record of that incident:
# if the before_fix replay stops reproducing it, the harness no longer describes what the platform did.
SILENT_BEFORE_FIX = {
    "earnings miss, outlook cut", "outlook raised", "takeover bid, target jumps", "share sale prices at a discount",
    "added to the S&P 500", "criminal probe reported", "dividend suspended, jobs cut", "bankruptcy filing",
    "door plug blows out, fleet grounded", "auditor resigns", "annual report delayed after short report",
    "bad software update takes down PCs", "cheap rival model hits chip stocks", "bank loses its backer",
} | set(KNOWN_GAPS)


@pytest.mark.parametrize("case", D.CASES, ids=[c.name for c in D.CASES])
def test_as_live(case) -> None:
    fired = asyncio.run(D.replay(case))
    if case.quiet or case.name in KNOWN_GAPS:
        assert not fired, f"{case.name}: {fired}"
    else:
        assert fired, f"{case.name} ({case.mess}): nothing was said"


@pytest.mark.parametrize("case", [c for c in D.CASES if c.name in SILENT_BEFORE_FIX or c.quiet], ids=lambda c: c.name)
def test_before_the_fix_these_were_silent(case) -> None:
    assert not asyncio.run(D.replay(case, before_fix=True))


def test_a_story_filed_under_another_company_reaches_the_stock() -> None:
    """The takeover story is filed under Merck; Verona's jump is joined to it through the name (rule named_subjects)."""
    case = next(c for c in D.CASES if c.name == "takeover bid, target jumps")
    assert case.beats[0].entity_id == "MRK"
    assert "rule_trial_shock_after_news" in asyncio.run(D.replay(case))


def test_every_gap_names_a_case() -> None:
    assert set(KNOWN_GAPS) | SILENT_BEFORE_FIX <= {c.name for c in D.CASES}
