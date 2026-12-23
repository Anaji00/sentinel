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
    # "analyst downgrade" left this list on 17 Dec 2026 (N5): rule_trial_story_then_move joins a rating change to a 5-8% move.
    # The stake and the strike stay: both moves are 4%, under that rule's 5% floor, which was fixed before the replay and is not
    # lowered to catch them (reports/Crisis gap rules pre-registration - 17 Dec.md).
    "activist stake": SMALL,
    "factory strike": SMALL,
    # "stablecoin breaks peg on bank exposure" left this list on 17 Dec 2026: the peg watch (shared/utils/stablecoins.py) now sees
    # USDC at $0.88 and rule_event_stablecoin_depeg says it. Before that there was no free stablecoin price feed.
    # "forced selling by one fund" left on 17 Dec 2026 (N5): rule_trial_block_then_fall joins a $250M+ block to the fall. Live, the
    # free feeds carried no block that size in the 30 days before, so this catch is the replay's, not yet the platform's.
    # "hot inflation print" left the same day: rebuilt on the market-day event X1 sends, and rule_trial_release_then_market_day
    # joins the release before it.
}

# Silent before 16 Dec 2026, when the radar event carried no move and a volume-only score. Kept as the record of that incident:
# if the before_fix replay stops reproducing it, the harness no longer describes what the platform did.
SILENT_BEFORE_FIX = {
    "earnings miss, outlook cut", "outlook raised", "takeover bid, target jumps", "share sale prices at a discount",
    "added to the S&P 500", "criminal probe reported", "dividend suspended, jobs cut", "bankruptcy filing",
    "door plug blows out, fleet grounded", "auditor resigns", "annual report delayed after short report",
    "bad software update takes down PCs", "cheap rival model hits chip stocks", "bank loses its backer",
    "analyst downgrade", "forced selling by one fund",      # gaps until 17 Dec 2026; the radar move they need was not carried
} | set(KNOWN_GAPS)

# Which of the 17 Dec 2026 crisis-gap rules closes which case (N5). A case caught only by some other rule would hide a broken one.
CLOSED_BY = {
    "analyst downgrade": "rule_trial_story_then_move",
    "forced selling by one fund": "rule_trial_block_then_fall",
    "hot inflation print": "rule_trial_release_then_market_day",
    # "export charge" was added here on 17 Dec 2026 as rule_trial_story_then_move and removed on 23 Dec. It was listed on the
    # move band alone -- the fall is 7%, inside that rule's 5-8% -- but the rule also wants a catalyst: tag on the headline, and
    # named_catalysts reads three kinds only: a rating change, a stake, a strike, narrow on purpose. An export charge is none of
    # them, so that rule never closed this case and could not. The case is closed, by the 8-K beside the wire story that it is
    # made of (item 2.06 at 20h, the story at 19h, the fall at 5h), and test_as_live still requires it to say something. It has
    # no place in this map, which exists to pin the three N5 rules and is read as such by the test below.
}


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


@pytest.mark.parametrize("name", sorted(CLOSED_BY))
def test_each_gap_rule_closes_its_case(name: str) -> None:
    case = next(c for c in D.CASES if c.name == name)
    assert CLOSED_BY[name] in asyncio.run(D.replay(case))


def test_the_gap_rules_say_nothing_on_any_other_case() -> None:
    for case in D.CASES:
        if case.name in CLOSED_BY:
            continue
        fired = asyncio.run(D.replay(case))
        assert not set(CLOSED_BY.values()) & set(fired), (case.name, fired)


# ── The agents' own checks (17 Dec 2026, expansion N6; reports/Agents in the crisis replay pre-registration - 17 Dec.md) ──

def _readings():
    return [r for case in D.CASES for r in D.agent_readings(case)]


def test_no_noise_headline_counts_as_news_naming_its_stock():
    noise = {c.name for c in D.CASES if c.kind == "noise"}
    seen = [r for r in _readings() if r.case in noise]
    assert seen, "the noise cases with a 2% move must be read"
    assert all(r.news_alone == 0 for r in seen), [(r.case, r.ticker) for r in seen if r.news_alone]


def test_the_label_reads_filings_and_results():
    want = {("earnings miss, outlook cut", "TGT"): "FUNDAMENTAL_IMPAIRMENT_TRAP",
            ("dividend suspended, jobs cut", "INTC"): "FUNDAMENTAL_IMPAIRMENT_TRAP",
            ("bankruptcy filing", "WOLF"): "FUNDAMENTAL_IMPAIRMENT_TRAP",
            ("auditor resigns", "SMCI"): "FUNDAMENTAL_IMPAIRMENT_TRAP",
            ("takeover bid, target jumps", "VRNA"): "CONFIRMED_CATALYST_DRIFT"}
    got = {(r.case, r.ticker): r.verdict.label for r in _readings()}
    assert {k: got.get(k) for k in want} == want


# Crisis moves the regime label calls UNEXPLAINED_DISLOCATION ("no adverse filing, surprise or catalyst found", a fade) although a
# headline names the stock alone. Listed, not hidden, as the rules' KNOWN_GAPS are. The set must match exactly, so a fix or a
# regression both show here.
# Deliberate update, 17 Dec (reports/No-catalyst label fix pre-registration - 17 Dec.md): a headline reporting a cause
# (shared/utils/reported_causes.py) now abstains, which closed 12 of the 15 first listed (pass mark 1: 12 or more). The three left
# report no listed kind of cause: data-centre orders (MOD), a market-value recap (NVDA) and a short seller's report (SMCI).
# Deliberate addition, 17 Dec (horizon replays): the Icahn Enterprises case added that day is a short seller's report too, which is
# not a listed kind of cause, as for SMCI above.
AGENT_KNOWN_GAPS = {
    ("insiders buy, then good news", "MOD"), ("annual report delayed after short report", "SMCI"), ("cheap rival model hits chip stocks", "NVDA"),
    ("short seller's report on a holding company", "IEP"),
}


def test_wrong_no_catalyst_calls_are_the_known_ones():
    crisis = {c.name for c in D.CASES if c.kind in ("daily", "real")}
    wrong = {(r.case, r.ticker) for r in _readings()
             if r.case in crisis and r.news_alone > 0 and r.verdict.label == "UNEXPLAINED_DISLOCATION"}
    assert wrong == AGENT_KNOWN_GAPS


def test_the_divergence_tier_follows_the_news():
    for r in _readings():
        assert r.divergence is not None, (r.case, r.ticker)
        assert (r.divergence.tier, r.divergence.kind) == (("ELEVATED", "news") if r.news_alone else ("ALERT", "unexplained")), (r.case, r.ticker)


# ── The two horizon trial rules on the same-day cases (17 Dec 2026; reports/Horizon crisis replays pre-registration - 17 Dec.md) ──

# Which stock each names, per case, and nowhere else. Two differ from the pre-registered expectation and are kept as they came out:
# Broadcom on the DeepSeek day and MicroStrategy on the exchange collapse are replayed in the same minute as their peer's fall, and
# "before the trigger" admits an equal time. Live, two events at one instant are rare; the rule is not tightened to match the guess.
HORIZON_RULE_CALLS = {
    "bank run": {("rule_trial_peer_contagion", "FRC")},
    "cheap rival model hits chip stocks": {("rule_trial_peer_contagion", "AVGO")},
    "exchange collapse": {("rule_trial_peer_contagion", "MSTR")},
}

# Stocks a real or daily case is about that nothing names, with why.
UNSAID = {
    "activist stake": {"PEP"}, "factory strike": {"BA"},          # KNOWN_GAPS above
    "bad software update takes down PCs": {"DAL"},                # a 4% fall; the story is filed under CrowdStrike
    "cheap rival model hits chip stocks": {"TSM"},                # not on Nvidia's stored peer list
    "sweeping tariffs announced": {"AAPL", "NKE"},                # the cause names countries, not companies; no peer fell first
    "stablecoin breaks peg on bank exposure": {"COIN"},           # the coin is named, the stock is not
    # ASML's peers fell 5-6%, under the 8% bar of the contagion rule; a gap, not tuned for.
    "bookings miss pulls equipment peers": {"LRCX", "AMAT"},
}


@pytest.mark.parametrize("case", D.CASES, ids=[c.name for c in D.CASES])
def test_the_horizon_rules_name_only_the_expected_stocks(case) -> None:
    said = asyncio.run(D.replay_said(case.beats))
    got = {(s.rule_id, s.entity) for s in said if s.rule_id in ("rule_trial_peer_contagion", "rule_trial_second_leg")}
    assert got == HORIZON_RULE_CALLS.get(case.name, set()), (case.name, sorted(got))


def test_unsaid_stocks_are_the_known_ones() -> None:
    unsaid = {}
    for case in D.CASES:
        if case.kind == "noise" or not case.tickers:
            continue
        named = {str(s.entity or "").upper() for s in asyncio.run(D.replay_said(case.beats))}
        missing = {t for t in case.tickers if t not in named}
        if missing:
            unsaid[case.name] = missing
    assert unsaid == UNSAID
