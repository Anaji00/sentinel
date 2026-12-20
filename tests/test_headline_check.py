"""shared/utils/headline_check.py: headline claims against the summary and the stock's close (Everyday reader features, F2)."""
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

import pytest

from shared.utils import headline_check as hc

ET = ZoneInfo("America/New_York")
# Sessions from Mon 23 Nov to Tue 15 Dec 2026: no weekends, no Thanksgiving (26 Nov).
DAYS = [date(2026, 11, d) for d in (23, 24, 25, 27, 30)] + [date(2026, 12, d) for d in (1, 2, 3, 4, 7, 8, 9, 10, 11, 14, 15)]
NOW = datetime(2026, 12, 16, 12, 0, tzinfo=ET)


def at(y: int, mo: int, d: int, h: int, mi: int = 0) -> datetime:
    return datetime(y, mo, d, h, mi, tzinfo=ET).astimezone(timezone.utc)


# ── the claim ──

@pytest.mark.parametrize("headline,sign,strength,pct", [
    ("Oracle Surges 10% as AI Demand Drives Cloud Revenue Growth | Closing Bell", 1, "mild", 10.0),
    ("SEALSQ tumbles 26%, reversing a sharp rally", -1, "mild", 26.0),
    ("AEye shares surge over 100% after announcing deal", 1, "mild", 100.0),
    ("Jet.AI shares plunge as it announces $520M critical mineral deal", -1, "strong", None),
    ("Rocket Lab drops 10% alongside FCC approval", -1, "neutral", 10.0),
    ("Oracle Jumps 11% as Cloud Revenue Surges 146%, Even as the Market Falls. The Stock Is Still Down 43% This Year", 1, "mild", 11.0),
    ("Acme shares soar after FDA approval", 1, "strong", None),
    ("Jabil shares jump after the beat and raise", 1, "mild", None),
])
def test_move_claim(headline, sign, strength, pct):
    c = hc.move_claim(headline)
    assert c is not None and (c.sign, c.strength, c.stated_pct) == (sign, strength, pct)


@pytest.mark.parametrize("headline", [
    "Oracle's AI Revenue Surges 146%, but Massive Spending Raises Questions",   # a business figure, not the price
    "Tesla up 300% this year",                                                  # longer than one session
    "Tesla shares jump 5% this week",
    "Boeing shares fall after plane crash",                                     # 'crash' the noun
    "A deep dive into Nvidia",                                                  # 'dive' the noun
    "Rocket Lab wins launch contract",                                          # 'rocket' the name
    "Winter Demand Surges",                                                     # a business figure
    "Tanker Sinks After Attack Off Djibouti",                                   # no number and not about shares
    "Acme soars after FDA approval",                                            # no number, no 'shares'/'stock': not judged
    "Microsoft Just Fell 23% in Six Weeks",                                     # a spelled-out horizon
    "Chefs' Warehouse, e.l.f. among momentum stocks, up 81%, 43% YTD",          # a year-to-date list
])
def test_no_price_claim(headline):
    assert hc.move_claim(headline) is None


def test_extended_hours_marked():
    c = hc.move_claim("Acme jumps 8% after hours on earnings beat")
    assert c is not None and c.extended_hours


# ── which session ──

def test_target_session_rules():
    # During the session of a settled day.
    assert hc.target_session(at(2026, 12, 15, 11), DAYS, False, NOW) == (date(2026, 12, 15), False)
    # Before the open: the previous session.
    assert hc.target_session(at(2026, 12, 15, 7), DAYS, False, NOW) == (date(2026, 12, 14), False)
    # Before the open, about pre-market trading: that day's session.
    assert hc.target_session(at(2026, 12, 15, 7), DAYS, True, NOW) == (date(2026, 12, 15), False)
    # After the close, about after-hours trading: the next session, still open today.
    assert hc.target_session(at(2026, 12, 15, 17), DAYS, True, NOW) == (None, True)
    assert hc.target_session(at(2026, 12, 14, 17), DAYS, True, NOW) == (date(2026, 12, 15), False)
    # Today, session not closed.
    assert hc.target_session(at(2026, 12, 16, 10), DAYS, False, NOW) == (None, True)
    # Thanksgiving, during the day: the session before.
    assert hc.target_session(at(2026, 11, 26, 11), DAYS, False, NOW) == (date(2026, 11, 25), False)
    # Saturday: Friday's session.
    assert hc.target_session(at(2026, 12, 12, 10), DAYS, False, NOW) == (date(2026, 12, 11), False)
    # Friday after-hours claim: Monday's session.
    assert hc.target_session(at(2026, 12, 11, 18), DAYS, True, NOW) == (date(2026, 12, 14), False)


def test_target_session_today_settles_after_bars_land():
    days = DAYS + [date(2026, 12, 16)]
    assert hc.target_session(at(2026, 12, 16, 10), days, False, datetime(2026, 12, 16, 16, 5, tzinfo=ET)) == (None, True)
    assert hc.target_session(at(2026, 12, 16, 10), days, False, datetime(2026, 12, 16, 17, 0, tzinfo=ET)) == (date(2026, 12, 16), False)


# ── the move ──

def closes_with(last_move_pct: float, daily_pct: float = 1.0):
    """Closes over DAYS alternating +/- daily_pct, ending with last_move_pct on 15 Dec."""
    closes, px = {}, 100.0
    for i, d in enumerate(DAYS):
        if d == DAYS[-1]:
            px *= 1 + last_move_pct / 100
        elif i:
            px *= 1 + (daily_pct if i % 2 else -daily_pct) / 100
        closes[d] = px
    return closes


def test_session_and_typical_move():
    closes = closes_with(9.9)
    assert hc.session_move(closes, date(2026, 12, 15)) == pytest.approx(9.9)
    assert hc.session_move(closes, date(2026, 11, 23)) is None
    assert hc.typical_move(closes, date(2026, 12, 15)) == pytest.approx(1.0, rel=0.02)
    assert hc.typical_move({d: 1.0 for d in DAYS[:5]}, date(2026, 12, 15)) is None


def judge(headline: str, move: float, typical: float = 1.0):
    c = hc.move_claim(headline)
    assert c is not None
    return hc.judge_move(c, move, typical, date(2026, 12, 15), False)


def test_judge_stated_move_held_shrank_reversed():
    assert judge("Oracle surges 10%", 9.9)["verdict"] == "held"
    assert judge("SEALSQ tumbles 26%", -8.0)["verdict"] == "shrank"
    f = judge("SEALSQ tumbles 26%", 0.9)
    assert f["verdict"] == "reversed" and "+0.9%" in f["text"]
    # A tiny opposite move is not a reversal.
    assert judge("SEALSQ tumbles 26%", 0.2)["verdict"] == "shrank"


def test_judge_move_word_against_size_and_usual_move():
    assert judge("Acme shares soar after approval", 6.0, typical=1.0)["verdict"] == "held"
    assert judge("Acme shares soar after approval", 6.0, typical=4.0)["verdict"] == "overstated"   # needs 8% for a stock that moves 4% a day
    assert judge("Acme shares plunge on probe", -3.0)["verdict"] == "overstated"
    assert judge("Acme shares jump on upgrade", 2.5)["verdict"] == "held"
    assert judge("Acme shares jump on upgrade", -2.5)["verdict"] == "overstated"


def test_judge_neutral_word_without_number_is_not_judged_and_pending():
    c = hc.move_claim("Acme stock rises 3% on upgrade")
    assert hc.judge_move(c, None, None, None, True)["verdict"] == "pending"
    c2 = hc.MoveClaim(1, "neutral", "rises", None, False)
    assert hc.judge_move(c2, 5.0, 1.0, date(2026, 12, 15), False) is None
    assert hc.judge_move(c2, None, None, None, True) is None


# ── figures and hedges ──

LONG = "Background sentence padding the summary so it is long enough to judge. " * 6


def test_figures_units_and_bare_numbers():
    found = hc.figures("Acme to buy Beta for $520M; revenue up 12.5% to $1.2 billion, 3x more, 5 m away, in 2026, Q3")
    assert [(f.kind, f.value) for f in found] == [("money", 520e6), ("pct", 12.5), ("money", 1.2e9), ("multiple", 3.0)]


def test_unsupported_figures_rounding_and_length():
    assert hc.unsupported_figures("Acme to buy Beta for $1B, a 10% premium", LONG + "Acme pays $1.2 billion, a 9.7 percent premium.") == []
    assert hc.unsupported_figures("Acme to buy Beta for $3B", LONG + "Acme pays $1.2 billion.") == ["$3B"]
    assert hc.unsupported_figures("Acme to buy Beta for $3B", "Too short to judge.") is None
    assert hc.unsupported_figures("Will Acme pay $3B?", LONG + "Acme pays $1.2 billion.") is None
    assert hc.unsupported_figures("Acme to buy Beta", LONG) is None


def test_dropped_hedge():
    assert hc.dropped_hedge("Apple to buy Perplexity", "Apple is in early talks to buy Perplexity, people familiar said.") == "in early talks"
    assert hc.dropped_hedge("Apple in talks to buy Perplexity", "Apple is in early talks, people familiar said.") is None
    assert hc.dropped_hedge("Apple weighs Perplexity bid", "Apple is considering a bid.") is None
    assert hc.dropped_hedge("Apple to buy Perplexity", "Apple agreed to buy Perplexity for $10 billion.") is None


# ── the whole headline ──

def test_check_headline_statuses():
    flagged = hc.check_headline("SEALSQ tumbles 26%", "", claim_move=(-8.0, 3.0, date(2026, 12, 15), False))
    assert flagged["status"] == "flagged" and flagged["findings"][0]["verdict"] == "shrank"
    ok = hc.check_headline("Oracle surges 10%", "", claim_move=(9.9, 2.0, date(2026, 12, 15), False))
    assert ok["status"] == "checks_out"
    pending = hc.check_headline("Oracle surges 10%", "", claim_move=(None, None, None, True))
    assert pending["status"] == "pending"
    nothing = hc.check_headline("Oracle names new CFO", "")
    assert nothing == {"findings": [], "status": "not_judged"}
    numbers_ok = hc.check_headline("Acme to buy Beta for $1B", LONG + "Acme agreed to pay $1 billion.")
    assert numbers_ok["status"] == "checks_out"
    hedge = hc.check_headline("Apple to buy Perplexity", "Apple is reportedly in talks.")
    assert hedge["status"] == "flagged" and hedge["findings"][0]["check"] == "hedge"


def test_single_stock():
    assert hc.single_stock(["financial", "subject:stock:LAES", "exposes:LAES"]) == "LAES"
    assert hc.single_stock(["subject:stock:ORCL", "subject:stock:MSFT"]) is None
    assert hc.single_stock(["subject:market:SPY"]) is None
    assert hc.single_stock(["subject:stock:orcl", "subject:stock:ORCL"]) == "ORCL"


def test_common_share_for_warrants_units_and_rights():
    bars = {"PSQL": {}, "YDES": {}}
    assert hc.common_share("PSQLW", bars) == "PSQL" and hc.common_share("YDESU", bars) == "YDES"
    assert hc.common_share("FBYDW", bars) == "FBYDW"          # no bars for the common stock: left as tagged
    assert hc.common_share("MSFT", bars) == "MSFT" and hc.common_share("SNOW", {"SNO": {}}) == "SNOW"
    assert hc.derivative_bases(["PSQLW", "MSFT", "ABCDWS"]) == {"PSQL", "ABCD"}


def test_summary_counts():
    assert hc.summary_counts(["flagged", "flagged", "pending"]) == {"flagged": 2, "checks_out": 0, "pending": 1, "not_judged": 0}
