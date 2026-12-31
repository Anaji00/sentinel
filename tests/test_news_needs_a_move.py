"""NEWS_NEEDS_A_MOVE: a headline alert needs a market reading that can be the headline's effect (log check, 31 Dec 2026)."""
import importlib.util
from pathlib import Path

import pytest

from services.correlation import main as corr
from shared.models.events import HeadlineFact, HeadlineStory
from shared.utils import news_move, switches
from tests.test_correlation_switches import _clean, _event, _fires  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
RULE = news_move.RULE_ID
HOUR = 3600


@pytest.fixture(autouse=True)
def _off(monkeypatch):
    monkeypatch.delenv(switches.NEWS_NEEDS_A_MOVE, raising=False)


def _move(pct, ticker="DAL", **extra):
    return _event("market_anomaly", ticker, 0.7, (f"subject:stock:{ticker}",), age=HOUR,
                  financial_data={"ticker": ticker, "instrument_type": "equity", "change_pct_day": pct}, **extra)


def _block(tag, ticker="DAL"):
    return _event("equity_block", ticker, 0.7, (tag, f"subject:stock:{ticker}"), age=HOUR, source="alpaca")


def _news(tone, entity="Reuters", tickers=("DAL", "UAL"), about=None):
    facts = [HeadlineFact(what="guidance", ticker=about)] if about else []
    return _event("headline", entity, 0.6, [t for x in tickers for t in (f"exposes:{x}", f"subject:stock:{x}", x)], story=HeadlineStory(facts=facts, tone=tone))


def _count(evidence, trigger, monkeypatch):
    before = _fires(RULE, evidence, trigger)
    monkeypatch.setenv(switches.NEWS_NEEDS_A_MOVE, "1")
    after = _fires(RULE, evidence, trigger)
    monkeypatch.delenv(switches.NEWS_NEEDS_A_MOVE)
    return before, after


def test_the_airline_alert_as_it_was_seen(monkeypatch) -> None:
    assert _count([_move(0.34), _move(0.56, "UAL")], _news(-1), monkeypatch) == (1, 0)
    assert _count([_move(-3.4), _move(-2.6, "UAL")], _news(-1), monkeypatch) == (1, 1)


def test_bad_news_for_one_company_can_lift_others(monkeypatch) -> None:
    """The tone speaks for the company the headline is about, so a war headline and rising tanker owners still meet."""
    assert _count([_move(3.4), _move(2.6, "UAL")], _news(-1), monkeypatch) == (1, 1)


def test_a_reading_against_the_headline_about_the_same_company_is_left_out(monkeypatch) -> None:
    def alert(tone, pct, tag):
        return _count([_move(pct), _block(tag)], _news(tone, "DAL", ("DAL",), "DAL"), monkeypatch)

    assert alert(-1, 4.0, "aggressor_buy") == (1, 0) and alert(-1, -4.0, "aggressor_sell") == (1, 1)
    assert alert(1, 4.0, "aggressor_buy") == (1, 1) and alert(None, 4.0, "aggressor_buy") == (1, 1) and alert(0, -4.0, "aggressor_buy") == (1, 1)


@pytest.mark.parametrize("kind, move, kept", [("market_anomaly", 1.49, False), ("market_anomaly", -1.5, True), ("market_anomaly", None, True),
                                              ("options_flow", None, True), ("crypto_trade", 0.2, True)])
def test_only_a_stated_price_move_is_judged_on_size(kind, move, kept) -> None:
    assert news_move.can_be_the_reaction(kind, [], move, own_stock=False, tone=None) is kept


def test_other_rules_are_untouched(monkeypatch) -> None:
    monkeypatch.setenv(switches.NEWS_NEEDS_A_MOVE, "1")
    others = [r for r in corr.SHIPPED_RULES if r["rule_id"] != RULE]
    assert len(others) > 20 and all(corr._reaction_test(r, _news(-1)) is None for r in others)
    assert f"\n{switches.NEWS_NEEDS_A_MOVE}=\n" in (ROOT / ".env.example").read_text(encoding="utf-8")


def test_the_count_of_the_effect_reads_alerts_as_the_rule_does() -> None:
    spec = importlib.util.spec_from_file_location("news_move_effect", ROOT / "scripts" / "news_move_effect.py")
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    news = {"about": "DAL", "tone": -1}
    up = {"entity": "DAL", "type": "market_anomaly", "tags": [], "move": 4.0}
    small, sold = {**up, "move": -0.3}, {**up, "type": "equity_block", "move": None, "tags": ["aggressor_sell"]}
    assert script.kept(news, [up, small], 1.5) is False and script.kept(news, [sold], 1.5) is False
    assert script.kept(news, [{**up, "move": -2.0}, sold], 1.5) and script.kept(news, [small, sold], 0.2)
    assert script.kept({"about": None, "tone": -1}, [up, {**up, "entity": "UAL"}], 1.5), "two companies are enough, as in the rule"
