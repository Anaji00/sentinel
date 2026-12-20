"""Weekend-aware look-back windows (18 Dec 2026, reports/Four signal proposals pre-registration - 18 Dec.md, W).

Boeing's door-panel story landed at 23:00 ET on Friday 5 Jan 2024 and the stock fell at 09:36 ET on Monday 8 Jan, 58.6 hours later:
past every 24-hour window. On a US stock trigger a window of up to 72 hours now counts trading days, not wall-clock hours."""
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from shared.utils import market_session as M


def _utc(*a) -> datetime:
    return datetime(*a, tzinfo=timezone.utc)


@pytest.mark.parametrize("end, hours, expected", [
    (_utc(2024, 1, 8, 14, 36), 24.0, 72.0),     # Monday morning: Saturday and Sunday skipped
    (_utc(2024, 1, 10, 14, 36), 24.0, 24.0),    # Wednesday: nothing to skip
    (_utc(2026, 12, 28, 15, 0), 24.0, 96.0),    # Monday after Christmas (Friday 25 Dec closed): three days skipped
    (_utc(2026, 12, 19, 15, 0), 24.0, 34.0),    # Saturday: the closed part of today is skipped
])
def test_trading_day_span(end, hours, expected) -> None:
    assert M.trading_day_span_hours(hours, end) == pytest.approx(expected)


def test_the_span_adds_at_most_96_hours() -> None:
    assert M.trading_day_span_hours(72.0, _utc(2026, 12, 28, 15, 0)) <= 72.0 + M.MAX_CLOSED_STRETCH_HOURS


@pytest.mark.parametrize("ticker, kind, expected", [
    ("BA", "equity", True), ("ASML.AS", "equity", False), ("BTCUSDT", "equity", False), ("BA", None, False), ("", "equity", False),
])
def test_only_us_stocks(ticker, kind, expected) -> None:
    assert M.is_us_stock(ticker, kind) is expected


def _stock(ticker: str = "BA", kind: str = "equity"):
    return SimpleNamespace(financial_data=SimpleNamespace(ticker=ticker, instrument_type=kind), primary_entity=SimpleNamespace(id=ticker))


MONDAY = _utc(2024, 1, 8, 14, 36).timestamp()


def test_clause_hours_widen_only_where_they_should(monkeypatch) -> None:
    from services.correlation import main as corr
    monkeypatch.setattr(corr, "SESSION_WINDOWS", True)
    assert corr._clause_hours({"hours": 24}, _stock(), MONDAY) == pytest.approx(72.0)
    # Kept: a minutes bound, a window past 72 hours, a clause registered in wall-clock hours, a coin, a foreign listing, no time.
    assert corr._clause_hours({"hours": 24, "within_minutes": 60}, _stock(), MONDAY) == 24.0
    assert corr._clause_hours({"hours": 168}, _stock(), MONDAY) == 168.0
    assert corr._clause_hours({"hours": 72, "calendar_hours": True}, _stock(), MONDAY) == 72.0
    assert corr._clause_hours({"hours": 24}, _stock("BTCUSDT", "crypto"), MONDAY) == 24.0
    assert corr._clause_hours({"hours": 24}, _stock("ASML.AS"), MONDAY) == 24.0
    assert corr._clause_hours({"hours": 24}, _stock(), None) == 24.0
    monkeypatch.setattr(corr, "SESSION_WINDOWS", False)
    assert corr._clause_hours({"hours": 24}, _stock(), MONDAY) == 24.0


def test_peer_contagion_keeps_the_hours_it_was_registered_with() -> None:
    """Under review on 29 Dec as 72 wall-clock hours; the session-aware windows added after it must not change it mid-review."""
    from services.correlation import main as corr
    rule = next(r for r in corr.SHIPPED_RULES if r["rule_id"] == "rule_trial_peer_contagion")
    assert rule["correlations"][0].get("calendar_hours") is True
