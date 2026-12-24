"""24 Dec 2026: the live earnings window began at today's UTC date, so an after-close result posted after midnight UTC was never requested."""
import asyncio
from datetime import datetime, timedelta, timezone

from tests.collection_fakes import Producer, Redis, Resp, Session, load

tradfi = load("services/collector-tradfi/main.py", "collector_tradfi_earnings_test")
TODAY = datetime.now(timezone.utc).date()


class _Stop(BaseException):
    pass


def _poll_once(monkeypatch, rows, refuse_first=False):
    def answer(url, params):
        if "calendar" not in url:
            return Resp(js={"marketCapitalization": 1})
        if refuse_first and len(session.calls) == 1:
            return Resp(status=429)
        return Resp(js={"earningsCalendar": [r for r in rows if params["from"] <= r["date"] <= params["to"]]})

    session, producer, redis = Session(answer), Producer(), Redis()
    for r in rows:
        redis.kv[tradfi.quote_key(r["symbol"])] = "1"

    async def sleep(seconds):
        if seconds != tradfi.EARNINGS_CALL_SPACING_SEC:
            raise _Stop

    monkeypatch.setattr(tradfi.aiohttp, "ClientSession", lambda *a, **k: session)
    monkeypatch.setattr(tradfi, "_dns_cached_connector", lambda: None)
    monkeypatch.setattr(tradfi.asyncio, "sleep", sleep)
    try:
        asyncio.run(tradfi.poll_finnhub_earnings(producer, redis))
    except _Stop:
        pass
    return session, [(p["raw_payload"]["ticker"], p["raw_payload"]["trade_type"]) for p in producer.payloads]


def _row(symbol, days, actual):
    return {"symbol": symbol, "date": (TODAY + timedelta(days=days)).isoformat(), "hour": "amc", "epsActual": actual, "epsEstimate": 1.5}


def test_yesterdays_result_is_published_and_an_unreported_past_date_is_not(monkeypatch):
    _, sent = _poll_once(monkeypatch, [_row("AAA", -1, 2.0), _row("BBB", -1, None), _row("CCC", 1, None)])
    assert sent == [("AAA", "EARNINGS_SURPRISE"), ("CCC", "EARNINGS_REPORT")]


def test_the_week_is_asked_for_in_short_windows_without_a_gap(monkeypatch):
    session, _ = _poll_once(monkeypatch, [])
    windows = [(p["from"], p["to"]) for _, p in session.calls]
    days = [d for a, b in windows for d in {a, b}]
    assert len(set(days)) == len(days) == 10 and min(days) == (TODAY - timedelta(days=2)).isoformat()


def test_one_refused_window_does_not_cost_the_others(monkeypatch):
    _, sent = _poll_once(monkeypatch, [_row("CCC", 1, None)], refuse_first=True)
    assert sent == [("CCC", "EARNINGS_REPORT")]
