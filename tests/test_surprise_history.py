"""The issuer-history score for an earnings surprise, and its default-off wiring (the Redis history it replaces is never written)."""
import asyncio

from services.enrichment.enrichers.tradfi import TradFiEnricher
from shared.utils import surprise_history as sh


def test_short_or_broken_history_gives_no_score():
    assert sh.history_surprise_score(20.0, [5.0, 6.0]) is None
    assert sh.history_surprise_score(20.0, [5.0, None, float("nan"), 6.0]) is None
    assert sh.history_surprise_score(float("nan"), [1.0, 2.0, 3.0]) is None


def test_the_same_surprise_is_ordinary_for_a_wild_issuer_and_unusual_for_a_steady_one():
    steady = sh.history_surprise_score(30.0, [2.0, 3.0, 2.5, 3.5])
    wild = sh.history_surprise_score(30.0, [60.0, -10.0, 45.0, 5.0])
    assert steady == 1.0 and wild == 0.3


def test_the_spread_has_a_floor():
    assert sh.history_surprise_score(4.0, [2.0, 2.0, 2.0]) == 0.3


class _Db:
    def __init__(self, rows=None, fail=False):
        self.rows, self.fail, self.calls = rows or [], fail, 0

    async def query(self, sql, *args):
        self.calls += 1
        if self.fail:
            raise RuntimeError("down")
        return self.rows


def _run(db, current=0.5):
    return asyncio.run(TradFiEnricher(None, None, None, db=db)._surprise_against_history("ABC", "2026-11-20", 30.0, current))


def test_off_by_default_and_makes_no_query(monkeypatch):
    monkeypatch.delenv(sh.FLAG, raising=False)
    db = _Db([{"surprise_pct": 2.0}] * 4)
    assert _run(db) == 0.5 and db.calls == 0


def test_the_upcoming_report_flag_alone_leaves_the_surprise_score_alone(monkeypatch):
    monkeypatch.setenv(sh.FLAG, "1")
    monkeypatch.delenv(sh.Z_FLAG, raising=False)
    db = _Db([{"surprise_pct": 2.0}] * 4)
    assert _run(db) == 0.5 and db.calls == 0


def test_on_uses_history_and_keeps_the_current_score_when_it_cannot(monkeypatch):
    monkeypatch.setenv(sh.Z_FLAG, "1")
    assert _run(_Db([{"surprise_pct": 2.0}] * 4)) == 1.0
    assert _run(_Db([{"surprise_pct": 2.0}])) == 0.5
    assert _run(_Db(fail=True)) == 0.5


def test_volatility_is_the_spread_of_signed_surprises_over_ten_points():
    assert sh.history_volatility([1.0, 2.0]) is None
    assert sh.history_volatility([5.0, 5.0, 5.0]) == 0.0
    assert sh.history_volatility([-5.0, 5.0, -5.0, 5.0]) == 0.5
    assert sh.history_volatility([-200.0, 200.0, 0.0]) == 1.0


def _pre(db, current=0.45):
    return asyncio.run(TradFiEnricher(None, None, None, db=db)._pre_announcement_with_history("ABC", "2026-11-20", current))


def test_the_upcoming_report_term_is_off_by_default_and_capped_when_on(monkeypatch):
    monkeypatch.delenv(sh.FLAG, raising=False)
    swing = [{"surprise_pct": v} for v in (-20.0, 20.0, -20.0, 20.0)]
    assert _pre(_Db(swing)) == 0.45
    monkeypatch.setenv(sh.FLAG, "1")
    assert _pre(_Db(swing)) == 0.65
    assert _pre(_Db(swing), current=0.6) == 0.65                       # the pre-announcement ceiling holds
    assert _pre(_Db([{"surprise_pct": 1.0}])) == 0.45 and _pre(_Db(fail=True)) == 0.45


class _Raw:
    async def get(self, _k):
        return None

    def pipeline(self):
        raise AssertionError("the first-sight path writes nothing")


class _Scorer:
    async def check_watchlist(self, *_):
        return False

    async def track_frequency(self, *_):
        return 0.0


class _Producer:
    async def send(self, *_a, **_k):
        return None


def _calendar_event(monkeypatch, flag, **payload):
    from types import SimpleNamespace
    from datetime import datetime, timezone
    monkeypatch.setenv(sh.FLAG, flag)
    monkeypatch.setenv(sh.Z_FLAG, flag)
    redis = SimpleNamespace(raw=_Raw())
    e = TradFiEnricher(_Scorer(), redis, SimpleNamespace(producer=_Producer()), db=_Db([{"surprise_pct": v} for v in (2.0, 3.0, 2.5, 3.5)]))
    raw = SimpleNamespace(event_id="e1", trace_id="t1", occurred_at=datetime.now(timezone.utc), source="finnhub_earnings")
    return asyncio.run(e._enrich_earnings_calendar(raw, {"ticker": "ABC", "report_date": "2026-11-20", **payload}))


def test_the_event_records_what_history_changed_so_the_old_score_can_be_rebuilt(monkeypatch):
    payload = {"trade_type": "EARNINGS_SURPRISE", "eps_actual": 1.3, "eps_estimate": 1.0, "eps_surprise_pct": 30.0}
    off = _calendar_event(monkeypatch, "0", **payload)
    on = _calendar_event(monkeypatch, "1", **payload)
    assert not off.score_adjustments
    delta = [a for a in on.score_adjustments if a.reason == "surprise_history"][0].delta
    assert on.anomaly_score != off.anomaly_score and round(on.anomaly_score - delta, 3) == off.anomaly_score
