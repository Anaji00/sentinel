"""The commodity and country fund watch: its bar, its one-per-session rule and the event the enricher makes of it."""
from __future__ import annotations

import asyncio
import importlib.util
import sys
from datetime import datetime, timezone
from pathlib import Path

from shared.models import RawEvent
from shared.models.events import event_move_pct
from shared.utils import cross_asset as ca

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("cross_asset_watch", ROOT / "services/collector-radar/cross_asset_watch.py")
watch = importlib.util.module_from_spec(_spec)
sys.modules["cross_asset_watch"] = watch
_spec.loader.exec_module(watch)

NOW = datetime(2026, 12, 11, 17, 0, tzinfo=timezone.utc)      # a Friday session


def test_the_bar_is_the_funds_own_between_a_floor_and_a_ceiling() -> None:
    assert ca.threshold("USO", 3.3) == 5.0        # a volatile year must not call 6% ordinary
    assert ca.threshold("GLD", 0.5) == 3.0
    assert ca.threshold("ARGT", 2.0) == 5.0
    assert ca.threshold("ARGT", None) == 8.0


def test_no_history_gives_no_sigma() -> None:
    assert ca.daily_sigma([100.0] * 10) is None


class _Response:
    status = 200

    def __init__(self, body):
        self.body = body

    async def json(self):
        return self.body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _Session:
    def __init__(self, body):
        self.body = body

    def get(self, *args, **kwargs):
        return _Response(self.body)


class _Redis:
    def __init__(self, watches: dict | None = None):
        self.keys, self.watches = set(), watches or {}

    async def hgetall(self, key):
        return self.watches

    async def set(self, key, value, nx=False, ex=None):
        if nx and key in self.keys:
            return None
        self.keys.add(key)
        return True

    async def delete(self, key):
        self.keys.discard(key)


class _Producer:
    def __init__(self, fail: bool = False):
        self.sent, self.fail = [], fail

    async def send(self, topic, value, key=None):
        if self.fail:
            raise RuntimeError("broker down")
        self.sent.append((key, value))


def _snap(day: str, close: float, previous: float) -> dict:
    return {"dailyBar": {"t": f"{day}T05:00:00Z", "c": close}, "prevDailyBar": {"c": previous}}


def _check(body, producer, redis) -> int:
    async def no_history(today, funds):
        return {}

    watch._fund_sigmas = no_history
    return asyncio.run(watch.check(_Session(body), producer, redis, {}, "http://snapshots", now=NOW))


def test_an_unusual_day_is_said_once_and_yesterdays_bar_is_not_todays() -> None:
    body = {"USO": _snap("2026-12-11", 106.0, 100.0), "BNO": _snap("2026-12-10", 120.0, 100.0),
            "GLD": _snap("2026-12-11", 101.0, 100.0)}
    producer, redis = _Producer(), _Redis()
    assert _check(body, producer, redis) == 1 and [k for k, _ in producer.sent] == ["USO"]
    assert _check(body, producer, redis) == 0


def test_a_failed_publish_is_said_on_the_next_sweep() -> None:
    body, redis = {"USO": _snap("2026-12-11", 106.0, 100.0)}, _Redis()
    assert _check(body, _Producer(fail=True), redis) == 0 and not redis.keys
    assert _check(body, _Producer(), redis) == 1


def test_a_watch_the_model_added_is_swept_until_it_expires() -> None:
    body = {"XLE": _snap("2026-12-11", 112.0, 100.0)}
    assert _check(body, _Producer(), _Redis({"XLE": str(NOW.timestamp() + 60)})) == 1
    assert _check(body, _Producer(), _Redis({"XLE": str(NOW.timestamp() - 60)})) == 0


def test_the_enricher_files_it_under_the_symbol_the_news_is_tagged_with() -> None:
    from services.enrichment.enrichers.tradfi import TradFiEnricher

    raw = RawEvent(source=ca.SOURCE, type=ca.RAW_TYPE, occurred_at=NOW, raw_payload=ca.payload("USO", 6.0, 5.0, 80.0))
    enricher = TradFiEnricher.__new__(TradFiEnricher)
    event = asyncio.run(enricher.enrich(raw))
    assert event.primary_entity.id == "CL=F" and {"cross_asset_move", "exposes:CL=F"} <= set(event.tags)
    assert event_move_pct(event) == 6.0 and event.anomaly_score >= 0.6


def test_an_odds_question_about_sport_exposes_nothing() -> None:
    from shared.utils.prediction_exposure import commodity_tags

    assert commodity_tags("Will the Lakers win?") == []
    assert "exposes:CL=F" in commodity_tags("Will Israel strike Iran by Friday?")
