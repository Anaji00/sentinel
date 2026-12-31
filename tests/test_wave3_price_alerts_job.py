"""Wave 3 tests for server-side price alert evaluation inside notifications_job."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

from services.alert_manager import notifications_job as job


NOW = datetime(2026, 12, 28, 14, 0, tzinfo=timezone.utc)


class _FakeRaw:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}

    async def get(self, k: str):
        return self.kv.get(k)

    async def set(self, k: str, v: str):
        self.kv[k] = v

    async def hgetall(self, k: str):
        return {}

    async def scan_iter(self, *a, **k):
        for x in ():
            yield x


class _PriceAlertDb:
    def __init__(self, alerts: list[dict], extremes: list[dict], race_already_triggered: bool = False) -> None:
        self.alerts = [dict(a) for a in alerts]
        self.extremes = [dict(e) for e in extremes]
        self.race_already_triggered = race_already_triggered
        self.notifications: dict[tuple[str, str], tuple] = {}
        self.triggered_updates: list[tuple] = []
        self.touched_ids: list[int] = []

    async def query(self, sql: str, *args):
        if "user_preferences" in sql:
            return [{"owner": "alice@example.com", "prefs": {"tickers": ["NVDA"], "notify": {"email_digest": False}}}]
        if "FROM price_alerts" in sql:
            return [a for a in self.alerts if a.get("triggered_at") is None]
        if "tradfi_bars" in sql:
            return self.extremes
        return []

    async def query_one(self, sql: str, *args):
        if "UPDATE price_alerts" in sql:
            alert_id, when, price, checked = args
            if self.race_already_triggered:
                return None
            for a in self.alerts:
                if a["id"] == alert_id and a.get("triggered_at") is None:
                    a["triggered_at"] = when
                    a["triggered_price"] = price
                    a["checked_at"] = checked
                    self.triggered_updates.append(args)
                    return {"id": alert_id}
            return None
        if "INSERT INTO notifications" in sql:
            owner, kind, ticker, title, body, url, dedupe_key = args
            key = (owner, dedupe_key)
            if key in self.notifications:
                return None
            self.notifications[key] = args
            return {"id": len(self.notifications)}
        if "count(*)" in sql:
            return {"n": len(self.notifications)}
        return None

    async def execute(self, sql: str, *args):
        if "SET checked_at" in sql:
            self.touched_ids.extend(args[0])


def test_evaluate_price_alerts_fires_and_writes_notification_and_touches_quiet():
    alerts = [
        {
            "id": 10,
            "owner": "alice@example.com",
            "ticker": "NVDA",
            "direction": "above",
            "level": 150.0,
            "note": "Breakout",
            "created_at": NOW - timedelta(hours=2),
            "checked_at": NOW - timedelta(minutes=10),
            "triggered_at": None,
        },
        {
            "id": 11,
            "owner": "alice@example.com",
            "ticker": "AAPL",
            "direction": "below",
            "level": 180.0,
            "note": None,
            "created_at": NOW - timedelta(hours=2),
            "checked_at": NOW - timedelta(minutes=10),
            "triggered_at": None,
        },
    ]
    extremes = [
        {"id": 10, "high": 153.25, "low": 148.0, "at": NOW - timedelta(minutes=2)},
        {"id": 11, "high": 210.0, "low": 205.0, "at": NOW - timedelta(minutes=2)},
    ]
    db = _PriceAlertDb(alerts, extremes)
    written = asyncio.run(job.evaluate_price_alerts(db, NOW))
    assert written == 1
    assert len(db.triggered_updates) == 1
    assert db.touched_ids == [11]
    row = db.notifications[("alice@example.com", "price_alert:10")]
    assert row[1] == "price_alert"
    assert row[2] == "NVDA"
    assert row[3] == "NVDA rose above $150.00"
    assert "Reached $153.25." in row[4] and "Breakout" in row[4]
    assert row[5] == "/stock/NVDA"
    # Second pass finds alert 10 already triggered and writes nothing.
    assert asyncio.run(job.evaluate_price_alerts(db, NOW + timedelta(minutes=5))) == 0


def test_evaluate_price_alerts_skips_notification_when_api_route_won_race():
    alerts = [
        {
            "id": 22,
            "owner": "alice@example.com",
            "ticker": "TSLA",
            "direction": "below",
            "level": 200.0,
            "note": None,
            "created_at": NOW - timedelta(hours=1),
            "checked_at": NOW - timedelta(minutes=5),
            "triggered_at": None,
        }
    ]
    extremes = [{"id": 22, "high": 205.0, "low": 195.0, "at": NOW}]
    db = _PriceAlertDb(alerts, extremes, race_already_triggered=True)
    written = asyncio.run(job.evaluate_price_alerts(db, NOW))
    assert written == 0
    assert db.notifications == {}


def test_run_once_invokes_price_alert_evaluation():
    alerts = [
        {
            "id": 31,
            "owner": "alice@example.com",
            "ticker": "MSFT",
            "direction": "above",
            "level": 400.0,
            "note": None,
            "created_at": NOW - timedelta(hours=1),
            "checked_at": NOW - timedelta(minutes=5),
            "triggered_at": None,
        }
    ]
    extremes = [{"id": 31, "high": 405.5, "low": 398.0, "at": NOW}]
    raw = _FakeRaw()
    db = _PriceAlertDb(alerts, extremes)
    written = asyncio.run(job.run_once(raw, db, now=NOW))
    assert written == 1
    assert ("alice@example.com", "price_alert:31") in db.notifications
