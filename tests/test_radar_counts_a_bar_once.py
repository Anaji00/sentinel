"""24 Dec 2026: the radar counted the same overnight bar on every poll, so its baseline became that bar and the open looked like a spike."""
import asyncio
from datetime import datetime, timedelta, timezone

from tests.collection_fakes import Producer, Redis, Resp, Session, load

radar_main = load("services/collector-radar/main.py", "collector_radar_bar_test")
NOW = datetime.now(timezone.utc)


def _snapshot(volume, at):
    return {"ACME": {"minuteBar": {"t": at.isoformat(), "v": volume, "c": 100.0}, "dailyBar": {}, "prevDailyBar": {}}}


def _sweep(monkeypatch, bars):
    monkeypatch.setattr(radar_main.MarketRegime, "get_intraday_volume_multiplier", staticmethod(lambda *a, **k: 1.0))

    async def nothing(*_a, **_k):
        return None

    monkeypatch.setattr(radar_main, "_refresh_official_prev_close", nothing)
    monkeypatch.setattr(radar_main.cross_asset_watch, "check", nothing)       # not under test; it waits for a database on every poll
    redis, producer = Redis(), Producer()
    radar = radar_main.QuantRadar(redis)

    async def go():
        for volume, at in bars:
            session = Session(lambda *_: Resp(js=_snapshot(volume, at)))
            await radar_main.poll_alpaca_snapshots(session, producer, radar, ["ACME"], 0.1, 3.0,
                                                   {"polls": 0, "total_evaluated": 0, "total_anomalies": 0})
    asyncio.run(go())
    return int(redis.kv.get(radar_main.radar_observations_key("ACME"), 0)), producer.payloads


def test_a_stale_bar_is_one_observation_however_often_it_is_read(monkeypatch):
    seen, _ = _sweep(monkeypatch, [(5000, NOW - timedelta(hours=9))] * 40)
    assert seen == 1


def test_each_new_bar_counts_and_a_spike_carries_the_bars_time(monkeypatch):
    bars = [(5000 + 10 * i, NOW - timedelta(minutes=30 - i)) for i in range(25)] + [(60000, NOW - timedelta(minutes=2))]
    seen, sent = _sweep(monkeypatch, bars)
    assert seen == 26 and len(sent) == 1
    assert sent[0]["occurred_at"].startswith((NOW - timedelta(minutes=2)).strftime("%Y-%m-%dT%H:%M:%S"))


def test_a_spike_in_an_hours_old_bar_is_history_not_news(monkeypatch):
    bars = [(5000 + 10 * i, NOW - timedelta(minutes=300 - i)) for i in range(25)] + [(60000, NOW - timedelta(minutes=200))]
    assert _sweep(monkeypatch, bars) == (26, [])
