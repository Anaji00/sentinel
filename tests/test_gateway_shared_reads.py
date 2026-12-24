"""One Redis subscription for all live viewers, and one read for a list of tickers (24 Dec 2026)."""
import asyncio
import json
from unittest.mock import patch

import pytest

from services.api_gateway import live_feed
from services.api_gateway.live_feed import LiveFeed, feed_for
from services.api_gateway.routes.backtest import _backtest_results
from services.api_gateway.routes.watchlists import read_movers_snapshots
from shared.utils.radar_keys import movers_snapshot_key
from shared.utils.ticker_stats import read_many_ticker_stats, ticker_stats_key


def _message(event_id, score=0.5):
    return {"type": "message", "data": json.dumps({"event_id": event_id, "anomaly_score": score})}


class _PubSub:
    def __init__(self, owner):
        self.owner, self.inbox, self.closed = owner, asyncio.Queue(), 0

    async def subscribe(self, channel):
        if self.owner.refuse:
            self.owner.refuse -= 1
            raise ConnectionError("redis is restarting")

    async def unsubscribe(self, channel):
        pass

    async def close(self):
        self.closed += 1

    async def get_message(self, ignore_subscribe_messages=False, timeout=0.0):
        item = await self.inbox.get()
        if isinstance(item, Exception):
            raise item
        return item


class _Raw:
    def __init__(self):
        self.opened, self.refuse = [], 0

    def pubsub(self):
        self.opened.append(_PubSub(self))
        return self.opened[-1]


async def _next(queue):
    return await asyncio.wait_for(queue.get(), 2.0)


@pytest.mark.anyio
async def test_two_viewers_share_one_subscription_and_the_last_one_closes_it():
    raw = _Raw()
    feed = feed_for(raw)
    assert feed_for(raw) is feed
    first, second = await feed.join(), await feed.join()
    assert len(raw.opened) == 1
    raw.opened[0].inbox.put_nowait(_message("e1", 0.9))
    assert await _next(first) == await _next(second) == (0.9, {"event_id": "e1", "anomaly_score": 0.9})
    await feed.leave(first)
    assert raw.opened[0].closed == 0
    await feed.leave(second)
    assert raw.opened[0].closed == 1
    third = await feed.join()                      # a new viewer opens a new one
    assert len(raw.opened) == 2
    await feed.leave(third)


@pytest.mark.anyio
async def test_a_slow_viewer_loses_its_oldest_message_and_the_loss_is_counted():
    feed = LiveFeed(_Raw())
    queue = await feed.join()
    with patch.object(live_feed, "dropped") as counted:
        for i in range(live_feed.BACKLOG + 2):
            feed._share(_message(f"e{i}")["data"])
    assert counted.call_count == 2
    assert queue.get_nowait()[1]["event_id"] == "e2"
    await feed.leave(queue)


@pytest.mark.anyio
async def test_the_feed_comes_back_after_redis_restarts():
    raw = _Raw()
    feed = LiveFeed(raw)
    queue = await feed.join()
    with patch.object(live_feed, "RETRY_SEC", 0.0):
        raw.refuse = 1
        raw.opened[0].inbox.put_nowait(ConnectionError("gone"))
        while len(raw.opened) < 3:
            await asyncio.sleep(0)
        raw.opened[2].inbox.put_nowait({"type": "message", "data": "not json"})
        raw.opened[2].inbox.put_nowait(_message("after"))
        assert (await _next(queue))[1]["event_id"] == "after"
    assert [p.closed for p in raw.opened] == [1, 1, 0]
    await feed.leave(queue)
    assert raw.opened[2].closed == 1


@pytest.mark.anyio
async def test_a_first_subscription_that_fails_is_closed_and_raised():
    raw = _Raw()
    raw.refuse = 1
    with pytest.raises(ConnectionError):
        await LiveFeed(raw).join()
    assert raw.opened[0].closed == 1


class _Store:
    """Counts round trips."""

    def __init__(self, hashes=None, values=None):
        self.hashes, self.values, self.trips = hashes or {}, values or {}, 0

    def pipeline(self):
        store, asked = self, []

        class _Pipe:
            def hgetall(self, key):
                asked.append(key)

            async def execute(self, raise_on_error=True):
                store.trips += 1
                return [store.hashes.get(k, {}) for k in asked]
        return _Pipe()

    async def mget(self, keys):
        self.trips += 1
        return [self.values.get(k) for k in keys]

    async def scan_iter(self, match=None, count=None):
        for key in list(self.values):
            yield key


@pytest.mark.anyio
async def test_moves_for_many_tickers_take_one_round_trip_and_one_bad_read_costs_one_ticker():
    store = _Store(hashes={movers_snapshot_key("NVDA"): {b"day_pct": b"3.5", b"name": b"x", b"vol": b"nan"},
                           movers_snapshot_key("AMD"): ConnectionError("wrong type")})
    moves = await read_movers_snapshots(store, ["NVDA", "AMD", "NVDA", "NONE"])
    assert moves == {"NVDA": {"day_pct": 3.5, "name": "x", "vol": None}, "NONE": {}}
    assert store.trips == 1


@pytest.mark.anyio
async def test_standings_keep_unreadable_apart_from_none_stored():
    store = _Store(values={ticker_stats_key("NVDA"): b'{"sessions": 200}', ticker_stats_key("BAD"): b"{"})
    assert await read_many_ticker_stats(store, ["NVDA", "NEW", "BAD"]) == {"NVDA": {"sessions": 200}, "NEW": {}, "BAD": None}
    assert store.trips == 1
    assert await read_many_ticker_stats(None, ["NVDA"]) == {"NVDA": None}


@pytest.mark.anyio
async def test_the_backtest_list_is_read_in_batches():
    store = _Store(values={f"sentinel:backtest:results:{i}": json.dumps({"id": i, "recent_trades": [1]}) for i in range(250)})

    class _Redis:
        raw = store
    results = await _backtest_results(_Redis(), None)
    assert [r["id"] for r in results] == list(range(250))
    assert "recent_trades" not in results[0]
    assert store.trips == 3
