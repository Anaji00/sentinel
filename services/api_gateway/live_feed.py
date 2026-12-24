"""One Redis subscription for every open live feed (24 Dec 2026). Each socket held its own, so a hundred viewers took a hundred connections
from the pool that the rate limits and flags use, and each message was decoded once for every viewer.

The subscription opens with the first viewer and closes with the last. A viewer that falls behind loses its oldest messages, counted: the
feed shows what is happening now."""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Dict, Optional, Set, Tuple
from weakref import WeakKeyDictionary

from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("api-gateway.live_feed")

CHANNEL = "sentinel:events:live"
POLL_SEC = 4.0
BACKLOG = 200                   # messages one viewer may lag behind
RETRY_SEC = 2.0

LiveItem = Tuple[float, Dict[str, Any]]


class LiveFeed:
    def __init__(self, raw: Any):
        # Only the bound method is kept: a reference to the client would keep it in _feeds for ever.
        self._pubsub = raw.pubsub
        self._viewers: Set["asyncio.Queue[LiveItem]"] = set()
        self._reader: Optional["asyncio.Task[None]"] = None
        self._lock = asyncio.Lock()

    @property
    def viewers(self) -> int:
        return len(self._viewers)

    async def join(self) -> "asyncio.Queue[LiveItem]":
        """A queue that fills from now on. Raises when the first subscription cannot be opened, so the browser retries."""
        async with self._lock:
            if self._reader is None or self._reader.done():
                pubsub = self._pubsub()
                try:
                    await pubsub.subscribe(CHANNEL)
                except BaseException:
                    await self._close(pubsub)
                    raise
                self._reader = asyncio.create_task(self._read(pubsub), name="live-feed-reader")
            queue: "asyncio.Queue[LiveItem]" = asyncio.Queue(maxsize=BACKLOG)
            self._viewers.add(queue)
            return queue

    async def leave(self, queue: "asyncio.Queue[LiveItem]") -> None:
        async with self._lock:
            self._viewers.discard(queue)
            if self._viewers or self._reader is None:
                return
            reader, self._reader = self._reader, None
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

    async def _read(self, pubsub: Any) -> None:
        try:
            while True:
                try:
                    # The timeout belongs to get_message itself. redis-py 5 defaults it to 0.0, which returns at once and spun a core.
                    message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=POLL_SEC)
                except Exception as exc:
                    swallowed("api_gateway.live_feed.read", exc, logger)
                    await self._close(pubsub)
                    pubsub = await self._reopen()
                    continue
                if message and message["type"] == "message":
                    self._share(message["data"])
        finally:
            await self._close(pubsub)

    async def _reopen(self) -> Any:
        while True:
            await asyncio.sleep(RETRY_SEC)
            pubsub = self._pubsub()
            try:
                await pubsub.subscribe(CHANNEL)
                return pubsub
            except Exception as exc:
                swallowed("api_gateway.live_feed.reopen", exc, logger)
                await self._close(pubsub)

    def _share(self, data: Any) -> None:
        try:
            event = json.loads(data)
            score = float(event.get("anomaly_score", 0.0) or 0.0)
        except Exception as exc:
            swallowed("api_gateway.routes.events.live_feed.decode", exc, logger)
            return
        for queue in self._viewers:
            if queue.full():
                queue.get_nowait()
                dropped("api_gateway.live_feed.slow_viewer", "a viewer fell behind and lost its oldest message", logger)
            queue.put_nowait((score, event))

    @staticmethod
    async def _close(pubsub: Any) -> None:
        try:
            await pubsub.unsubscribe(CHANNEL)
            await pubsub.close()
        except Exception as exc:
            swallowed("api_gateway.live_feed.close", exc, logger)


_feeds: "WeakKeyDictionary[Any, LiveFeed]" = WeakKeyDictionary()


def feed_for(raw: Any) -> LiveFeed:
    """The gateway's one feed on this Redis client."""
    feed = _feeds.get(raw)
    if feed is None:
        feed = _feeds[raw] = LiveFeed(raw)
    return feed


__all__ = ["BACKLOG", "CHANNEL", "LiveFeed", "LiveItem", "feed_for"]
