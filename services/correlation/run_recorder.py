"""Records how correlation's runs end and how large its in-process caches are (shared/utils/run_record.py). Counts only; changes no limit."""
from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Callable, Coroutine, Mapping, Optional

from shared.utils.quiet_failures import swallowed
from shared.utils.run_record import RunRecord, container_sizes, describe_previous, read_memory
from shared.utils.tasks import safe_create_task

logger = logging.getLogger("correlation.run_record")

SAMPLE_SEC = 30
SIZES_SEC = 900
KEEP_EXITS = 50
RECORD_TTL_SEC = 30 * 86400
EXITS_TTL_SEC = 90 * 86400

_roots: Optional[Callable[[], Mapping[str, Any]]] = None


def watch(roots: Callable[[], Mapping[str, Any]]) -> None:
    """The service names the objects whose container sizes are logged."""
    global _roots
    _roots = roots


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class RunRecorder:
    def __init__(self, redis: Any, service: str) -> None:
        self._redis = getattr(redis, "raw", redis)
        self.key = f"sentinel:run:{service}"
        self.exits_key = f"sentinel:exits:{service}"
        self.record = RunRecord(started=_now(), sampled=_now())

    async def begin(self) -> None:
        """Reports and files the previous run, then records this one."""
        try:
            raw = await self._redis.get(self.key)
            if raw:
                line = describe_previous(RunRecord.model_validate_json(raw))
                logger.warning("Previous run: %s", line)
                await self._redis.lpush(self.exits_key, line)
                await self._redis.ltrim(self.exits_key, 0, KEEP_EXITS - 1)
                await self._redis.expire(self.exits_key, EXITS_TTL_SEC)
            else:
                logger.info("No record of a previous run")
        except Exception as exc:
            swallowed("correlation.run_record.previous", exc, logger)
        await self.sample()

    async def sample(self) -> None:
        self.record.sampled, self.record.memory = _now(), read_memory()
        try:
            await self._redis.set(self.key, self.record.model_dump_json(), ex=RECORD_TTL_SEC)
        except Exception as exc:
            swallowed("correlation.run_record.write", exc, logger)

    async def end(self, how: str) -> None:
        self.record.ended = how
        logger.info("Run ending: %s", how)
        await self.sample()

    def log_sizes(self) -> None:
        # On the event loop on purpose: these containers are changed there, and only their lengths are read.
        if _roots is None:
            return
        try:
            m = read_memory()
            logger.info("Memory %s of %s bytes; largest containers: %s", m.current, m.limit, container_sizes(_roots()))
        except Exception as exc:
            swallowed("correlation.run_record.sizes", exc, logger)

    async def run_forever(self) -> None:
        due = time.monotonic() + 120          # a first reading soon after start, then every quarter hour
        while True:
            await asyncio.sleep(SAMPLE_SEC)
            await self.sample()
            if time.monotonic() >= due:
                self.log_sizes()
                due = time.monotonic() + SIZES_SEC


async def recorded(service: str, main: Coroutine[Any, Any, None], redis_factory: Callable[[], Coroutine[Any, Any, Any]]) -> None:
    """Runs `main`, recording how it ends. A failure of the recording never stops the service."""
    try:
        recorder = RunRecorder(await redis_factory(), service)
        await recorder.begin()
    except Exception as exc:
        swallowed("correlation.run_record.start", exc, logger)
        await main
        return
    sampler = safe_create_task(recorder.run_forever(), name="run-recorder")
    how = "ended: main returned (a requested stop)"
    try:
        await main
    except asyncio.CancelledError:
        how = "ended: cancelled (a requested stop)"
        raise
    except BaseException as exc:
        how = f"ended: crashed with {type(exc).__name__}: {str(exc)[:300]}"
        raise
    finally:
        sampler.cancel()
        recorder.log_sizes()
        await recorder.end(how)
