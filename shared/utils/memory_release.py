"""
shared/utils/memory_release.py

Gives memory a service has finished with back to the machine.

After a large read (a study, a day's closes, a backfill page) Python frees the objects, but the C library keeps the space for this process in case
it is wanted again. A job that peaked at 400 MB went on holding 397 MB after its data was gone, and 134 MB once malloc_trim had been called
(31 Dec 2026, a made-up job of the same shape). Limiting the number of arenas made no difference to that job.

malloc_trim changes no data. On a 1 GB heap it took 0.1 s and held up another thread for 15 ms.
"""

import ctypes
import logging
import os
import sys
import threading
import time
from typing import Optional

from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("shared.memory_release")

DEFAULT_MINUTES = 10.0
REPORT_FROM_MB = 20           # a smaller release is not worth a log line
# The trader is left as it is: it holds little, and nothing about it changes without the owner's approval.
LEFT_ALONE = frozenset({"auto-trader"})

_last: Optional[float] = None
_running = threading.Lock()


def interval_seconds() -> float:
    """MEMORY_TRIM_MINUTES, 0 for never. Anything unreadable means the default."""
    try:
        return max(0.0, float(os.getenv("MEMORY_TRIM_MINUTES") or DEFAULT_MINUTES)) * 60.0
    except ValueError:
        return DEFAULT_MINUTES * 60.0


def resident_mb() -> int:
    with open("/proc/self/status", encoding="ascii", errors="replace") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) // 1024
    return 0


def release(component: str) -> int:
    """Hands freed memory back now. Returns the MB given back, 0 where the C library has no such call."""
    if not _running.acquire(blocking=False):
        return 0
    try:
        trim = getattr(ctypes.CDLL(None), "malloc_trim", None)
        if trim is None:
            return 0
        before, start = resident_mb(), time.monotonic()
        trim(0)                                   # ctypes lets the other threads run meanwhile
        after = resident_mb()
        if before - after >= REPORT_FROM_MB:
            logger.info("%s gave back %d MB it had finished with (%d to %d MB, %.2f s)", component, before - after, before, after,
                        time.monotonic() - start)
        return max(0, before - after)
    except Exception as e:
        swallowed("utils.memory_release", e, logger, detail=component)
        return 0
    finally:
        _running.release()


def release_if_due(component: str) -> bool:
    """Called on every heartbeat. At most once an interval, in a thread of its own, so a slow release can never hold up the beat."""
    global _last
    every = interval_seconds()
    if every <= 0 or component in LEFT_ALONE or not sys.platform.startswith("linux"):
        return False
    now = time.monotonic()
    if _last is None:
        _last = now                               # nothing to give back at the start
        return False
    if now - _last < every:
        return False
    _last = now
    threading.Thread(target=release, args=(component,), name="memory-release", daemon=True).start()
    return True
