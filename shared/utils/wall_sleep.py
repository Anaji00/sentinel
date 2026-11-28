"""Wait until a wall-clock time on a host that sleeps. Pure: the clock and the sleep are passed in.

A timer inside a container stands still while the laptop sleeps (26 Nov 2026: the guest clock advanced 13.6 h in 80.4 real hours), so
one sleep for the whole stretch to a time of day wakes late by every hour the host was suspended. This sleeps in short steps and reads
the wall clock after each one.
"""
from __future__ import annotations

from datetime import datetime
from typing import Awaitable, Callable, Optional

STEP_SEC = 300.0
JUMP_SEC = 600.0     # wall time beyond the step that was asked for, above which the host is taken to have been suspended


async def sleep_until(target: datetime, now: Callable[[], datetime], sleep: Callable[[float], Awaitable[object]],
                      on_jump: Optional[Callable[[], Awaitable[bool]]] = None, step: float = STEP_SEC,
                      jump: float = JUMP_SEC) -> bool:
    """False once the wall clock reaches `target`; True when, after a jump short of it, `on_jump` says not to wait any longer."""
    while True:
        before = now()
        if before >= target:
            return False
        chunk = min(step, (target - before).total_seconds())
        await sleep(chunk)
        after = now()
        if on_jump is not None and after < target and (after - before).total_seconds() - chunk > jump and await on_jump():
            return True


__all__ = ["JUMP_SEC", "STEP_SEC", "sleep_until"]
