"""Read-only repro for the factor engine's nightly timer: one relative sleep to 22:00 is late by however long the guest clock stood still.

Pure (a fake clock; no database, Redis or network).  Run from the repository root:  python scripts/review_repro_sleep_clock.py
"""
import asyncio
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class Clock:
    """wall() moves with every sleep; the host suspends once for `suspend_h` hours during the first sleep, which the sleeper's timer does not see."""

    def __init__(self, start: datetime, suspend_h: float) -> None:
        self.now, self.pending = start, timedelta(hours=suspend_h)

    async def sleep(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds) + self.pending
        self.pending = timedelta(0)


async def main() -> None:
    start = datetime(2026, 11, 23, 2, 0, tzinfo=timezone.utc)
    target = datetime(2026, 11, 23, 22, 0, tzinfo=timezone.utc)
    suspend_h = 11.4                                                 # the 23 Nov gap in the factor-model log

    one = Clock(start, suspend_h)                                    # what run() does today: one sleep, computed once
    await one.sleep((target - start).total_seconds())
    print("single relative sleep: woke", one.now.isoformat(), "late by", one.now - target)

    polled = Clock(start, suspend_h)                                 # proposed: short sleeps, wall clock compared each time
    while polled.now < target:
        await polled.sleep(min(300.0, (target - polled.now).total_seconds()))
    print("5-minute wall-clock poll: woke", polled.now.isoformat(), "late by", polled.now - target)


if __name__ == "__main__":
    asyncio.run(main())
