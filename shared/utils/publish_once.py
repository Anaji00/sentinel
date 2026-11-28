"""Publish first, mark seen only once the broker has taken the message (at-least-once delivery for primary sources).

Two collectors marked a filing as seen and then published it, so a failed publish lost the filing for the whole life of the key (30 days for company
filings, 7 for Form 4). Rules here:

  * a failed send is counted and the key stays unmarked, so the next pass tries again; it is never parked, because the usual cause is the broker;
  * a record that cannot be built is counted and parked after MAX_BUILD_ATTEMPTS, so one bad record cannot be retried for ever;
  * a key being sent is claimed in this process, so two pollers sharing one seen-list cannot both publish it while the send is in flight.

A crash between the send and the mark can publish a filing twice. That is the chosen side of the trade: a duplicate is visible, a lost filing is not.
"""
from __future__ import annotations

import logging
from typing import Any, Awaitable, Callable, Dict, Optional, Set

from shared.utils.quiet_failures import dropped, swallowed

MAX_BUILD_ATTEMPTS = 5
_MAX_TRACKED = 5000


class PublishLedger:
    """In-process state for one family of keys: sends in flight, send failures awaiting a retry, and build attempts."""

    def __init__(self, max_build_attempts: int = MAX_BUILD_ATTEMPTS) -> None:
        self.max_build_attempts = max_build_attempts
        self.in_flight: Set[str] = set()
        self.pending: Set[str] = set()                  # sends that failed and have not yet succeeded
        self._build_attempts: Dict[str, int] = {}

    def build_failed(self, key: str, site: str, exc: BaseException, logger: Optional[logging.Logger] = None) -> bool:
        """Counts a record that could not be built. True when it has used its attempts and the caller should mark it seen."""
        swallowed(site, exc, logger, detail=key)
        if len(self._build_attempts) >= _MAX_TRACKED:
            self._build_attempts.clear()
        n = self._build_attempts.get(key, 0) + 1
        self._build_attempts[key] = n
        if n < self.max_build_attempts:
            return False
        self._build_attempts.pop(key, None)
        dropped(site + ".parked", f"a record failed to build {n} times and was set aside", logger, detail=key)
        return True

    async def publish(self, key: str, send: Callable[[], Awaitable[Any]], is_seen: Callable[[], Awaitable[bool]],
                      mark_seen: Callable[[], Awaitable[Any]], site: str, logger: Optional[logging.Logger] = None) -> bool:
        """True when this call published `key` and marked it. False when it was already seen, is being sent by another task, or the send failed."""
        if key in self.in_flight:
            return False
        self.in_flight.add(key)
        try:
            if await is_seen():                         # another task may have finished between the caller's check and this claim
                self.pending.discard(key)
                return False
            try:
                await send()
            except Exception as exc:
                swallowed(site, exc, logger, detail=key)
                if len(self.pending) >= _MAX_TRACKED:
                    self.pending.clear()
                self.pending.add(key)
                return False
            await mark_seen()
            self.pending.discard(key)
            self._build_attempts.pop(key, None)
            return True
        finally:
            self.in_flight.discard(key)


__all__ = ["MAX_BUILD_ATTEMPTS", "PublishLedger"]
