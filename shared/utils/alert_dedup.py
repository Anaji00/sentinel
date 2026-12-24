"""
shared/utils/alert_dedup.py

One alert per stock, rule family and trading session, unless a later one is more severe.

Rule-matched alerts repeated for as long as their trigger kept arriving: three stored copies of one rule title fired 3
times each in 12 minutes on the same stocks, and a single "Yield Drop" rule fired 1,995 times on 981 stocks in 48 hours
(reports/Divergence alert.md). The key is (entity, rule family, New York session date). A repeat is let through only
when its tier outranks the one already published for that key, so an escalation is never swallowed.

The family is the rule's title with filler words removed and the rest sorted, so copies of one rule that differ in id
(a rule is re-minted when its definition changes) share a key.
"""
from __future__ import annotations

import asyncio
import re
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, List, Optional, Tuple
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
KEY = "sentinel:alert_dedup:{entity}:{family}:{session}"
TTL_SEC = 3 * 86400
TIER_RANK = {"WATCH": 0, "ALERT": 1, "ELEVATED": 2, "INTELLIGENCE": 3, "CRITICAL": 4}
# The longest a repeat waits to learn whether the alert it repeats was stored. A save normally takes milliseconds.
SAVE_WAIT_SEC = 10.0
_saving: Dict[str, List[asyncio.Event]] = {}     # keys whose alert is being stored by this process now
_FILLER = {"and", "to", "the", "of", "on", "a", "an", "for", "in", "with", "leads", "led"}


def rule_family(rule_name: Optional[str]) -> str:
    words = re.findall(r"[a-z0-9]+", (rule_name or "").lower())
    kept = sorted({w for w in words if w not in _FILLER})
    return "_".join(kept)[:80] or "unnamed"


def session_date(when: Optional[datetime]) -> str:
    """The New York calendar date of a moment; a missing or naive time is read as now, UTC."""
    if when is None:
        when = datetime.now(timezone.utc)
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return when.astimezone(NY).date().isoformat()


def tier_rank(tier: Any) -> int:
    name = getattr(tier, "value", tier)
    return TIER_RANK.get(str(name).upper(), 0)


def dedup_key(entity_id: Optional[str], rule_name: Optional[str], when: Optional[datetime]) -> str:
    return KEY.format(entity=str(entity_id or "UNKNOWN").upper(), family=rule_family(rule_name), session=session_date(when))


def outranks(previous_rank: Optional[int], new_rank: int) -> bool:
    """True when nothing was published for the key, or the new alert is strictly more severe."""
    return previous_rank is None or new_rank > previous_rank


async def claim(raw_redis: Any, entity_id: Optional[str], rule_name: Optional[str], when: Optional[datetime],
                tier: Any) -> Tuple[bool, Optional[int]]:
    """(publish it?, the rank this claim replaced), so a claim whose alert is never stored can be undone with `release`.
    A store failure raises; the caller counts it and lets the alert through."""
    key = dedup_key(entity_id, rule_name, when)
    rank = tier_rank(tier)
    if await raw_redis.set(key, str(rank), nx=True, ex=TTL_SEC):
        return True, None
    prev = await raw_redis.get(key)
    try:
        prev_rank = int(prev.decode() if isinstance(prev, bytes) else prev)
    except (TypeError, ValueError):
        prev_rank = None
    if outranks(prev_rank, rank):
        await raw_redis.set(key, str(rank), ex=TTL_SEC)
        return True, prev_rank
    return False, prev_rank


@contextmanager
def saving(entity_id: Optional[str], rule_name: Optional[str], when: Optional[datetime]) -> Iterator[None]:
    """Around storing a claimed alert, and releasing it if that failed: `claim_after_saves` waits for the end of this block."""
    key, done = dedup_key(entity_id, rule_name, when), asyncio.Event()
    _saving.setdefault(key, []).append(done)
    try:
        yield
    finally:
        done.set()
        _saving[key].remove(done)
        if not _saving[key]:
            del _saving[key]


async def claim_after_saves(raw_redis: Any, entity_id: Optional[str], rule_name: Optional[str], when: Optional[datetime],
                            tier: Any, wait_sec: float = SAVE_WAIT_SEC) -> Tuple[bool, Optional[int]]:
    """`claim`, but not refused as a repeat of an alert that is still being stored: when that save failed, neither was sent. The events
    of a batch run side by side in one process, so the save it waits for is always this process's own."""
    key, deadline = dedup_key(entity_id, rule_name, when), asyncio.get_running_loop().time() + wait_sec
    while True:
        held, previous = await claim(raw_redis, entity_id, rule_name, when, tier)
        saves, left = _saving.get(key), deadline - asyncio.get_running_loop().time()
        if held or not saves or left <= 0:
            return held, previous
        try:
            await asyncio.wait_for(saves[0].wait(), left)
        except asyncio.TimeoutError:
            return held, previous


async def admit(raw_redis: Any, entity_id: Optional[str], rule_name: Optional[str], when: Optional[datetime], tier: Any) -> bool:
    """Record the alert and say whether to publish it."""
    return (await claim(raw_redis, entity_id, rule_name, when, tier))[0]


async def release(raw_redis: Any, entity_id: Optional[str], rule_name: Optional[str], when: Optional[datetime], tier: Any,
                  previous_rank: Optional[int]) -> None:
    """Undo a claim whose alert was not stored: the session's later alerts for the stock were otherwise refused as repeats of an alert
    nobody received (24 Dec 2026). A more severe claim made since then is left alone."""
    key = dedup_key(entity_id, rule_name, when)
    held = await raw_redis.get(key)
    if held is None or (held.decode() if isinstance(held, bytes) else str(held)) != str(tier_rank(tier)):
        return
    if previous_rank is None:
        await raw_redis.delete(key)
    else:
        await raw_redis.set(key, str(previous_rank), ex=TTL_SEC)


__all__ = ["admit", "claim", "claim_after_saves", "dedup_key", "outranks", "release", "rule_family", "saving", "session_date", "tier_rank"]
