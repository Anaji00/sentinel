"""
shared/utils/tracker_watch.py

Whether the public ship tracker still sends about as many ships as it did. Since 1 January 2027 it is the only source of ship names in the Gulf and
the Red Sea, and a tracker that stopped or shrank looked like an emptier sea: only a routine log line said how many it listed.

Each of its two lists is judged on its own, by ships it placed within the last three hours, so a list that answers with old positions counts as
empty. Daily counts for the Gulf ran from 2,490 to 5,541 in December 2026, with no fault known, so only a count well below half the
usual one means anything. collector-ships writes the record; the API reads it. Nothing else does: no alert, score or dark-ship check.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from statistics import median
from typing import Any, Dict, List, Mapping, Optional, Tuple

from pydantic import BaseModel

from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("sentinel.tracker_watch")

RECORD_KEY = "sentinel:ships:tracker_watch"                 # no expiry: a tracker dead for a month must still read as dead
GULF, RED_SEA = "the Gulf", "the Red Sea"
# Which list each satellite area's ships come from (shared/utils/ship_areas.py). The others have no tracker.
LIST_OF_AREA: Dict[str, str] = {"hormuz": GULF, "fujairah": GULF, "kharg": GULF, "bab_el_mandeb": RED_SEA, "suez": RED_SEA}
FRESH_SEC = 3 * 3600.0
LOW_SHARE, BACK_SHARE = 0.4, 0.5
LOW_FOR_SEC = 2 * 3600.0                                    # one bad answer is no warning
USUAL_DAYS = 7
MIN_COUNTS = 48                                             # a day of half-hourly looks; before that only an empty list is called low
NOT_LOOKED_SEC = 3 * 3600.0


class ListState(BaseModel):
    counts: List[Tuple[float, int]] = []                    # (when, ships) at looks that were not low
    now: int = 0
    low_since: Optional[float] = None                       # first look of the present low run
    usual: Optional[int] = None                             # held still during a low run, so a shrunken list never becomes the usual one


class TrackerRecord(BaseModel):
    looked_at: float
    lists: Dict[str, ListState] = {}


class LowList(BaseModel):
    """A list to warn about. `usual` is None when it was never counted for long enough."""
    area: str
    ships: int
    usual: Optional[int]
    since: datetime
    looked: bool = True                                     # False: nobody has asked the tracker for hours, so `ships` says nothing


def is_low(state: ListState, now: float) -> bool:
    return state.low_since is not None and now - state.low_since >= LOW_FOR_SEC


def look(old: Optional[TrackerRecord], ships: Mapping[str, int], now: float) -> TrackerRecord:
    """The record after one look at the lists. An unanswered request is 0 ships."""
    out: Dict[str, ListState] = {}
    for name, n in ships.items():
        was = old.lists.get(name, ListState()) if old else ListState()
        counts = [(at, c) for at, c in was.counts if now - at <= USUAL_DAYS * 86400]
        usual = was.usual if was.low_since is not None else int(median(c for _, c in counts)) if len(counts) >= MIN_COUNTS else None
        # Once warned of, a list has to come back further than it fell, so that it does not flicker on the line.
        line = (BACK_SHARE if is_low(was, now) else LOW_SHARE) * (usual or 0)
        if n == 0 or n < line:
            out[name] = ListState(counts=was.counts, now=n, low_since=was.low_since if was.low_since is not None else now, usual=usual)
        else:
            out[name] = ListState(counts=counts + [(now, n)], now=n, usual=usual)
    return TrackerRecord(looked_at=now, lists=out)


def low_lists(record: TrackerRecord, now: float) -> List[LowList]:
    """The lists to warn about. When nobody has looked for hours, that is all of them: what is stored no longer says anything about now."""
    if now - record.looked_at > NOT_LOOKED_SEC:
        return [LowList(area=name, ships=0, usual=s.usual, since=datetime.fromtimestamp(record.looked_at, tz=timezone.utc), looked=False)
                for name, s in record.lists.items()]
    return [LowList(area=name, ships=s.now, usual=s.usual, since=datetime.fromtimestamp(s.low_since or now, tz=timezone.utc))
            for name, s in record.lists.items() if is_low(s, now)]


def changes(old: Optional[TrackerRecord], new: TrackerRecord) -> Tuple[List[str], List[str]]:
    """(lists that became low with this look, lists that are back)."""
    before = {n for n, s in old.lists.items() if is_low(s, old.looked_at)} if old else set()
    after = {n for n, s in new.lists.items() if is_low(s, new.looked_at)}
    return sorted(after - before), sorted(before - after)


def words(low: LowList) -> str:
    """"the Gulf: 310 ships, usually about 1,980"."""
    if not low.looked:
        return f"{low.area}: not read since {low.since:%H:%M} UTC on {low.since.day} {low.since:%b}"
    return f"{low.area}: {f'{low.ships:,}' if low.ships else 'no'} ships" + (f", usually about {low.usual:,}" if low.usual else "")


async def _read(redis_client: Any) -> Optional[TrackerRecord]:
    blob = await getattr(redis_client, "raw", redis_client).get(RECORD_KEY)
    return TrackerRecord.model_validate_json(blob) if blob else None


async def watch(redis_client: Any, ships: Mapping[str, int], now: Optional[float] = None) -> None:
    """Store one look, and say once when a list becomes low and once when it is back."""
    now = time.time() if now is None else now
    raw = getattr(redis_client, "raw", redis_client)
    try:
        try:
            old = await _read(raw)
        except ValueError as exc:                           # a record that cannot be read would otherwise stop the watch for good
            swallowed("shared.tracker_watch.record", exc, logger)
            old = None
        new = look(old, ships, now)
        await raw.set(RECORD_KEY, new.model_dump_json())
    except Exception as exc:
        swallowed("shared.tracker_watch.watch", exc, logger)
        return
    gone, back = changes(old, new)
    for low in low_lists(new, now):
        if low.area in gone:
            logger.warning("The ship tracker has far fewer ships than usual in %s. That is not an emptier sea.", words(low))
    for name in back:
        logger.warning("The ship tracker is back to its usual number of ships in %s: %d.", name, new.lists[name].now)


async def switched_off(redis_client: Any) -> None:
    """A tracker that is meant to be off is not missing."""
    try:
        await getattr(redis_client, "raw", redis_client).delete(RECORD_KEY)
    except Exception as exc:
        swallowed("shared.tracker_watch.switched_off", exc, logger)


async def read_low(redis_client: Any) -> Optional[List[LowList]]:
    """What a page should warn of. None when that is not known, or the tracker is off: neither is "all is well"."""
    if redis_client is None:
        return None
    try:
        record = await _read(redis_client)
    except Exception as exc:
        swallowed("shared.tracker_watch.read", exc, logger)
        return None
    return None if record is None else low_lists(record, time.time())


__all__ = ["GULF", "LIST_OF_AREA", "ListState", "LowList", "RECORD_KEY", "RED_SEA", "TrackerRecord", "changes", "is_low", "look", "low_lists",
           "read_low", "switched_off", "watch", "words"]
