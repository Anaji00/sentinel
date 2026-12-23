"""One failed event of an enrichment batch, kept together with the raw event it came from.

A batch enricher returned the bare exception, so the dead letter could name only the ids of the whole batch. Its offset was committed all the
same and the failed event was lost for good (review of 23 Dec 2026)."""
from __future__ import annotations

import asyncio
from typing import Any, Awaitable, List, Sequence, Tuple

from shared.models import RawEvent


class ItemFailure(Exception):
    """`raw` could not be enriched. The text keeps the cause's type: the dead-letter worker tells a temporary failure by it."""

    def __init__(self, raw: RawEvent, cause: BaseException):
        super().__init__(f"{type(cause).__name__}: {cause}")
        self.raw = raw
        self.__cause__ = cause


async def gather_items(items: Sequence[Tuple[RawEvent, Awaitable[Any]]]) -> List[Any]:
    """Awaits every item's work together, in order. One that raises gives an ItemFailure in its place and does not stop the others."""
    results = await asyncio.gather(*(work for _, work in items), return_exceptions=True)
    return [ItemFailure(raw, res) if isinstance(res, Exception) else res for (raw, _), res in zip(items, results)]
