"""The company-name table (shared/utils/company_table.py) as enrichment holds it: rebuilt hourly from the stored SEC names and market caps."""
from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any, Optional, Tuple

from shared.utils.company_table import CompanyTable, build
from shared.utils.entity_resolution import load_aliases
from shared.utils.market_cap import large_caps
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("enrichment.company_table")

# Off until scripts/company_label_sample.py scores the table at 95% right on 300 labelled live headlines, and finding more than today's readers.
ENABLED = os.getenv("NEWS_COMPANY_TABLE", "0") == "1"
# The table's answer is stored beside today's where the two differ, so only the disagreements need a label. Changes nothing else.
SHADOW = os.getenv("NEWS_COMPANY_SHADOW", "1") == "1"
TTL_SEC = 3600
_held: Tuple[float, Optional[CompanyTable]] = (float("-inf"), None)
_reading = asyncio.Lock()


async def read_table(redis_client: Any) -> Optional[CompanyTable]:
    """The table from what Redis holds now, or None when the SEC names are not there."""
    aliases = await load_aliases(redis_client.raw)
    if not aliases:
        return None
    large = await large_caps(redis_client)
    if large is None:
        # With no size known only names written as registered match, which finds fewer companies and no wrong one.
        dropped("enrichment.company_table_caps", "no market-cap table: shortened names are left out", logger)
    return await asyncio.to_thread(build, aliases, large or set())


async def company_table(redis_client: Any) -> Optional[CompanyTable]:
    """The table, at most an hour old; None while the switch is off or nothing could be read, and the older readers are then used."""
    return await _table(redis_client) if ENABLED else None


async def shadow_table(redis_client: Any) -> Optional[CompanyTable]:
    """The same table for comparison only, while the switch is off."""
    return await _table(redis_client) if SHADOW and not ENABLED else None


async def _table(redis_client: Any) -> Optional[CompanyTable]:
    global _held
    if redis_client is None or getattr(redis_client, "raw", None) is None:
        return None
    async with _reading:
        read_at, table = _held
        if time.monotonic() - read_at > TTL_SEC:
            try:
                table = await read_table(redis_client) or table
            except Exception as exc:
                swallowed("enrichment.company_table", exc, logger)
            _held = (time.monotonic(), table)
        return table


__all__ = ["ENABLED", "SHADOW", "company_table", "read_table", "shadow_table"]
