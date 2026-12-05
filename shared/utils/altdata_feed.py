"""
shared/utils/altdata_feed.py

One attempt at one alternative-data feed, its outcome written to altdata_fetch_log either way: a failure is never recorded as a success.
"""
from __future__ import annotations

import logging
from datetime import date, datetime, timezone
from typing import Any, Awaitable, Callable, Optional, Sequence, Tuple

from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("collector.macro.alt_data")

LOG_INSERT = "INSERT INTO altdata_fetch_log (feed, ok, rows_new, newest_obs, detail) VALUES ($1, $2, $3, $4, $5)"

# (rows added, newest observation, a short note)
Sync = Callable[[Any, Any, date], Awaitable[Tuple[int, Optional[date], str]]]


def redact(text: str, secrets: Sequence[str]) -> str:
    """An HTTP client's error can quote the whole address, key included."""
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    return text


async def run_feed(feed: str, sync: Sync, session: Any, db: Any, today: Optional[date] = None, secrets: Sequence[str] = ()) -> bool:
    today = today or datetime.now(timezone.utc).date()
    try:
        added, newest, detail = await sync(session, db, today)
    except Exception as e:
        message = redact(f"{type(e).__name__}: {e}", secrets)[:500]
        swallowed(f"collector_macro.alt_data.{feed}", RuntimeError(message), logger)
        logger.warning("Alternative data %s failed: %s", feed, message[:300])
        await db.execute(LOG_INSERT, feed, False, 0, None, message)
        return False
    await db.execute(LOG_INSERT, feed, True, added, newest, redact(detail, secrets))
    if added:
        logger.info("Alternative data %s: %s new rows, newest observation %s", feed, added, newest)
    return True


__all__ = ["LOG_INSERT", "Sync", "redact", "run_feed"]
