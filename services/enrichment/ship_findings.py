"""Counts what the ship detectors find, and why a finding says nothing about the ship (shared/utils/ship_detectors.py)."""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Optional

from shared.utils import ship_detectors as sd
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("enrichment.ship_findings")


async def count_finding(redis_client: Any, detector: str, reason: Optional[str]) -> None:
    """One finding of a ship detector, and why it says nothing about the ship (shared/utils/ship_detectors.py)."""
    key = sd.COUNTS_KEY.format(detector=detector, day=datetime.now(timezone.utc).date().isoformat())
    raw = getattr(redis_client, "raw", redis_client)
    try:
        await raw.hincrby(key, reason or sd.KEPT, 1)
        await raw.expire(key, sd.COUNTS_TTL_SEC)
    except Exception as exc:
        swallowed("enrichment.ship_detectors.count", exc, logger, detail=detector)
