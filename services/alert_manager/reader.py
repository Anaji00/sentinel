"""The one model call the alert manager makes: a checked reading of a higher-tier alert that is about to be sent.

Trigger: an ELEVATED, INTELLIGENCE or CRITICAL alert that passed the send-side dedupe and hourly limit (about 5 to 46 a day in the eight days
to 5 December 2026), no older than an hour. Cap: DAILY_CAP calls a day. Admission: a hosted model with a quarter of its quota left spare; never
a local one, never a second try. Consumer: the outgoing message, and metrics_summary.plain_read on the stored alert for the dashboard.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from shared.models import AlertTier, CorrelationCluster
from shared.utils import alert_read as ar
from shared.utils import hosted_llm
from shared.utils.asset_universe import ASSET_META_KEY
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("alert-manager.reader")

TIERS = (AlertTier.ELEVATED, AlertTier.INTELLIGENCE, AlertTier.CRITICAL)
MODEL_ENV, DEFAULT_MODEL = "ALERT_READ_MODEL", "groq/openai/gpt-oss-120b"
CAP_ENV, DAILY_CAP = "ALERT_READ_DAILY_CAP", 40
CALLS_KEY = "sentinel:alerts:read_calls:{day}"
QUOTA_LEFT_FOR_OTHERS = 0.25
TIMEOUT_SEC, MAX_TOKENS, MAX_AGE_SEC = 20.0, 900, 3600
_SAVE_SQL = "UPDATE correlations SET metrics_summary = coalesce(metrics_summary, '{}'::jsonb) || $2::jsonb WHERE correlation_id = $1::uuid"


async def _subject(ticker: str, raw: Any) -> str:
    """"CBRS (Cerebras ...)" from the cached asset list, so a headline using the full name is read as the same stock; the ticker alone without it."""
    if not ticker:
        return ""
    try:
        row = json.loads(await raw.get(ASSET_META_KEY) or "{}").get(ticker.upper())
    except Exception as e:
        swallowed("alert_manager.reader.name", e, logger)
        return ticker
    return f"{ticker} ({row[3]})" if row and len(row) > 3 and row[3] else ticker


async def add_reading(cluster: CorrelationCluster, session: Any, db: Any, raw: Any, now: Optional[datetime] = None) -> Optional[Dict[str, str]]:
    """The reading, put on the cluster and its stored row; None when the alert goes out without one (counted, never raised)."""
    if cluster.alert_tier not in TIERS:
        return None
    now = now or datetime.now(timezone.utc)
    at = cluster.detected_at if cluster.detected_at.tzinfo else cluster.detected_at.replace(tzinfo=timezone.utc)
    if (now - at).total_seconds() > MAX_AGE_SEC:
        dropped("alert_manager.reader.old", "an alert past an hour old is not read", logger)
        return None
    try:
        items = ar.facts(cluster.summary_headline or cluster.rule_name, cluster.description, cluster.supporting_headlines or [])
        if len(items) < 2:
            dropped("alert_manager.reader.nothing_to_read", "the alert holds fewer than two lines", logger)
            return None
        model = os.getenv(MODEL_ENV, DEFAULT_MODEL)
        if not hosted_llm.is_hosted(model):
            dropped("alert_manager.reader.not_hosted", f"{model} is not a hosted model", logger)
            return None
        if not await hosted_llm.has_capacity(raw, model, tokens=1800, reserve=QUOTA_LEFT_FOR_OTHERS):
            dropped("alert_manager.reader.no_spare_quota", "left for the other writers", logger)
            return None
        key = CALLS_KEY.format(day=now.date().isoformat())
        used = int(await raw.incr(key))
        await raw.expire(key, 2 * 86400)
        if used > int(os.getenv(CAP_ENV, str(DAILY_CAP))):
            dropped("alert_manager.reader.daily_cap", "today's readings are used up", logger)
            return None
        got = await asyncio.wait_for(
            hosted_llm.complete(session, raw, model, ar.prompt(items, await _subject(cluster.primary_entity_id or "", raw)), 0.2, ar.Read.model_json_schema(), MAX_TOKENS, system=ar.SYSTEM,
                                site="alert_reader"), TIMEOUT_SEC)
        if got is None:
            dropped("alert_manager.reader.no_answer", "no hosted step answered", logger)
            return None
        read, why = ar.checked(got[0], items)
        if read is None:
            dropped("alert_manager.reader.refused", f"reading refused: {why}", logger)
            return None
        reading = {"what": read.what, "matters": read.matters, "check": read.check, "model": got[1]}
    except Exception as e:                                       # an overload or a bad reply: the alert goes out as it was
        swallowed("alert_manager.reader.call", e, logger)
        return None
    cluster.metrics_summary = {**(cluster.metrics_summary or {}), ar.METRIC_KEY: reading}
    try:
        await db.execute(_SAVE_SQL, cluster.correlation_id, {ar.METRIC_KEY: reading})      # an object: the pool's codec encodes it
    except Exception as e:
        swallowed("alert_manager.reader.save", e, logger)
    return reading


__all__ = ["DAILY_CAP", "TIERS", "add_reading"]
