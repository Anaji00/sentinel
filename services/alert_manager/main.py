"""
services/alert-manager/main.py

ALERT MANAGER
=============
Consumes correlations, generated scenarios, and intelligence briefs.
Delivers Tier 2+ alerts via Telegram and optional webhook.
Deduplication: same entity won't alert twice for the same rule/brief within 6 hours.
Rate limiting: per-rule rate limit of 10 Telegram messages per hour.
"""

import asyncio
import logging
import os
from datetime import datetime, timezone
import sys
import time
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

import aiohttp
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.kafka import SentinelConsumer, Topics
from shared.models import CorrelationCluster, AlertTier, Scenario
from shared.db import get_timescale, get_redis
from shared.utils.heartbeat import start_heartbeat_task

from services.alert_manager.formatters.telegram import format_correlation, format_scenario, format_intel_brief
from services.alert_manager.formatters.webhook import format_generic, format_scenario_generic
from services.alert_manager import notifications_job
from services.alert_manager.reader import add_reading, read_locally
from shared.utils import alert_dedup, breaking_news, switches
from shared.utils import brief_messages as bm
from shared.utils.alert_record_reader import AlertRecords
from shared.utils.alert_wording import shown
from shared.utils.stock_trades import on_stock_trades
from shared.utils.tasks import safe_create_task
from shared.utils.logging import setup_sentinel_logging

# Credential redaction rides on the shared handler.
#
# This called logging.basicConfig(), which installs a plain StreamHandler
# with no RedactingFilter -- so any credential appearing in an exception
# message reached stdout in clear. asyncpg and aioredis raise connection
# errors whose text embeds the full DSN, password included, and this
# service connects to both.
logger = setup_sentinel_logging("alert-manager", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID   = os.getenv("TELEGRAM_CHAT_ID")
TELEGRAM_API       = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"
WEBHOOK_URL        = os.getenv("ALERT_WEBHOOK_URL")

from shared.utils.quiet_failures import dropped, swallowed  # noqa: E402

# Where alerts live inside the platform, independent of outbound delivery.
ALERT_LOG_KEY = "sentinel:alerts:recent"
ALERT_UNDELIVERED_KEY = "sentinel:alerts:undelivered"
ALERT_LOG_MAX = 500
# Under BRIEFS_BEST_FIRST: the titles of briefs and breaking news sent in the last 24 hours, scored by time.
STORIES_TOLD_KEY = "sentinel:alerts:stories_told"
ALERT_LOG_TTL_SEC = 7 * 86400

DEDUP_TTL         = 21600   # 6 hours
STOCK_DAY_TTL     = 86400
RATE_LIMIT_WINDOW = 3600    # 1 hour
RATE_LIMIT_MAX    = 10      # max alerts per rule per hour


def _store_unreachable(exc: BaseException) -> bool:
    """True when Redis/Postgres is transiently unreachable so the Kafka batch should rewind instead of committing past."""
    if isinstance(exc, (ValueError, TypeError, KeyError)):
        return False
    name = type(exc).__name__.lower()
    return (
        isinstance(exc, (ConnectionError, OSError, asyncio.TimeoutError))
        or any(
            tok in name
            for tok in ("connection", "cannotconnect", "interfaceerror", "toomanyconnections", "timeout", "rediserror")
        )
        or "the database system is" in str(exc).lower()
    )

class AlertManager:
    def __init__(self, session: aiohttp.ClientSession, db_client, redis_client):
        self._session = session
        self._db      = db_client
        self._redis   = redis_client
        self._records = AlertRecords()

    async def _check_rate_limit(self, rule_name: str) -> bool:
        """Returns True if rate limit is NOT exceeded for this rule."""
        now = time.time()
        cutoff = now - RATE_LIMIT_WINDOW
        key = f"sentinel:alert:rate_limit:{rule_name}"
        
        pipe = self._redis.raw.pipeline()
        pipe.zremrangebyscore(key, "-inf", cutoff)
        pipe.zcard(key)
        results = await pipe.execute()
        count = results[1]
        
        return count < RATE_LIMIT_MAX

    async def _record_alert_sent(self, rule_name: str, confidence: float = 0.0):
        """Records an alert in the Redis sorted set for rate limiting."""
        now = time.time()
        key = f"sentinel:alert:rate_limit:{rule_name}"
        
        pipe = self._redis.raw.pipeline()
        pipe.zadd(key, {str(now): now})
        pipe.expire(key, RATE_LIMIT_WINDOW)
        # Scored by confidence rather than time, so the weakest delivery of the
        # hour is a zrange away and can be displaced by better evidence.
        delivered = self._DELIVERED_KEY.format(rule=rule_name)
        pipe.zadd(delivered, {f"{now}": float(confidence or 0.0)})
        pipe.expire(delivered, RATE_LIMIT_WINDOW)
        await pipe.execute()

    # Confidence of each alert delivered per rule this hour, so a later and
    # better cluster can take a slot from an earlier and weaker one.
    _DELIVERED_KEY = "sentinel:alert:delivered:{rule}"

    async def _weakest_displaceable(self, rule_name: str, cluster) -> Optional[tuple[Any, float, float]]:
        """Return (member, weakest_score, conf) if this cluster beats the weakest sent slot, without evicting yet."""
        try:
            conf = float(getattr(cluster, "confidence_score", 0.0) or 0.0)
        except (TypeError, ValueError):
            return None
        try:
            key = self._DELIVERED_KEY.format(rule=rule_name)
            raw = self._redis.raw
            # Entries older than the hour leave first. The score here is a confidence and the member is the send time: pruning by score
            # against a clock value removed every entry, so nothing could ever be displaced (until 29 Nov 2026).
            cutoff = time.time() - RATE_LIMIT_WINDOW
            expired = []
            for member in await raw.zrange(key, 0, -1):
                name = member.decode() if isinstance(member, bytes) else str(member)
                try:
                    if float(name) < cutoff:
                        expired.append(member)
                except ValueError:
                    expired.append(member)
            if expired:
                await raw.zrem(key, *expired)
            weakest = await raw.zrange(key, 0, 0, withscores=True)
            if not weakest:
                return None
            member, score = weakest[0]
            weakest_score = float(score)
            if conf <= weakest_score:
                return None
            return (member, weakest_score, conf)
        except Exception as e:
            swallowed("alert_manager.displacement", e, logger, detail=rule_name)
            return None

    async def _evict_displaced(self, rule_name: str, member: Any, weakest_score: float, conf: float) -> None:
        """Evict the displaced slot from both the delivered zset and the hourly rate-limit zset."""
        try:
            key = self._DELIVERED_KEY.format(rule=rule_name)
            raw = self._redis.raw
            await raw.zrem(key, member)
            # The same send's entry in the hourly count goes too (both are keyed by its send time): until 16 Dec 2026 it stayed, and
            # every displacing send added another, so a run of rising confidences had no ceiling.
            await raw.zrem(f"sentinel:alert:rate_limit:{rule_name}", member)
            logger.info(
                "Cluster at confidence %.3f displaces one at %.3f under '%s': the "
                "hour's budget goes to the better evidence.",
                conf, weakest_score, rule_name,
            )
        except Exception as e:
            swallowed("alert_manager.displacement_evict", e, logger, detail=rule_name)

    async def _displaces_weakest(self, rule_name: str, cluster) -> bool:
        """Whether this cluster beats the weakest already sent under this rule.

        Returns True only when a slot is genuinely freed, and frees it as it
        answers, so two callers cannot claim the same one.
        """
        candidate = await self._weakest_displaceable(rule_name, cluster)
        if candidate is None:
            return False
        await self._evict_displaced(rule_name, *candidate)
        return True

    async def _record_alert(self, rule_name: str, title: str, body: str, delivered: bool) -> None:
        """Keeps the alert inside the platform, whether or not it left it.

        Outbound delivery and having produced an alert are two different facts,
        and this service only recorded the first. With Telegram unconfigured
        _send_telegram returns False, and every alert was then dropped on the
        floor: no store, no record, nothing for the dashboard or the API to
        read. A service whose entire job is not missing things was the one
        component that could lose them silently.

        Recorded first and delivered second, so an outbound failure -- an
        unconfigured token, a network fault, Telegram rate-limiting us -- costs
        the notification and never the alert itself.
        """
        try:
            entry = json.dumps({
                "rule_name": rule_name,
                "title": title,
                "body": body[:4000],
                "delivered": bool(delivered),
                "created_at": datetime.now(timezone.utc).isoformat(),
            })
            pipe = self._redis.raw.pipeline()
            pipe.lpush(ALERT_LOG_KEY, entry)
            pipe.ltrim(ALERT_LOG_KEY, 0, ALERT_LOG_MAX - 1)
            pipe.expire(ALERT_LOG_KEY, ALERT_LOG_TTL_SEC)
            if not delivered:
                # A separate queue, so "produced but not delivered" is one
                # lookup rather than a scan of everything.
                pipe.lpush(ALERT_UNDELIVERED_KEY, entry)
                pipe.ltrim(ALERT_UNDELIVERED_KEY, 0, ALERT_LOG_MAX - 1)
                pipe.expire(ALERT_UNDELIVERED_KEY, ALERT_LOG_TTL_SEC)
            await pipe.execute()
        except Exception as e:
            swallowed("alert_manager.record_alert", e, logger, detail=rule_name)

    async def handle_correlation(self, cluster: CorrelationCluster):
        if cluster.alert_tier == AlertTier.WATCH:
            logger.info(f"WATCH (no alert): {cluster.rule_name}")
            return
        
        entity_key = cluster.entity_ids[0] if cluster.entity_ids else "system"
        dedup_key = f"alert:sent:{cluster.rule_name}:{entity_key}"
        if await self._redis.raw.exists(dedup_key):
            logger.debug(f"deduplication skip: {cluster.rule_name} on {entity_key}")
            return
        
        # One message a stock and day on its trades, unless a later alert is more severe. Every alert is stored before it comes here.
        stock_day = None
        if switches.set_on(switches.STOCK_ONE_LINE_A_DAY) and on_stock_trades(cluster.rule_id, cluster.rule_name, cluster.primary_entity_id):
            stock_day = f"alert:sent:stock_day:{cluster.primary_entity_id}:{alert_dedup.session_date(cluster.detected_at)}"
            told = await self._redis.raw.get(stock_day)
            if told is not None and alert_dedup.tier_rank(cluster.alert_tier) <= int(told):
                logger.info(f"Already told of {cluster.primary_entity_id}'s trades today: {cluster.rule_name}")
                return

        # A brief may have told it first. The alert is stored and on the site; only the second message is left out.
        breaking = bm.breaking_titles(cluster.summary_headline, cluster.supporting_headlines) \
            if cluster.rule_id == breaking_news.RULE_ID and switches.set_on(switches.BRIEFS_BEST_FIRST) else []
        if breaking and bm.told_before(breaking, [e for e in await self._stories_told() if e.get("kind") == "brief"], copy=True):
            dropped("alert_manager.breaking_told_by_brief", "a news brief sent in the last 24 hours told this story", logger, detail=breaking[0][:80])
            return

        rule_name = cluster.rule_name
        displace_candidate = None
        if not await self._check_rate_limit(rule_name):
            # The budget is spent on the best of the hour, not the first of it.
            #
            # Live: 50 refusals for Cross-Domain Semantic Convergence and 21 for
            # Cyber Aviation Chokepoint in twenty-five minutes, both against a
            # 10/hr ceiling. The ceiling is right -- those are the two rules that
            # fire most and mean least -- but selection was arrival order, so
            # which ten of eighty got through was arbitrary. The platform ranks
            # every correlation by confidence and then discarded the surplus
            # without consulting it.
            #
            # A cluster more confident than the weakest one already delivered
            # this hour displaces it, freeing its slot only after outbound delivery succeeds.
            displace_candidate = await self._weakest_displaceable(rule_name, cluster)
            if displace_candidate is None:
                logger.info(
                    "Rate limit reached for rule '%s' (%s/hr) and this cluster "
                    "(confidence %.3f) does not beat what has already been sent.",
                    rule_name, RATE_LIMIT_MAX, float(cluster.confidence_score or 0.0),
                )
                return

        await add_reading(cluster, self._session, self._db, self._redis.raw)
        record = await self._records.of(self._db, self._redis, rule_name, cluster.rule_id, cluster.primary_entity_id)
        tg_text = format_correlation(cluster, record)
        success = await self._send_telegram(tg_text)
        # The webhook is its own way out: it was sent only when Telegram was configured and accepted the message.
        hooked = bool(WEBHOOK_URL) and await self._send_webhook(format_generic(cluster, record))
        delivered = success or hooked
        if delivered:
            if displace_candidate is not None:
                await self._evict_displaced(rule_name, *displace_candidate)
            await self._record_alert_sent(rule_name, cluster.confidence_score or 0.0)
            await self._redis.raw.set(dedup_key, "1", ex=DEDUP_TTL)
            if breaking:
                await self._remember_story("breaking", breaking)
            if stock_day:
                await self._redis.raw.set(stock_day, str(alert_dedup.tier_rank(cluster.alert_tier)), ex=STOCK_DAY_TTL)
            logger.info(f"!! [{cluster.alert_tier.name}] {cluster.rule_name} id:{cluster.correlation_id[:8]}")
            # After the send, in the background: the alert never waits on the local model.
            safe_create_task(read_locally(cluster, self._session, self._db, self._redis.raw), name="local_alert_read")
        await self._record_alert(
            rule_name, shown(cluster.summary_headline or rule_name), tg_text, delivered
        )

    async def handle_scenario(self, scenario: Scenario):
        """Sends a follow-up intelligence briefing when the reasoning service finishes."""
        dedup_key = f"alert:sent:scenario:{scenario.correlation_id}"
        if await self._redis.raw.exists(dedup_key):
            logger.debug(f"Deduplication skip: Scenario {scenario.correlation_id[:8]} already alerted")
            return

        rule_name = "scenario"
        if not await self._check_rate_limit(rule_name):
            # No waiting here: this runs inside the consumer loop, and a minute's sleep per briefing stalled every other alert.
            dropped("alert_manager.briefing_rate_limit", "hourly briefing limit reached", logger, detail=rule_name)
            return

        tg_text = format_scenario(scenario)
        success = await self._send_telegram(tg_text)
        hooked = bool(WEBHOOK_URL) and await self._send_webhook(format_scenario_generic(scenario))
        # Either way out counts as sent, so a webhook-only setup is deduplicated and capped too (16 Dec 2026).
        if success or hooked:
            await self._record_alert_sent(rule_name)
            await self._redis.raw.set(dedup_key, "1", ex=DEDUP_TTL)
            logger.info(f"!! [INTELLIGENCE_BRIEFING] Sent for correlation {scenario.correlation_id[:8]}")
        # Kept inside the platform whether or not it left it, as the other two kinds are.
        await self._record_alert(rule_name, scenario.headline or str(scenario.correlation_id), tg_text, success or hooked)

    async def _stories_told(self) -> List[Dict[str, Any]]:
        """The briefs and breaking news sent in the last 24 hours."""
        raw = self._redis.raw
        await raw.zremrangebyscore(STORIES_TOLD_KEY, "-inf", time.time() - bm.TOLD_SEC)
        return [json.loads(x) for x in await raw.zrange(STORIES_TOLD_KEY, 0, -1) or []]

    async def _remember_story(self, kind: str, titles: List[str]) -> None:
        now = time.time()
        await self._redis.raw.zadd(STORIES_TOLD_KEY, {json.dumps({"kind": kind, "titles": titles, "at": now}): now})
        await self._redis.raw.expire(STORIES_TOLD_KEY, bm.TOLD_SEC)

    async def _brief_earns_a_message(self, severity: int, titles: List[str]) -> bool:
        """Under BRIEFS_BEST_FIRST: severe enough, a story not told in the last 24 hours, and room left in the day."""
        if severity < bm.MIN_SEVERITY:
            return False
        told = await self._stories_told()
        if bm.told_before(titles, told):
            dropped("alert_manager.brief_told_before", "a brief or breaking news sent in the last 24 hours told this story", logger)
            return False
        if not bm.has_room(severity, told):
            dropped("alert_manager.brief_day_full", "the day's brief messages are spent", logger)
            return False
        return True

    async def handle_intel_brief(self, brief: dict):
        if not isinstance(brief, dict):
            return
        b = brief.get("brief") if isinstance(brief.get("brief"), dict) else {}
        raw_sev = brief.get("computed_severity")
        if raw_sev is None:
            raw_sev = b.get("severity", 3)
        try:
            severity = int(raw_sev) if raw_sev is not None else 3
        except (TypeError, ValueError):
            severity = 3
        if severity < 3:
            return

        run_id = brief.get("agent_run_id", "unknown")
        dedup_key = f"alert:sent:intel_brief:{run_id}"
        few = switches.set_on(switches.BRIEFS_BEST_FIRST)
        titles = bm.brief_titles(brief) if few else []
        # By story and not by run: briefs of one second share a run id, so a severe one went unsent behind a mild one.
        if few and not await self._brief_earns_a_message(severity, titles):
            return
        if not few and await self._redis.raw.exists(dedup_key):
            return

        rule_name = "intel_brief"
        if not await self._check_rate_limit(rule_name):
            # No waiting here: this runs inside the consumer loop, and a minute's sleep per briefing stalled every other alert.
            dropped("alert_manager.briefing_rate_limit", "hourly briefing limit reached", logger, detail=rule_name)
            return

        tg_text = format_intel_brief(brief)
        success = await self._send_telegram(tg_text)
        hooked = bool(WEBHOOK_URL) and await self._send_webhook(brief)
        delivered = success or hooked
        if delivered:
            await self._record_alert_sent(rule_name)
            await self._redis.raw.set(dedup_key, "1", ex=DEDUP_TTL)
            if few:
                await self._remember_story("brief", titles)
            logger.info(f"!! [INTEL_BRIEF] Sent for agent run {run_id}")
        await self._record_alert(rule_name, str(run_id), tg_text, delivered)

    async def _send_telegram(self, text: str) -> bool:
        if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
            # Once per process, not once per alert. This is a deployment state,
            # not an event, and at alert volume it buried the log.
            if not getattr(self, "_telegram_unconfigured_said", False):
                self._telegram_unconfigured_said = True
                logger.warning(
                    "Telegram is not configured (TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID unset). "
                    "Alerts are still evaluated and recorded to %s; they are not sent outward.",
                    ALERT_LOG_KEY,
                )
            return False

        for attempt in range(3):
            try:
                async with self._session.post(
                    f"{TELEGRAM_API}/sendMessage",
                    json={
                        "chat_id": TELEGRAM_CHAT_ID,
                        "text":   text[:4096],
                        "parse_mode": "MarkdownV2",
                    },
                    timeout=aiohttp.ClientTimeout(total=10),
                ) as resp:
                    if resp.status == 200:
                        logger.debug("Telegram message sent")
                        return True
                    elif resp.status == 400:
                        raw_error = await resp.text()
                        logger.warning(f"Telegram API 400 error: {raw_error}. Retrying with plain-text fallback...")
                        clean_text = text.replace("\\", "").replace("*", "").replace("_", "").replace("`", "")
                        async with self._session.post(
                            f"{TELEGRAM_API}/sendMessage",
                            json={
                                "chat_id": TELEGRAM_CHAT_ID,
                                "text": clean_text[:4096],
                            },
                            timeout=aiohttp.ClientTimeout(total=10),
                        ) as retry_resp:
                            if retry_resp.status == 200:
                                logger.info("✅ Telegram message delivered via plain-text fallback")
                                return True
                            logger.error(f"Telegram plain-text fallback failed ({retry_resp.status}): {(await retry_resp.text())[:200]}")
                            return False
                    elif resp.status == 429:
                        # Not waited out: this runs in the consumer loop, and up to three waits of retry_after held every other
                        # alert (16 Dec 2026). The caller records the alert as undelivered.
                        dropped("alert_manager.telegram_rate_limited", "Telegram asked us to slow down; alert kept undelivered", logger)
                        return False
                    else:
                        logger.error(f"Telegram {resp.status}: {(await resp.text())[:200]}")
                        return False
            except Exception as e:
                logger.error(f"Telegram error on attempt {attempt+1}: {type(e).__name__}: {e}")
                if attempt < 2:
                    await asyncio.sleep(2)
        return False
        
    async def _send_webhook(self, payload: dict) -> bool:
        """True only when the webhook accepted it: a configured but failing webhook is not a delivery (16 Dec 2026)."""
        try:
            async with self._session.post(
                WEBHOOK_URL,
                json=payload,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if 200 <= resp.status < 300:
                    return True
                dropped("alert_manager.webhook_refused", f"webhook answered {resp.status}", logger, detail=(await resp.text())[:200])
                return False
        except Exception as e:
            swallowed("alert_manager.webhook", e, logger)
            return False

async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL Alert Manager")
    logger.info(f"Telegram: {'configured' if TELEGRAM_BOT_TOKEN else 'NOT configured'}")
    logger.info(f"Webhook:  {'configured' if WEBHOOK_URL else 'not configured'}")
    logger.info("=" * 60)
 
    consumer = SentinelConsumer(
        topics=[Topics.CORRELATIONS, Topics.SCENARIOS_GENERATED, Topics.INTEL_BRIEFS],
        group_id="alert-manager",
    )
    await consumer.start()
    connector = aiohttp.TCPConnector(limit=5)

    db_client = await get_timescale()
    redis_client = await get_redis()
    
    async with aiohttp.ClientSession(connector=connector) as session:
        manager = AlertManager(session, db_client, redis_client)

        # §1.1 Universal heartbeat — silent alert pipeline death is catastrophic
        hb_task = safe_create_task(start_heartbeat_task(redis_client, "alert_manager"))
        # Each person's inbox for the stocks they follow (no model is called).
        notify_task = safe_create_task(notifications_job.run_forever(redis_client, db_client), name="notifications")
        try:
            while True:
                batches = await consumer.get_batch(timeout_ms=1000)
                if not batches: continue
                
                try:
                    for tp, messages in batches.items():
                        for msg in messages:
                            try:
                                payload = json.loads(msg.value.decode('utf-8'))
                                if tp.topic == Topics.SCENARIOS_GENERATED:
                                    scenario = Scenario(**payload)
                                    await manager.handle_scenario(scenario)
                                elif tp.topic == Topics.INTEL_BRIEFS:
                                    await manager.handle_intel_brief(payload)
                                elif tp.topic == Topics.CORRELATIONS:
                                    # Matched, not assumed. This was an `else`, so
                                    # every payload that was not a scenario or a
                                    # brief was constructed as a CorrelationCluster
                                    # regardless of what it actually was.
                                    cluster = CorrelationCluster(**payload)
                                    await manager.handle_correlation(cluster)
                                else:
                                    logger.debug(
                                        "No handler for topic %s; message ignored.", tp.topic
                                    )
                            except Exception as e:
                                if _store_unreachable(e):
                                    raise
                                swallowed("alert_manager.process", e, logger, detail=tp.topic)

                    await consumer.commit()
                except Exception as batch_err:
                    swallowed("alert_manager.batch", batch_err, logger)
                    consumer.rewind(batches)
                    await asyncio.sleep(5)
                
        except asyncio.CancelledError:
            pass
        finally:
            hb_task.cancel()
            notify_task.cancel()
            await consumer.close()

if __name__ == "__main__":
    from shared.utils.shutdown import run_service
    run_service(main())