"""
services/dlq-worker/main.py

Subscribes to Topics.DLQ.
Saves corrupted/failed payloads to the `failed_events` Postgres table.
Pings an admin via Telegram with a strict rate limit to prevent spam loops.
"""

import asyncio
import hashlib
import json
import logging
import os
import sys
import time
from pathlib import Path

import aiohttp
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.utils.logging import setup_sentinel_logging, BatchLogger

logger = setup_sentinel_logging("dlq-worker", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))
batch_logger = BatchLogger(logger, "dlq-worker", flush_interval_sec=10.0)

from shared.kafka import SentinelConsumer, SentinelProducer, Topics
from shared.db import get_timescale, get_redis
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.tasks import safe_create_task
from shared.utils.dlq_payload import decode_dlq_payload, encode_dlq_payload
from shared.utils.quiet_failures import dropped, swallowed

# --- SECRETS & CONFIG ---
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
# Fallback to the standard chat ID if an admin-specific one isn't set
TELEGRAM_ADMIN_CHAT_ID = os.getenv("TELEGRAM_ADMIN_CHAT_ID") or os.getenv("TELEGRAM_CHAT_ID")
TELEGRAM_API = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"

# Spam Protection: Only ping the admin once every 15 minutes, 
# even if 10,000 events fail in a row.
ALERT_COOLDOWN_SECONDS = 900  

async def _send_telegram_alert(session: aiohttp.ClientSession, topic: str, error: str):
    """Sends a markdown-formatted alert to the admin."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_ADMIN_CHAT_ID:
        return

    msg = (
        f"*Sentinel: events failed to process*\n\n"
        f"Pipeline failure on topic: `{topic}`\n"
        f"*Error*: `{error[:250]}...`\n\n"
        f"Check the `failed_events` DB table for full payload."
    )

    try:
        async with session.post(
            f"{TELEGRAM_API}/sendMessage",
            json={"chat_id": TELEGRAM_ADMIN_CHAT_ID, "text": msg, "parse_mode": "Markdown"},
            timeout=aiohttp.ClientTimeout(total=5)
        ) as resp:
            if resp.status != 200:
                logger.error(f"Telegram alert failed: {await resp.text()}")
    except Exception as e:
        logger.error(f"Failed to reach Telegram API: {e}")


# Retries are capped so a message that cannot be handled stops circulating.
MAX_RETRIES = 3
# How long a retry counter outlives its message. Long enough that a retry storm
# is bounded, short enough that a genuinely transient failure hours later gets
# a fresh set of attempts rather than inheriting an exhausted one.
RETRY_COUNTER_TTL_SEC = 3600


def _message_fingerprint(topic: str, raw_data) -> str:
    """Stable identity for a dead letter, whatever shape its payload has.

    The retry counter cannot live inside the payload: the payloads are of
    unrelated shapes and adding a field to an arbitrary one corrupts it for the
    consumer it is being replayed to.
    """
    try:
        body = json.dumps(raw_data, sort_keys=True, default=str)
    except Exception:
        body = str(raw_data)
    digest = hashlib.sha256(f"{topic}|{body}".encode("utf-8", "replace")).hexdigest()[:32]
    return f"sentinel:dlq:retry:{digest}"


from collections import OrderedDict

_LOCAL_RETRY_COUNTS: "OrderedDict[str, int]" = OrderedDict()
_LOCAL_RETRY_CAP = 10_000


def _local_retry_get(key: str) -> int:
    val = _LOCAL_RETRY_COUNTS.get(key)
    if val is None:
        return 0
    _LOCAL_RETRY_COUNTS.move_to_end(key)
    return val


def _local_retry_set(key: str, value: int) -> None:
    _LOCAL_RETRY_COUNTS[key] = value
    _LOCAL_RETRY_COUNTS.move_to_end(key)
    while len(_LOCAL_RETRY_COUNTS) > _LOCAL_RETRY_CAP:
        _LOCAL_RETRY_COUNTS.popitem(last=False)


async def _get_retry_count(redis_client, key: str) -> int:
    """Current attempt count. Falls back to bounded in-memory state during a Redis outage so retries remain capped."""
    try:
        raw = await redis_client.raw.get(key)
        # The higher of the two: a full Redis still answers reads, with the count from before it began to refuse writes.
        return max(int(raw) if raw is not None else 0, _local_retry_get(key))
    except Exception as e:
        logger.debug(f"Retry counter read failed for {key} (using local bounded fallback): {e}")
        return _local_retry_get(key)


async def _set_retry_count(redis_client, key: str, value: int) -> None:
    try:
        await redis_client.raw.set(key, str(value), ex=RETRY_COUNTER_TTL_SEC)
        _LOCAL_RETRY_COUNTS.pop(key, None)
    except Exception as e:
        logger.warning(f"Retry counter write failed for {key}; enforcing bounded local fallback: {e}")
        _local_retry_set(key, value)


async def _republish_after_backoff(producer, topic: str, raw_data, attempt: int, db=None) -> None:
    """Wait out the backoff, then republish. A message that cannot be sent is stored, because its offset is about to be committed."""
    await asyncio.sleep(min(2 ** attempt, 30))
    try:
        await producer.send(topic, raw_data)
    except Exception as e:
        logger.error(f"Failed to re-publish to {topic}: {e}")
        if db is None:
            raise
        await db.execute("""
            INSERT INTO failed_events (original_topic, error_message, raw_payload, retry_count, permanently_failed)
            VALUES ($1, $2, $3, $4, $5)
        """, topic, f"re-publish failed: {e}"[:500], raw_data, attempt, False)


# A temporary outage outlasts 2, 4 and 8 seconds: on 2 and 3 Dec 2026, 37 graph updates were given up during short DNS failures. Those
# retries wait here, in Redis, so that nothing waits in the consume loop and a restart does not lose them. The waits add up to less than
# RETRY_COUNTER_TTL_SEC, so the ceiling of MAX_RETRIES still holds.
from shared.utils.status_keys import DLQ_DEFERRED_KEY as DEFERRED_KEY, DLQ_REPLAY_QUEUE_KEY as REPLAY_QUEUE_KEY
TRANSIENT_DELAYS_SEC = (30, 120, 600)
DEFERRED_MAX = 20_000
DEFERRED_POLL_SEC = 5
DEFERRED_PER_PASS = 100


def is_temporary(error: str) -> bool:
    text = str(error).lower()
    return any(p in text for p in _TRANSIENT)


async def _defer(redis_client, topic: str, raw_data, attempt: int, fingerprint: str, now: float) -> bool:
    """True once the retry is stored to be sent later. False when it cannot be: the caller then retries at once, as before."""
    try:
        if int(await redis_client.raw.zcard(DEFERRED_KEY)) >= DEFERRED_MAX:
            dropped("dlq.deferred_full", "the waiting list is full; retried at once instead", logger, detail=topic)
            return False
        member = json.dumps({"topic": topic, "raw": raw_data, "id": fingerprint}, sort_keys=True, default=str)
        delay = TRANSIENT_DELAYS_SEC[min(attempt, len(TRANSIENT_DELAYS_SEC)) - 1]
        await redis_client.raw.zadd(DEFERRED_KEY, {member: now + delay})
        return True
    except Exception as e:
        swallowed("dlq.defer", e, logger, detail=topic)
        return False


def _send_is_temporary(exc: BaseException) -> bool:
    """A send that may work later: the broker unreachable or slow. Anything else (an unreadable entry, an unknown topic, a message
    over the size limit) will fail the same way every time."""
    name = type(exc).__name__.lower()
    return (isinstance(exc, (ConnectionError, OSError, asyncio.TimeoutError)) or is_temporary(str(exc)) or is_temporary(name)
            or any(p in name for p in ("connection", "timeout", "notavailable", "leader", "notenoughreplicas")))


async def _send_due(producer, redis_client, now: float, db=None) -> int:
    """Sends the waiting retries that have come due. Each is removed only after it is on its topic.

    A temporary failure ends the pass and the entry waits for the next. A permanent one is stored in failed_events and removed: until
    16 Dec 2026 it stayed first in line and stopped every later retry for good. Without a database it is moved to the back instead."""
    sent = 0
    for member in await redis_client.raw.zrangebyscore(DEFERRED_KEY, "-inf", now, start=0, num=DEFERRED_PER_PASS) or []:
        item = None
        try:
            item = json.loads(member.decode("utf-8") if isinstance(member, bytes) else member)
            await producer.send(item["topic"], item["raw"])
        except Exception as e:
            if item is not None and _send_is_temporary(e):
                swallowed("dlq.deferred_send", e, logger)
                break                                # still stored; the next pass tries again
            dropped("dlq.deferred_permanent", "a waiting retry can never be sent; stored as failed", logger, detail=type(e).__name__)
            if db is None:
                await redis_client.raw.zadd(DEFERRED_KEY, {member: now + 3600})
                continue
            try:
                topic = str((item or {}).get("topic") or "unknown")
                raw = (item or {}).get("raw") if item is not None else {"raw": member.decode("utf-8", "replace") if isinstance(member, bytes) else str(member)}
                await db.execute("""
                    INSERT INTO failed_events (original_topic, error_message, raw_payload, retry_count, permanently_failed)
                    VALUES ($1, $2, $3, $4, $5)
                """, topic, f"deferred send failed: {type(e).__name__}: {e}"[:500], raw, MAX_RETRIES, True)
            except Exception as store_err:
                swallowed("dlq.deferred_store", store_err, logger)
                await redis_client.raw.zadd(DEFERRED_KEY, {member: now + 3600})
                continue
        else:
            sent += 1
        await redis_client.raw.zrem(DEFERRED_KEY, member)
    return sent


async def _deferred_loop(producer, redis_client, db=None) -> None:
    while True:
        try:
            await _send_due(producer, redis_client, time.time(), db)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            swallowed("dlq.deferred_loop", e, logger)
        await asyncio.sleep(DEFERRED_POLL_SEC)


# Where the gateway leaves replay requests. A list rather than a pub/sub
# channel: a replay an operator asked for must survive this worker being down,
# and a channel drops what nobody is listening to. (Imported above from status_keys.)

# How long one drain may hold before going back to the loop.
REPLAY_POLL_TIMEOUT_SEC = 5

# A row that has been put back this many times and keeps coming back is not
# going to succeed on the next attempt either.
MAX_REPLAYS_PER_ROW = 3


async def _replay_loop(db, producer, redis_client) -> None:
    """Puts dead letters back on their original topic when an operator asks.

    `failed_events.resolved` existed, was indexed and had no writer: 11,539 rows
    permanently FALSE, because nothing in the platform could act on a dead
    letter at all. The payload was being kept for a replay that had no
    implementation.

    Operator-driven rather than automatic, deliberately. Most of what lands here
    is a poison pill -- the worker classifies it as such before it ever writes
    the row -- and a sweeper that replayed those on a timer would reproduce the
    unbounded retry this table exists to terminate.
    """
    while True:
        try:
            item = await redis_client.raw.blpop(REPLAY_QUEUE_KEY, timeout=REPLAY_POLL_TIMEOUT_SEC)
            if not item:
                continue
            _key, raw_value = item
            try:
                request = json.loads(
                    raw_value.decode("utf-8") if isinstance(raw_value, bytes) else raw_value
                )
                row_id = int(request.get("id"))
                requested_by = str(request.get("requested_by") or "unknown")[:120]
            except Exception as parse_err:
                logger.warning(f"Discarding unparseable DLQ replay request: {parse_err}")
                continue

            rows = await db.query(
                """
                SELECT id, original_topic, raw_payload, replay_count
                FROM failed_events
                WHERE id = $1 AND resolved = FALSE
                """,
                row_id,
            )
            if not rows:
                # Already resolved, or never existed. Either way there is
                # nothing to put back, and saying so is not an error.
                logger.info(f"DLQ replay {row_id}: nothing outstanding under that id.")
                continue

            row = rows[0]
            topic = row["original_topic"]
            attempts = int(row.get("replay_count") or 0)
            if topic in (None, "", "unknown"):
                await _record_replay_failure(db, row_id, "original topic unknown")
                continue
            if attempts >= MAX_REPLAYS_PER_ROW:
                await _record_replay_failure(
                    db, row_id, f"replay ceiling reached ({attempts}/{MAX_REPLAYS_PER_ROW})"
                )
                continue

            # Both forms, because two were written.
            #
            # `json.loads` alone was not enough and could not be. Every producer
            # stored `str(msg.value)` and `msg.value` is bytes, so what the table
            # holds is the *repr* -- `"b'{\"event_id\": ...}'"` -- which parses
            # as a JSON string and yields a `str`, not the event. Publishing that
            # put a string on the topic where the consumer expected a mapping,
            # and the failure returned here encoded one layer deeper.
            #
            # Measured before this: all 8,914 outstanding rows across all six
            # topics stored `jsonb_typeof = 'string'`. The replay path was
            # complete, gated, audited, and unable to restore a single event.
            payload = decode_dlq_payload(row["raw_payload"])
            if not isinstance(payload, (dict, list)):
                await _record_replay_failure(
                    db, row_id,
                    f"payload is not a publishable document (got {type(payload).__name__}); "
                    "republishing it would put a bare string on the topic",
                )
                continue

            try:
                await producer.send(topic, payload)
            except Exception as send_err:
                await _record_replay_failure(db, row_id, f"publish failed: {send_err}")
                continue

            # Resolved means "put back on the topic it failed on", not "succeeded
            # downstream" -- if it fails again it arrives here as a new row, with
            # its own error, which is the honest record of what happened.
            await db.execute(
                """
                UPDATE failed_events
                SET resolved = TRUE,
                    resolved_at = NOW(),
                    resolved_by = $2,
                    replay_count = COALESCE(replay_count, 0) + 1,
                    last_replay_error = NULL
                WHERE id = $1
                """,
                row_id, requested_by,
            )
            logger.info(f"DLQ replay {row_id}: republished to {topic} (requested by {requested_by}).")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"DLQ replay loop error: {e}", exc_info=True)
            await asyncio.sleep(5)


async def _record_replay_failure(db, row_id: int, reason: str) -> None:
    """A replay that could not happen is recorded on the row, not just logged.

    The operator who asked for it is looking at the table, not at this worker's
    stdout.
    """
    logger.warning(f"DLQ replay {row_id} refused: {reason}")
    try:
        await db.execute(
            """
            UPDATE failed_events
            SET replay_count = COALESCE(replay_count, 0) + 1,
                last_replay_error = $2
            WHERE id = $1
            """,
            row_id, reason[:500],
        )
    except Exception as e:
        logger.error(f"Could not record replay failure for {row_id}: {e}")


# Errors that say the platform was unwell, not the message: a store restarting, refusing or timing out.
_TRANSIENT = ("loading the dataset", "connecting to", "connection refused", "connection reset", "connection closed", "connection error",
              "connectionerror", "connecterror", "cannotconnect", "serviceunavailable", "couldn't connect", "the database system is",
              "cannot resolve", "name resolution", "gaierror",
              "timeouterror", "timed out", "too many clients", "too many connections")
_BROKEN_MESSAGE = ("jsondecodeerror", "invalid json", "validationerror", "validation error", "invalid rawevent", "field required", "enrichment error",
                   "type=", "input_value=", "rawevent", "dict expected", "unparseable")


def is_poison_pill(error: str, raw_data) -> bool:
    """Whether retrying could never help. The temporary errors are looked for first: "enrichment error" is the prefix on every failure of
    the processing step, so a cache restart marked its messages as broken for good and none was retried (30 Nov 2026)."""
    if not isinstance(raw_data, dict):
        return True
    text = str(error).lower()
    if any(p in text for p in _TRANSIENT) and "validationerror" not in text and "validation error" not in text:
        return False
    return any(p in text for p in _BROKEN_MESSAGE)


async def _consume_loop(consumer, db, session, producer, redis_client):
    """Blocking loop that reads from Kafka and writes to Postgres with retry logic."""
    last_alert_time = 0

    while True:
        batches = None
        try:
            batches = await consumer.get_batch(timeout_ms=1000)
            if not batches:
                continue
            
            # This batch's retries. Offsets are committed only once every one is back on its topic or stored: until 29 Nov 2026 they were
            # detached tasks, committed at once, so a restart during a backoff lost them and nothing bounded how many were waiting.
            retries: list = []
            for tp, messages in batches.items():

                for message in messages:
                    # payload is a dict formatted in enrichment/main.py
                    try:
                        payload = json.loads(message.value.decode("utf-8"))
                    except Exception:
                        payload = {"raw": encode_dlq_payload(message.value), "error": "Unparseable bytes"}
                    
                    original_topic = payload.get("topic", "unknown")
                    error_msg = payload.get("error", "No error provided")
                    raw_data = payload.get("raw", {})
                    # If raw_data is a string, attempt to parse it back into a dictionary
                    if isinstance(raw_data, str):
                        try:
                            parsed_raw = json.loads(raw_data)
                            if isinstance(parsed_raw, dict):
                                raw_data = parsed_raw
                        except Exception as parse_err:
                            logger.debug(f"DLQ raw payload JSON parse failed (non-fatal): {parse_err}")

                    # Resolve the retry count.
                    #
                    # This was read from and written to `raw_data["raw_payload"]`,
                    # a key only event-shaped messages carry. An ontology
                    # proposal is {entity_id, action, data} and has no such key,
                    # so the count was never persisted: the republished message
                    # failed again, was wrapped in a fresh envelope with no
                    # counter, and resolved to 0 on every pass. The `< 3`
                    # ceiling was unreachable and the retry could not terminate.
                    #
                    # The counter now lives in Redis under a fingerprint of the
                    # message itself, which every payload shape has.
                    fingerprint = _message_fingerprint(original_topic, raw_data)
                    retry_count = payload.get("retry_count")
                    if retry_count is None:
                        retry_count = await _get_retry_count(redis_client, fingerprint)

                    # 1. Evaluate Retry vs Permanent Failure
                    poison = is_poison_pill(error_msg, raw_data)
                    is_self_loop = original_topic == Topics.DLQ

                    if retry_count < MAX_RETRIES and original_topic != "unknown" and not is_self_loop and not poison:
                        retry_count += 1
                        await _set_retry_count(redis_client, fingerprint, retry_count)
                        logger.info(
                            f"Retrying failed event from {original_topic}, attempt {retry_count}/{MAX_RETRIES}"
                        )
                        if is_temporary(error_msg) and await _defer(redis_client, original_topic, raw_data, retry_count, fingerprint,
                                                                    time.time()):
                            continue
                        # The backoff used to be `await asyncio.sleep(2 ** n)`
                        # inside this loop, so every dead letter waited behind
                        # the one before it -- a single worker draining at most
                        # 0.5 messages a second against a queue of 96,874.
                        # The republish is now scheduled with its own delay and
                        # the loop keeps consuming.
                        retries.append(safe_create_task(
                            _republish_after_backoff(producer, original_topic, raw_data, retry_count, db),
                            name=f"dlq-retry-{original_topic}",
                        ))
                        continue

                    # 2. Save to PostgreSQL (permanently failed or couldn't retry)
                    #
                    # A record with no destination or no content cannot be
                    # replayed, whatever its retry count says.
                    #
                    # The retry branch above requires `original_topic !=
                    # "unknown"`, so an unroutable event skipped it and arrived
                    # here with retry_count 0 -- and was written as retryable.
                    # Measured: 2,584 rows with no topic AND an empty payload,
                    # none of them marked permanently failed, sitting in the
                    # backlog as if a replay could ever do something with them.
                    #
                    # `unknown` is not a topic and `{}` is not a message. Saying
                    # so at write time is the difference between a queue with a
                    # 2,584-item tail and a queue with none.
                    unreplayable = (
                        original_topic == "unknown"
                        or is_self_loop
                        or not raw_data
                        or raw_data == {}
                    )
                    permanently_failed = (
                        (retry_count >= MAX_RETRIES) or poison or unreplayable
                    )
                    # `raw_data`, not `json.dumps(raw_data)`.
                    #
                    # The pool registers a jsonb codec whose encoder is already
                    # json.dumps, so a pre-serialised string is encoded a second
                    # time and lands as a jsonb *string* rather than a document.
                    # Measured: all 20,772 rows in failed_events report
                    # jsonb_typeof = 'string'.
                    #
                    # That is the root of the replay defect. `decode_dlq_payload`
                    # unwraps what it can and the replay refuses to publish
                    # anything that is not a dict or list -- both correct -- so
                    # every dead letter was stored in a form the replay path was
                    # right to refuse. The guard stopped bad republishes; nothing
                    # made the payloads replayable.
                    #
                    # The identical defect this codebase already recorded for
                    # `scenarios.hypotheses`, in a different table, written by a
                    # different hand. One codec, two callers unaware of it.
                    try:
                        await db.execute("""
                            INSERT INTO failed_events (original_topic, error_message, raw_payload, retry_count, permanently_failed)
                            VALUES ($1, $2, $3, $4, $5)
                        """, original_topic, error_msg, raw_data, retry_count, permanently_failed)
                        batch_logger.add(category=f"{original_topic}_perm={permanently_failed}")
                    except Exception as e:
                        logger.error(f"FATAL: Could not save to DLQ database: {e}. Terminating worker.")
                        try:
                            await _send_telegram_alert(session, original_topic, f"FATAL DLQ WORKER DB FAILURE: {e}")
                        except Exception as alert_err:
                            logger.debug(f"Telegram alert failed during fatal DB error (notification lost): {alert_err}")
                        sys.exit(1)
 
                    # 3. Rate-Limited Admin Alert
                    now = time.time()
                    if permanently_failed and (now - last_alert_time >= ALERT_COOLDOWN_SECONDS):
                        last_alert_time = now
                        safe_create_task(_send_telegram_alert(session, original_topic, error_msg))
                    
            if retries:
                failed = [r for r in await asyncio.gather(*retries, return_exceptions=True) if isinstance(r, BaseException)]
                if failed:
                    # Neither sent nor stored: read the batch again. Leaving it uncommitted did not (getmany goes on from its own
                    # position and the next commit moved past it), so these were lost until 16 Dec 2026.
                    dropped("dlq.batch_rewound", f"{len(failed)} retried message(s) could be neither sent nor stored; batch read again",
                            logger, detail=type(failed[0]).__name__)
                    consumer.rewind(batches)
                    await asyncio.sleep(5)
                    continue
            await consumer.commit()  # Commit offsets after processing the batch

        except KeyboardInterrupt:
            break
        except StopIteration:
            continue
        except Exception as e:
            logger.error(f"DLQ Processor encountered error: {e}", exc_info=True)
            if batches:
                consumer.rewind(batches)
            await asyncio.sleep(5) # Backoff before retrying

async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL  DLQ Worker Service (with Retry)")
    logger.info("=" * 60)

    db = await get_timescale()
    redis_client = await get_redis()
    
    producer = SentinelProducer(service_name="dlq-worker")
    await producer.start()

    consumer = SentinelConsumer(
        topics=[Topics.DLQ],
        group_id="dlq-worker",
        auto_offset_reset="earliest", # Always process from the beginning of failures
    )
    await consumer.start()

    # §1.1 Universal heartbeat — silent DLQ death is catastrophic
    hb_task = safe_create_task(start_heartbeat_task(redis_client, "dlq-worker"))

    # The replay drain runs alongside the consume loop: it holds on a blocking
    # pop, so it costs nothing while the queue is empty.
    replay_task = safe_create_task(
        _replay_loop(db, producer, redis_client), name="dlq-replay"
    )
    deferred_task = safe_create_task(_deferred_loop(producer, redis_client, db), name="dlq-deferred")
    
    connector = aiohttp.TCPConnector(limit=5)
    
    try:
        async with aiohttp.ClientSession(connector=connector) as session:
            await _consume_loop(consumer, db, session, producer, redis_client)
    finally:
        hb_task.cancel()
        replay_task.cancel()
        deferred_task.cancel()
        await producer.close()
        await consumer.close()

if __name__ == "__main__":
    # OS-level event loop policy enforcement to prevent Windows Proactor loop crashes
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())