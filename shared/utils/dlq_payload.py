"""
shared/utils/dlq_payload.py

One way to put a failed Kafka message into the dead-letter queue, and one way
to get it back out.

Every producer wrote `{"raw": str(msg.value)}`, and `msg.value` is bytes. In
Python `str(b'{"a":1}')` is not the JSON -- it is the *repr* of the bytes
object, the six characters `b'{"a"` and so on, quotes and prefix included. The
dlq-worker then tried `json.loads` on that, which cannot succeed, and stored the
repr as a JSON string.

The consequence was total and silent. Measured on the live table: all 8,914
outstanding rows across all six topics hold `jsonb_typeof = 'string'`, and the
string is `"b'{\\"event_id\\": ...}'"`. Replaying one publishes that string onto
the topic, where the consumer does `payload.get(...)` on a `str` and fails --
so the replay path was complete, correct, operator-gated, hash-chained, and
incapable of restoring a single event. Worse, the new failure is stored the same
way, so each attempt adds an encoding layer: a row replayed twice reads
`"b'\\"b\\\\'{...".

`encode_dlq_payload` is what every producer should call. `decode_dlq_payload`
reads both the correct form and the legacy repr, so the history already in the
table becomes replayable rather than being written off.
"""

from __future__ import annotations

import ast
import json
import logging
from typing import Any, Dict, Mapping

from shared.utils.quiet_failures import dropped

logger = logging.getLogger("shared.dlq_payload")


def encode_dlq_payload(value: Any) -> Any:
    """The message body, in a form that can be published again.

    Bytes are decoded and parsed. A dict comes back unchanged. Anything that
    cannot be parsed is returned as a plain string rather than a repr, so the
    failure is legible instead of being wrapped in Python syntax.
    """
    if isinstance(value, (bytes, bytearray)):
        try:
            text = bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return {"_undecodable": repr(bytes(value)[:512])}
    elif isinstance(value, str):
        text = value
    else:
        return value

    try:
        parsed = json.loads(text, parse_constant=lambda c: (_ for _ in ()).throw(ValueError(f"non-finite JSON constant: {c}")))
        return {"_raw": text} if parsed is None else parsed
    except (ValueError, TypeError):
        return text


def decode_dlq_payload(stored: Any) -> Any:
    """The body a replay should publish, from whatever the table holds.

    Three forms, because three were written:

      dict   -- what `encode_dlq_payload` produces. Returned as-is.
      str    -- a JSON document, or the legacy `b'...'` repr, possibly nested
                several layers deep from repeated replays.
      other  -- returned unchanged; the caller decides.

    The legacy form is unwrapped with `ast.literal_eval`, which evaluates a
    Python literal and nothing else -- it cannot call a function or import a
    module, which is what makes it safe to point at data from a queue.
    """
    seen = 0
    value = stored
    # Bounded: a payload replayed repeatedly nests, and this must terminate
    # whatever the table holds.
    while seen < 8:
        seen += 1
        if isinstance(value, (dict, list)):
            return value
        if isinstance(value, (bytes, bytearray)):
            try:
                value = bytes(value).decode("utf-8")
                continue
            except UnicodeDecodeError:
                return stored
        if not isinstance(value, str):
            return value

        text = value.strip()

        # A JSON document.
        if text and (text[0] in "{[" or text[0] == '"'):
            try:
                parsed = json.loads(text)
            except ValueError:
                return value
            if parsed is value:
                return value
            value = parsed
            continue

        # The legacy repr of a bytes object: b'...' or b"...".
        if text[:2] in ("b'", 'b"'):
            try:
                unwrapped = ast.literal_eval(text)
            except (ValueError, SyntaxError):
                return value
            value = unwrapped
            continue

        return value

    logger.warning("DLQ payload is nested more than 8 layers deep; returning as-is.")
    return value


# How much of a message too large for the dead-letter topic is kept with its error.
OVERSIZE_HEAD_CHARS = 100_000


async def park(producer: Any, topic: str, record: Dict[str, Any]) -> None:
    """Send one failed message to the dead-letter topic. Raises only when trying the same message again later could succeed.

    A consumer reads its batch again until the dead-letter topic has taken every failed message, so a message that topic can never take (over
    the size limit, or not serialisable) would stop its partition for good. Its error and the head of its body are parked instead."""
    from aiokafka.errors import MessageSizeTooLargeError

    try:
        await producer.send(topic, record)
    except (MessageSizeTooLargeError, TypeError, ValueError) as exc:
        dropped("shared.dlq_payload.unparkable", "a failed message could not be parked whole; its head was kept", logger, detail=type(exc).__name__)
        await producer.send(topic, _head_only(record, exc))


def _head_only(record: Mapping[str, Any], exc: BaseException) -> Dict[str, Any]:
    out = {k: str(v)[:2_000] for k, v in record.items() if k != "raw"}
    out["raw"] = {"truncated": True, "reason": type(exc).__name__, "head": str(record.get("raw"))[:OVERSIZE_HEAD_CHARS]}
    return out
