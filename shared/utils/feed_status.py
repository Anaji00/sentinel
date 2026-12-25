"""
shared/utils/feed_status.py

Whether each upstream feed is answering, kept beside what it delivered.

An empty list from a feed that refuses every request reads exactly like a quiet day. IODA answered HTTP 400 to every poll and the
dashboard said "no major outages right now" (25 Dec 2026). Each poll records its outcome here. Pure; the callers store the result.
"""
from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Dict, Mapping, Optional

OK, FAILING, NOT_SET_UP = "ok", "failing", "not_set_up"
# One refused request is weather; the second in a row is a fault worth showing on the collector's health.
FAILURES_BEFORE_IMPEDIMENT = 2
_TAGS = re.compile(r"<(script|style)\b.*?</\1>|<[^>]+>", re.IGNORECASE | re.DOTALL)


def http_reason(status: int, body: str = "") -> str:
    """The refusal in one line: the code and the start of what the site said about it."""
    said = " ".join(_TAGS.sub(" ", (body or "")[:4000]).split())[:160]
    return f"HTTP {status}: {said}" if said else f"HTTP {status}"


def next_status(previous: Optional[Mapping[str, Any]], now: datetime, *, error: Optional[str] = None,
                not_set_up: Optional[str] = None) -> Dict[str, Any]:
    """A feed's status after one poll. `since` is when the present state began."""
    before = previous if isinstance(previous, Mapping) else {}
    state = NOT_SET_UP if not_set_up else FAILING if error else OK
    stamp = now.isoformat()
    try:
        failures = int(before.get("failures") or 0)
    except (TypeError, ValueError):
        failures = 0
    return {
        "state": state,
        "reason": not_set_up or error,
        "since": (before.get("since") or stamp) if before.get("state") == state else stamp,
        "last_ok_at": stamp if state == OK else before.get("last_ok_at"),
        "failures": failures + 1 if state == FAILING else 0,
    }


def failing_feeds(statuses: Mapping[str, Any]) -> Dict[str, str]:
    """Name to reason for each feed that has failed repeatedly, for the heartbeat's `failing_feeds`."""
    return {
        name: str(s.get("reason") or "no reason given") for name, s in statuses.items()
        if isinstance(s, Mapping) and s.get("state") == FAILING and int(s.get("failures") or 0) >= FAILURES_BEFORE_IMPEDIMENT
    }


__all__ = ["FAILING", "FAILURES_BEFORE_IMPEDIMENT", "NOT_SET_UP", "OK", "failing_feeds", "http_reason", "next_status"]
