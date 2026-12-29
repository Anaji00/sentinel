"""Whether a producer's anomaly scores can still be trusted to rank. Pure; scripts/check_score_health.py feeds it.

A score that is constant, piled on one value or tied at the top says nothing, and nothing failed loudly when it happened: each case
found so far was found by someone reading rows. Producers whose pile-up is a known design choice are listed with the reason, so a new
one stands out and a known one is not forgotten.
"""
from __future__ import annotations

from typing import Dict, List, Mapping, Optional, Sequence, Tuple

MIN_EVENTS = 150
PILE_SHARE = 0.25            # one value holding this much of a producer's events
CEILING_VALUE = 0.99
CEILING_SHARE = 0.03         # this much tied at one value at or above 0.99
CONSTANT_DISTINCT = 3

# (event type, source) -> why its pile-up is expected today. Each needs a registered change to remove.
KNOWN: Mapping[Tuple[str, str], str] = {
    ("headline", "alpaca_news"): "fixed at 0.5 until a news score passes its replay (SCORE_RESOLUTION_V2)",
    ("prediction_market_trade", "kalshi"): "quiet trades capped at 0.3 (kalshi_floor)",
    ("equity_block", "finnhub_equities"): "uninformative-producer cap at 0.5",
    ("filing", "sec_13d"): "a 13D amendment with no earlier stake on file scores 0.45 (score_schedule)",
}


def check_producer(counts: Mapping[float, int]) -> List[str]:
    """counts: stored score (rounded to 3 places) -> events. The problems found; empty when healthy or too few events to say."""
    n = sum(counts.values())
    if n < MIN_EVENTS:
        return []
    problems: List[str] = []
    bad = [v for v in counts if not 0.0 <= v <= 1.0]
    if bad:
        problems.append(f"{sum(counts[v] for v in bad)} scores outside 0 to 1")
    value, k = max(counts.items(), key=lambda kv: kv[1])
    if len(counts) <= CONSTANT_DISTINCT:
        problems.append(f"only {len(counts)} distinct values over {n} events")
    elif k / n >= PILE_SHARE:
        problems.append(f"{k / n:.0%} of events on one value, {value:.3f}")
    top = max(((v, c) for v, c in counts.items() if v >= CEILING_VALUE), key=lambda kv: kv[1], default=None)
    if top and top[1] / n >= CEILING_SHARE:
        problems.append(f"{top[1] / n:.1%} tied at {top[0]:.3f}")
    return problems


def check_all(rows: Sequence[Tuple[str, str, float, int]]) -> List[Dict[str, object]]:
    """rows = (type, source, score, events). One entry per unhealthy producer, new problems first."""
    by: Dict[Tuple[str, str], Dict[float, int]] = {}
    for typ, src, score, k in rows:
        d = by.setdefault((typ, src), {})
        d[float(score)] = d.get(float(score), 0) + int(k)
    out: List[Dict[str, object]] = []
    for (typ, src), counts in by.items():
        problems = check_producer(counts)
        if problems:
            reason: Optional[str] = KNOWN.get((typ, src))
            out.append({"type": typ, "source": src, "events": sum(counts.values()), "problems": problems, "known": reason})
    return sorted(out, key=lambda e: (e["known"] is not None, -int(e["events"])))


SCORE_HEALTH_TTL_SEC = 36 * 3600


def checked_feeds_from(rows: Sequence[Tuple[str, str, float, int]]) -> List[str]:
    """Return sorted 'type|source' keys for feeds that had at least MIN_EVENTS scored events."""
    totals: Dict[Tuple[str, str], int] = {}
    for typ, src, _score, k in rows:
        totals[(typ, src)] = totals.get((typ, src), 0) + int(k)
    return sorted(f"{typ}|{src}" for (typ, src), n in totals.items() if n >= MIN_EVENTS)


def build_snapshot(
    findings: Sequence[Mapping[str, object]],
    *,
    checked_at: Optional[str] = None,
    checked_feeds: Optional[Sequence[str]] = None,
) -> Dict[str, object]:
    """Serialize `check_all` output into a timestamped snapshot safe for Redis JSON storage."""
    from datetime import datetime, timezone

    ts = checked_at or datetime.now(timezone.utc).isoformat()
    items = [dict(f) for f in findings]
    new_count = sum(1 for f in items if not f.get("known"))
    snap: Dict[str, object] = {
        "checked_at": ts,
        "new_problem_count": new_count,
        "known_problem_count": len(items) - new_count,
        "findings": items,
    }
    if checked_feeds is not None:
        snap["checked_feeds"] = sorted({str(x) for x in checked_feeds})
    return snap


def producer_health_for(
    snapshot: Optional[Mapping[str, object]],
    event_type: Optional[str],
    source: Optional[str],
) -> Optional[Dict[str, object]]:
    """Look up a single (event_type, source) feed inside a stored score-health snapshot.

    Returns None when no snapshot exists or when the feed was not checked with >= MIN_EVENTS
    (state honesty: unknown/unchecked feeds are never asserted healthy).
    """
    if not snapshot or not event_type or not source:
        return None
    checked_at = snapshot.get("checked_at")
    findings = snapshot.get("findings")
    if not isinstance(findings, list):
        return None
    for f in findings:
        if not isinstance(f, Mapping):
            continue
        if f.get("type") == event_type and f.get("source") == source:
            known = f.get("known")
            return {
                "status": "known_issue" if known else "degraded",
                "events": f.get("events"),
                "problems": list(f.get("problems") or []),
                "known": known,
                "checked_at": checked_at,
            }
    checked_feeds = snapshot.get("checked_feeds")
    if not isinstance(checked_feeds, list) or f"{event_type}|{source}" not in checked_feeds:
        return None
    return {
        "status": "healthy",
        "events": None,
        "problems": [],
        "known": None,
        "checked_at": checked_at,
    }


async def save_score_health(
    redis: object,
    findings: Sequence[Mapping[str, object]],
    *,
    checked_at: Optional[str] = None,
    checked_feeds: Optional[Sequence[str]] = None,
    ttl: int = SCORE_HEALTH_TTL_SEC,
) -> Optional[Dict[str, object]]:
    """Persist a score-health snapshot to Redis under SCORE_HEALTH_KEY."""
    import json
    from shared.utils.status_keys import SCORE_HEALTH_KEY

    if redis is None:
        return None
    snap = build_snapshot(findings, checked_at=checked_at, checked_feeds=checked_feeds)
    raw = getattr(redis, "raw", redis)
    await raw.set(SCORE_HEALTH_KEY, json.dumps(snap, default=str), ex=ttl)
    return snap


async def load_score_health(redis: object) -> Optional[Dict[str, object]]:
    """Read the last persisted score-health snapshot from Redis, or None if absent."""
    import json
    from shared.utils.status_keys import SCORE_HEALTH_KEY

    if redis is None:
        return None
    raw = getattr(redis, "raw", redis)
    blob = await raw.get(SCORE_HEALTH_KEY)
    if not blob:
        return None
    try:
        data = json.loads(blob if isinstance(blob, str) else blob.decode("utf-8"))
        return data if isinstance(data, dict) else None
    except (ValueError, UnicodeDecodeError, AttributeError):
        return None

