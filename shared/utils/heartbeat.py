"""
shared/utils/heartbeat.py

Collector & Infrastructure Heartbeat Utility.
Tracks component liveness in Redis under sentinel:heartbeat:{component}
and provides staleness checking for silence-detection engines (gap_detector, aviation_gap_detector).
"""

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from typing import Optional, Any, Callable, Union

from shared.utils.feed_clock import FEED_SILENT_AFTER_SEC, FeedWindow, parse_window
from shared.utils.liveness import flush as liveness_flush
from shared.utils.memory_release import release_if_due

logger = logging.getLogger("shared.heartbeat")

# What a component has to report for its work to be graded, and the thresholds
# at which the report means it is not keeping up. All optional: a component that
# publishes none of these is graded on liveness alone.
#
#   consumer_lag   -- messages behind on its input topics
#   lag_growing    -- True when that backlog grew across the last two samples
#   processed      -- lifetime count, so a frozen value across samples is a stall
#   error_rate     -- errors as a share of messages handled
#   feed_silent_seconds -- since the upstream feed last delivered anything
#   failing_feeds  -- name to reason, for a collector with several feeds (shared/utils/feed_status.py)
CONSUMER_LAG_DEGRADED = 10_000
ERROR_RATE_DEGRADED = 0.05


def _work_impediment(meta) -> Optional[str]:
    """Why this component is not keeping up, or None if it is.

    Returns a sentence rather than a boolean because a status that changes with
    no stated cause sends the reader to the logs to find out what a health
    endpoint should have told them.
    """
    if not isinstance(meta, dict):
        return None

    try:
        lag = meta.get("consumer_lag")
        if lag is not None and float(lag) >= CONSUMER_LAG_DEGRADED:
            growing = " and growing" if meta.get("lag_growing") else ""
            return f"{int(float(lag)):,} messages behind{growing}"

        # A backlog that is growing is a problem at any size: it does not drain.
        if meta.get("lag_growing") and lag is not None and float(lag) > 0:
            return f"backlog growing ({int(float(lag)):,} behind)"

        stalled_for = meta.get("stalled_seconds")
        if stalled_for is not None and float(stalled_for) >= 120.0:
            return f"no messages processed in {int(float(stalled_for))}s"

        # Not `stalled_seconds`: the container healthcheck fails on that one, and a restart cannot bring an upstream back.
        silent = meta.get("feed_silent_seconds")
        if silent is not None and float(silent) >= FEED_SILENT_AFTER_SEC:
            return f"nothing received from the feed in {float(silent) / 3600.0:.1f}h"

        err = meta.get("error_rate")
        if err is not None and float(err) >= ERROR_RATE_DEGRADED:
            return f"error rate {float(err):.1%}"

        failing = meta.get("failing_feeds")
        if isinstance(failing, dict) and failing:
            return "feeds failing: " + "; ".join(f"{name} ({reason})" for name, reason in sorted(failing.items()))
    except (TypeError, ValueError):
        # A malformed report is not evidence of ill health, but it is not
        # evidence of health either -- say so rather than silently passing.
        return "progress metadata unreadable"

    return None


HUNG_DISPATCH_SECONDS = 900.0


def stall_seconds(idle_seconds: float, lag: Any, oldest_dispatch_seconds: float = 0.0) -> float:
    """Seconds a consumer has been stalled: idle with unread messages behind it, or a handler that has run longer than HUNG_DISPATCH_SECONDS.
    Idle with none unread is a sparse subscription, not a stall (0.0), but a hung handler is one even at lag 0 (the lag is 0 because the message was read).
    An unmeasured lag (None or not a number) keeps the old reading, so a failed lag read never hides a stall."""
    if isinstance(lag, bool) or not isinstance(lag, (int, float)):
        idle = float(idle_seconds)
    else:
        idle = float(idle_seconds) if lag > 0 else 0.0
    hung = float(oldest_dispatch_seconds) if float(oldest_dispatch_seconds) > HUNG_DISPATCH_SECONDS else 0.0
    return max(idle, hung)


async def touch_heartbeat(redis_client: Any, component: str, ttl: int = 120, metadata: Optional[dict] = None) -> bool:
    """
    Touches the heartbeat key in Redis for a specific component.
    Key structure: sentinel:heartbeat:{component}
    """
    if not redis_client:
        return False
    try:
        raw_redis = getattr(redis_client, "raw", redis_client)
        now_iso = datetime.now(timezone.utc).isoformat()
        payload = {
            "component": component,
            "ts": now_iso,
            "metadata": metadata or {},
            # Beside `metadata` rather than inside it: metadata is
            # caller-supplied and a service publishing its own "suppressed" key
            # would silently lose one of the two.
            "suppressed": _suppressed_digest(),
        }
        await raw_redis.set(f"sentinel:heartbeat:{component}", json.dumps(payload), ex=ttl)
        return True
    except Exception as e:
        logger.debug(f"Failed to touch heartbeat for {component}: {e}")
        return False

async def is_component_healthy(redis_client: Any, component: str, max_staleness_seconds: int = 300) -> bool:
    """
    Checks whether a component's heartbeat in Redis is active and not stale.
    Returns True if active and within max_staleness_seconds, False otherwise.
    """
    if not redis_client:
        return True  # Fallback if Redis client missing
    try:
        raw_redis = getattr(redis_client, "raw", redis_client)
        val = await raw_redis.get(f"sentinel:heartbeat:{component}")
        if not val:
            return False
            
        data = json.loads(val) if isinstance(val, (str, bytes)) else val
        if not isinstance(data, dict):
            return False
            
        ts_str = data.get("ts")
        if not ts_str:
            return False
            
        last_hb = datetime.fromisoformat(ts_str)
        if last_hb.tzinfo is None:
            last_hb = last_hb.replace(tzinfo=timezone.utc)
            
        elapsed = (datetime.now(timezone.utc) - last_hb).total_seconds()
        return elapsed <= max_staleness_seconds
    except Exception as e:
        logger.warning(f"Error checking heartbeat health for {component}: {e}")
        # Unknown is not healthy: the caller is the gap detector, which declares ships dark only while their feed is known to be up.
        return False

ALL_KNOWN_COMPONENTS = [
    "collector-ais",
    "collector-adsb",
    "collector-tradfi",
    "collector-radar",
    "collector-macro",
    "collector-crypto",
    "collector-news",
    "collector-prediction",
    "collector-filings",
    "collector-social",
    "collector-geo",
    "collector-sar",
    "collector-ships",
    "collector-civic",
    "enrichment",
    "correlation",
    "pattern-runner",
    "reasoning",
    "telemetry-worker",
    "dlq-worker",
    "alert_manager",
    # LLM swarm tiers. These run behind the "agents" compose profile, so they
    # are legitimately OFFLINE in analyst mode rather than failed.
    "agents-heavy",
    "agents-fast",
    # The nightly model, the paper-account trader and ~30 jobs on one loop (shared/utils/engine_liveness.py).
    "factor-engine",
    # The paper-account trader, its own service since 30 Nov 2026 (services/agents/trader_service.py).
    "auto-trader",
]

COLLECTOR_PROFILE_COMPONENTS = frozenset({
    "collector-ais",
    "collector-adsb",
    "collector-tradfi",
    "collector-radar",
    "collector-macro",
    "collector-crypto",
    "collector-news",
    "collector-prediction",
    "collector-filings",
    "collector-social",
    "collector-geo",
    "collector-sar",
    "collector-ships",
    "collector-civic",
})

AGENTS_PROFILE_COMPONENTS = frozenset({
    "reasoning",
    "pattern-runner",
    "agents-heavy",
    "agents-fast",
    "factor-engine",
    "auto-trader",
    "alert_manager",
})

# Components that only run under an opt-in compose profile. Absence is a
# deployment mode, not a fault, so health scoring must not count them as failed.
OPTIONAL_COMPONENTS = AGENTS_PROFILE_COMPONENTS

from shared.utils.quiet_failures import snapshot as quiet_snapshot, swallowed

# How many suppressed sites a heartbeat carries.
#
# Bounded because the payload is a Redis value read on every health poll, and
# a service with a hundred distinct sites would put a hundred of them on every
# beat. Sites are ordered by count, so the cap drops the quietest; `sites` in
# the digest reports the true total, so a reader can tell it was truncated.
HEARTBEAT_SUPPRESSED_LIMIT = 20


def _suppressed_digest() -> dict:
    """Every quiet-failure counter this process holds, for the heartbeat.

    73 files call `swallowed` or `dropped`. Two import `heartbeat_line`, which
    is the only surface any of them had -- so in 14 of the 16 services that
    count, the counters went into a process-local dict that nothing read. That
    is this module's founding defect, reproduced at fourteen times the scale,
    and its own docstring names it: "`snapshot()` existed from the day this
    module was written and nothing ever called it."

    It rides the heartbeat for the same reason `liveness_flush` does: every
    service already runs this loop, and a surface each service had to remember
    to wire is one more mechanism nobody wires.
    """
    try:
        snap = quiet_snapshot()
    except Exception:
        # Never take a service's health reporting down to report a counter.
        return {}
    if not snap:
        return {}
    top = list(snap.items())[:HEARTBEAT_SUPPRESSED_LIMIT]
    return {
        "sites": len(snap),
        "total": int(sum(d["count"] for d in snap.values())),
        "counts": {site: int(d["count"]) for site, d in top},
    }

FEED_WINDOW_KEY = "sentinel:feed_window:{component}"


async def save_feed_window(redis_client: Any, component: str, window: FeedWindow) -> bool:
    """Stores when a collector's feed last delivered. No expiry: a feed dead for a week must still read as dead, not as unknown."""
    try:
        raw = getattr(redis_client, "raw", redis_client)
        await raw.set(FEED_WINDOW_KEY.format(component=component), json.dumps(window.as_dict()))
        return True
    except Exception as exc:
        swallowed("shared.heartbeat.save_feed_window", exc, logger)
        return False


async def read_feed_window(redis_client: Any, component: str) -> Optional[FeedWindow]:
    """The stored window, or None when there is none or it cannot be read. None is not evidence that the feed is up."""
    try:
        raw = getattr(redis_client, "raw", redis_client)
        blob = await raw.get(FEED_WINDOW_KEY.format(component=component))
        return parse_window(json.loads(blob)) if blob else None
    except Exception as exc:
        swallowed("shared.heartbeat.read_feed_window", exc, logger)
        return None


SCAN_SUPPRESSION_PREFIX = "sentinel:health:scan_suppressed:"
# Longer than two scans of the slowest detector (services/enrichment/gap_detector.py, one every 20 minutes). At 900 the record lapsed between two
# suppressed scans, and /health/data then read as if the scan had run. A scan that does run clears it.
SCAN_SUPPRESSION_TTL_SEC = 3000


async def record_scan_suppression(redis_client, detector: str, component: str, reason: str) -> None:
    """Records that a detector declined to scan because its feed was stale.

    The gap detectors do the right thing when a collector's heartbeat goes
    stale: they suppress the dark-vessel and dark-aircraft alarms that a dead
    feed would otherwise manufacture, and emit an INFRASTRUCTURE_DEGRADED event
    scored 0.85.

    Nothing read that event. No correlation rule names the type, so it never
    became a correlation; the alert manager consumes CORRELATIONS,
    SCENARIOS_GENERATED and INTEL_BRIEFS rather than ENRICHED_EVENTS, so a 0.85
    event that never becomes a correlation could never become an alert.

    The stale heartbeat itself *is* surfaced -- /health/data reports every
    component's heartbeat age, and the HUD reads it. What was not surfaced is
    the consequence: that a scan did not run, so a reader looking at a quiet
    vessel_dark count cannot tell a quiet ocean from a suppressed sweep. This
    is that fact, written where the health route already looks.
    """
    if redis_client is None:
        return
    try:
        import json as _json
        from datetime import datetime, timezone

        raw = getattr(redis_client, "raw", redis_client)
        await raw.set(
            f"{SCAN_SUPPRESSION_PREFIX}{detector}",
            _json.dumps({
                "detector": detector,
                "component": component,
                "reason": reason,
                "at": datetime.now(timezone.utc).isoformat(),
            }),
            ex=SCAN_SUPPRESSION_TTL_SEC,
        )
    except Exception as _exc:
        # A health annotation must never be the reason a detector fails -- but
        # it must not vanish either, or the surface silently stops reporting
        # suppressions and reads as "nothing suppressed".
        swallowed("shared.heartbeat.record_scan_suppression", _exc)


async def clear_scan_suppression(redis_client: Any, detector: str) -> None:
    """The detector is scanning again."""
    try:
        raw = getattr(redis_client, "raw", redis_client)
        await raw.delete(f"{SCAN_SUPPRESSION_PREFIX}{detector}")
    except Exception as exc:
        swallowed("shared.heartbeat.clear_scan_suppression", exc)


async def suppressed_scans(redis_client) -> list:
    """Detectors currently declining to scan, newest first. [] when none."""
    if redis_client is None:
        return []
    out = []
    try:
        import json as _json

        raw = getattr(redis_client, "raw", redis_client)
        async for key in raw.scan_iter(match=f"{SCAN_SUPPRESSION_PREFIX}*", count=50):
            blob = await raw.get(key)
            if blob:
                out.append(_json.loads(blob if isinstance(blob, str) else blob.decode()))
    except Exception as _exc:
        swallowed("shared.heartbeat.suppressed_scans", _exc)
        return out
    return sorted(out, key=lambda r: r.get("at") or "", reverse=True)


def _normalize_profile(raw: Optional[str]) -> Optional[str]:
    if not raw:
        return None
    norm = raw.strip().lower()
    if norm in ("collectors", "analyst"):
        return "collectors"
    if norm in ("agents", "reasoning"):
        return "agents"
    if norm == "all":
        return "all"
    return None


async def get_all_heartbeats_status(
    redis_client: Any,
    custom_components: Optional[list] = None,
    *,
    profile: Optional[str] = None,
) -> dict:
    """
    Scans and evaluates health metrics across all registered Sentinel components.
    Returns comprehensive cluster status, latencies, and degradation metrics.
    """
    components = custom_components or ALL_KNOWN_COMPONENTS
    explicit_profile = _normalize_profile(profile) or _normalize_profile(os.getenv("SENTINEL_ACTIVE_PROFILE", ""))
    results = {}
    now = datetime.now(timezone.utc)
    healthy_count = 0
    degraded_count = 0
    dead_count = 0
    offline_count = 0

    if not redis_client:
        return {
            "system_status": "UNKNOWN",
            "healthy_ratio": 0.0,
            "components_count": len(components),
            "healthy_count": 0,
            "degraded_count": 0,
            "dead_count": 0,
            "offline_count": len(components),
            "detected_profile": explicit_profile or "unknown",
            "components": {c: {"status": "OFFLINE", "age_seconds": None, "last_seen": None} for c in components}
        }

    raw_redis = getattr(redis_client, "raw", redis_client)

    for comp in components:
        try:
            val = await raw_redis.get(f"sentinel:heartbeat:{comp}")
            if not val:
                results[comp] = {
                    "status": "OFFLINE",
                    "age_seconds": None,
                    "last_seen": None,
                    "metadata": {}
                }
                offline_count += 1
                continue

            data = json.loads(val) if isinstance(val, (str, bytes)) else val
            ts_str = data.get("ts") if isinstance(data, dict) else None
            meta = data.get("metadata", {}) if isinstance(data, dict) else {}
            suppressed = data.get("suppressed", {}) if isinstance(data, dict) else {}

            if not ts_str:
                results[comp] = {"status": "INVALID", "age_seconds": None, "last_seen": None, "metadata": meta}
                dead_count += 1
                continue

            last_hb = datetime.fromisoformat(ts_str)
            if last_hb.tzinfo is None:
                last_hb = last_hb.replace(tzinfo=timezone.utc)

            age = max(0.0, (now - last_hb).total_seconds())

            if age <= 45.0:
                status = "HEALTHY"
            elif age <= 120.0:
                status = "DEGRADED"
            else:
                status = "DEAD"

            # Liveness is not health.
            #
            # `age_seconds` answers whether a process wrote a heartbeat recently,
            # and every component does. So a consumer 68,937 messages behind and
            # diverging at 7.8 a second was HEALTHY, degraded_count was
            # structurally zero -- no input existed by which anything could be
            # graded degraded -- and the surface reported OPERATIONAL at 89.5%.
            #
            # This is the wedged-Ollama defect generalised: a probe that cannot
            # see the thing the service exists to do. A component that reports
            # its own progress is now graded on it, and one that reports nothing
            # is graded on liveness exactly as before, so nothing regresses for
            # components that have not been taught to publish it.
            impediment = _work_impediment(meta)
            if impediment and status == "HEALTHY":
                status = "DEGRADED"

            if status == "HEALTHY":
                healthy_count += 1
            elif status == "DEGRADED":
                degraded_count += 1
            else:
                dead_count += 1

            results[comp] = {
                "status": status,
                "age_seconds": round(age, 1),
                "last_seen": last_hb.isoformat(),
                "metadata": meta,
                # Named so an operator reading the endpoint learns why, rather
                # than seeing a status change with no stated cause.
                "impediment": impediment,
                # A component can be OK on every liveness measure and still be
                # discarding its input. Forwarded explicitly because this sits
                # beside `metadata` in the payload, so passing metadata through
                # would drop it.
                "suppressed": suppressed,
            }
        except Exception as e:
            results[comp] = {
                "status": "ERROR",
                "age_seconds": None,
                "last_seen": None,
                "error": str(e)
            }
            dead_count += 1

    total = len(components)

    if explicit_profile is not None:
        detected = explicit_profile
    elif custom_components is None:
        live_collectors = sum(
            1 for c in COLLECTOR_PROFILE_COMPONENTS if results.get(c, {}).get("status") not in (None, "OFFLINE")
        )
        live_agents = sum(
            1 for c in AGENTS_PROFILE_COMPONENTS if results.get(c, {}).get("status") not in (None, "OFFLINE")
        )
        if live_collectors > 0 and live_agents == 0:
            detected = "collectors"
        elif live_agents > 0 and live_collectors == 0:
            detected = "agents"
        elif live_collectors > 0 and live_agents > 0:
            detected = "all"
        else:
            detected = "unknown"
    else:
        detected = "unknown"

    if explicit_profile == "all":
        optional_set = frozenset()
    elif detected == "agents":
        optional_set = COLLECTOR_PROFILE_COMPONENTS
    else:
        optional_set = OPTIONAL_COMPONENTS

    # Components behind an inactive compose profile are expected to be absent in
    # that deployment mode. Exclude them from the denominator when offline, while
    # still reporting them and counting them if they are present and unhealthy.
    not_deployed = {
        c for c in components
        if c in optional_set and results.get(c, {}).get("status") == "OFFLINE"
    }
    for c in not_deployed:
        results[c]["status"] = "NOT_DEPLOYED"
    offline_count -= len(not_deployed)

    scored_total = total - len(not_deployed)
    healthy_ratio = healthy_count / scored_total if scored_total > 0 else 0.0

    if healthy_ratio >= 0.85:
        system_status = "OPERATIONAL"
    elif healthy_ratio >= 0.50:
        system_status = "DEGRADED"
    else:
        system_status = "CRITICAL"

    return {
        "system_status": system_status,
        "healthy_ratio": round(healthy_ratio, 3),
        "components_count": total,
        "scored_components_count": scored_total,
        "not_deployed_count": len(not_deployed),
        "healthy_count": healthy_count,
        "degraded_count": degraded_count,
        "dead_count": dead_count,
        "offline_count": offline_count,
        "detected_profile": detected,
        "timestamp": now.isoformat(),
        "components": results
    }

async def start_heartbeat_task(
    redis_client: Any,
    component: str,
    interval: int = 15,
    ttl: int = 120,
    metadata: Optional[Union[dict, Callable[[], dict]]] = None,
):
    """
    Background task loop that periodically touches heartbeat for a component.

    `metadata` may be a dict or a callable returning one, so a caller can
    publish state that changes between beats -- an agent roster, the models in
    use, per-agent counters. touch_heartbeat has always accepted metadata; this
    loop never passed any, so every consumer of it saw an empty dict. The
    /agents/processes route reads metadata["agents"] to build its roster and
    consequently reported active_agents_count: 0 with null names forever, while
    ten agents were running.
    """
    logger.info(f"Starting heartbeat loop for component: {component} (interval={interval}s, ttl={ttl}s)")
    while True:
        try:
            meta = metadata() if callable(metadata) else metadata
            await touch_heartbeat(redis_client, component, ttl=ttl, metadata=meta)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.debug(f"Heartbeat loop exception for {component}: {e}")

        # Mechanism liveness rides along with the heartbeat.
        #
        # Every service already runs this loop, which is the whole reason the
        # flush lives here: a liveness registry that each service had to
        # remember to drain would be one more mechanism nobody wired -- which
        # is precisely the defect it exists to detect. Hooking it to the beat
        # means declaring a mechanism is the only thing a caller has to do.
        #
        # Separately guarded: a liveness flush that broke the heartbeat would
        # take a service's health reporting down to record a counter.
        try:
            await liveness_flush(redis_client)
        except asyncio.CancelledError:
            break
        except Exception as e:
            # Counted, not whispered: this deployment emits no DEBUG lines, so
            # a flush failing here would be silent in exactly the way the
            # registry exists to make impossible.
            swallowed("utils.heartbeat.liveness_flush", e, logger, detail=component)

        # Here for the same reason: every long-running service has this loop.
        try:
            release_if_due(component)
        except Exception as e:
            swallowed("utils.heartbeat.memory_release", e, logger, detail=component)

        await asyncio.sleep(interval)

