import json
import logging
from datetime import datetime, timezone
from typing import Any

from shared.utils.serialization import iso_or_none
from shared.utils.agent_conclusions import (
    AGENT_CORRELATION_ANALYSIS_PREFIX,
    HAWKES_BRANCHING_RATIOS_KEY,
    MACRO_INVERSE_CORRELATION_PREFIX,
    MACRO_RATES_REGIME_KEY,
    MACRO_SPREAD_2Y10Y_KEY,
    TRADFI_BACKFILL_REPORT_KEY,
)

from shared.utils.agent_conclusions import is_open_prediction, is_prediction_key, scorecard_scope
from shared.utils.alert_wording import shown
from shared.utils.agent_standing import RECORD_ONLY_SUMMARY, proven_agents
from shared.utils.country_risk import COUNTRY_RISK_KEY
from shared.utils.filings_keys import PROMINENT_CIKS_KEY
from fastapi import APIRouter, Depends, HTTPException
from services.api_gateway.dependencies import get_db, get_redis_client, require_pro
from shared.utils.agent_conclusions import PREDICTIONS_KEY_PATTERN
from shared.utils.heartbeat import get_all_heartbeats_status
from shared.utils.quiet_failures import swallowed

# The calibration hashes, named where they are written.
#
# Both were typed out here as literals while market_calibration.py defines
# them as FORECAST_KEY and RESOLVED_KEY. This panel counts forecasts and
# resolutions; a rename on the writing side would have left it reporting
# zero of each, which is indistinguishable from a calibration loop that has
# not started.
from services.reasoning.market_calibration import FORECAST_KEY, RESOLVED_KEY

logger = logging.getLogger("api-gateway.agents")

# Heartbeat components the LLM swarm publishes under, one per compose tier.
AGENT_TIER_COMPONENTS = ["agents-heavy", "agents-fast"]

router = APIRouter(prefix="/api/v1/agents", tags=["Agentic Intelligence"])

MAX_PREDICTION_KEYS = 5000


async def count_open_predictions(raw: Any, now: datetime) -> int:
    """Predictions still inside their horizon. The pattern also matches claim keys and per-ticker indexes, so every match used to be
    counted, up to 500."""
    keys: list = []
    cursor = 0
    while len(keys) < MAX_PREDICTION_KEYS:
        cursor, batch = await raw.scan(cursor=cursor, match=PREDICTIONS_KEY_PATTERN, count=500)
        keys.extend(k for k in batch or [] if is_prediction_key(k))
        if cursor == 0:
            break
    blobs = await raw.mget(keys[:MAX_PREDICTION_KEYS]) if keys else []     # a set under the pattern (by_ticker) reads as None
    return sum(1 for blob in blobs if is_open_prediction(blob, now))


def _outcome_of(row: Any) -> dict:
    """A scenario that has not been judged is "unresolved": no verdict is not a wrong one."""
    verdict = row.get("outcome_correct") if row.get("resolved_at") else None
    status = "unresolved" if verdict is None else ("right" if verdict else "wrong")
    return {"status": status, "outcome_correct": verdict, "resolved_at": iso_or_none(row.get("resolved_at"))}


# The agent swarm itself is the paid tier.
@router.get("/processes", dependencies=[Depends(require_pro("reasoning"))])
async def get_agent_processes(redis = Depends(get_redis_client)):
    """Report the LLM swarm's real composition, liveness, and recent decisions.

    Every field is derived from runtime state. Where a signal is unavailable the
    response says so explicitly rather than substituting a plausible-looking
    default -- an operator cannot act on a status that is always "RUNNING".
    """
    # Roster and liveness come from the heartbeats each tier publishes, which
    # carry the models and agent names that process is actually running.
    hb = await get_all_heartbeats_status(redis, custom_components=AGENT_TIER_COMPONENTS)
    tier_status = hb.get("components", {})

    agents = []
    for component in AGENT_TIER_COMPONENTS:
        entry = tier_status.get(component, {})
        status = entry.get("status", "OFFLINE")
        meta = entry.get("metadata") or {}
        tier = component.replace("agents-", "")

        for agent_name in sorted(meta.get("agents") or []):
            agents.append({
                "name": agent_name,
                "tier": tier,
                "group_id": f"agent-{agent_name.replace('_', '-')}",
                "model": meta.get("model") or None,
                "fallback_model": meta.get("fallback_model") or None,
                "status": status,
                "last_seen": entry.get("last_seen"),
                "heartbeat_age_seconds": entry.get("age_seconds"),
            })

        if not meta.get("agents"):
            # The tier is not reporting a roster. Say which tier and why rather
            # than omitting it, so a stopped profile is distinguishable from a
            # crashed one.
            agents.append({
                "name": None,
                "tier": tier,
                "group_id": None,
                "model": None,
                "fallback_model": None,
                "status": status,
                "last_seen": entry.get("last_seen"),
                "heartbeat_age_seconds": entry.get("age_seconds"),
                "detail": (
                    "Tier is not deployed (run with --profile agents)"
                    if status in ("NOT_DEPLOYED", "OFFLINE")
                    else "Tier is running but has not published an agent roster"
                ),
            })

    running = [a for a in agents if a["status"] == "HEALTHY" and a["name"]]

    # Recent decisions, if the swarm has published any.
    decisions = []
    decisions_available = False
    if redis:
        try:
            cursor = 0
            keys = []
            while True:
                # COUNT is keys examined per round trip, not matches returned. At
                # 50 a keyspace of ~100k with no decision keys took ~2,000 trips
                # (4.5 s per call, on every poll of the roster); at 1,000, ~0.2 s.
                cursor, scan_keys = await redis.raw.scan(cursor=cursor, match="sentinel:agent:decision:*", count=1000)
                if scan_keys:
                    keys.extend(scan_keys)
                if cursor == 0 or len(keys) >= 15:
                    break
            decisions_available = True
            if keys:
                values = await redis.raw.mget(keys[:15])
                for val in values:
                    if val:
                        try:
                            decisions.append(json.loads(val if isinstance(val, str) else val.decode("utf-8")))
                        except Exception as _exc:
                            swallowed("api_gateway.routes.agents.get_agent_processes", _exc, logger)
        except Exception as e:
            logger.warning(f"Error fetching agent decisions from Redis: {e}")

    decisions.sort(key=lambda d: str(d.get("timestamp") or ""), reverse=True)

    return {
        "active_agents_count": len(running),
        "reporting_tiers": {
            c: tier_status.get(c, {}).get("status", "OFFLINE") for c in AGENT_TIER_COMPONENTS
        },
        "agents": agents,
        "recent_decisions_count": len(decisions),
        "recent_decisions": decisions,
        # Distinguishes "the swarm made no decisions" from "we could not ask".
        "decisions_source": (
            "runtime" if decisions_available else "unavailable"
        ),
        "data_provenance": "live_measurement",
    }


@router.get("/swarm", dependencies=[Depends(require_pro("reasoning"))])
async def get_swarm_intelligence(redis=Depends(get_redis_client), db=Depends(get_db)):
    """What the swarm currently believes, as opposed to whether it is running.

    /processes answers "are the agents alive". Nothing answered "what have they
    concluded" -- the consensus report, the open bulletins, the per-agent
    scorecards and the calibration record were all computed, persisted to Redis
    and exposed nowhere, so the Agent Swarm page had no real data to render and
    fell back to a hardcoded list of invented statistics.

    Every field reports what is actually there. Empty is a real answer and is
    returned as empty, never as a plausible-looking default: an operator cannot
    act on a screen that always shows activity.
    """
    raw = getattr(redis, "raw", redis)

    consensus: dict = {}
    try:
        blob = await raw.get("sentinel:consensus:latest")
        if blob:
            consensus = json.loads(blob if isinstance(blob, str) else blob.decode("utf-8"))
    except Exception as e:
        logger.debug("Consensus unavailable: %s", e)

    async def _scan(pattern: str, cap: int = 200) -> list:
        found, cursor = [], 0
        while len(found) < cap:
            cursor, keys = await raw.scan(cursor=cursor, match=pattern, count=100)
            found.extend(keys or [])
            if cursor == 0:
                break
        return found[:cap]

    bulletins = []
    try:
        keys = await _scan("sentinel:bulletins:*", 60)
        keys = [k for k in keys if not str(k).endswith(":stream")]
        for blob in (await raw.mget(keys) if keys else []):
            if not blob:
                continue
            try:
                bulletins.append(json.loads(blob if isinstance(blob, str) else blob.decode("utf-8")))
            except (ValueError, TypeError):
                continue
    except Exception as e:
        logger.debug("Bulletins unavailable: %s", e)

    scorecards = []
    try:
        keys = await _scan("sentinel:agents:scorecard:*", 60)
        for key, blob in zip(keys, await raw.mget(keys) if keys else []):
            if not blob:
                continue
            try:
                card = json.loads(blob if isinstance(blob, str) else blob.decode("utf-8"))
                card["scope"] = scorecard_scope(key.decode() if isinstance(key, bytes) else str(key))
                scorecards.append(card)
            except (ValueError, TypeError):
                continue
    except Exception as e:
        logger.debug("Scorecards unavailable: %s", e)

    open_predictions = 0
    try:
        open_predictions = await count_open_predictions(raw, datetime.now(timezone.utc))
    except Exception as _exc:
        swallowed("api_gateway.routes.agents.get_swarm_intelligence", _exc, logger)

    # The wargamer's predictions, which until now nothing read.
    #
    # agent_predictions had no reader anywhere in the codebase. That is why five
    # of its six columns could sit at their defaults across all 30 rows without
    # anything noticing: prediction_id was the literal "wargame_sim", confidence
    # was 0.0, and correlation_id was empty, so no row could be joined back to
    # the cluster that caused it. A write-only table cannot report that what it
    # holds is wrong.
    #
    # The wargamer's own scenario rows only (27 Nov 2026): every agent's price calls are now stored the moment they are made, so the
    # newest 24 rows of the whole table were whatever any agent had just said. A scenario row names no ticker; the wargamer's price
    # calls do, and the oldest scenario rows predate the agent_name column. The filter is inside the CTE, before the LIMIT.
    #
    # The correlation_id is matched against the uuid pattern before casting.
    # Rows written before the field mapping was corrected hold an empty string,
    # and casting those raises rather than returning null.
    wargame_predictions = []
    try:
        rows = await db.query("""
            WITH recent AS (
                SELECT prediction_id, correlation_id, predicted_target,
                       confidence, recommendations, occurred_at, resolved_at, outcome_correct,
                       CASE WHEN correlation_id ~ '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
                            THEN correlation_id::uuid END AS cid
                FROM agent_predictions
                WHERE ticker IS NULL AND (agent_name IS NULL OR agent_name LIKE 'adversarial_wargamer%')
                ORDER BY occurred_at DESC
                LIMIT 24
            )
            SELECT r.prediction_id, r.correlation_id, r.predicted_target,
                   r.confidence, r.recommendations, r.occurred_at, r.resolved_at, r.outcome_correct,
                   c.rule_name
            FROM recent r
            LEFT JOIN correlations c ON c.correlation_id = r.cid
            ORDER BY r.occurred_at DESC
        """)
        for row in rows or []:
            wargame_predictions.append({
                "prediction_id": row.get("prediction_id"),
                "correlation_id": row.get("correlation_id") or None,
                "predicted_target": row.get("predicted_target"),
                # Published by the wargamer as cascade_failure_probability and
                # stored 0-1. It is that probability, not a self-reported
                # confidence in the prediction, and is labelled accordingly.
                "cascade_probability": row.get("confidence"),
                "recommendations": row.get("recommendations") or [],
                "occurred_at": (
                    iso_or_none(row.get("occurred_at"))
                ),
                "caused_by": shown(row["rule_name"]) if row.get("rule_name") else None,
                **_outcome_of(row),
            })
    except Exception as e:
        # Empty is a real answer here, as everywhere else in this response.
        logger.debug("Wargame predictions unavailable: %s", e)

    calibration = {"paired_forecasts": 0, "resolved": 0}
    try:
        calibration["paired_forecasts"] = int(
            await raw.hlen(FORECAST_KEY) or 0
        )
        calibration["resolved"] = int(
            await raw.hlen(RESOLVED_KEY) or 0
        )
    except Exception as _exc:
        swallowed("api_gateway.routes.agents.get_swarm_intelligence", _exc, logger)

    country_risk = None
    try:
        country_risk = json.loads(await raw.get(COUNTRY_RISK_KEY) or "null")
    except Exception as _exc:
        swallowed("api_gateway.routes.agents.get_swarm_intelligence", _exc, logger)

    signals = consensus.get("consensus_signals") or []
    return {
        # Places, ships and aircraft: they have no price, so they are never listed among the consensus signals.
        "situational_consensus": (consensus.get("situational_consensus") or [])[:12],
        "country_risk": country_risk,
        "consensus": {
            # The engine is switched off while no agent is proven, so the reason is said here instead.
            "summary": consensus.get("summary") or ("" if proven_agents() else RECORD_ONLY_SUMMARY),
            "generated_at": consensus.get("generated_at"),
            "agents_reporting": consensus.get("agents_reporting") or [],
            "stale_agents": consensus.get("stale_agents") or [],
            "contradictions": len(consensus.get("contradictions") or []),
            # Corroborated and single-agent counted apart. A signal carried by
            # one agent is a lead, not a consensus, and collapsing the two is
            # how one opinion acquires the authority of the swarm.
            "corroborated_signals": [s for s in signals if (s.get("contributing_agents") or 0) > 1][:12],
            "single_agent_signals": [s for s in signals if (s.get("contributing_agents") or 0) <= 1][:12],
            # Instruments and everything else counted apart, for the same
            # reason. Measured live, five of eleven subjects were flight
            # callsigns and vessel names -- ETD8MY, FDX10, JAL8664, SAMANYOLU,
            # RAGNAR -- each carrying `direction: "bearish"` and a
            # consensus_score in the same shape as TSLA. A reader cannot act on
            # "bearish ETD8MY", and nothing on this response said it was an
            # aircraft.
            "non_instrument_signals": [s for s in signals if not s.get("asset_class")][:12],
        },
        "bulletins": sorted(
            bulletins, key=lambda b: b.get("created_at") or "", reverse=True
        )[:24],
        "scorecards": sorted(
            scorecards, key=lambda s: s.get("consensus_weight") or 0, reverse=True
        ),
        "open_predictions": open_predictions,
        "wargame_predictions": wargame_predictions,
        "calibration": calibration,
    }


# ── The agent tier's persisted conclusions ───────────────────────────────────

# Seven keys were written by one service and read by nothing at all -- each
# appeared exactly once in the repository, at the line that wrote it. They are
# not bookkeeping: the macro engine's rates regime, its inverse-correlation
# pairs and a hundred-point history of the 2s10s spread are the outputs of the
# work that engine exists to do, and the Hawkes branching ratios are the
# cross-domain excitation matrix the correlation service learns.
#
# Giving them a reader is the smaller half of the fix. The larger half is that
# a conclusion with no surface is indistinguishable from a conclusion that was
# never reached, and this endpoint makes the difference checkable: every field
# below reports `null` when its key is absent, so "the engine has not run" and
# "the engine ran and found nothing" stay apart.
_CONCLUSION_KEYS = {
    "rates_regime": MACRO_RATES_REGIME_KEY,
    "hawkes_branching_ratios": HAWKES_BRANCHING_RATIOS_KEY,
    "tradfi_backfill": TRADFI_BACKFILL_REPORT_KEY,
}


@router.get("/conclusions", dependencies=[Depends(require_pro("reasoning"))])
async def get_agent_conclusions(redis=Depends(get_redis_client)):
    """What the agent tier has concluded and stored, as it stored it.

    Read-only and unaggregated on purpose: this is the raw persisted state, so a
    reader comparing it against what a dashboard claims can see which of the two
    is wrong.
    """
    if not redis:
        raise HTTPException(status_code=503, detail="State store is unavailable.")
    raw = redis.raw
    out = {}

    for field, key in _CONCLUSION_KEYS.items():
        out[field] = None
        try:
            blob = await raw.get(key)
            if blob:
                text = blob if isinstance(blob, str) else blob.decode("utf-8")
                try:
                    out[field] = json.loads(text)
                except json.JSONDecodeError:
                    out[field] = text
        except Exception as _exc:
            swallowed(f"api_gateway.routes.agents.conclusions.{field}", _exc, logger)

    # The 2s10s spread is a list rather than a document: rpush'd and trimmed to
    # a hundred points, and never read until now.
    out["yield_spread_2y10y_bps"] = None
    try:
        series = await raw.lrange(MACRO_SPREAD_2Y10Y_KEY, 0, -1)
        if series:
            values = []
            for item in series:
                text = item if isinstance(item, str) else item.decode("utf-8")
                try:
                    values.append(float(text))
                except (TypeError, ValueError):
                    continue
            out["yield_spread_2y10y_bps"] = {
                "points": values,
                "latest": values[-1] if values else None,
                "inverted": (values[-1] < 0) if values else None,
            }
    except Exception as _exc:
        swallowed("api_gateway.routes.agents.conclusions.spread", _exc, logger)

    # Pair-scoped keys, scanned rather than listed: the writers key them by the
    # pair they describe.
    for field, pattern in (
        ("inverse_correlations", f"{MACRO_INVERSE_CORRELATION_PREFIX}*"),
        ("correlation_analysis", f"{AGENT_CORRELATION_ANALYSIS_PREFIX}*"),
    ):
        rows = []
        try:
            async for key in raw.scan_iter(match=pattern, count=100):
                name = key.decode() if isinstance(key, bytes) else str(key)
                blob = await raw.get(name)
                if not blob:
                    continue
                text = blob if isinstance(blob, str) else blob.decode("utf-8")
                try:
                    payload = json.loads(text)
                except json.JSONDecodeError:
                    payload = text
                # Everything after the prefix: an inverse-correlation key names both sides (macro asset:ticker).
                rows.append({"key": name.removeprefix(pattern[:-1]), "value": payload})
        except Exception as _exc:
            swallowed(f"api_gateway.routes.agents.conclusions.{field}", _exc, logger)
        out[field] = rows

    # A curated set the filings collector builds and nothing consulted.
    out["prominent_ciks"] = None
    try:
        members = await raw.smembers(PROMINENT_CIKS_KEY)
        if members is not None:
            out["prominent_ciks"] = sorted(
                (m.decode() if isinstance(m, bytes) else str(m)) for m in members
            )
            # Names beside the numbers: a CIK means nothing to a reader. A fund not in
            # the curated table still shows, by its number.
            from services.api_gateway.routes.filings import PROMINENT_FILERS
            out["prominent_filers"] = sorted(
                ({"cik": c, "name": (PROMINENT_FILERS.get(c) or {}).get("name") or c} for c in out["prominent_ciks"]),
                key=lambda f: f["name"],
            )
    except Exception as _exc:
        swallowed("api_gateway.routes.agents.conclusions.ciks", _exc, logger)

    return out
