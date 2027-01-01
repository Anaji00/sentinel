"""
services/reasoning/main.py  

ENTERPRISE REASONING ORCHESTRATOR (OLLAMA EDITION)
==================================================
Consumes Tier 2+ correlated clusters from Kafka.
Feeds raw data + Graph DB context + ML Scores into Ollama.
Synthesizes tactical scenarios, stores them, broadcasts to Kafka, 
and CLOSES THE LOOP by autonomously updating Redis watchlists.
"""

import asyncio
import json
import math
import logging
from typing import Any, Dict, Optional
from shared.utils import code_version
from shared.utils import wallet_flows
from shared.utils.agent_conclusions import (
    AGENT_CORRELATION_ANALYSIS_PREFIX,
)
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.utils.logging import setup_sentinel_logging

logger = setup_sentinel_logging("reasoning.orchestrator", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))
CODE = code_version.of_file(__file__)          # stamped on the alert a requested scenario hangs from

# Supporting events a cluster must cite before it can be scheduled for scenario
# generation. One is enough to make it a claim about something observed; zero
# means the trigger id refers to nothing in the store.
MIN_SUPPORTING_EVENTS = 1

# The most supporting events any publisher attaches to a cluster.
#
# `services.correlation.main` truncates at ten on the rule path and at three on
# the semantic path; nothing writes more. It is the top of the breadth scale
# below, and it lives here as a name so the next change to either cap is a
# change to one number rather than a silent narrowing of the ranking.
MAX_CITED_EVENTS = 10

from shared.kafka import SentinelConsumer, SentinelProducer, Topics
from shared.models import CorrelationCluster, AlertTier
from shared.db import get_timescale, get_redis

from services.reasoning.context_builder    import ContextBuilder
from services.reasoning.scenario_generator import HOSTED_PROMPT_CHARS, SCENARIO_TOKEN_BUDGET, ScenarioGenerator
from services.reasoning import scenario_research
from shared.utils import synthesis_priority
from shared.utils.family_window import FamilyWindow
from shared.utils.waiting_alerts import WaitingAlerts
from shared.utils.producer_grades import graded_name, rule_family
from shared.utils import scenario_gates as gates
from services.reasoning.scenario_tracker   import ScenarioTracker
from services.reasoning.pattern_library    import PatternLibrary
from shared.utils.freshness import is_stale

# Reasoning is slower by nature than correlation -- a scenario is minutes of
# inference, not microseconds of window arithmetic -- so it gets a longer
# window than the 900s the correlation engine uses. An hour is still well
# inside "current" for a geopolitical or market judgement, and well outside the
# eight-hour backlog a single overnight suspend produced.
REASONING_MAX_CLUSTER_AGE_SEC = int(os.getenv("REASONING_MAX_CLUSTER_AGE_SEC", "3600"))
from shared.utils.inference_budget import InferenceBudget
from shared.utils.tasks import safe_create_task
from shared.utils.dlq_payload import encode_dlq_payload
from shared.utils.backpressure import declare_pressure, clear_pressure
from shared.utils.rule_feedback import MIN_FIRINGS_FOR_CONVERSION, conversion_rates, conversion_weight
from shared.utils.instrument_reach import cluster_reaches_instrument
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils import hosted_llm, market_expiry, reasoning_switches
from shared.utils.scenario_initial_state import build_initial_state
from shared.utils.heartbeat import start_heartbeat_task

def _jsonable(value):
    """Plain data from Pydantic models, for a json.dumps that cannot see them.

    `json.dumps(scenario.hypotheses)` was handed a list of ScenarioHypothesis
    instances and raised "Object of type ScenarioHypothesis is not JSON
    serializable" -- caught by the enclosing handler, logged, and swallowed. The
    scenario was still broadcast to Kafka, so the pipeline looked healthy from
    every angle except the one that mattered: the scenarios table stood at zero
    rows for the entire life of the deployment.
    """
    if isinstance(value, list):
        return [_jsonable(v) for v in value]
    if isinstance(value, dict):
        return {k: _jsonable(v) for k, v in value.items()}
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    if hasattr(value, "dict"):
        return value.dict()
    return value


def _narrative_summary(scenario) -> str:
    """A one-paragraph account of what this scenario says, for list views.

    Composed from what the scenario already contains rather than asked of a
    model: the column was empty on every row, and the platform affords about
    thirty-five inferences an hour, so spending one to restate an analysis it
    has already produced would be the wrong trade. The leading hypothesis is the
    one the confidence refers to, so it is the one worth naming here.

    It says what the headline does not: which hypothesis the confidence refers
    to, how confident the system is, and why the scenario matters.
    """
    # The headline is deliberately not repeated here.
    #
    # This opened with it, and every surface that renders a narrative_summary
    # renders the headline directly above it -- so the list view showed
    # "XRPUSDT Signals Reveal Geopolitical Shifts and Cryptocurrency Trends"
    # twice, once as the title and again as the first clause of its own summary.
    # A summary that begins by restating the thing it sits under wastes the only
    # line a reader gets to learn something new.
    parts = []

    hypotheses = list(getattr(scenario, "hypotheses", None) or [])
    if hypotheses:
        lead = max(
            hypotheses,
            key=lambda h: float(getattr(h, "probability", 0) or 0),
        )
        label = str(getattr(lead, "label", "") or "").strip()
        probability = getattr(lead, "probability", None)
        if label:
            if probability is not None:
                parts.append(f"Leading hypothesis: {label} ({probability}%).")
            else:
                parts.append(f"Leading hypothesis: {label}.")

    confidence = getattr(scenario, "confidence_overall", None)
    if confidence is not None:
        parts.append(f"Overall confidence {confidence}%.")

    significance = str(getattr(scenario, "significance", "") or "").strip()
    if significance:
        parts.append(significance)

    return " ".join(p for p in parts if p)[:2000]


async def _save_scenario(db, scenario, origin: str = "", stock_section: Optional[dict] = None) -> bool:
    """Persists the AI-generated scenario to PostgreSQL for frontend retrieval.
    True when the row was written."""
    try:
        await db.execute("""
            INSERT INTO scenarios (
                scenario_id, correlation_id, status,
                headline, significance, hypotheses,
                recommended_monitoring, confidence_overall,
                confidence_rationale, supporting_event_ids,
                trace_id, narrative_summary,
                primary_entity_id, primary_entity_name, initial_state
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::uuid[],$11::uuid,$12,$13,$14,$15)
        """, 
            scenario.scenario_id,
            scenario.correlation_id,
            scenario.status.value,
            scenario.headline,
            scenario.significance,
            # The list itself, not json.dumps(...) of it. The connection pool
            # registers a jsonb codec whose encoder is already json.dumps, so a
            # pre-serialised string is encoded a second time and lands as a
            # jsonb *string* rather than an array -- jsonb_typeof() returns
            # "string" and every reader that indexes into it gets nothing.
            _jsonable(scenario.hypotheses),
            scenario.recommended_monitoring,
            scenario.confidence_overall,
            scenario.confidence_rationale,
            # The insert named nine columns and the table defines thirteen, so
            # this one stayed null on every row ever written.
            [str(e) for e in (scenario.supporting_event_ids or [])],
            # Carried on the model since it was written and never persisted, so
            # a scenario could not be joined back to the events and inferences
            # that produced it -- which is the one thing a trace id is for.
            #
            # None rather than "" when absent: the column is uuid, and an empty
            # string fails the cast and takes the whole insert with it.
            (str(getattr(scenario, "trace_id", "") or "").strip() or None),
            _narrative_summary(scenario),
            # The subject. `Scenario` resolves both of these from `entity_ids`
            # and `entity_names` in a validator on every scenario it builds,
            # and the table had no column to put them in -- so the feed's
            # scenario card and its detail modal, which both read
            # `primary_entity_name`, showed "Multi-Entity" for every scenario
            # the platform has ever produced, including the single-entity ones.
            (scenario.primary_entity_id or None),
            (scenario.primary_entity_name or None),
            # P6 Phase 0: the generator's own probabilities and confidence, before any tracker update (a dict for the jsonb codec, as with hypotheses above).
            # With the arm of the stock facts comparison (shared/utils/stock_section_trial.py), when it had any to show.
            {**build_initial_state(scenario.hypotheses, scenario.confidence_overall, scenario.correlation_id, origin),
             **({"stock_section": stock_section} if stock_section else {})},
        )
        logger.info("✅ Intelligence Synthesis Saved: %s", scenario.headline[:80])
        return True
    except Exception as e:
        logger.error("Error saving scenario %s to DB: %s", scenario.scenario_id, e, exc_info=True)
        return False

async def apply_autonomous_feedback(scenario, redis_client):
    """
    Parses output for crypto wallets. 
    (Equity tickers are now handled deterministically by the QuantResearcherAgent).
    """
    monitoring_text = str(scenario.recommended_monitoring)
    wallets = set(wallet_flows.ADDRESS.findall(monitoring_text))
    for wallet in wallets:
        is_new = await redis_client.raw.sadd("sentinel:watched:wallets", wallet)
        if is_new:
            await redis_client.raw.expire("sentinel:watched:wallets", 2592000)
            logger.warning("🤖 AUTONOMOUS PIVOT: Instructing Crypto collector to track wallet %s", wallet)

_TIER_ORDER = ["WATCH", "ALERT", "ELEVATED", "INTELLIGENCE", "CRITICAL"]


def tier_warrants_synthesis(tier) -> bool:
    """Only clusters at REASONING_MIN_TIER or above get a model-written scenario.

    Measured 8 October: scenarios for every cluster from ALERT up took ten of
    the fourteen completions the shared model managed in an hour, about four
    and a half minutes each, ahead of the stock tier. On 5 October the alert
    tiers measured miscalibrated -- tier-5 alerts moved prices less than an
    ordinary window -- so the lower tiers bought little for that cost."""
    floor = os.getenv("REASONING_MIN_TIER", "INTELLIGENCE").strip().upper()
    name = str(getattr(tier, "value", tier)).upper()
    try:
        return _TIER_ORDER.index(name) >= _TIER_ORDER.index(floor)
    except ValueError:
        return name != "WATCH"


SCENARIO_DAILY_CAP = int(os.getenv("SCENARIO_DAILY_CAP", "12"))
# No family takes more than this many of the day's scenarios, and an alert needs this much behind it (shared/utils/synthesis_priority.py).
# 0 for the second turns the evidence test off; a large first turns the share off.
SCENARIO_FAMILY_DAILY_CAP = int(os.getenv("SCENARIO_FAMILY_DAILY_CAP", "3"))
SCENARIO_MIN_EVIDENCE = int(os.getenv("SCENARIO_MIN_EVIDENCE", "1"))
# How long alerts on a family's limited places are collected before the strongest is taken (shared/utils/family_window.py). 0: first come.
SCENARIO_FAMILY_HOLD_SEC = int(os.getenv("SCENARIO_FAMILY_HOLD_SEC", "600"))
# What one scenario takes of the hosted writer's quota: its prompt, the answer's schema and the answer.
SCENARIO_TOKENS = HOSTED_PROMPT_CHARS // hosted_llm.CHARS_PER_TOKEN + 600 + SCENARIO_TOKEN_BUDGET
_RETIRED_CACHE: dict = {"at": 0.0, "rules": set()}
_RETIRED_TTL_SEC = 3600


async def retired_rules(redis_client) -> set:
    """Equity rules graded against prices with no edge (services/agents/grader.py):
    measured 8 October, none of the busiest preceded moves larger than the
    stock's normal ones. Their clusters still alert and are stored; they no
    longer take a model-written scenario."""
    import time as _time
    if _time.time() - _RETIRED_CACHE["at"] < _RETIRED_TTL_SEC:
        return _RETIRED_CACHE["rules"]
    rules: set = set()
    try:
        from shared.utils.producer_grades import uninformative_rules
        from shared.utils.signal_store import PRODUCER_GRADES_KEY
        raw = getattr(redis_client, "raw", redis_client)
        blob = await raw.get(PRODUCER_GRADES_KEY)
        if blob:
            rules = uninformative_rules(json.loads(blob if isinstance(blob, str) else blob.decode("utf-8")))
    except Exception as exc:
        swallowed("reasoning.retired_rules", exc, logger)
    _RETIRED_CACHE.update(at=_time.time(), rules=rules)
    return rules


async def family_warrants_synthesis(cluster: CorrelationCluster, redis_client) -> bool:
    """A scenario for an ALERT-or-above cluster whose family is graded to
    precede bigger moves than its stocks' own headline days (producer_grades.
    move_flagging_families: geopolitical cascade among them), within
    SCENARIO_DAILY_CAP a day. Since quant and Hawkes clusters stopped reaching
    INTELLIGENCE (29 Oct 2026) nothing did, and the generator sat idle while
    the families that carry signal fired at ALERT."""
    if str(getattr(cluster.alert_tier, "value", cluster.alert_tier)).upper() in ("WATCH", ""):
        return False
    from shared.utils.producer_grades import move_flagging_families, rule_family
    raw = getattr(redis_client, "raw", redis_client)
    try:
        from shared.utils.signal_store import PRODUCER_GRADES_KEY
        blob = await raw.get(PRODUCER_GRADES_KEY)
        family = rule_family(cluster.rule_name)
        if rule_family(graded_name(cluster.rule_id, cluster.rule_name)) not in move_flagging_families(json.loads(blob) if blob else None):
            return False
        # Before either count is spent: an alert that holds only the claim that things are related takes no one's place.
        points, _ = synthesis_priority.evidence(cluster)
        if points < SCENARIO_MIN_EVIDENCE:
            dropped("reasoning.scenario_nothing_behind_it", f"{cluster.rule_id}: nothing measured or observed behind the alert", logger,
                    variant=family)
            return False
        today = datetime.now(timezone.utc).date().isoformat()
        family_key = f"sentinel:scenarios:family:{today}:{family}"
        used = int(await raw.incr(family_key))
        if used == 1:
            await raw.expire(family_key, 2 * 86400)
        if used > SCENARIO_FAMILY_DAILY_CAP:
            dropped("reasoning.scenario_family_share", f"{family}: its {SCENARIO_FAMILY_DAILY_CAP} for today are used", logger, variant=family)
            return False
        key = f"sentinel:scenarios:auto:{today}"
        n = int(await raw.incr(key))
        if n == 1:
            await raw.expire(key, 2 * 86400)
    except Exception as exc:
        swallowed("reasoning.family_gate", exc, logger)
        return False
    return n <= SCENARIO_DAILY_CAP


def _text(v: Any) -> Any:
    if isinstance(v, (set, list, tuple, frozenset)):
        return {_text(x) for x in v}
    return v.decode() if isinstance(v, bytes) else v


async def note_family(cluster: CorrelationCluster, redis_client) -> None:
    """Records that this cluster's rule family alerted on its subject: the peer rule's corroboration reads it."""
    subject = gates.subject_of(cluster.primary_entity_id)
    if not subject:
        return
    raw = getattr(redis_client, "raw", redis_client)
    key = gates.SEEN_KEY.format(subject=subject)
    try:
        await raw.hset(key, rule_family(cluster.rule_name), time.time())
        await raw.expire(key, gates.CORROBORATION_HOURS * 3600 + 7200)
    except Exception as exc:
        swallowed("reasoning.note_family", exc, logger)


async def note_scenario(cluster: CorrelationCluster, redis_client) -> None:
    """Records that the subject now has a living scenario from this family."""
    subject = gates.subject_of(cluster.primary_entity_id)
    if not subject:
        return
    raw = getattr(redis_client, "raw", redis_client)
    key = gates.CITED_KEY.format(subject=subject)
    try:
        await raw.sadd(key, rule_family(cluster.rule_name))
        await raw.expire(key, gates.LIVING_DAYS * 86400)
    except Exception as exc:
        swallowed("reasoning.note_scenario", exc, logger)


async def scenario_refusal(cluster: CorrelationCluster, redis_client) -> Optional[str]:
    """Why this alert can get no scenario, or None. Reads only: asked before the model slot is claimed, because a
    refusal found after the claim cost every alert that arrived while it was held (13 Dec 2026)."""
    from shared.utils.producer_grades import is_uninformative, move_flagging_families, rule_family
    from shared.utils.signal_store import PRODUCER_GRADES_KEY
    if is_uninformative(graded_name(cluster.rule_id, cluster.rule_name), await retired_rules(redis_client)):
        return "rule_graded_uninformative"
    if reasoning_switches.on(reasoning_switches.NO_EXPIRED_BETS) and market_expiry.alert_expired(
            cluster.primary_domain, cluster.primary_entity_id, cluster.summary_headline, datetime.now(timezone.utc)):
        return "expired_bet"
    if tier_warrants_synthesis(cluster.alert_tier):
        return None
    if str(getattr(cluster.alert_tier, "value", cluster.alert_tier)).upper() in ("WATCH", ""):
        return "watch_tier"
    raw = getattr(redis_client, "raw", redis_client)
    try:
        blob = await raw.get(PRODUCER_GRADES_KEY)
        family = rule_family(cluster.rule_name)
        if rule_family(graded_name(cluster.rule_id, cluster.rule_name)) not in move_flagging_families(json.loads(blob) if blob else None):
            return "family_not_graded_to_flag_moves"
        if synthesis_priority.evidence(cluster)[0] < SCENARIO_MIN_EVIDENCE:
            return "scenario_nothing_behind_it"
        subject = gates.subject_of(cluster.primary_entity_id)
        if subject:
            if gates.adds_nothing_new(family, _text(await raw.smembers(gates.CITED_KEY.format(subject=subject)) or ())):
                return "scenario_nothing_new"
            if family == gates.PEER_FAMILY:
                seen = {_text(k): float(_text(v)) for k, v in (await raw.hgetall(gates.SEEN_KEY.format(subject=subject)) or {}).items()}
                board = json.loads(await raw.get(gates.BOARD_KEY) or "{}").get("subjects", [])
                if not gates.corroborated(family, subject, seen, [b.get("subject") for b in board], time.time()):
                    return "peer_uncorroborated"
        today = datetime.now(timezone.utc).date().isoformat()
        if int(await raw.get(f"sentinel:scenarios:family:{today}:{family}") or 0) >= SCENARIO_FAMILY_DAILY_CAP:
            return "scenario_family_share"
        if int(await raw.get(f"sentinel:scenarios:auto:{today}") or 0) >= SCENARIO_DAILY_CAP:
            return "scenario_daily_cap"
    except Exception as exc:
        swallowed("reasoning.scenario_refusal", exc, logger)
        return "gate_unreadable"
    return None


_TOLD_SQL = """
    SELECT 1 FROM scenarios s JOIN correlations c ON c.correlation_id = s.correlation_id
    WHERE s.initial_state->>'origin' = 'breaking' AND s.created_at > NOW() - INTERVAL '72 hours' AND 'names:' || upper($1::text) = ANY(c.tags)
      AND array_append(c.supporting_event_ids, c.trigger_event_id)::text[] && $2::text[] LIMIT 1
"""


async def told_as_breaking(cluster: CorrelationCluster, db) -> bool:
    """Whether a breaking-news scenario already tells this alert's articles for the same company."""
    if not reasoning_switches.on(reasoning_switches.FROM_BREAKING) or not cluster.primary_entity_id:
        return False
    articles = [str(e) for e in (cluster.trigger_event_id, *cluster.supporting_event_ids) if e]
    return bool(await db.query(_TOLD_SQL, cluster.primary_entity_id, articles))


async def process_cluster(cluster: CorrelationCluster, db, redis_client, producer, context_builder, generator, library,
                          force: bool = False, origin: str = "", place_taken: bool = False):
    """The core synthesis pipeline. `force` is a person's request: it skips the
    tier, family and grade gates, never the persisted-row check. `place_taken`
    is a second try: the first one already counted against the day's places."""
    if not force:
        # Retired first: a rule that will be refused must not spend its family's place for the day.
        from shared.utils.producer_grades import is_uninformative
        if is_uninformative(graded_name(cluster.rule_id, cluster.rule_name), await retired_rules(redis_client)):
            dropped("reasoning.rule_graded_uninformative", f"{cluster.rule_name}: no edge against prices", logger)
            return
        if await told_as_breaking(cluster, db):
            dropped("reasoning.story_already_told", f"{cluster.rule_id}: a breaking-news scenario tells the same articles", logger)
            return
        if not (place_taken or tier_warrants_synthesis(cluster.alert_tier)
                or await family_warrants_synthesis(cluster, redis_client)):
            return
    # The scenario row references its correlation; without that row the insert
    # fails on scenarios_correlation_id_fkey after the model has spent minutes
    # on it. Checked first, so an unpersisted cluster costs one indexed read.
    if not await db.query("SELECT 1 FROM correlations WHERE correlation_id = $1::uuid", cluster.correlation_id):
        dropped("reasoning.correlation_not_persisted", f"{cluster.rule_id}: no correlations row to attach a scenario to", logger)
        return

    logger.info("🧠 Synthesizing [%s] %s via Ollama...", cluster.alert_tier.name, cluster.rule_name)

    context = await context_builder.build(cluster)
    patterns = await library.find_similar(cluster.tags, cluster.rule_id)

    # How often this rule has actually been borne out, alongside the examples.
    # Cheap -- one aggregate over an indexed join -- and it is the single most
    # calibrating fact the prompt can carry.
    try:
        context["rule_base_rate"] = await library.outcome_base_rate(cluster.rule_id)
    except Exception as e:
        logger.debug("Base rate unavailable for %s: %s", cluster.rule_id, e)

    scenario = await generator.generate(cluster, context, patterns)
    
    if scenario:
        # Saved, then announced. Run together, a failed save still went out on
        # Kafka and the live feed and was counted as generated, so consumers saw
        # scenarios the database never held and the heartbeat read errors=0.
        stock_section = context.get("stock_section")
        if not await _save_scenario(db, scenario, **({"origin": origin} if origin else {}),
                                    **({"stock_section": stock_section} if stock_section else {})):
            dropped("reasoning.scenario_not_saved", f"{cluster.rule_id}: scenario insert failed", logger)
            return None
        await producer.send(Topics.SCENARIOS_GENERATED, scenario.model_dump(), key=scenario.scenario_id)
        logger.info("📡 Broadcasted Scenario %s to Kafka", scenario.scenario_id)
        await note_scenario(cluster, redis_client)
        # The research pack, its checkable claims, a cause for an unusual move, and the record-only pack-fed draft (30 Nov 2026).
        # After the send, so it delays nothing; its own caps are in services/reasoning/scenario_research.py.
        safe_create_task(scenario_research.follow_up(db, redis_client, generator, cluster, context, patterns, scenario),
                         name=f"scenario-research-{scenario.scenario_id}")
        # Broadcast synthesized scenario to live WebSocket feed
        try:
            scenario_pub_payload = {
                "event_id": str(scenario.scenario_id),
                "type": "scenario_synthesis",
                "occurred_at": datetime.now(timezone.utc).isoformat(),
                "source": "Reasoning Engine",
                "primary_entity_id": str(scenario.correlation_id),
                "primary_entity_name": scenario.headline or "Strategic Intelligence Scenario",
                "entity_name": scenario.headline or "Strategic Intelligence Scenario",
                "headline": f"Scenario: {scenario.headline}",
                "summary": str(scenario.significance or scenario.confidence_rationale or "Synthesis complete."),
                "anomaly_score": float((scenario.confidence_overall or 80) / 100.0),
                "region": "GLOBAL",
                "tags": ["scenario_synthesis", "llm_generated"],
            }
            await redis_client.raw.publish("sentinel:events:live", json.dumps(scenario_pub_payload))
        except Exception as pub_err:
            logger.debug(f"Scenario live feed pub bypass: {pub_err}")
            
        await apply_autonomous_feedback(scenario, redis_client)
        return scenario
    return None

async def run_reasoning_loop(context_builder, generator, library, db, redis_client):
    """Main asynchronous Kafka consumption loop."""
    consumer = SentinelConsumer(
        topics=[Topics.CORRELATIONS, Topics.INTEL_BRIEFS],
        group_id="reasoning-service-group",
        auto_offset_reset="latest",
    )
    producer = SentinelProducer(service_name="reasoning")
    await consumer.start()
    await producer.start()

    # A TCPConnector, an aiohttp.ClientSession and an OllamaClient were built
    # here and never referenced again. The session was never closed either, so
    # it was held for the process lifetime and surfaced as an unclosed-session
    # warning at shutdown. The real inference path is in scenario_generator,
    # which lazily creates its own session and its own client -- and passes a
    # `model` argument this construction omitted, which is what dated it.

    _start_time = time.monotonic()
    _processed = 0
    _scenarios = 0
    _errors = 0

    async def _heartbeat():
        nonlocal _processed, _scenarios, _errors
        while True:
            await asyncio.sleep(60)
            elapsed = time.monotonic() - _start_time
            rate = _processed / elapsed if elapsed > 0 else 0
            logger.info(
                f"⏱ HEARTBEAT | clusters_processed={_processed} "
                f"scenarios_generated={_scenarios} errors={_errors} "
                f"rate={rate:.1f}/s uptime={int(elapsed)}s"
            )

    heartbeat_task = safe_create_task(_heartbeat(), name="reasoning-heartbeat")

    # §1.1 Universal heartbeat — shared telemetry for data-health dashboard
    hb_shared_task = safe_create_task(start_heartbeat_task(redis_client, "reasoning"))
    safe_create_task(scenario_research.claim_check_loop(db, redis_client), name="scenario-claim-check")
    
    sem = asyncio.Semaphore(3)

    # Shared with the agent swarm: one Ollama, one budget.
    # A reserved lane, not the swarm's shared slot.
    #
    # Reasoning runs the same model as the agents-fast tier, so it shared one
    # budget key with five agents consuming a far busier stream. They re-claimed
    # the slot before it expired -- sampled every ten seconds it was never free
    # -- and because this service sheds a cluster whenever the slot is busy, it
    # shed every single one. Zero scenarios were persisted in the lifetime of
    # the deployment while the correlation topic grew past 299,000 messages.
    #
    # The cooldown is short because a scenario is the platform's headline
    # output; the lane bounds concurrency to one reasoning inference at a time.
    _budget = InferenceBudget(
        redis_client,
        os.getenv("REASONING_MODEL") or os.getenv("AGENT_MODEL", "qwen2.5:3b"),
        cooldown_sec=int(os.getenv("REASONING_COOLDOWN_SEC", "60")),
        lane="reasoning",
    )
    _shed = 0
    # Eligible alerts that found the slot busy, retried until they are too old to analyse. They were discarded on the spot.
    _deferred = WaitingAlerts(rank=lambda item: _reasoning_priority(item, _conversion_priors))
    _window = FamilyWindow(SCENARIO_FAMILY_HOLD_SEC)
    _stale = 0
    _queue_expired = 0

    # Per-rule conversion record, refreshed in the background.
    #
    # Read by the ranker, which stays pure: it is handed the map rather than
    # fetching it, so two replicas facing the same batch and the same priors
    # still make the same choice. Empty until the first refresh, and an empty
    # map means every rule competes on the cluster's own merits -- which is the
    # behaviour this had before, so a cold start loses nothing.
    _conversion_priors: dict = {}

    async def _conversion_prior_loop():
        nonlocal _conversion_priors
        while True:
            try:
                rates = await conversion_rates(db, days=2)
                if rates:
                    _conversion_priors = rates
                    if max(rates.values()) > 0:
                        logger.info(
                            "Rule conversion priors refreshed for %d rule(s); "
                            "best %.3f%%, worst %.3f%%",
                            len(rates), 100 * max(rates.values()), 100 * min(rates.values()),
                        )
                    else:
                        # Normal: the rules with this many alerts in two days are the ones the admission gate turns away.
                        logger.info("Rule conversion priors: none of the %d rule(s) with %d or more alerts in two days got a scenario of its own, "
                                    "so they change no ranking.", len(rates), MIN_FIRINGS_FOR_CONVERSION)
            except Exception as e:
                logger.debug("Conversion prior refresh failed: %s", e)
            await asyncio.sleep(1800)

    safe_create_task(_conversion_prior_loop(), name="reasoning-conversion-priors")

    def _defer(cluster: CorrelationCluster, payload: Any) -> None:
        """Puts an alert on the waiting list, counting the one that had to go when the list is full."""
        gone = _deferred.add(cluster.correlation_id, (cluster, payload), ranked=reasoning_switches.on(reasoning_switches.QUOTA_RANK))
        if gone is not None:
            dropped("reasoning.deferred_full", f"{gone[0].rule_id}: waiting list full", logger)

    async def _hosted_room() -> bool:
        """Whether the writer's hosted model could take a scenario now. Asked only with SCENARIO_QUOTA_RANK on: without room an alert waits
        among the others and the best goes when room returns, where the first to come used to hold the slot and wait for it."""
        if not reasoning_switches.on(reasoning_switches.QUOTA_RANK) or not hosted_llm.is_hosted(generator.model):
            return True
        return await hosted_llm.has_capacity(getattr(redis_client, "raw", redis_client), generator.model, tokens=SCENARIO_TOKENS)

    def _try_again(payload: Any) -> None:
        """One more try for an alert whose scenario found no hosted room."""
        cid = str(payload.get("correlation_id") or "") if isinstance(payload, dict) else ""
        if cid not in generator.lost_to_quota:
            return
        generator.lost_to_quota.discard(cid)
        if reasoning_switches.on(reasoning_switches.QUOTA_RANK) and _deferred.grant_second_try(cid):
            _defer(CorrelationCluster(**payload), payload)

    # Detached syntheses, bounded so a slow model cannot turn backlog into
    # unbounded memory. Rarely approached: the semaphore admits three at a time.
    MAX_INFLIGHT_SYNTHESES = 32
    _inflight: set = set()

    def _account_for_synthesis(task, original_payload):
        """Records a detached synthesis as it finishes.

        Runs as a completion callback so the consume loop never waits on it.
        Retrieving the exception matters: an un-retrieved one is swallowed into
        a warning at garbage-collection time, hiding every real failure.
        """
        nonlocal _processed, _scenarios, _errors

        # Release the lane the dispatch claimed.
        #
        # The claim is sized for a worker that never returns, so without this
        # the slot sits idle from the moment the synthesis finishes until the
        # cooldown expires. Unconditional, and before the error branches: a
        # synthesis that failed has stopped using the model just as surely as
        # one that succeeded, and holding the lane for a cluster that is already
        # in the DLQ would shed live work to protect nothing.
        safe_create_task(_budget.finish(), name="reasoning-budget-finish")

        if task.cancelled():
            return
        err = task.exception()
        if err is not None:
            _errors += 1
            logger.error(f"Synthesis task failed: {err}", exc_info=err)
            safe_create_task(
                producer.send(Topics.DLQ, {"error": str(err), "payload": original_payload})
            )
            return
        _processed += 1
        if task.result() is not None:
            _scenarios += 1
        _try_again(original_payload)

    async def sem_process_cluster(cluster, *args):
        async with sem:
            # Freshness is a property of the moment work is done, not of the
            # moment it was queued.
            #
            # The admission check above proves a cluster was fresh when it was
            # accepted. It says nothing about when it is synthesised, and the
            # gap is the whole queue: MAX_INFLIGHT_SYNTHESES clusters are
            # admitted against a tier that completes roughly eight an hour, so
            # a slot is reached hours after it was claimed. Measured on this
            # deployment, every one of the last ten scenarios was synthesised
            # 3.5 to 4.3 hours after its correlation was detected -- against a
            # declared ceiling of one hour. The service was not ignoring its
            # own bound; it was checking it at the only point where it was
            # guaranteed to pass.
            #
            # Re-checking here costs nothing and makes the bound true. A
            # cluster that expired while waiting is dropped at its turn rather
            # than argued through two model passes, which also lets the ones
            # behind it run sooner.
            nonlocal _queue_expired
            if is_stale(cluster, REASONING_MAX_CLUSTER_AGE_SEC):
                _queue_expired += 1
                if _queue_expired % 100 == 1:
                    logger.warning(
                        "Reasoning dropped %s cluster(s) that expired while "
                        "queued (older than %ss at their turn). Admission is "
                        "outrunning synthesis.",
                        _queue_expired, REASONING_MAX_CLUSTER_AGE_SEC,
                    )
                return None
            return await process_cluster(cluster, *args, **({"place_taken": True} if _deferred.on_second_try(cluster.correlation_id) else {}))

    from services.reasoning import wider_sources

    async def _run_wider(cluster: CorrelationCluster, origin: str):
        return await process_cluster(cluster, db, redis_client, producer, context_builder, generator, library,
                                     force=True, origin=origin)

    wider_task = safe_create_task(wider_sources.wider_sources_loop(db, redis_client, _budget, _run_wider, generator.model),
                                  name="reasoning-wider-sources")
    breaking_task = safe_create_task(wider_sources.breaking_loop(db, redis_client, _budget, _run_wider, _hosted_room),
                                     name="reasoning-breaking-news") if reasoning_switches.on(reasoning_switches.FROM_BREAKING) else None

    logger.info("Sentinel Reasoning Engine Online. Listening for anomalies...")
    
    try:
        while True:
            try:
                batches = await consumer.get_batch(timeout_ms=1000)
                if not batches and not len(_deferred) and not len(_window):
                    continue
                batch_tasks = []
                dlq_payloads = []
                eligible = []
                for tp, msgs in (batches or {}).items():
                    for message in msgs:
                        try:
                            raw_data = json.loads(message.value.decode('utf-8'))
                            
                            if tp.topic == Topics.INTEL_BRIEFS:
                                brief = raw_data.get("brief", {})
                                headline = brief.get("headline", "No headline")
                                logger.debug(f"Received intel brief: {headline} (severity: {brief.get('severity')})")
                                if brief.get("severity", 0) >= 3:
                                    await redis_client.raw.set(
                                        "sentinel:intel:briefs:latest",
                                        json.dumps(brief),
                                        ex=3600,
                                    )
                                continue
                                
                            # Agent analysis shares this topic and is not a cluster.
                            #
                            # stock_correlation_agent declares Topics.CORRELATIONS
                            # as its output_topic, so its cross-asset analysis
                            # lands here and was fed straight into
                            # CorrelationCluster(**raw_data). Its payload shares
                            # none of the five required fields -- rule_id,
                            # rule_name, alert_tier, trigger_event_id,
                            # description -- so every one raised five validation
                            # errors, went to the DLQ, exhausted its retries and
                            # was written to failed_events as permanently
                            # failed. The agent ran, produced its analysis,
                            # published it, and the consumer discarded all of it.
                            #
                            # Kept the way intel briefs are: cached for the
                            # generator to read as context, rather than parsed
                            # as something it never was.
                            if "agent" in raw_data and "correlation_id" not in raw_data:
                                agent_name = str(raw_data.get("agent") or "unknown")
                                try:
                                    await redis_client.raw.set(
                                        f"{AGENT_CORRELATION_ANALYSIS_PREFIX}{agent_name}",
                                        json.dumps(raw_data),
                                        ex=3600,
                                    )
                                except Exception as e:
                                    logger.debug(f"Could not cache {agent_name} analysis: {e}")
                                continue

                            cluster = CorrelationCluster(**raw_data)
                            logger.debug(f"Received correlation cluster {cluster.correlation_id} for reasoning analysis")
                            
                            # Shed what cannot possibly be reached. Scenario
                            # synthesis is two model passes at several minutes
                            # each, three at a time -- about 36 clusters an hour
                            # against a backlog of 161,000, which is six months
                            # of work that will never be done. Queuing it all
                            # only guarantees the service reasons about
                            # increasingly stale correlations.
                            #
                            # The budget is shared with the agent swarm because
                            # they all talk to the same single-threaded Ollama.
                            # Peeking does not claim the slot; it just avoids
                            # building work that would sit unread.
                            # Age before capacity. A cluster older than the
                            # window cannot be reasoned about usefully however
                            # much capacity exists, and checking it first means
                            # a backlog drains at parse speed instead of
                            # occupying the budget peek.
                            #
                            # This service held 26,405 correlations after a
                            # single overnight suspend. Without this it works
                            # forward through all of them, spending minutes of
                            # inference each on describing a world that has
                            # already moved.
                            if is_stale(cluster, REASONING_MAX_CLUSTER_AGE_SEC):
                                _stale += 1
                                if _stale % 500 == 1:
                                    logger.warning(
                                        "Reasoning skipped %s cluster(s) older than %ss. "
                                        "Analysing a backlog describes a world that has "
                                        "already changed.",
                                        _stale, REASONING_MAX_CLUSTER_AGE_SEC,
                                    )
                                continue

                            # Only clusters that reach something that trades.
                            #
                            # 58% of the scenarios this service wrote in thirty
                            # days were maritime or aviation clusters naming no
                            # instrument, and no vessel or aircraft has an edge to
                            # a company -- minutes of a model slot each, about
                            # nothing a position could follow. A cluster passes by
                            # naming an instrument or carrying an `exposes:` tag a
                            # bridge attached to its events.
                            if not await cluster_reaches_instrument(cluster, redis_client):
                                dropped(
                                    "reasoning.cluster_reaches_no_instrument",
                                    "cluster names and exposes no instrument",
                                    logger,
                                    variant=str(cluster.primary_domain or "unknown")[:30],
                                )
                                continue

                            # Held for ranking rather than admitted on arrival.
                            #
                            # Admission was: first fresh cluster to find the slot
                            # free wins. About 0.29% of correlations reach
                            # reasoning, so the platform's scarcest resource --
                            # two model passes at several minutes each, roughly
                            # 36 an hour -- was being spent on an arbitrary
                            # sample of the stream rather than on its best 0.29%.
                            # A CRITICAL cross-domain cluster citing thirty
                            # events lost the slot to whatever ordinary match
                            # happened to be parsed a millisecond earlier.
                            #
                            # Kafka already delivers in batches, so the choice
                            # costs nothing: rank what is in hand and spend the
                            # slot on the best of it.
                            # Only alerts that can get a scenario compete for the slot.
                            await note_family(cluster, redis_client)
                            refusal = await scenario_refusal(cluster, redis_client)
                            if refusal:
                                if refusal != "watch_tier":
                                    dropped(f"reasoning.{refusal}", f"{cluster.rule_id}: refused before the model slot", logger,
                                            variant=str(cluster.primary_domain or "unknown")[:30])
                                continue
                            # A family has few places: hold its alerts and take the strongest, not the first.
                            if SCENARIO_FAMILY_HOLD_SEC > 0 and not tier_warrants_synthesis(cluster.alert_tier):
                                if not _window.offer(rule_family(cluster.rule_name), cluster.correlation_id, (cluster, raw_data),
                                                     (synthesis_priority.evidence(cluster)[0],
                                                      _reasoning_priority((cluster, raw_data), _conversion_priors)),
                                                     time.monotonic()):
                                    dropped("reasoning.family_outranked", f"{cluster.rule_id}: weaker than the held alerts", logger)
                                continue
                            eligible.append((cluster, raw_data))

                        except Exception as parse_e:
                            logger.error(f"Failed parsing reasoning message: {parse_e}", exc_info=True)
                            await producer.send(Topics.DLQ, {"error": str(parse_e), "raw": encode_dlq_payload(message.value)})
                for waiting, payload in _window.release(time.monotonic()):
                    if is_stale(waiting, REASONING_MAX_CLUSTER_AGE_SEC):
                        dropped("reasoning.held_expired", f"{waiting.rule_id}: too old by the time it was its family's best", logger)
                    elif not await scenario_refusal(waiting, redis_client):
                        eligible.append((waiting, payload))
                if len(_deferred) and await _budget.is_available() and await _hosted_room():
                    for cid, (waiting, payload) in _deferred.take_all():
                        if is_stale(waiting, REASONING_MAX_CLUSTER_AGE_SEC):
                            dropped("reasoning.deferred_expired", f"{waiting.rule_id}: the slot stayed busy until it was too old", logger)
                        elif _deferred.on_second_try(cid) or not await scenario_refusal(waiting, redis_client):
                            eligible.append((waiting, payload))
                if eligible and not await _hosted_room():
                    for waiting, payload in eligible:
                        _defer(waiting, payload)
                    eligible = []
                # Spend the available capacity on the best of the batch.
                for cluster, raw_data in sorted(
                    eligible, key=lambda it: _reasoning_priority(it, _conversion_priors), reverse=True
                ):
                    # Claim the lane, do not merely look at it.
                    #
                    # This was `is_available()`, which is documented as a
                    # read-only peek that deliberately does not claim. Nothing
                    # else in the tree ever claimed this lane either --
                    # `try_acquire` has one call site and it is the agent tier,
                    # on the un-laned key -- so
                    # `sentinel:inference:budget:reasoning:qwen2.5:1.5b` had
                    # never existed. Sampled four times its TTL was -2.
                    #
                    # A peek at a key nothing sets is always free, so the gate
                    # below never refused, `declare_pressure` was never called,
                    # the Redis flag stayed unset and the correlation engine's
                    # semantic-path pause -- wired on both sides -- could not
                    # fire. Four mechanisms downstream of a condition that was
                    # unsatisfiable by construction: "Reasoning shed N clusters"
                    # logged 0 times in 9.4 hours of uptime.
                    #
                    # The lane itself is right and stays. Sharing the agents'
                    # key was tried and is what the lane exists to undo: five
                    # agents on a busier stream re-claimed the slot before it
                    # expired, this service sheds whenever the slot is busy, and
                    # it shed every cluster for the lifetime of the deployment.
                    # The bound this lane is supposed to enforce -- one
                    # reasoning inference at a time -- is only real if something
                    # takes it.
                    if not await _budget.try_acquire(
                        score=_reasoning_priority((cluster, raw_data)),
                        domain=getattr(cluster, "primary_domain", None),
                    ):
                        _shed += 1
                        _defer(cluster, raw_data)

                        # Say so upstream.
                        #
                        # This is the moment the service knows it cannot keep
                        # up, and until now it was the only thing that knew.
                        # The correlation layer went on building, embedding,
                        # persisting and publishing clusters at full rate into
                        # a tier managing roughly thirty-six an hour -- every
                        # one of those costs paid for work discarded here.
                        #
                        # Declared on a short TTL, so recovery or a crash stops
                        # throttling producers within ninety seconds.
                        safe_create_task(
                            declare_pressure(
                                redis_client, "reasoning",
                                reason="inference budget exhausted",
                            ),
                            name="reasoning-backpressure",
                        )

                        if _shed % 500 == 1:
                            logger.info(
                                f"Reasoning shed {_shed} clusters to stay within "
                                f"inference capacity (consumer stays current)"
                            )
                        continue

                    # Admitting work means the budget is available again.
                    #
                    # The TTL would clear the declaration eventually, but a
                    # consumer that has recovered should say so rather than
                    # leave its producers throttled for the rest of the window.
                    safe_create_task(
                        clear_pressure(redis_client, "reasoning"),
                        name="reasoning-backpressure-clear",
                    )

                    task = safe_create_task(
                        sem_process_cluster(cluster, db, redis_client, producer, context_builder, generator, library)
                    )
                    batch_tasks.append(task)
                    dlq_payloads.append(raw_data)

                if batch_tasks:
                    # Scenario synthesis is multi-pass: a generation, then a
                    # devil's-advocate critique, each a separate model call of
                    # several minutes. Awaiting the batch here meant the loop
                    # stopped polling and committing until every cluster in it
                    # was fully argued through -- measured stuck at exactly zero
                    # messages an hour with 161,000 of backlog, while the process
                    # sat at 0.5% CPU simply waiting.
                    #
                    # Work is registered and accounted for on completion instead.
                    # Concurrency is still bounded by the semaphore inside
                    # sem_process_cluster, so this does not increase load on the
                    # model; it only stops the consumer waiting on it.
                    for task, original_payload in zip(batch_tasks, dlq_payloads):
                        _inflight.add(task)
                        task.add_done_callback(_inflight.discard)
                        task.add_done_callback(
                            lambda t, p=original_payload: _account_for_synthesis(t, p)
                        )

                # Committed once the work is accepted rather than once it is
                # argued. The correlation cluster is already persisted upstream;
                # what a crash costs is one scenario, which is regenerable.
                if batches:
                    await consumer.commit()
                else:
                    await asyncio.sleep(1)

                # Throttle *after* committing, never before. A backlog this size
                # delivers batches far larger than the in-flight ceiling, so
                # waiting for capacity first meant blocking before the offset
                # ever moved -- the stall simply relocated. Committing first lets
                # the consumer advance; this only paces the next fetch.
                while len(_inflight) >= MAX_INFLIGHT_SYNTHESES:
                    await asyncio.wait(set(_inflight), return_when=asyncio.FIRST_COMPLETED)
        
            except Exception as batch_error:
                logger.error(f"Batch execution failed. Backing off 5s. Error: {batch_error}", exc_info=True)
                await asyncio.sleep(5)
                    
    except asyncio.CancelledError:
        pass
    finally:
        wider_task.cancel()
        if breaking_task is not None:
            breaking_task.cancel()
        heartbeat_task.cancel()
        hb_shared_task.cancel()
        await consumer.close()
        await producer.close()
        logger.info(f"Final — clusters: {_processed}  scenarios: {_scenarios}  errors: {_errors}")

# How long after start the first sweep runs, and the interval thereafter.
#
# The loop slept a full interval before its first execution, so a service
# redeployed more often than every thirty minutes never ran this at all -- and
# during this audit the reasoning service was restarted many times an hour. The
# expiry decay was repaired, deployed, and still showed zero denied scenarios,
# because the sweep that applies it had not once been reached.
#
# The short initial delay is to let the database pool and consumer settle; it is
# not a throttle.
TRACKER_FIRST_RUN_SEC = 120
TRACKER_INTERVAL_SEC = 1800


async def _tracker_loop(tracker: ScenarioTracker):
    await asyncio.sleep(TRACKER_FIRST_RUN_SEC)
    while True:
        try:
            await tracker.check_all()
        except Exception as e:
            logger.error(f"Scenario Tracker error: {e}")
        await asyncio.sleep(TRACKER_INTERVAL_SEC)
 
# Tier weights for reasoning admission. A tier is the correlation layer's own
# judgement of how much a cluster matters, and it was reaching the scheduler as
# no input at all.
# Severity, as the platform already orders it.
#
# This table named MONITOR, which is not an AlertTier, and omitted ELEVATED,
# which is -- so every ELEVATED cluster fell to the 0.25 default and ranked
# below both of the tiers beneath it. Measured over the scenario set: ELEVATED
# findings scored 0.31 against ALERT at 0.52, on a queue that admits about
# thirty-six clusters an hour and sheds the rest.
#
# Derived from `AlertTier` rather than restated, so a tier added to the enum
# cannot silently acquire the floor weight. The rank-to-weight curve is linear
# from 0.25 at the least severe to 1.0 at the most, which preserves the three
# weights the old table got right.
def _tier_weights() -> dict:
    from shared.models.events import AlertTier

    # The canonical order, matching `event_store._tier_rank`.
    order = ["WATCH", "ALERT", "ELEVATED", "INTELLIGENCE", "CRITICAL"]
    declared = [t.value.upper() for t in AlertTier]
    ranked = [name for name in order if name in declared]
    # A tier the enum gained and this order does not know about sorts last
    # rather than vanishing.
    ranked += [name for name in declared if name not in ranked]

    span = max(1, len(ranked) - 1)
    return {
        name: round(0.25 + 0.75 * (i / span), 4)
        for i, name in enumerate(ranked)
    }


_REASONING_TIER_WEIGHT = _tier_weights()

# Every tier the enum declares has a weight, checked at import for the same
# reason the rule-evidence guard is: a severity band silently ranked at the
# floor is invisible in the output -- the queue simply admits fewer of them.
assert not {
    t.value.upper() for t in __import__(
        "shared.models.events", fromlist=["AlertTier"]
    ).AlertTier
} - set(_REASONING_TIER_WEIGHT), "an AlertTier has no reasoning weight"

# What a cluster keeps when the score behind it measured nothing at all.
#
# A warm-up score is weaker evidence, not absent evidence, so this is a floor
# rather than a gate: an unmeasured CRITICAL cross-domain cluster still outranks
# a fully-measured ordinary one, which is the correct ordering.
REASONING_COVERAGE_FLOOR = 0.6


def _reasoning_priority(item, priors: Optional[dict] = None) -> float:
    """How much a cluster is worth spending an inference slot on.

    Reasoning admits roughly 36 clusters an hour against a stream producing far
    more, so admission is a ranking problem and was being answered by arrival
    order. Everything this reads is already carried on the cluster; nothing here
    costs a query.

      tier        the correlation layer's own severity judgement
      confidence  how well the cluster believes it is evidenced
      breadth     how many events it actually cites
      domains     whether it genuinely spans domains, which is the thing this
                  platform exists to find and the rarest property in the stream

    Deterministic and pure, so two replicas facing the same batch make the same
    choice and the ordering can be reasoned about without running the service.
    """
    cluster, _raw = item
    tier = getattr(getattr(cluster, "alert_tier", None), "value", None) or str(
        getattr(cluster, "alert_tier", "") or ""
    )
    tier_w = _REASONING_TIER_WEIGHT.get(str(tier).upper(), 0.25)

    try:
        confidence = float(getattr(cluster, "confidence_score", 0.0) or 0.0)
    except (TypeError, ValueError):
        confidence = 0.0
    confidence = max(0.0, min(1.0, confidence))

    n_support = len(getattr(cluster, "supporting_event_ids", None) or [])

    # A cluster citing no events is not a weak claim about the world; it is not
    # a claim about the world.
    #
    # breadth is a 0.15-weighted term, so an evidence-free cluster lost at most
    # 0.15 of priority and still competed for scenario generation -- the
    # multi-minute inference that is the scarcest resource this platform has.
    # The quant engine publishes exactly such clusters: supporting_event_ids=[]
    # with a synthetic trigger id matching no stored event.
    if n_support < MIN_SUPPORTING_EVENTS:
        return 0.0

    # Normalised against what a cluster can actually cite.
    #
    # This divided by log1p(49), as though fifty supporting events were the
    # top of the scale. No publisher can produce fifty: the rule path caps
    # `supporting_event_ids` at ten, the semantic path at three, and the quant
    # path emits none. So the term reached at most 0.589 of its range and a
    # maximally-evidenced cluster was scored as though it were two thirds
    # evidenced -- the same unreachable-denominator mistake as the correlation
    # engine's own breadth term, in the ranker that decides which clusters are
    # worth an inference at all.
    breadth = min(
        1.0,
        math.log1p(max(0, n_support - 1)) / math.log1p(MAX_CITED_EVENTS - 1),
    )

    metrics = getattr(cluster, "metrics_summary", None) or {}
    try:
        n_domains = int(metrics.get("domain_count") or 0) if isinstance(metrics, dict) else 0
    except (TypeError, ValueError):
        n_domains = 0
    cross_domain = 0.0 if n_domains <= 1 else min(1.0, (n_domains - 1) / 2.0)

    ranked = 0.40 * tier_w + 0.25 * confidence + 0.15 * breadth + 0.20 * cross_domain

    # What backed the trigger's score, where the cluster says.
    #
    # The streaming detectors report coverage and the enrichers now carry it
    # onto the event, but the inference budget still admitted on score alone --
    # so a 0.4 from a warm-up curve and a 0.4 from a full percentile window
    # competed for the same slot as equals. That was the half of the coverage
    # repair that was never done: the reporting half worked, the ranking half
    # did not exist.
    #
    # Absent coverage is not zero coverage. A cluster from a path that does not
    # report it keeps its priority exactly as before, so this changes the
    # ordering only where there is something to read.
    coverage = metrics.get("evidence_coverage") if isinstance(metrics, dict) else None
    if coverage is not None:
        try:
            frac = max(0.0, min(1.0, float(coverage)))
        except (TypeError, ValueError):
            frac = None
        if frac is not None:
            # A floor, not a gate: a warm-up score is weaker evidence, not no
            # evidence, and a cold detector on a CRITICAL cross-domain cluster
            # should still outrank a warm one on an ordinary single-domain
            # match.
            ranked *= REASONING_COVERAGE_FLOOR + (1.0 - REASONING_COVERAGE_FLOOR) * frac

    # What this rule has produced before.
    #
    # Everything above is a property of the cluster in hand. None of it is a
    # memory of whether this rule's clusters have ever become a scenario, so
    # HAWKES_EXCITATION -- 5,786 firings in 48 hours converting at 0.05% --
    # competed on equal terms with chokepoint evasion at 5.26%, and won on
    # volume. Two rules are 77% of everything this tier is offered.
    #
    # A multiplier with a floor, not a gate: a rule that has never converted
    # still competes, and a rule with no record competes exactly as it did
    # before. Applied last so it scales the judgement rather than replacing it.
    ranked *= conversion_weight(str(getattr(cluster, "rule_id", "") or ""), priors)

    return round(ranked, 6)


async def _scenario_request_loop(db, redis_client, producer, context_builder, generator, library) -> None:
    """Scenarios people ask for (shared/utils/scenario_requests.py), one at a
    time: the request becomes a persisted correlation row, then a scenario
    through the same pipeline, then a result the gateway returns. A failed
    request is recorded as failed, never left pending."""
    from services.correlation.event_store import EventStore
    from shared.utils import scenario_requests as sr

    raw = getattr(redis_client, "raw", redis_client)
    store = EventStore(redis_client, db)
    while True:
        try:
            item = await raw.rpop(sr.REQUESTS_KEY)
        except Exception as exc:
            swallowed("reasoning.scenario_requests.pop", exc, logger)
            item = None
        if not item:
            await asyncio.sleep(5)
            continue
        rec: Dict[str, Any] = {}
        try:
            rec = json.loads(item)
            key = sr.RESULT_KEY.format(request_id=rec["request_id"])
            await raw.set(key, json.dumps({"status": "running", **rec}), ex=sr.RESULT_TTL_SEC)
            cluster = CorrelationCluster(alert_tier=AlertTier.INTELLIGENCE, code_version=CODE, **sr.cluster_fields(rec))
            if not await store.save_correlation(cluster):
                raise RuntimeError("the request's correlation could not be stored")
            scenario = await process_cluster(cluster, db, redis_client, producer, context_builder, generator,
                                             library, force=True)
            done = {"status": "done", "scenario_id": str(scenario.scenario_id), "headline": scenario.headline} \
                if scenario else {"status": "failed", "reason": "no scenario was produced"}
            await raw.set(key, json.dumps({**rec, **done}), ex=sr.RESULT_TTL_SEC)
            logger.info("Scenario request %s (%s): %s", rec["request_id"][:8], rec["topic"][:60], done["status"])
        except Exception as exc:
            swallowed("reasoning.scenario_requests", exc, logger)
            if rec.get("request_id"):
                try:
                    await raw.set(sr.RESULT_KEY.format(request_id=rec["request_id"]),
                                  json.dumps({**rec, "status": "failed", "reason": str(exc)[:200]}), ex=sr.RESULT_TTL_SEC)
                except Exception as exc2:
                    swallowed("reasoning.scenario_requests.result", exc2, logger)


async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL AI REASONING SERVICE")
    logger.info("=" * 60)
 
    db              = await get_timescale()
    redis_client    = await get_redis()
    # Publish this process's metrics, so inference can be accounted for.
    #
    # MetricsCollector.increment("ollama_calls_total") has run in this service
    # since it was written, and never left the process: bind_redis() had exactly
    # one caller, a collector-specific helper, so only the collectors ever
    # published. The module's own docstring describes cross-process aggregation
    # as the problem it solves, and the services doing all the inference were
    # not participating in it.
    #
    # The cost was not a missing dashboard. It made "how much model time does
    # each agent consume" unanswerable from inside, which left parsing Ollama's
    # access log by container IP as the only option -- and Docker reassigns
    # those on restart, so the attribution was wrong in a way that took two
    # corrections to notice.
    try:
        from shared.utils.metrics import bind_redis
        await bind_redis(redis_client, service_name=os.getenv("SENTINEL_SERVICE", "reasoning"))
    except Exception as e:
        logger.debug("Metrics binding skipped: %s", e)

    context_builder = ContextBuilder(db)
    generator       = ScenarioGenerator(db, redis_client=redis_client) 
    tracker_producer = SentinelProducer(service_name="reasoning-tracker")
    await tracker_producer.start()
    # Redis, which this was never given.
    #
    # `ScenarioTracker.__init__` takes (db, producer, redis) and this passed
    # two, so `self._redis` was None for the life of the service. Everything
    # that needs it returned early and silently: the calibration outcome write
    # closed in Phase 4.12, the open-questions offer, and the backfill. Three
    # mechanisms reported closed in this audit, all inert, none of them saying
    # so -- 562 resolved scenarios against 0 calibration samples was the visible
    # end of it.
    tracker         = ScenarioTracker(db, tracker_producer, redis_client)
    library         = PatternLibrary(db)
 
    tracker_task = safe_create_task(_tracker_loop(tracker), name="scenario-tracker")
    safe_create_task(_scenario_request_loop(db, redis_client, tracker_producer, context_builder, generator, library),
                     name="scenario-requests")
    reasoning_task = safe_create_task(run_reasoning_loop(context_builder, generator, library, db, redis_client), name="reasoning-main-loop")
    
    try:
        await asyncio.gather(tracker_task, reasoning_task)
    except KeyboardInterrupt:
        logger.info("Shutting down Reasoning Service...")
    finally:
        tracker_task.cancel()
        reasoning_task.cancel()
        await asyncio.gather(tracker_task, reasoning_task, return_exceptions=True)
        await tracker_producer.close()
        logger.info("Reasoning Service shut down cleanly")
 
if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(main())