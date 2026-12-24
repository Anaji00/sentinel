import asyncio
import logging
import os
import sys
import signal
from typing import Optional, Any
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from shared.utils import loop_watch
from shared.utils.logging import setup_sentinel_logging

logger = setup_sentinel_logging("agents.main", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))

from shared.db import get_timescale, get_neo4j, get_redis
from shared.kafka import SentinelProducer, SentinelConsumer, Topics
from shared.utils.ollama import DEFAULT_MODEL
from services.agents.macro_intelligence_engine import MacroIntelligenceEngine
from services.agents.quant_trading_engine import QuantTradingEngine
from services.agents.knowledge_graph_engine import KnowledgeGraphEngine
from services.agents.radar_agent import RadarAgent
from services.agents.rule_agent import RuleSynthesizerAgent
from services.agents.supervisor import GraphSupervisor
from services.agents.consensus_engine import ConsensusEngine
from services.agents.adversarial_wargamer import AdversarialWargamerAgent, WARGAMER_V2_NAME
from services.agents.edge_validator import EdgeValidatorAgent
from services.agents.divergence_watch import DivergenceWatch
from services.agents.development_watch import DevelopmentWatch
from services.agents.subject_board import SubjectBoardJob
from services.agents.subject_investigator import SubjectInvestigator
from services.agents.ripple_job import RippleJob
from services.agents.factor_watchdog import FactorWatchdog
from services.agents.signal_engine import SignalEngine
from services.agents.stock_correlation_agent import StockCorrelationAgent
from services.agents.analyst_agent import AnalystAgent
from shared.utils.hosted_llm import is_hosted
from shared.utils.tasks import safe_create_task
from shared.utils.heartbeat import start_heartbeat_task, touch_heartbeat
from shared.utils.quiet_failures import swallowed
from shared.utils.agent_standing import promotion_problems
from services.agents.prediction_scoring import SIDE_STRATEGIES
from shared.utils.llm_policy import agent_disabled, agent_pool
# ── TOPIC CONSTANTS ───────────────────────────────────────────────────────────
# All topics are now centrally managed in shared/kafka/__init__.py


# ── TASK QUEUE WORKER ────────────────────────────────────────────────────────

async def run_task_queue_worker(redis_client, agents: dict):
    """
    Background worker that drains the Redis priority task queue.

    Task format (JSON in Redis list):
      {
        "task_id":   "uuid",
        "task_type": "classify_entity" | "research_ticker" | "prune_ontology",
        "agent":     "ontology_master" | "quant_researcher",
        "payload":   {...},
        "created_at": "iso timestamp"
      }

    Priority order: HIGH → NORMAL → LOW (blocking BLPOP with 1s timeout)
    """
    from services.agents.base import TASK_QUEUE_HIGH, TASK_QUEUE_NORMAL, TASK_QUEUE_LOW
    import json
    
    queues = [TASK_QUEUE_HIGH, TASK_QUEUE_NORMAL, TASK_QUEUE_LOW]
    logger.info("Task queue worker started")

    while True:
        try:
            # BLPOP blocks for 1s
            result = await redis_client.raw.blpop(queues, timeout=1.0)

            if not result:
                continue

            _, raw_task = result
            task = json.loads(raw_task)
            task_type = task.get("task_type")
            agent_name = task.get("agent")
            payload = task.get("payload", {})
            
            logger.debug(f"Task dequeued: {task_type} → {agent_name}")

            agent = agents.get(agent_name)
            if agent and hasattr(agent, "_dispatch"):
                # FIRE AND FORGET: create_task schedules the coroutine to run in the background.
                # We don't `await` it here because we want the worker loop to immediately 
                # go back to listening for new tasks from Redis without waiting for the handler to finish.
                safe_create_task(agent._dispatch(payload), name=f"agent-dispatch-{agent_name}")
            else:
                logger.warning(f"Unknown agent in task queue: {agent_name}")
        
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"Task queue worker error: {e}", exc_info=True)
            await asyncio.sleep(1)
# ── AGENT FACTORY ─────────────────────────────────────────────────────────────

# The heavy agents asked for qwen2.5:7b by name. That image is 4.7 GB and the
# ollama container is capped at 4 GB with OLLAMA_MAX_LOADED_MODELS=2, so it could
# never load: every call walked the retry-and-fallback ladder before landing on a
# small model anyway, paying the full timeout each time.
#
# AGENT_MODEL carries the tier's choice, so the tier decides rather than a
# literal buried in this file. Both tiers currently name qwen3:0.6b: the
# ollama container runs one model slot, because two resident models meant two
# llama.cpp runners at six threads each against a six-core quota, and that
# collapses rather than degrades. docker-compose.yml records the measurements.
#
# This comment previously claimed compose set qwen2.5:3b for agents-heavy. It
# did not, and had not for as long as the comment existed -- the tiering it
# described was gone and the sentence describing it was not.
# Judgments (macro and quant assessments, the wargamer) on a stronger model
# when JUDGMENT_MODEL names one (qwen2.5:7b from 28 Oct 2026); extraction and
# routing stay on AGENT_MODEL. Unset, both tiers run AGENT_MODEL as before.
HEAVY_MODEL = os.getenv("JUDGMENT_MODEL") or os.getenv("AGENT_MODEL", "qwen2.5:3b")

# The same value under a name the fast-tier call sites can use.
#
# Six agents named "qwen2.5:1.5b" as a literal `model=` argument, and
# `build_agent` resolves `model or os.getenv("AGENT_MODEL", ...)` -- an explicit
# argument wins. So AGENT_MODEL governed four agents and was silently overridden
# for six, which is the arrangement the comment above says this file does not
# have. Changing the tier's model in compose would have moved half the swarm and
# left the rest on the old one, with nothing reporting the split.
FAST_MODEL = os.getenv("AGENT_MODEL", "qwen2.5:3b")

# What a fast-tier agent falls back to when its first choice fails.
#
# One model slot means a fallback to a *different* model is an eviction and a
# reload, so the ladder points at the same model deliberately: a retry should
# cost a retry, not a 47-second model swap.
FAST_FALLBACK = os.getenv("OLLAMA_FALLBACK_MODEL", FAST_MODEL)
_FALLBACK_UNSET = object()


def build_agent(
    AgentClass, 
    agent_name:    str,
    input_topics:  list,
    group_id:      str,
    shared_infra:  dict,
    model:         Optional[str] = None,
    fallback_model: Any = _FALLBACK_UNSET,
    **extra_kwargs
) -> object:
    """
    Factory function: instantiates an agent with all shared infrastructure and per-agent model configurations.
    """
    redis   = shared_infra["redis"]
    db      = shared_infra["db"]
    neo4j   = shared_infra["neo4j"]

    consumer = SentinelConsumer(
        topics=input_topics,
        group_id=group_id,
        auto_offset_reset="latest",
    )

    producer = SentinelProducer(service_name="agents")
    dlq      = SentinelProducer(service_name="agents-dlq")

    # Per-agent environment variable resolution with tiered defaults
    env_name = agent_name.upper().replace("-", "_")
    selected_model = model or os.getenv(f"{env_name}_MODEL", os.getenv("AGENT_MODEL", DEFAULT_MODEL))
    selected_fallback = (
        os.getenv(f"{env_name}_FALLBACK_MODEL", os.getenv("OLLAMA_FALLBACK_MODEL", FAST_MODEL))
        if fallback_model is _FALLBACK_UNSET else fallback_model
    )
    # On hosted models when they are on. A caller that passed no fallback keeps its one model: its answers are graded as that model's.
    pool = agent_pool()
    if pool and selected_fallback is not None:
        if not is_hosted(selected_model):
            selected_model = pool[0]
        if not is_hosted(selected_fallback) or selected_fallback == selected_model:
            selected_fallback = next((m for m in pool if m != selected_model), selected_fallback)

    return AgentClass(
        agent_name=agent_name,
        input_topics=input_topics,
        redis_client=redis,
        db_client=db,
        neo4j_client=neo4j,
        producer=producer,
        consumer=consumer,
        dlq=dlq,
        model=selected_model,
        fallback_model=selected_fallback,
        **extra_kwargs
    )

# ── MAIN ──────────────────────────────────────────────────────────────────────

async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL AGENT SWARM INITIALIZING")
    logger.info("=" * 60)

    # Off unless LOOP_SLOW_CALLBACK_MS is set: names the jobs that hold the event loop longer than that many milliseconds.
    _slow_ms = loop_watch.threshold_from_env(dict(os.environ))
    if _slow_ms:
        loop_watch.install(asyncio.get_running_loop(), _slow_ms, logger, debug=os.getenv("LOOP_WATCH_DEBUG", "").strip() == "1")
        logger.info("Slow-callback watch on at %.0f ms", _slow_ms)

    shared_infra = {
        "redis": await get_redis(),
        "db":    await get_timescale(),
        "neo4j": await get_neo4j(),
    }
    logger.info("Shared infrastructure connected")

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
        await bind_redis(shared_infra["redis"], service_name=os.getenv("SENTINEL_SERVICE", "agents"))
    except Exception as e:
        logger.debug("Metrics binding skipped: %s", e)

    
    # ── TIERED PER-AGENT MODEL ALLOCATION ───────────────────────────────────────
    # Both tiers run AGENT_MODEL -- qwen3:0.6b -- and fall back to it.
    #
    # The tier split is which agents run where, not which model they use: one
    # ollama slot means a second resident model is an eviction, not a choice.
    # This comment described a qwen2.5:7b heavy tier and a gemma3:1b fallback
    # ladder, neither of which the file has set for some time.

    # ── CONSOLIDATED 5 CORE ENGINES ──────────────────────────────────────────

    macro_intelligence_engine = build_agent(
        MacroIntelligenceEngine,
        agent_name="macro_intelligence_engine",
        input_topics=[
            Topics.RAW_NEWS, Topics.RAW_TRADFI, Topics.RAW_CRYPTO, Topics.ENRICHED_EVENTS,
            Topics.CORRELATIONS, Topics.QUANT_DISCOVERIES,
            Topics.INSIDER_CLUSTERS
        ],
        group_id="agent-macro-intelligence",
        shared_infra=shared_infra,
        model=HEAVY_MODEL,
        fallback_model=FAST_FALLBACK,
    )

    quant_trading_engine = build_agent(
        QuantTradingEngine,
        agent_name="quant_trading_engine",
        input_topics=[
            Topics.RAW_NEWS, Topics.RAW_TRADFI, Topics.ENRICHED_EVENTS, Topics.SCENARIOS_GENERATED,
            Topics.CORRELATIONS, Topics.INTEL_BRIEFS, Topics.MACRO_DECOUPLING,
            Topics.QUANT_DISCOVERIES, Topics.MACRO_ASSESSMENT, Topics.RADAR_DECISIONS,
            # The two the macro engine was already computing and publishing to
            # nobody. This agent is the natural reader of both and had neither.
            #
            # RATES_REGIME is the regime signal every statistic in this platform
            # is computed without: volatility, correlation and payoff ratios are
            # all measured over fixed windows with no notion of whether the
            # window spans a policy break. Kelly sizing here is already
            # regime-conditioned in principle, and this is the input that makes
            # that mean something.
            #
            # VOL_SURFACE is measured implied volatility. The covered-call
            # backtest currently derives sigma from realised bar dispersion and
            # clamps it, which is a proxy for the number this topic carries.
            Topics.RATES_REGIME, Topics.VOL_SURFACE
        ],
        group_id="agent-quant-trading",
        shared_infra=shared_infra,
        model=HEAVY_MODEL,
        fallback_model=FAST_FALLBACK,
    )

    knowledge_graph_engine = build_agent(
        KnowledgeGraphEngine,
        agent_name="knowledge_graph_engine",
        # Two firehoses removed, both of which this agent dropped in full.
        #
        # Measured 2026-09-20 against the running broker:
        #
        #     sentinel.ontology.proposals   2,815,243 messages
        #     agents.ontology.updates       3,138,845 messages
        #
        # ONTOLOGY_PROPOSALS is this agent's own output -- `_merge_graph_triples`
        # and `_classify_and_merge_entity` both publish there -- and handle()
        # refuses anything carrying a supervisor graph action on its second
        # branch. Sampled 30 consecutive proposals: 26 LINK_ENTITY, 4
        # MERGE_ONTOLOGY_NODE, none with a headline. Every one dropped.
        #
        # ONTOLOGY_UPDATES was added so the supervisor's decisions would reach
        # the engine that owns the graph. handle() has no branch that applies
        # one: a receipt carries no headline, so it falls out at the same guard.
        # The intent was never implemented, and the subscription cost 3.1M
        # dispatches to discover that. Re-add it with a branch that acts on it,
        # not before.
        #
        # What is left is what this agent can act on. The cost was not academic:
        # it processed 112,661 messages in the hour this was measured and
        # produced one inference.
        input_topics=[
            Topics.RAW_NEWS, Topics.ENRICHED_EVENTS, Topics.UNKNOWN_ENTITIES,
            Topics.CORRELATIONS, Topics.QUANT_DISCOVERIES,
            Topics.MACRO_ASSESSMENT, Topics.SCENARIOS_GENERATED,
        ],
        group_id="agent-knowledge-graph",
        shared_infra=shared_infra,
        # Groq only (owner, 13 Dec 2026): no local fallback, so it never competes for the CPU model.
        model=os.getenv("KNOWLEDGE_GRAPH_ENGINE_MODEL", "groq/openai/gpt-oss-20b"),
        fallback_model=os.getenv("KNOWLEDGE_GRAPH_ENGINE_FALLBACK_MODEL", "gemini/gemini-3.5-flash-lite"),
    )

    radar_agent = build_agent(
        RadarAgent,
        agent_name="radar_agent",
        input_topics=[
            Topics.RAW_NEWS, Topics.RAW_RADAR, Topics.ENRICHED_EVENTS, Topics.CORRELATIONS,
            Topics.QUANT_DISCOVERIES, Topics.MACRO_ASSESSMENT
        ],
        group_id="agent-radar-orchestrator",
        shared_infra=shared_infra,
        model=FAST_MODEL,
        fallback_model=HEAVY_MODEL,
    )

    rule_synthesizer_agent = build_agent(
        RuleSynthesizerAgent,
        agent_name="rule_synthesizer",
        input_topics=[
            # RULE_CANDIDATES is the one this agent exists for.
            #
            # It subscribed to nine topics and had a branch for five, and what
            # it actually received was CORRELATIONS at ~150/hour -- all of them
            # dropped, because a correlation carries a rule_id and is therefore
            # a rule *firing*. Synthesising from one re-derives the rule that
            # produced it. CORRELATIONS is kept because the analyst-feedback and
            # scenario paths still arrive alongside it, but the signal that
            # makes this agent able to learn anything is the uncovered
            # co-occurrence the correlation service now emits.
            Topics.RULE_CANDIDATES,
            # RAW_NEWS is gone. Splitting the unrouted counter away from the
            # deliberate refusal of rule firings made the one genuine routing
            # gap visible within three minutes, and it was this: a raw news
            # item has no `brief`, so it reached the default branch, found no
            # headline_summary and was discarded. 49,464 messages lifetime,
            # the second-largest input here. The analysed form of the same
            # material is INTEL_BRIEFS at 1,148, which this agent already has
            # a branch for -- so the subscription was 43x the cost of the one
            # it duplicates, for nothing.
            Topics.INTEL_BRIEFS, Topics.RULES_FEEDBACK, Topics.SCENARIOS_GENERATED,
            Topics.CORRELATIONS, Topics.QUANT_DISCOVERIES, Topics.MACRO_DECOUPLING,
            # INSIDER_CLUSTERS has carried 0 messages in the platform's
            # lifetime. Kept: a subscription to a silent topic costs nothing at
            # runtime, and quant_trading_engine does produce to it.
            Topics.MACRO_ASSESSMENT, Topics.INSIDER_CLUSTERS
        ],
        group_id="agent-rule-synthesizer",
        shared_infra=shared_infra,
        # Rules are written from the whole day's data, which the small local model cannot hold or use: six calls a day.
        model=os.getenv("RULE_SYNTH_MODEL", "groq/openai/gpt-oss-120b"),
        fallback_model=os.getenv("RULE_SYNTH_FALLBACK_MODEL", "gemini/gemini-3.6-flash"),
    )

    supervisor_agent = build_agent(
        GraphSupervisor,
        agent_name="supervisor",
        # One topic, because one topic carries proposals.
        #
        # It also read RAW_NEWS, CORRELATIONS, INTEL_BRIEFS and
        # SCENARIOS_GENERATED. None of those is a graph proposal, and
        # `handle()` treats every dict as one: `execute_proposal` refuses
        # anything without an entity_id and action, and then a receipt was
        # returned anyway and published to ONTOLOGY_UPDATES. Measured on the
        # running deployment, that topic held 3,120,653 messages and every
        # sampled one was a supervisor receipt -- a quarter of them announcing
        # a refusal. knowledge_graph_engine subscribes to it expecting ontology
        # decisions and drops all of them, so the most expensive agent in the
        # tier was reading several million lines of another agent's
        # bookkeeping.
        #
        # The standalone runner at the foot of supervisor.py already declared
        # exactly this one topic, which is the clearest statement of intent
        # available.
        input_topics=[Topics.ONTOLOGY_PROPOSALS],
        group_id="supervisor-group",
        shared_infra=shared_infra,
        model=HEAVY_MODEL,
        fallback_model=FAST_FALLBACK,
    )

    consensus_engine = build_agent(
        ConsensusEngine,
        agent_name="consensus_engine",
        input_topics=[
            Topics.RAW_NEWS, Topics.INTEL_BRIEFS, Topics.QUANT_DISCOVERIES, Topics.FINANCIAL_ADVICE,
            Topics.RULES_FEEDBACK, Topics.RULES_SYNTHESIZED,
            Topics.MACRO_ASSESSMENT, Topics.CORRELATIONS, Topics.INSIDER_CLUSTERS,
            # Where agents disagree. The consensus engine publishes an ACH
            # report whenever conviction is split or uncertainty is high, and
            # nothing read it -- so the one artefact describing disagreement
            # between agents reached no arbiter at all.
            Topics.CONSENSUS_REPORTS
        ],
        group_id="agent-consensus-engine",
        shared_infra=shared_infra,
        model=FAST_MODEL,
        fallback_model=HEAVY_MODEL,
    )

    adversarial_wargamer = build_agent(
        AdversarialWargamerAgent,
        agent_name="adversarial_wargamer",
        input_topics=[
            Topics.RAW_NEWS, Topics.CORRELATIONS, Topics.INTEL_BRIEFS, Topics.SCENARIOS_GENERATED
        ],
        group_id="agent-adversarial-wargamer",
        shared_infra=shared_infra,
        model=HEAVY_MODEL,
        fallback_model=FAST_FALLBACK,
    )

    # The wargamer again on a free hosted model, under its own producer id (approved 11 Nov 2026). The local
    # `adversarial_wargamer` stays cut by policy and its 218 graded predictions stay under that name; this one
    # starts a new series, so the two are never blended. No local fallback: past its daily cap or its hosted quota
    # it does nothing. Built only when WARGAMER_HOSTED_MODEL names a hosted model (provider/model).
    wargamer_model = os.getenv("WARGAMER_HOSTED_MODEL", "").strip()
    adversarial_wargamer_v2 = build_agent(
        AdversarialWargamerAgent,
        agent_name=WARGAMER_V2_NAME,
        input_topics=[Topics.RAW_NEWS, Topics.CORRELATIONS, Topics.INTEL_BRIEFS, Topics.SCENARIOS_GENERATED],
        group_id="agent-adversarial-wargamer-v2",
        shared_infra=shared_infra,
        model=wargamer_model,
        fallback_model=None,
    ) if is_hosted(wargamer_model) else None

    edge_validator_agent = build_agent(
        EdgeValidatorAgent,
        agent_name="edge_validator",
        # This agent is scheduled, not reactive: `handle()` returns None for
        # every message it is given, unconditionally, and all its work happens
        # in the five-minute sweep started by `run()`. It was subscribed to
        # RAW_NEWS, CORRELATIONS and INTEL_BRIEFS -- the three busiest topics
        # it reads -- and deserialised every one of them in order to return
        # None. QUANT_DISCOVERIES is kept because it is the topic the sweep
        # publishes to and is small enough to be free: 117 messages, lifetime.
        input_topics=[Topics.QUANT_DISCOVERIES],
        group_id="agent-edge-validator",
        shared_infra=shared_infra,
        model=FAST_MODEL,
        fallback_model=HEAVY_MODEL,
    )

    stock_correlation_agent = build_agent(
        StockCorrelationAgent,
        agent_name="stock_correlation_agent",
        input_topics=[
            Topics.RAW_NEWS, Topics.ENRICHED_EVENTS, Topics.QUANT_DISCOVERIES, Topics.MACRO_ASSESSMENT, Topics.CORRELATIONS
        ],
        group_id="agent-stock-correlation",
        shared_infra=shared_infra,
        model=FAST_MODEL,
        fallback_model=HEAVY_MODEL,
    )

    # The analyst: retrieval, several samples and the stock model's rank as a
    # prior, on the day's strongest stock alerts (services/agents/analyst_agent.py).
    analyst_agent = build_agent(
        AnalystAgent,
        agent_name="analyst_agent",
        input_topics=[Topics.CORRELATIONS],
        group_id="agent-analyst",
        shared_infra=shared_infra,
        model=HEAVY_MODEL,
        fallback_model=HEAVY_MODEL,
    )

    # The analyst again on a free hosted model, graded under its own name, so
    # the two records can be compared before any judgment is routed off-host.
    # Built only when ANALYST_SHADOW_MODEL names a hosted model (provider/model).
    shadow_model = os.getenv("ANALYST_SHADOW_MODEL", "").strip()
    analyst_shadow = build_agent(
        AnalystAgent,
        agent_name="analyst_shadow",
        input_topics=[Topics.CORRELATIONS],
        group_id="agent-analyst-shadow",
        shared_infra=shared_infra,
        model=shadow_model,
        fallback_model=None,
    ) if is_hosted(shadow_model) else None

    # Dictionary map with backwards-compatible aliases for task queue dispatch
    agents_by_name = {
        # Core Consolidated Engines
        "macro_intelligence_engine": macro_intelligence_engine,
        "quant_trading_engine":       quant_trading_engine,
        "knowledge_graph_engine":     knowledge_graph_engine,
        "radar_agent":                 radar_agent,
        "rule_synthesizer":            rule_synthesizer_agent,
        "supervisor":                  supervisor_agent,
        "consensus_engine":            consensus_engine,
        "adversarial_wargamer":        adversarial_wargamer,
        "edge_validator":              edge_validator_agent,
        "stock_correlation_agent":     stock_correlation_agent,
        "analyst_agent":               analyst_agent,

        # Backwards-compatible Task Routing Aliases
        "yield_curve_agent":          macro_intelligence_engine,
        "volatility_surface_agent":   macro_intelligence_engine,
        "macro_strategist":           macro_intelligence_engine,
        "macro_cointegration_engine": macro_intelligence_engine,
        "quant_researcher":           quant_trading_engine,
        "financial_advisor":          quant_trading_engine,
        "insider_clustering_agent":   quant_trading_engine,
        "news_intel":                 knowledge_graph_engine,
        "ontology_master":            knowledge_graph_engine,
        "wargamer":                   adversarial_wargamer,
        "stock_correlation":          stock_correlation_agent,
    }

    # Distinct objects, not map entries: eleven of the entries above are
    # back-compat aliases onto engines already counted. The literal this
    # replaces said 8, and had said 8 since before there were 10.
    _distinct_engines = {id(a): a for a in agents_by_name.values()}
    logger.info(f"Consolidated Swarm built: {len(_distinct_engines)} core engines.")
    logger.info(f"Ollama model: {os.getenv('AGENT_MODEL', DEFAULT_MODEL)}")
    logger.info("=" * 60)

    # ── LAUNCH CONSOLIDATED ENGINES ───────────────────────────────────────────
    tier_filter = os.getenv("AGENT_TIER_FILTER", "all").lower()

    agent_tier_map = [
        ("macro_intelligence_engine", macro_intelligence_engine, "heavy"),
        ("quant_trading_engine", quant_trading_engine, "heavy"),
        ("knowledge_graph_engine", knowledge_graph_engine, "fast"),
        ("radar_agent", radar_agent, "fast"),
        ("rule_synthesizer", rule_synthesizer_agent, "fast"),
        ("supervisor", supervisor_agent, "heavy"),
        ("consensus_engine", consensus_engine, "heavy"),
        ("adversarial_wargamer", adversarial_wargamer, "heavy"),
        ("edge_validator", edge_validator_agent, "fast"),
        ("stock_correlation_agent", stock_correlation_agent, "fast"),
        ("analyst_agent", analyst_agent, "heavy"),
    ]
    if analyst_shadow is not None:
        agents_by_name["analyst_shadow"] = analyst_shadow
        agent_tier_map.append(("analyst_shadow", analyst_shadow, "heavy"))
    if adversarial_wargamer_v2 is not None:
        agents_by_name[WARGAMER_V2_NAME] = adversarial_wargamer_v2
        agent_tier_map.append((WARGAMER_V2_NAME, adversarial_wargamer_v2, "heavy"))

    # Agents cut by policy are not launched; see shared.utils.llm_policy.
    active_agents = {
        name: agent_inst
        for name, agent_inst, tier in agent_tier_map
        if tier_filter in ("all", tier) and not agent_disabled(name)
    }
    for name, _inst, tier in agent_tier_map:
        if tier_filter in ("all", tier) and agent_disabled(name):
            logger.info("Agent %s not launched (AGENTS_DISABLED).", name)

    # Asked where the consensus engine would run, so each problem is said once.
    if tier_filter in ("all", "heavy"):
        for problem in promotion_problems(agents_by_name, [n for n in agents_by_name if agent_disabled(n)], SIDE_STRATEGIES.values()):
            logger.warning("AGENT_PROVEN has no effect: %s", problem)

    tasks = [
        safe_create_task(agent_inst.run(), name=name)
        for name, agent_inst in active_agents.items()
    ]
    # The reaction study and live trading signals (services/agents/signal_engine.py).
    # Scheduled rather than subscribed, so it is started here rather than wired
    # as an agent: it acts on no Kafka message.
    if tier_filter in ("all", "heavy"):
        tasks.append(safe_create_task(
            SignalEngine(shared_infra["db"], shared_infra["redis"]).run(), name="signal_engine",
        ))
        # A liquid stock moving against its peers on its own news (reports/Divergence alert.md); no model call.
        tasks.append(safe_create_task(
            DivergenceWatch(shared_infra["db"], shared_infra["redis"]).run(), name="divergence_watch",
        ))
        # News-first alerts: a name suddenly in the news, listed or not, and the stocks it reaches; at most a few hosted calls a day.
        tasks.append(safe_create_task(
            RippleJob(shared_infra["db"], shared_infra["redis"]).run(), name="ripple_job",
        ))
        # What is new, changed or over (shared/utils/developments.py); a few hosted calls a day.
        tasks.append(safe_create_task(
            DevelopmentWatch(shared_infra["db"], shared_infra["redis"], SentinelProducer(service_name="developments")).run(),
            name="development_watch",
        ))
        # Subjects with several independent kinds of data unusual at once, recorded and graded; no alert, no model call.
        tasks.append(safe_create_task(
            SubjectBoardJob(shared_infra["db"], shared_infra["redis"]).run(), name="subject_board",
        ))
        # Looks up stored records about a board stock and cites them; at most a few hosted calls a day.
        tasks.append(safe_create_task(
            SubjectInvestigator(shared_infra["db"], shared_infra["redis"], shared_infra["neo4j"]).run(),
            name="subject_investigator",
        ))
        # The nightly cross-sectional ranking model runs as its own service
        # (factor-model in docker-compose.yml): its panel does not fit in this
        # container's memory budget beside the agents.
    # Watches the factor engine's heartbeat from outside its container and halts new paper orders when it goes silent
    # (shared/utils/engine_liveness.py). In the fast tier so it is not in the same container as the work it watches.
    if tier_filter in ("all", "fast"):
        tasks.append(safe_create_task(
            FactorWatchdog(shared_infra["db"], shared_infra["redis"]).run(), name="factor_watchdog",
        ))
    # The task-queue worker is not started.
    #
    # It ran a BLPOP across sentinel:tasks:high/normal/low on a one-second
    # timeout, forever, in every agent-tier process, and nothing has ever put an
    # item on those queues: the only producer is `BaseAgent.enqueue_task`, which
    # every agent inherits and no agent calls -- it appears once in the
    # repository, at its own definition.
    #
    # So this held a blocking Redis connection per tier for a queue with no
    # writer. Both halves are left in place, because the mechanism is sound and
    # a caller may want it; what is removed is paying for it while nothing does.
    # Starting it again is this block, uncommented, plus a producer.

    # Register liveness for this tier. Every other service already does this;
    # without it the agent tiers are invisible to the health system and the
    # gateway has to guess at their status.
    heartbeat_component = f"agents-{tier_filter}" if tier_filter != "all" else "agents"

    # The roster this process is actually running, republished on every beat.
    #
    # It used to be written once at startup and then erased: start_heartbeat_task
    # re-wrote the same key every 15 seconds with no metadata, so the roster
    # survived about fifteen seconds of uptime. /agents/processes reads
    # metadata["agents"] and so reported active_agents_count: 0 with null names
    # and null models, while ten agents ran -- which is what left the frontend
    # rendering a hardcoded list of invented agent statistics instead.
    def _tier_metadata() -> dict:
        return {
            "tier": tier_filter,
            "model": os.getenv("AGENT_MODEL", ""),
            "fallback_model": os.getenv("OLLAMA_FALLBACK_MODEL", ""),
            "agents": sorted(active_agents.keys()),
            # The agents this process is running, once each.
            #
            # This iterated `agents_by_name`, which holds 21 entries for 10
            # agents: eleven of them are back-compat aliases for the task queue,
            # and that queue is not started. So the roster published 21 rows,
            # macro_intelligence_engine five times and quant four. It was also
            # unfiltered by tier, so agents-fast published detail for the five
            # heavy agents it does not run -- each reporting processed=0,
            # because the object exists here and the work happens in the other
            # container. Across both tiers that was 42 rows describing 10
            # agents, and a working agent indistinguishable from a dead one.
            "agent_detail": [
                {
                    "name": ag.name,
                    "model": ag.model,
                    "fallback_model": ag.fallback_model,
                    "topics": len(ag.input_topics),
                    "processed": int(getattr(ag, "_processed", 0) or 0),
                    "errors": int(getattr(ag, "_errors", 0) or 0),
                }
                for ag in active_agents.values()
            ],
        }

    await touch_heartbeat(shared_infra["redis"], heartbeat_component, metadata=_tier_metadata())
    tasks.append(
        safe_create_task(
            start_heartbeat_task(
                shared_infra["redis"], heartbeat_component, metadata=_tier_metadata
            ),
            name="agents_heartbeat",
        )
    )

    logger.info(f"Swarm launched with AGENT_TIER_FILTER='{tier_filter}' ({len(tasks)-1} active agents).")
    for ag in active_agents.values():
        logger.info(f"Agent: {ag.name:<26} | Model: {ag.model:<10} | Fallback: {str(ag.fallback_model or 'none'):<10} | Topics: {len(ag.input_topics)}")

    try:
        def handle_sigterm(signum, frame):
            logger.info("SIGTERM received — initiating graceful shutdown")
            raise KeyboardInterrupt()
            
        if sys.platform != "win32":
            signal.signal(signal.SIGTERM, handle_sigterm)

        # Wait for all tasks. If any crashes, re-raise to restart via supervisor.
        await asyncio.gather(*tasks)
    except KeyboardInterrupt:
        logger.info("SIGINT received — graceful shutdown")
    except Exception as e:
        logger.error(f"Agent swarm error: {e}", exc_info=True)
        raise
    finally:
        # CLEANUP: Always ensure background tasks are gracefully canceled before the script exits.
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        # Once per object. `agents_by_name` maps five names onto
        # macro_intelligence_engine, so this closed it five times.
        for ag in {id(a): a for a in agents_by_name.values()}.values():
            try:
                await ag.close()
            except Exception as _exc:
                swallowed("agents.main", _exc)
        logger.info("Agent swarm shut down cleanly")


if __name__ == "__main__":
    # OS FIX: The default ProactorEventLoop on Windows sometimes struggles with certain sockets/subprocesses.
    # Forcing the WindowsSelectorEventLoopPolicy ensures maximum compatibility and stability on Windows machines.
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        # A clean stop, not a crash.
        #
        # `handle_sigterm` raises KeyboardInterrupt deliberately so the gather
        # unwinds and every agent gets its shutdown path. Left uncaught here,
        # asyncio prints the full traceback *after* the code has already logged
        # "Agent swarm shut down cleanly" -- so a normal `docker compose restart`
        # ends with a Traceback in the log, and anything grepping for one counts
        # it as a failure. It cost two commands to establish that this
        # deployment's only "error" in ten minutes was a container stopping on
        # request, which is the same shape as the inference-shed lines that were
        # logged at ERROR: a routine event rendered as a fault.
        logger.info("Agent swarm stopped on signal.")