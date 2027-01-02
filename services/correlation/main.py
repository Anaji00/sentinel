"""
services/correlation/main.py

Consumes enriched.events.
Executes Dynamic JSON Correlation Rules from Redis.
Emits CorrelationCluster to correlations.detected when a rule fires.
"""

import aiohttp
import asyncio
import json
import logging
import math
import os
import sys
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from dotenv import load_dotenv
load_dotenv(ROOT / ".env")

from shared.utils import alert_cited, alert_facts, alert_titles, code_version, company_news, correlation_switches, crypto_topics, escalation, feed_lateness, market_expiry, market_session, move_recap, named_catalysts, named_subjects, news_move, news_then_move, one_story, peer_links, ship_area_line, ship_noise, switches, trade_side
from shared.utils.ais_area_store import read_areas, read_counts
from shared.utils.ais_areas import state_of
from shared.utils.regions import names_a_place
from shared.utils.logging import setup_sentinel_logging

logger = setup_sentinel_logging("correlation", level=getattr(logging, os.getenv("LOG_LEVEL", "INFO")))
logging.getLogger("httpx").setLevel(logging.WARNING)

from shared.utils.ollama import OllamaClient
from services.correlation.soft_correlator import SoftCorrelator
from shared.utils.market_entities import is_price_bet
from shared.kafka import SentinelProducer, SentinelConsumer, Topics
from shared.models import NormalizedEvent, CorrelationCluster, AlertTier
from shared.models.events import CONTEXT_ONLY_TYPES, event_move_pct, graph_node_id
from shared.utils.confidence_calibration import calibrate as calibrate_confidence


from shared.utils.cooccurrence import (
    mark_proposed,
    record_notable_event,
    record_shared_subjects,
    rule_candidates,
)


_FIRST_STORY_LOCK = asyncio.Lock()


async def _calibrated(redis_client, raw_confidence: float):
    """Map a heuristic confidence onto the empirical rate, and keep both.

    Three publishers in this file construct a CorrelationCluster and only the
    rule path called the calibrator. Measured over six hours of live traffic
    that is the wrong one: SEMANTIC_001 produced 7 of 9 clusters, the cascade
    path 1 and the rule path 1, so calibration reached about a ninth of what
    the platform publishes -- and it missed the highest-volume, least
    discriminating producer entirely. 0 of 379,716 stored correlations carry a
    `raw_confidence`, which is what that looks like from the database.

    Returns (raw, calibrated, metrics) so the caller can put both in
    metrics_summary. Keeping the raw score is not bookkeeping: it is the only
    input the calibrator can honestly be refitted on.
    """
    calib = await calibrate_confidence(redis_client, raw_confidence)
    return raw_confidence, calib["confidence"], {
        "raw_confidence": round(raw_confidence, 4),
        "confidence_calibrated": calib["calibrated"],
        "calibration_samples": calib["calibration_samples"],
    }

from shared.models.events import Domain, EventType
from shared.models.correlation_rules import (
    clause_event_types,
    declares_a_subject_join,
    is_seed_rule,
    timing_is_informative,
    max_distinct_clauses,
    CONVERGENCE_TYPE_TARGET,
    JOIN_KEYS,
    SEED_RULE_KEY,
    declares_a_join,
    declares_a_temporal_join,
)
from shared.models.events import resolve_event_domain
from shared.utils.focus import offer_focus
from shared.db import get_redis, get_timescale, get_neo4j
from services.correlation.event_store import EventStore
from services.correlation.cascade import GeopoliticalCascadeEngine
from services.correlation.hawkes_correlator import CrossDomainHawkesCorrelator
from services.correlation.statistical_discovery import StatisticalDiscoveryEngine
from services.correlation import batch, peer_graph, run_recorder, stock_strength
from services.correlation.rarity_job import RarityJob
from services.correlation.breaking_watch import BreakingWatch
from services.correlation.company_news_watch import CompanyNewsWatch
from services.correlation.theme_watch import ThemeWatch
from services.enrichment.ref_data import get_reference_data
from shared.utils.streaming_detectors import FirstStoryDetector
from services.correlation.soft_correlator import POSITION_TELEMETRY_TYPES
from shared.utils.freshness import is_stale as _shared_is_stale
from shared.utils.tasks import safe_create_task
from shared.utils.dlq_payload import encode_dlq_payload, park
from shared.utils.backpressure import is_under_pressure
from shared.utils.instrument_reach import exposure_tags
from shared.utils.metrics import MetricsCollector
from shared.utils.rule_feedback import deprecated_by_evidence
from shared.utils.equities import instrument_identity
from shared.utils import rule_probation
from shared.utils import alert_dedup
from shared.utils.alert_wording import shown
from shared.utils import exposure_gate
from shared.utils.counterparty import is_null_address
from shared.models.events import event_domain

# How many tickers the peer pass considers, and how deep a window it asks for.
# Pairwise correlation is O(n^2), and only twenty tickers currently carry
# twenty bars, so the cap is headroom rather than a constraint today.
# What a textual resemblance has to reach before it is filed as intelligence.
#
# effective_score is distinct_subjects x centrality, so this asks for either
# many more subjects than the three that used to suffice, or a genuinely
# central entity. CRITICAL is deliberately unreachable from this rule: a
# sentence encoder reporting that two headlines are worded alike cannot
# establish the relationship that tier is supposed to mean.
CENTRAL_LINKS = "SUPPLIER_TO|CUSTOMER_OF|COMPETES_WITH|PEER_OF|POSITIVE_EXPOSURE_TO|INVERSE_EXPOSURE_TO"
SEMANTIC_INTELLIGENCE_SCORE = float(os.getenv("SEMANTIC_INTELLIGENCE_SCORE", "6.0"))

PEER_MAX_TICKERS = int(os.getenv("PEER_MAX_TICKERS", "60"))
PEER_SERIES_BARS = int(os.getenv("PEER_SERIES_BARS", "120"))
# Look-back windows on US stock triggers skip days with no session (reports/Four signal proposals pre-registration - 18 Dec.md, W).
SESSION_WINDOWS = os.getenv("SESSION_WINDOWS", "1") != "0"
# One alert when a third independent finding lands on a subject inside a day (same report, E). Off: it failed mark E2 (about 44
# escalations a weekday on the four weeks to 17 Dec against at most 10), so it is not shipped and is not re-tuned on that data.
ESCALATION = os.getenv("ESCALATION", "0") == "1"
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.producer_grades import graded_name
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.status_keys import HAWKES_SECTOR_SUMMARY_KEY
from shared.utils.subjects import is_non_company_subject

_dynamic_rules_cache = {}

_EXPOSURE_CACHE: dict = {"at": 0.0, "table": {}}
_EXPOSURE_TTL_SEC = 600


async def _exposure_table() -> dict:
    """Measured macro exposures (macro_exposures), refreshed every ten minutes. {} when unreadable: the gate then stands aside, counted."""
    if time.time() - _EXPOSURE_CACHE["at"] < _EXPOSURE_TTL_SEC:
        return _EXPOSURE_CACHE["table"]
    try:
        db = await get_timescale()
        rows = await db.query("SELECT ticker, macro, partial_corr FROM macro_exposures")
        _EXPOSURE_CACHE.update(at=time.time(), table=exposure_gate.build_table(rows))
    except Exception as exc:
        swallowed("correlation.exposure_table", exc, logger)
        _EXPOSURE_CACHE["at"] = time.time() - _EXPOSURE_TTL_SEC + 60       # retry in a minute, keep the last table
    return _EXPOSURE_CACHE["table"]

# Bumped whenever a shipped rule definition changes.
#
# Rules live in Redis and are hot-reloadable, so the seed below only ran when
# Redis held none at all -- once seeded, a rule change in code could never
# reach production. Adding "same_entity" to three financial rules was a silent
# no-op for exactly this reason: the running system kept the definitions it was
# seeded with months earlier.
#
# Reconciliation is version-gated rather than unconditional, because these
# rules are meant to be edited at runtime and overwriting an operator's change
# on every restart would be worse than the problem it fixes.

def _assert_rules_can_see_their_evidence(rules) -> None:
    """Every dead event type a rule names is accompanied by the live one.

    The platform records which event types nothing emits, with a reason for
    each -- `shared/models/event_producers.py`. Nothing connected that record
    to the rule engine, which was its largest consumer: thirteen of fifteen
    rules named at least one unproduced type.

    Naming one is not itself an error. This rule set chose, deliberately, to
    list the dead type beside the live one so a clause matches today and keeps
    matching if a producer appears later. What is an error is naming the dead
    type *alone*, which is a leg that can never match, and a list of nothing
    but dead types, which is a clause that can never match at all.

    Raised at import, like the DSL contract guard, because a rule that cannot
    see its evidence is not a degraded rule -- it is a different rule from the
    one whose name goes in the alert.
    """
    from shared.models.event_producers import ARRIVES_AS, unproduced_values

    dead = unproduced_values()
    problems = []

    def check(rule_id, where, types):
        types = [types] if isinstance(types, str) else list(types or [])
        if not types:
            return
        if all(t in dead for t in types):
            problems.append(
                f"  {rule_id}: {where} names only types with no producer "
                f"({', '.join(types)}) -- it can never match"
            )
            return
        for t in types:
            if t not in dead:
                continue
            arrives = ARRIVES_AS.get(t.upper())
            if arrives and arrives.lower() not in types:
                problems.append(
                    f"  {rule_id}: {where} names '{t}', which has no producer "
                    f"-- it arrives as '{arrives.lower()}', which is not in the list"
                )

    for rule in rules or []:
        rid = rule.get("rule_id", "<unnamed>")
        check(rid, "trigger_event_type", rule.get("trigger_event_type"))
        for i, clause in enumerate(rule.get("correlations") or []):
            if isinstance(clause, dict):
                check(rid, f"correlations[{i}].event_types", clause.get("event_types"))

    if problems:
        raise RuntimeError(
            "Shipped rules cannot see the evidence they select on:\n"
            + "\n".join(problems)
            + "\n\nSee shared/models/event_producers.py -- either name the type "
            "that arrives beside the one that does not, or wire the producer "
            "and delete its entry there."
        )


RULE_DEFINITION_VERSION = 15   # 11: the three stock-shock rules also read the other companies a story names (named_subjects)
                               # 12: recap headlines (move_recap) are not a shock's cause; sector-wave trial rule
                               # 13: three crisis-gap trial rules (block then fall, story then 5-8% move, release then market day)
                               # 14: two horizon trial rules (a peer fell first; a second fall within six weeks)
                               # 15: peer contagion keeps wall-clock hours (calendar_hours) when windows became session-aware
# 10: rule_physical_disruption_repricing no longer lists macro_release, which its move filter can never admit

# What each tier is allowed to claim, per hour, before it stops being that tier.
#
# The tier a cluster carries was whatever its rule declared, so a rule firing
# 1,063 times in a day produced 1,063 CRITICALs. Measured over 24 hours the
# distribution was 17.5% CRITICAL, 17.7% INTELLIGENCE, 41.9% ELEVATED, 22.9%
# ALERT and nothing at all in WATCH -- the scale had collapsed upward into its
# top four values, and CRITICAL arrived once every forty-three seconds.
#
# A severity is a claim about rarity. A rule that fires constantly is describing
# the ordinary state of the system, whatever it says about itself, so the claim
# is checked against what the rule actually does rather than trusted. This does
# not silence anything -- the cluster is still produced and still carries its
# evidence -- it only stops the top of the scale from being the common case, so
# that an operator reading CRITICAL learns something from it.
#
# The budgets are per rule, not per tier overall: one noisy rule should lose its
# claim without demoting a genuinely rare one that shares the tier.
TIER_HOURLY_BUDGET = {
    AlertTier.CRITICAL: 6,
    AlertTier.INTELLIGENCE: 12,
    AlertTier.ELEVATED: 30,
}

# One step down, and no further. A demoted CRITICAL is still worth reading.
_TIER_DEMOTION = {
    AlertTier.CRITICAL: AlertTier.INTELLIGENCE,
    AlertTier.INTELLIGENCE: AlertTier.ELEVATED,
    AlertTier.ELEVATED: AlertTier.ALERT,
}


# Rules about waters, not ships: one alert per region per window, and no higher
# than ELEVATED until they are graded. Each ship was its own alert, 882 on 4 Nov
# when the first rule returned, named after ships with no stock to grade against.
# Its verdict record had retired it at 33 negative of 34; the record ages out after
# 30 days, so these rules return by themselves.
EPISODE_RULES = {
    "rule_maritime_chokepoint_evasion": 6 * 3600,
    "rule_physical_disruption_repricing": 6 * 3600,
}
EPISODE_MAX_TIER = AlertTier.ELEVATED
EPISODE_KEY = "sentinel:correlation:episode:{rule}:{region}"
# What the last window withheld, read by the next alert for that region.
EPISODE_REPEATS_KEY = "sentinel:correlation:episode_repeats:{rule}:{region}"
EPISODE_REPEATS_TTL_SEC = 7 * 86400


def _episode_window(rule_id: str) -> Optional[int]:
    if rule_id == ship_area_line.RULE_ID and switches.set_on(switches.SHIP_ALERTS_BY_AREA):
        return ship_area_line.WINDOW_SEC
    return EPISODE_RULES.get(rule_id)


def _episode_region(region: Optional[str]) -> str:
    return (region or "unknown").strip().lower().replace(" ", "_")


async def _prior_episode_repeats(redis_client, rule_id: str, region: Optional[str]) -> int:
    """How many firings the region's last window withheld, reported once. A new
    alert is the first moment that count is known and can be read."""
    if rule_id not in EPISODE_RULES or redis_client is None:
        return 0
    key = EPISODE_REPEATS_KEY.format(rule=rule_id, region=_episode_region(region))
    try:
        value = await redis_client.raw.get(key)
        if value is None:
            return 0
        await redis_client.raw.delete(key)
        return int(value)
    except Exception as e:
        swallowed("correlation.episode_repeats", e, logger, detail=rule_id)
        return 0


# Blocks taken by an alert that is not stored yet: when, by which task, and the event set once it is stored, refused or lost.
_unsettled_episodes: Dict[str, Tuple[float, Optional["asyncio.Task[Any]"], asyncio.Event]] = {}


async def _claim_episode(raw: Any, key: str, window: int) -> bool:
    """Take the region's block. With RELEASE_UNSENT on, a block held by an alert that is still on its way to the table is not a repeat
    yet: when that save fails neither alert was sent, and the region stayed silent for six hours (25 Dec 2026). A batch's events run side
    by side in one process, so the alert waited for is always this process's own."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + alert_dedup.SAVE_WAIT_SEC
    while True:
        if await raw.set(key, 1, ex=window, nx=True):
            replaced = _unsettled_episodes.get(key)
            _unsettled_episodes[key] = (loop.time(), asyncio.current_task(), asyncio.Event())
            if replaced:
                replaced[2].set()
            return True
        held = _unsettled_episodes.get(key)
        if held is None or held[1] is asyncio.current_task() or not correlation_switches.on(correlation_switches.RELEASE_UNSENT):
            return False
        left = min(deadline, held[0] + alert_dedup.SAVE_WAIT_SEC) - loop.time()
        if left <= 0:
            return False
        try:
            await asyncio.wait_for(held[2].wait(), left)
        except asyncio.TimeoutError:
            return False


def _settle_episode(rule_id: str, region: Optional[str]) -> None:
    """This task's alert was stored, refused or lost: whoever waits for its region's block may look again."""
    key = EPISODE_KEY.format(rule=rule_id, region=_episode_region(region))
    held = _unsettled_episodes.get(key)
    if held is not None and held[1] is asyncio.current_task():
        del _unsettled_episodes[key]
        held[2].set()


async def _episode_is_open(redis_client, rule_id: str, region: Optional[str]) -> bool:
    """Whether this rule already alerted for this region inside its window. The
    repeat is counted on the open episode. Failing to check lets the alert through."""
    window = _episode_window(rule_id)
    if not window or redis_client is None:
        return False
    region_key = _episode_region(region)
    key = EPISODE_KEY.format(rule=rule_id, region=region_key)
    try:
        if await _claim_episode(redis_client.raw, key, window):
            return False
        total = await redis_client.raw.incr(key)
        await redis_client.raw.set(EPISODE_REPEATS_KEY.format(rule=rule_id, region=region_key), int(total) - 1,
                                   ex=EPISODE_REPEATS_TTL_SEC)
        return True
    except Exception as e:
        swallowed("correlation.episode", e, logger, detail=rule_id)
        return False


async def _release_episode(redis_client, rule_id: str, region: Optional[str]) -> None:
    """Close an episode whose alert was never stored, so the region's next event can raise it (24 Dec 2026)."""
    if rule_id not in EPISODE_RULES or redis_client is None:
        return
    try:
        await redis_client.raw.delete(EPISODE_KEY.format(rule=rule_id, region=_episode_region(region)))
    except Exception as e:
        swallowed("correlation.episode_release", e, logger, detail=rule_id)
    finally:
        _settle_episode(rule_id, region)


async def _release_unsent(redis_client, rule_id: str, region: Optional[str]) -> None:
    """The same for an alert that a later check refused: its region was blocked for six hours by an alert nobody received."""
    if correlation_switches.on(correlation_switches.RELEASE_UNSENT):
        await _release_episode(redis_client, rule_id, region)
    elif rule_id in EPISODE_RULES:
        dropped("correlation.episode_held_unsent", "a region stays blocked by an alert that a later check refused", logger, detail=rule_id)
        _settle_episode(rule_id, region)


def _capped_for_episode(rule_id: str, tier: AlertTier) -> AlertTier:
    if rule_id in EPISODE_RULES and tier in (AlertTier.CRITICAL, AlertTier.INTELLIGENCE):
        return EPISODE_MAX_TIER
    return tier


async def _tier_after_frequency(redis_client, rule_id: str, declared: AlertTier) -> AlertTier:
    """The declared tier, demoted one step if this rule is over its budget.

    Counted in a rolling hour per rule. A failure to count leaves the declared
    tier untouched: losing the counter should not silently change severities.
    """
    budget = TIER_HOURLY_BUDGET.get(declared)
    if budget is None or redis_client is None:
        return declared
    try:
        key = f"sentinel:rules:fire_rate:{rule_id}:{int(time.time() // 3600)}"
        fired = await redis_client.raw.incr(key)
        if fired == 1:
            # Two hours, so the window is still readable while the next one fills.
            await redis_client.raw.expire(key, 7200)
    except Exception as e:
        logger.debug("Rule fire-rate accounting failed for %s: %s", rule_id, e)
        return declared

    if fired <= budget:
        return declared

    demoted = _TIER_DEMOTION.get(declared, declared)
    if fired == budget + 1:
        logger.info(
            "Rule %s has fired %s times this hour, past its %s budget of %s; "
            "further clusters this hour are %s.",
            rule_id, fired, declared.value, budget, demoted.value,
        )
    return demoted

# The shipped definitions, at module level so the seed and the reconciliation
# share one source. They were declared inside the seed branch, which is why
# nothing could compare against them once seeding had happened.
SHIPPED_RULES = [
    {
        # The first rule that asks about order rather than co-occurrence.
        #
        # A price move preceded by insider selling and then by unusual options
        # activity is the classic informed-trading sequence, and it is a
        # different claim from "these three happened this week". The clauses
        # below say so: both must PRECEDE the price move, within a window short
        # enough that the ordering is meaningful rather than incidental.
        #
        # Deliberately narrow. This will fire rarely, which is the point -- the
        # existing convergence rules fire hundreds of times an hour and mean
        # very little individually.
        "rule_id": "rule_informed_trading_sequence",
        "rule_name": "Informed Trading Sequence",
        "trigger_event_type": ["price_anomaly", "market_anomaly", "equity_block"],
        "conditions": {"min_anomaly": 0.5},
        "correlations": [
            {
                "event_types": ["insider_trade"],
                "hours": 168,
                "min_anomaly": 0.2,
                "same_entity": True,
                "precedes_trigger": True,
            },
            {
                "event_types": ["options_flow"],
                "hours": 72,
                "min_anomaly": 0.3,
                "same_entity": True,
                "precedes_trigger": True,
                "within_minutes": 4320,
            },
        ],
        "alert_tier": "CRITICAL",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_financial_block_volume_spike",
        "rule_name": "Equity Block & Options Convergence",
        "trigger_event_type": ["equity_block", "price_anomaly", "market_anomaly"],
        "conditions": {"min_anomaly": 0.25},
        "correlations": [{"event_types": ["options_flow", "dark_pool", "equity_block", "insider_trade", "market_anomaly", "price_anomaly"], "hours": 48, "min_anomaly": 0.25, "same_entity": True}],
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # `market_anomaly` beside `price_anomaly` here and in four other clauses.
    #
    # `price_anomaly` has no producer -- price moves arrive as `market_anomaly`,
    # which the enrichers construct and this rule set did not name. Five clauses
    # across five rules listed the dead type and not the live one, so every one
    # of them was a price-reaction rule that could not match a price reaction.
    # Both are listed rather than swapped, because a producer for
    # `price_anomaly` is a reasonable thing to add later and a rule that stops
    # matching when one appears is the same defect the other way round.
    {
        "rule_id": "rule_insider_options_convergence",
        "rule_name": "Insider Form 4 & Microstructure Convergence",
        "trigger_event_type": "insider_trade",
        "conditions": {"min_anomaly": 0.20},
        "correlations": [{"event_types": ["options_flow", "equity_block", "market_anomaly", "price_anomaly", "dark_pool"], "hours": 72, "min_anomaly": 0.20, "same_entity": True}],
        "alert_tier": "INTELLIGENCE",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_options_darkpool_surge",
        "rule_name": "Dark Pool & Options Flow Accumulation",
        "trigger_event_type": "options_flow",
        "conditions": {"min_anomaly": 0.25},
        "correlations": [{"event_types": ["dark_pool", "equity_block", "market_anomaly", "price_anomaly", "insider_trade"], "hours": 48, "min_anomaly": 0.25, "same_entity": True}],
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_news_financial_impact",
        "rule_name": "Headline Market Impact Convergence",
        # `social_signal` because the news enricher splits its output in two:
        # a `primary_social` source -- Reddit, Telegram, Twitter -- becomes
        # SOCIAL_SIGNAL and everything else becomes HEADLINE. Only the second
        # half was ever a trigger, so the entire social feed could neither
        # start a correlation nor corroborate one, which is the half where a
        # coordinated push ahead of a move actually shows up.
        "trigger_event_type": ["headline", "narrative_cluster", "social_signal"],
        "conditions": {"min_anomaly": 0.20},
        # Joined by the instrument the headline is about. Without it this
        # correlated any news event with any market move inside 24 hours.
        "correlations": [{"event_types": ["equity_block", "market_anomaly", "price_anomaly", "options_flow", "crypto_trade", "crypto_liquidation", "dark_pool"], "hours": 24, "min_anomaly": 0.20, "shared_tags": True}],
        "alert_tier": "ALERT",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # Three financial signals the platform measured and no rule could see.
    #
    # Counted over 48 hours: 83 earnings_surprise events, 3,465 earnings_report,
    # 98 filing and 10 thirteen_f, and not one rule referenced any of the four
    # types. The detectors worked, enrichment scored them, the radar agent gated
    # on them -- and none could join a cluster, so none ever reached a scenario.
    {
        "rule_id": "rule_earnings_surprise_flow",
        "rule_name": "Earnings Surprise & Positioning Convergence",
        "trigger_event_type": ["earnings_surprise"],
        # Surprise magnitude is already the trigger's own signal, so the bar
        # here is on the corroborating flow rather than on the surprise.
        "conditions": {"min_anomaly": 0.20},
        "correlations": [{"event_types": ["options_flow", "equity_block", "dark_pool", "market_anomaly"], "hours": 72, "min_anomaly": 0.30, "same_entity": True}],
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_insider_filing_flow",
        "rule_name": "Corporate Filing & Options Positioning",
        "trigger_event_type": ["filing", "insider_trade"],
        "conditions": {"min_anomaly": 0.20},
        # 72 hours because a filing lands after the close as often as during
        # the session, and the positioning around it spans both.
        "correlations": [{"event_types": ["options_flow", "equity_block", "earnings_surprise"], "hours": 72, "min_anomaly": 0.30, "same_entity": True}],
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # Added 1 Dec 2026, the one of fourteen candidates to pass (reports/New correlation rules pre-registration - 1 Dec.md): a headline
        # followed a filing on the same stock 1.8 times as often as in the same window a week earlier. That shows the two are linked, not
        # that the alert precedes a price move; the grader judges that. WATCH, so it costs no model call.
        "rule_id": "rule_filing_news_followthrough",
        "rule_name": "Filing Then News on the Same Stock",
        "trigger_event_type": ["headline"],
        "conditions": {"min_anomaly": 0.40},
        "correlations": [{"event_types": ["filing"], "hours": 24, "min_anomaly": 0.50, "same_entity": True, "precedes_trigger": True}],
        "alert_tier": "WATCH",
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        # One above the build's version: installed without the mark at 02:28 on 1 Dec, and the stored copy must be replaced.
        "definition_version": RULE_DEFINITION_VERSION + 1
    },
    # ── Trial rules (1 Dec 2026, owner: "add a few more that make sense") ──
    # None of these passed the pass marks (reports/New correlation rules pre-registration - 1 Dec.md). Each has a stated cause and its two
    # events matched for one subject at least 1.5 times as often as a week earlier, on too few cases to rule out chance. WATCH only.
    # Judged on evidence, not on a date (24 Dec 2026): the mark, the start and the restarts of every trial below are in
    # shared/utils/trial_register.py. Changing a trial rule restarts its count.
    {
        # One ship hides and then misreports: the sanctions-evasion sequence. 16 matches in 14 days, 1.6 times chance, 1.4 standard errors.
        "rule_id": "rule_trial_dark_then_spoof",
        "rule_name": "Trial: Ship Goes Dark, Then Reports a False Position",
        "trigger_event_type": ["vessel_spoof"],
        "conditions": {"min_anomaly": 0.25},
        "correlations": [{"event_types": ["vessel_dark"], "hours": 72, "min_anomaly": 0.25, "same_entity": True, "precedes_trigger": True}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # One ship misreports and then transfers cargo at sea. 7 matches in 14 days, 3.5 times chance, 1.7 standard errors.
        "rule_id": "rule_trial_spoof_then_transfer",
        "rule_name": "Trial: False Position, Then Ship-to-Ship Transfer",
        "trigger_event_type": ["vessel_sts"],
        "conditions": {"min_anomaly": 0.25},
        "correlations": [{"event_types": ["vessel_spoof"], "hours": 72, "min_anomaly": 0.25, "same_entity": True, "precedes_trigger": True}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # An unusual move just before the company files: possible early positioning. 20 matches in 14 days, 1.67 times chance, 1.4 standard
        # errors, on a price-move feed whose volume jumped on 30 Nov.
        "rule_id": "rule_trial_move_before_filing",
        "rule_name": "Trial: Price Move Before a Company Filing",
        "trigger_event_type": ["filing"],
        "conditions": {"min_anomaly": 0.5},
        "correlations": [{"event_types": ["market_anomaly"], "hours": 48, "min_anomaly": 0.6, "same_entity": True, "precedes_trigger": True}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # A sharp move and its own story (13 Dec 2026). The headline rule above needs two kinds of market reading, so a stock down
    # 30% with one headline said nothing. Two directions, because either can arrive first. 171 stock-days in 14 had a move of
    # 8% or more with a headline or filing on the same stock (reports/Messy crisis cases - 13 Dec.md). Unproven: judged on prices.
    {
        "rule_id": "rule_trial_shock_after_news",
        "named_subjects": True,         # 16 Dec 2026: also the other companies a story names (shared/utils/named_subjects.py)
        "rule_name": "Trial: Sharp Move After Its Own News",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.6, "min_abs_move_pct": 8.0},
        # A recap ("Why Sandisk stock fell today", "Biggest movers Wednesday") describes the move; it is not its cause (16 Dec).
        "correlations": [{"event_types": ["headline"], "hours": 24, "min_anomaly": 0.5, "same_entity": True, "precedes_trigger": True,
                          "exclude_tags": [move_recap.TAG]}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_trial_shock_after_filing",
        "named_subjects": True,         # 16 Dec 2026: also the other companies a story names (shared/utils/named_subjects.py)
        "rule_name": "Trial: Sharp Move After Its Own Filing",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.6, "min_abs_move_pct": 8.0},
        "correlations": [{"event_types": ["filing"], "hours": 24, "min_anomaly": 0.5, "same_entity": True, "precedes_trigger": True}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_trial_news_after_shock",
        "named_subjects": True,         # 16 Dec 2026: also the other companies a story names (shared/utils/named_subjects.py)
        "rule_name": "Trial: News on a Stock Already Moving Sharply",
        "trigger_event_type": ["headline", "filing", "breach_detected"],
        "conditions": {"min_anomaly": 0.5, "tags_none": [move_recap.TAG]},
        "correlations": [{"event_types": ["market_anomaly"], "hours": 24, "min_anomaly": 0.6, "min_abs_move_pct": 8.0, "same_entity": True, "precedes_trigger": True}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # ── Crisis gaps (17 Dec 2026, expansion N5): what the crisis replay still missed. Pass marks were written before these were
    # coded: reports/Crisis gap rules pre-registration - 17 Dec.md. Description only.
    {
        # One holder's forced sale (Archegos, 26 Mar 2021). No block reached $250M on the free feeds in the 30 days to 17 Dec.
        "rule_id": "rule_trial_block_then_fall",
        "rule_name": "Trial: Very Large Block, Then a Sharp Fall",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.6, "min_abs_move_pct": 8.0, "move_down": True},
        "correlations": [{"event_types": ["equity_block"], "hours": 24, "min_anomaly": 0.3, "tags": ["block_250m"], "same_entity": True,
                          "precedes_trigger": True}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # A downgrade, an activist stake or a strike, filed under the bank, fund or union, and a move under the 8% rules' bar.
        "rule_id": "rule_trial_story_then_move",
        "named_subjects": True,
        "rule_name": "Trial: Rating Change, Stake or Strike, Then a 5-8% Move",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.5, "min_abs_move_pct": 5.0, "max_abs_move_pct": 8.0},
        "correlations": [{"event_types": ["headline"], "hours": 24, "min_anomaly": 0.5, "same_entity": True, "precedes_trigger": True,
                          "tags": list(named_catalysts.TAGS), "exclude_tags": [move_recap.TAG]}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # The market's own unusual day (X1) with a scheduled release in the six hours before it: CPI, jobs, the Fed. Nothing names both
        # sides, so the join is order and a window inside the temporal-join limit; X1 fires on the first sweep past its bar, from 09:45.
        "rule_id": "rule_trial_release_then_market_day",
        "rule_name": "Trial: Economic Release, Then an Unusual Market Day",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.5, "tags_all": ["market_day"]},
        "correlations": [{"event_types": ["macro_release"], "hours": 6, "min_anomaly": 0.3, "precedes_trigger": True,
                          "within_minutes": 360}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # ── Commodity and country funds (13 Dec 2026, owner: "unacceptable to miss these") ──
    # The radar raises an event on a fund's unusual day (shared/utils/cross_asset.py): about two commodity and two to three
    # country days a week over the year to 11 December. The move is one rule; the move with its cause beside it another.
    {
        "rule_id": "rule_event_cross_asset_move",
        "rule_name": "Unusual Day in a Commodity or Country Fund",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"tags_all": ["cross_asset_move"]},
        "correlations": [],
        "standalone": True,
        "ungraded": True,
        "alert_tier": "WATCH",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_trial_asset_move_with_news",
        "rule_name": "Trial: Commodity or Country Move With Evidence",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.6, "tags_all": ["cross_asset_move"]},
        "correlations": [{"event_types": ["headline"], "hours": 24, "min_anomaly": 0.5, "shared_tags": True}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # A sector moving as one (16 Dec 2026, R1): five or more covered stocks in one sector 8 points beyond SPY, joined to a
    # member's own earnings, filing or story from the day before. Pass mark: reports/Everyday coverage pre-registration - 16 Dec.md.
    {
        "rule_id": "rule_trial_sector_wave_cause",
        "rule_name": "Trial: Sector Moving Together, With a Member's Own News",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.6, "tags_all": ["sector_wave"]},
        "correlations": [{"event_types": ["earnings_report", "earnings_surprise", "headline", "filing"], "hours": 24,
                          "min_anomaly": 0.5, "shared_tags": True, "precedes_trigger": True, "exclude_tags": [move_recap.TAG]}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_trial_asset_move_with_ships",
        "rule_name": "Trial: Commodity or Country Move With Evidence",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.6, "tags_all": ["cross_asset_move"]},
        "correlations": [{"event_types": ["vessel_dark", "vessel_sts", "vessel_spoof"], "hours": 48, "min_anomaly": 0.25, "shared_tags": True,
                          # The oil chokepoints only: the Singapore anchorage goes dark thousands of times a week.
                          "tags": ["gulf_of_oman", "iranian_territorial", "persian_gulf", "red_sea", "strait_of_hormuz"]}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_trial_asset_move_with_odds",
        "rule_name": "Trial: Commodity or Country Move With Evidence",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.6, "tags_all": ["cross_asset_move"]},
        "correlations": [{"event_types": ["prediction_market_trade"], "hours": 24, "min_anomaly": 0.5, "shared_tags": True,
                          "tags": ["probability_spike"]}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # Form 4s are filed up to two business days late, so the fall can be known before the sale. About 8 stock-days in 14.
    {
        "rule_id": "rule_trial_insider_sale_and_fall",
        "rule_name": "Trial: Insider Sale Disclosed Around a Sharp Fall",
        "trigger_event_type": ["insider_trade"],
        "conditions": {"min_anomaly": 0.2, "tags_all": ["open_market_sale"], "tags_none": ["planned_10b5_1"]},
        "correlations": [{"event_types": ["market_anomaly"], "hours": 168, "min_anomaly": 0.6, "min_abs_move_pct": 8.0, "move_down": True,
                          "same_entity": True}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # ── Other horizons (17 Dec 2026): what the multi-day crisis replay missed. Pass marks were written before these were coded:
    # reports/Horizon crisis replays pre-registration - 17 Dec.md. Description only.
    {
        # SVB, then First Republic (9 Mar 2023). Peers are Finnhub's stored list, carried on the move as `peer:` tags. Falls only: a
        # group rising together is the sector-wave event's. 34 firings over 6 of the 30 days to 17 Dec, 20 of them on 7 Dec.
        "rule_id": "rule_trial_peer_contagion",
        "rule_name": "Trial: Sharp Fall After a Peer's Sharp Fall",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.6, "min_abs_move_pct": 8.0, "move_down": True},
        # calendar_hours (18 Dec 2026): registered as 72 wall-clock hours and judged so, so the weekend-aware windows
        # added after it do not change it mid-review.
        "correlations": [{"event_types": ["market_anomaly"], "hours": 72, "min_anomaly": 0.6, "min_abs_move_pct": 8.0, "move_down": True,
                          "peer_of": True, "precedes_trigger": True, "calendar_hours": True}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # Super Micro's late filing (28 Aug 2024), then the probe report (26 Sep). The earlier fall must be from an earlier session, so
        # one day's repeated candles cannot answer each other. 27 firings over 9 of the 30 days to 17 Dec.
        "rule_id": "rule_trial_second_leg",
        "rule_name": "Trial: Second Sharp Fall Within Six Weeks",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.6, "min_abs_move_pct": 8.0, "move_down": True},
        "correlations": [{"event_types": ["market_anomaly"], "hours": 1008, "min_anomaly": 0.6, "min_abs_move_pct": 8.0, "move_down": True,
                          "same_entity": True, "precedes_trigger": True, "min_age_hours": 18}],
        "alert_tier": "WATCH",
        "trial": True,
        "ungraded": True,
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # ── Crypto: whales, listed wallets, and what a big move or a threat sits beside (13 Dec 2026) ───────────────────
    # ELEVATED, so they reach the reader and the scenario writer; marked ungraded, so the AI analyst skips them until graded.
    {
        "rule_id": "rule_crypto_exchange_inflow",
        "rule_name": "Whales Moving Coins Onto Exchanges",
        "trigger_event_type": ["crypto_transfer"],
        "conditions": {"min_anomaly": 0.4, "tags_all": ["exchange_inflow"]},
        "correlations": [{"event_types": ["market_anomaly", "crypto_liquidation", "crypto_perp_funding", "headline", "regulatory_event"],
                          "hours": 24, "min_anomaly": 0.6, "shared_tags": True}],
        "ungraded": True,
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_crypto_sharp_move_cause",
        "rule_name": "Crypto Rip or Crash With a Cause",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.6, "tags_all": ["crypto_sharp_move"]},
        "correlations": [{"event_types": ["headline", "regulatory_event", "macro_release", "crypto_transfer", "crypto_liquidation"],
                          "hours": 24, "min_anomaly": 0.3, "shared_tags": True}],
        "ungraded": True,
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # A development appeared or changed (shared/utils/developments.py, no subject written here) and what it affects is active.
        "rule_id": "rule_development_with_activity",
        "rule_name": "New or Changed Development With Activity",
        "trigger_event_type": ["headline"],
        "conditions": {"min_anomaly": 0.5, "tags_all": ["development_shift"]},
        "correlations": [{"event_types": ["crypto_transfer", "crypto_liquidation", "market_anomaly", "equity_block", "options_flow",
                                          "insider_trade", "regulatory_event"],
                          "hours": 24, "min_anomaly": 0.6, "shared_tags": True}],
        "ungraded": True,
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # ── Single-event rules (1 Dec 2026, owner: "build it now") ──
    # One labelled event is the finding. Each passed only the volume mark (reports/New correlation rules pre-registration - 1 Dec.md, fourth
    # batch): whether the stock then moves more than usual is the price grader's question. The findings named are from memory.
    # No score floor: the labels are the gate, and an opening call bet often scores low. No evidence is read from the stored window.
    # A stablecoin off its dollar peg (16 Dec 2026, C6): USDC at $0.88 in March 2023 reached no rule. No second signal needed.
    {
        "rule_id": "rule_event_stablecoin_depeg",
        "rule_name": "Stablecoin Off Its Dollar Peg",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.6, "tags_all": ["stablecoin_depeg"]},
        "correlations": [],
        "standalone": True,
        "ungraded": True,
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # A halt pending news, an SEC suspension or a market-wide halt (C5). Quiet until the owner turns the halt feed on.
    {
        "rule_id": "rule_event_trading_halt",
        "rule_name": "Trading Halt Pending News or Market-Wide",
        "trigger_event_type": ["market_anomaly"],
        "conditions": {"min_anomaly": 0.75, "tags_all": ["trading_halt"]},
        "correlations": [],
        "standalone": True,
        "ungraded": True,
        "alert_tier": "WATCH",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # A wallet the US Treasury has listed moving money is a finding by itself.
        "rule_id": "rule_event_sanctioned_wallet",
        "rule_name": "Sanctioned Wallet Moving Funds",
        "trigger_event_type": ["crypto_transfer"],
        "conditions": {"tags_all": ["sanctioned_wallet"]},
        "correlations": [],
        "standalone": True,
        "ungraded": True,
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # A followed development now cuts another way, or is over (a risk removed, a ban lifted): a finding by itself.
        "rule_id": "rule_event_development_turn",
        "rule_name": "Development Changed Direction",
        "trigger_event_type": ["headline"],
        "conditions": {"tags_all": ["development_turn"]},
        "correlations": [],
        "standalone": True,
        "ungraded": True,
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # A buy outside the insider's own calendar pattern (Cohen, Malloy and Pomorski). About 27 a week.
        "rule_id": "rule_event_opportunistic_insider_buy",
        "rule_name": "Opportunistic Insider Buy",
        "trigger_event_type": ["insider_trade"],
        "conditions": {"tags_all": ["open_market_buy", "insider_opportunistic"]},
        "correlations": [],
        "standalone": True,
        "ungraded": True,
        "alert_tier": "WATCH",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # A new activist 13D (Brav and others). About 78 a week.
        "rule_id": "rule_event_activist_stake",
        "rule_name": "Activist Stake Filing",
        "trigger_event_type": ["filing"],
        "conditions": {"tags_all": ["schedule_13d", "activist"]},
        "correlations": [],
        "standalone": True,
        "ungraded": True,
        "alert_tier": "WATCH",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # Several insiders buying. No shipped rule used this event. About 20 a week.
        "rule_id": "rule_event_insider_buy_cluster",
        "rule_name": "Insider Buying Cluster",
        "trigger_event_type": ["insider_cluster"],
        "conditions": {"tags_all": ["insider_cluster"]},
        "correlations": [],
        "standalone": True,
        "ungraded": True,
        "alert_tier": "WATCH",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        # A new position on a rise, started by the buyer. About 22 a week.
        "rule_id": "rule_event_opening_call_buy",
        "rule_name": "Opening Call Buying",
        "trigger_event_type": ["options_flow"],
        "conditions": {"tags_all": ["call", "buyer_initiated", "opening_confirmed"]},
        "correlations": [],
        "standalone": True,
        "ungraded": True,
        "alert_tier": "WATCH",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_institutional_position_shift",
        "rule_name": "Institutional Holdings & Market Structure",
        "trigger_event_type": ["thirteen_f"],
        # 0.20, not 0.15. The recent-window floor is 0.15 and every rule must
        # clear it by a margin or it can never match what the window stores.
        # 13F events score a flat 0.600, so this costs nothing.
        "conditions": {"min_anomaly": 0.20},
        # 13F is a quarterly disclosure of positions already taken, so the
        # window is wide and the claim is about what the flow was doing while
        # the institution was building, not about a same-day reaction.
        "correlations": [{"event_types": ["equity_block", "options_flow", "dark_pool"], "hours": 168, "min_anomaly": 0.30, "same_entity": True}],
        "alert_tier": "INTELLIGENCE",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_crypto_equity_contagion",
        "rule_name": "Crypto Liquidation & Equity Spillover",
        "trigger_event_type": ["crypto_liquidation", "crypto_perp_funding"],
        "conditions": {"min_anomaly": 0.25},
        # Two clauses, because the rule makes two claims.
        #
        # It was one clause listing four types and declaring no join, so the
        # cross-domain fallback joined on entity identity -- and the equity
        # spillover this rule is named for is never the same entity as the
        # asset that liquidated. COIN and MSTR are proxies for BTC, not BTC, so
        # the equity leg was dropped on every match; what remained was one
        # crypto type, which the convergence gate then held. The rule could not
        # fire on its own subject.
        #
        # The cascade is joined by the asset. The spillover is joined by
        # sequence: after the liquidation, inside the session.
        "correlations": [
            {
                "event_types": ["crypto_liquidation", "market_anomaly", "crypto_trade", "crypto_transfer"],
                "hours": 24,
                "min_anomaly": 0.25,
                "same_entity": True,
            },
            # The equity leg, joined to the coin through the equities priced on
            # it (COIN, MSTR, the miners, HOOD), which crypto events now carry as
            # exposes: tags. It was "follows the trigger within 240 minutes" --
            # evidence from after an event that rules evaluate on arrival, so it
            # could never be present -- with no join, so any equity would have
            # done. Co-movement within four hours either side is the claim the
            # data can support; which moved first is not.
            {
                "event_types": ["equity_block", "market_anomaly", "price_anomaly", "options_flow"],
                "hours": 4,
                "min_anomaly": 0.25,
                "shared_tags": True,
            },
        ],
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_prediction_market_divergence",
        "rule_name": "Prediction Market & Asset Shift",
        "trigger_event_type": ["prediction_market_trade", "prediction_market"],
        "conditions": {"min_anomaly": 0.20},
        "correlations": [{"event_types": ["equity_block", "options_flow", "headline", "crypto_trade"], "hours": 48, "min_anomaly": 0.20}],
        "alert_tier": "ALERT",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    # ── Three domains that could observe but never conclude ─────────────────
    #
    # Maritime, aviation and macro appear in the Domain enum, have dedicated
    # collectors, dedicated enrichers and dedicated detectors, and appeared in
    # the rule set only as *evidence* for someone else's trigger. A tanker
    # going dark in the Strait of Hormuz, a transport surge into a theatre and
    # a CPI print three tenths above consensus could each be scored, stored,
    # alerted on individually -- and none of them could ever start a
    # correlation, because no rule named their event types as a trigger.
    #
    # Found by asking, for each domain in turn, what a desk would expect the
    # platform to say about the most ordinary week in that domain.
    {
        "rule_id": "rule_maritime_chokepoint_evasion",
        "rule_name": "Chokepoint AIS Evasion",
        "trigger_event_type": ["vessel_dark", "vessel_sts", "vessel_spoof"],
        "conditions": {"min_anomaly": 0.25},
        # The sanctions-evasion signature: AIS goes silent, a transfer happens
        # away from a port, the position reported does not match the track. One
        # of those is a malfunction. Two in one chokepoint inside 48 hours is
        # the pattern, and the region join is what makes it about the strait
        # rather than about the ocean.
        "correlations": [{
            "event_types": ["vessel_dark", "vessel_sts", "vessel_spoof"],
            "hours": 48, "min_anomaly": 0.25, "region": True,
        }],
        "alert_tier": "CRITICAL",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_physical_disruption_repricing",
        "rule_name": "Physical Disruption & Freight Repricing",
        "trigger_event_type": ["vessel_dark", "vessel_sts", "vessel_spoof",
                               "climate_stress", "supply_chain_metric"],
        "conditions": {"min_anomaly": 0.25},
        # Red Sea 2024 and the Panama Canal drought are the reference cases:
        # the disruption is observable in AIS days before it is observable in a
        # rate. Joined on the subject -- the route, the strait, the operator --
        # because a vessel and a freight index are never the same entity.
        # The rule is named for a repricing, so it asks for one.
        #
        # `min_anomaly` alone could not: it measures how unusual an event was
        # for its own instrument, so a thin freight index ticking 0.3% on a
        # quiet day scores higher than crude down 6%. The clause matched, the
        # rule fired, and the finding said a disruption had repriced something
        # that had not moved. `min_abs_move_pct` is the question the rule's own
        # name was asking all along, and until this build the DSL had no way to
        # write it down.
        #
        # 1.5% rather than something rounder: freight and energy indices move
        # less than equities, and a threshold set for a stock would silence the
        # rule on exactly the markets it is about.
        "correlations": [{
            "event_types": ["supply_chain_metric", "price_anomaly", "market_anomaly"],
            "hours": 96, "min_anomaly": 0.25, "min_abs_move_pct": 1.5,
            "shared_tags": True,
        }],
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_aviation_activity_surge",
        "rule_name": "Airspace Disruption",
        "trigger_event_type": ["flight_anomaly"],
        "conditions": {"min_anomaly": 0.60},
        # Several aircraft in trouble in one airspace inside the hour: the
        # signature of jamming, a closure or an incident. Redefined on 3
        # October from "any dark or anomalous flight in the region within 48
        # hours", which fired 231 times a day, mostly on one airliner matching
        # itself, and confirmed 4 of 22 scenarios that resolved.
        #
        # Dark aircraft are not evidence here. Measured over a week, Hormuz
        # averaged 63 distinct dark aircraft per 12 hours and the Black Sea 62:
        # coverage gaps over water, which no fixed count separates from a
        # build-up. Two or more distinct aircraft with an anomaly of 0.60 or
        # more in one region within an hour occurred in about nine hours a
        # week each over the Black Sea and the Turkish Straits.
        "correlations": [{
            "event_types": ["flight_anomaly"],
            "hours": 1, "min_anomaly": 0.60, "region": True, "other_entity": True,
        }],
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_macro_release_repricing",
        "rule_name": "Macro Release & Cross-Asset Repricing",
        # Scheduled prints only. A drought and a container rate reprice over
        # days and belong to the physical-disruption rule above; a CPI release
        # reprices in seconds, and one 24-hour window cannot describe both.
        "trigger_event_type": ["macro_release"],
        "conditions": {"min_anomaly": 0.25},
        # The most-traded scheduled events in the calendar, and the one case
        # where a single release moves rates, equities and crypto inside the
        # same minute. Joined on the subject the release and the reaction share
        # -- the print, the series, the route -- and bounded to 24 hours,
        # because a repricing two days later is a different story.
        "correlations": [{
            "event_types": ["price_anomaly", "options_flow", "equity_block",
                            "crypto_trade", "market_anomaly", "supply_chain_metric"],
            "hours": 24, "min_anomaly": 0.25, "shared_tags": True,
        }],
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    },
    {
        "rule_id": "rule_crypto_stress_cascade",
        "rule_name": "Crypto Venue Stress",
        "trigger_event_type": ["crypto_liquidation", "crypto_perp_funding"],
        "conditions": {"min_anomaly": 0.25},
        # Distinct from the spillover rule next door, which requires the
        # equity leg. A depeg or a venue-local cascade is entirely contained in
        # the crypto domain: reserves move off the exchange, redemption volume
        # spikes, forced unwinds follow. Joined by the asset, because that is
        # genuinely what connects them.
        # Liquidations and the asset's own price anomalies added on 4 October.
        # Its evidence was trades and transfers, neither of which had a live
        # producer, so the rule could fire only on a trigger matching itself.
        # same_entity now compares instrument identity, so BTCUSDT candles and
        # a BTC funding print are one asset.
        "correlations": [{
            "event_types": ["crypto_liquidation", "market_anomaly", "crypto_perp_funding",
                            "crypto_trade", "crypto_transfer"],
            "hours": 24, "min_anomaly": 0.25, "same_entity": True,
        }],
        "alert_tier": "ELEVATED",
        "expires_at": int(time.time()) + 315360000,
        "definition_version": RULE_DEFINITION_VERSION
    }
]

# Checked here, at import, before anything can install or evaluate them.
_assert_rules_can_see_their_evidence(SHIPPED_RULES)

# Rules this build has withdrawn, and the reason.
#
# Reconciliation installs a missing shipped rule and updates a superseded one.
# It has never removed anything, because nothing had ever been withdrawn -- so
# a rule deleted from SHIPPED_RULES would go on evaluating forever on every
# deployment that already had it, against a feed that no longer exists. A
# retired rule needs a list of its own or the retirement does not reach the
# platform, which is the same shape as the defect that kept six *added* rules
# from reaching it.
#
# The cyber domain was withdrawn because it does not join to the others, which
# is what this platform is for: an AS number resolves to no ticker, no vessel
# and no region, and the attempt to bridge it through the RIR registrant put
# law firms and a university at the head of live cross-domain correlations.
RETIRED_RULE_IDS = {
    "rule_cyber_aviation_chokepoint": "cyber domain withdrawn; trigger and aviation evidence both gone",
    "rule_cyber_market_impact": "cyber domain withdrawn; no trigger remains",
}

# rule_news_financial_impact the right way round (1 Jan 2027): the move raises the alert, and the story must be older than the whole move.
# Shipped only with HEADLINE_THEN_MOVE=1, which silences that rule (shared/utils/news_then_move.py).
NEWS_THEN_MOVE_RULE = {
    "rule_id": news_then_move.RULE_ID,
    "named_subjects": True,
    "rule_name": "Stock Move Within an Hour of Its Headline",
    "trigger_event_type": ["market_anomaly", "price_anomaly"],
    "conditions": {"min_anomaly": 0.20},
    "correlations": [{"event_types": ["headline"], "hours": 2, "min_anomaly": 0.20, "same_entity": True, "precedes_trigger": True,
                      "exclude_tags": [move_recap.TAG]}],
    "alert_tier": "ALERT",
    "expires_at": int(time.time()) + 315360000,
    "definition_version": RULE_DEFINITION_VERSION
}
if switches.set_on(switches.HEADLINE_THEN_MOVE):
    SHIPPED_RULES.append(NEWS_THEN_MOVE_RULE)

# Marked in one place rather than seventeen.
#
# A rule that ships with the build is the platform's floor -- what it must be
# able to see on a cold start -- and it is not the synthesiser's to retire. Set
# here so a rule added to the list above cannot be forgotten, and read through
# `is_seed_rule` by the agent that would otherwise prune it.
for _shipped in [*SHIPPED_RULES, NEWS_THEN_MOVE_RULE]:
    _shipped[SEED_RULE_KEY] = True

# What this build ships, by rule_id.
_shipped_rules_cache: dict = {r["rule_id"]: r for r in SHIPPED_RULES}


# Re-read at most this often. The semantic path runs per event; the verdict
# record changes a few times an hour.
SEMANTIC_DEPRECATION_CHECK_SEC = 60.0
SEMANTIC_RULE_ID = "SEMANTIC_001"
_semantic_deprecation = {"checked_at": 0.0, "deprecated": False}


async def _semantic_rule_deprecated(redis_client) -> bool:
    """Whether SEMANTIC_001's own verdict record has retired it.

    The rule synthesiser deprecates by deleting a rule from the store, and
    SEMANTIC_001 is not in the store -- it is emitted by the code below -- so
    the deletion was a no-op that logged as a success. On 1 October it was
    "deprecated" nine times in twenty minutes at 28 negative of 29 verdicts,
    and produced 52 of the 60 correlations in the same window.

    Cached, and fail-open: a Redis error keeps the path running, because
    silencing the platform's main correlation path on a transient read error
    is a worse failure than one more cluster an analyst would deny.
    """
    now = time.monotonic()
    if now - _semantic_deprecation["checked_at"] < SEMANTIC_DEPRECATION_CHECK_SEC:
        return _semantic_deprecation["deprecated"]
    _semantic_deprecation["checked_at"] = now
    try:
        retired = await deprecated_by_evidence(redis_client, SEMANTIC_RULE_ID)
    except Exception as exc:
        swallowed("correlation.semantic_deprecation_check", exc, logger)
        retired = False
    if retired and not _semantic_deprecation["deprecated"]:
        logger.warning(
            "SEMANTIC_001 is retired by its verdict record; semantic clusters "
            "are suppressed until the record ages out."
        )
    _semantic_deprecation["deprecated"] = retired
    return retired


async def _reconcile_shipped_rules(redis_client) -> None:
    """Installs the shipped rules that are missing, updates the ones superseded.

    Only updates when the shipped version is higher than the stored one, so a
    rule an operator edited at runtime survives every restart until the code
    deliberately supersedes it. A rule with no stored version predates this
    mechanism and is treated as version 0.

    A *missing* rule is installed. That used to be `continue`, and the effect
    was total: the shipped set is written wholesale only when the rule hash is
    completely empty, which is true exactly once in a deployment's life. The
    synthesiser writes rules continuously, so the hash is never empty again --
    and from that moment on:

      * a rule added to `SHIPPED_RULES` in a later build never reached a
        running platform at all. Six rules were added to give maritime,
        aviation and macro a way to originate a finding; on any existing
        deployment they would have installed on no restart, ever, and the three
        domains would have stayed silent while the code said otherwise.

      * a shipped rule the prune pass deleted was gone permanently, not until
        the next restart. Reconciliation skipped it precisely because it was
        missing, which is the one case it needed to handle.

    Installing is safe for the operator-edit case that `continue` was
    protecting: an edited rule is present, so it takes the version comparison
    below rather than this branch.
    """
    # Withdrawn first, so a rule cannot be retired and reinstalled in one pass.
    for rule_id, reason in RETIRED_RULE_IDS.items():
        if rule_id not in _dynamic_rules_cache:
            continue
        try:
            await redis_client.raw.hdel("sentinel:correlation:dynamic_rules", rule_id)
            # The cache delete reaches this process; the tombstone reaches the
            # others. The listener's deprecated branch clears the cache but does
            # not touch the hash, which is why the hdel above is separate.
            await redis_client.raw.publish(
                RULE_UPDATES_CHANNEL,
                json.dumps({"rule_id": rule_id, "deprecated": True}),
            )
            _dynamic_rules_cache.pop(rule_id, None)
            logger.info("Withdrew retired rule %s: %s", rule_id, reason)
        except Exception as e:
            logger.error("Failed to withdraw retired rule %s: %s", rule_id, e)

    updated, installed = [], []
    for rule_id, shipped in _shipped_rules_cache.items():
        stored = _dynamic_rules_cache.get(rule_id)
        if stored is not None and int(stored.get("definition_version", 0)) >= int(
            shipped.get("definition_version", 0)
        ):
            continue
        if stored is None and await deprecated_by_evidence(redis_client, rule_id, absent=True):
            # Absent because its record retired it, not because it was never
            # installed. Reinstalling here undid the verdict on every restart:
            # rule_maritime_chokepoint_evasion was deprecated at 33 negative
            # of 34 and would have been back after the next deploy. Retirement
            # outlasts the record since 5 Nov 2026: only reinstate_rule undoes it.
            logger.info(
                "Not reinstalling shipped rule %s: its verdict record deprecated it.",
                rule_id,
            )
            continue
        (updated if stored is not None else installed).append(rule_id)
        try:
            await redis_client.raw.hset(
                "sentinel:correlation:dynamic_rules", rule_id, json.dumps(shipped),
            )
        except Exception as e:
            logger.warning("Could not reconcile rule %s: %s", rule_id, e)
            for bucket in (updated, installed):
                if rule_id in bucket:
                    bucket.remove(rule_id)
            continue
        _dynamic_rules_cache[rule_id] = shipped

    if installed:
        logger.info(
            "Installed %d shipped rule(s) absent from the store: %s",
            len(installed), ", ".join(sorted(installed)),
        )
    if updated:
        logger.info(
            "Reconciled %s rule definition(s) to version %s: %s",
            len(updated), RULE_DEFINITION_VERSION, ", ".join(sorted(updated)),
        )


RULE_UPDATES_CHANNEL = "sentinel:correlation:rule_updates"
# Below the client's socket_timeout (shared/db/__init__.py): a read that waits longer than that on a quiet channel raises.
RULE_UPDATE_POLL_SEC = 5.0
RULE_LISTENER_RETRY_SEC = 5.0


async def _refresh_rules(redis_client) -> None:
    """The rules in memory as the store has them now. An empty store is not read as "no rules"."""
    stored = {}
    for raw in await redis_client.raw.hvals("sentinel:correlation:dynamic_rules") or []:
        try:
            rule = json.loads(raw)
            stored[rule["rule_id"]] = rule
        except (ValueError, KeyError, TypeError) as exc:
            swallowed("correlation.rules.refresh", exc, logger)
    if not stored:
        return
    changed = sorted(k for k in stored.keys() | _dynamic_rules_cache.keys() if stored.get(k) != _dynamic_rules_cache.get(k))
    _dynamic_rules_cache.clear()
    _dynamic_rules_cache.update(stored)
    if changed:
        logger.info("Caught up with %d rule change(s) made while not listening: %s", len(changed), ", ".join(changed))


async def _listen_for_rule_updates(redis_client):
    """Loads the dynamic rules, then applies each change as it is published. A lost connection is opened again, and the changes published
    meanwhile are read from the store. `pubsub.listen()` waits as long as the socket allows, so ten quiet seconds ended this task for good
    and every later rule change waited for a restart (24 Dec 2026)."""
    global _dynamic_rules_cache
    
    try:
        rules_raw = await redis_client.raw.hvals("sentinel:correlation:dynamic_rules")
        if rules_raw:
            for raw in rules_raw:
                try:                                     # one unreadable rule used to stop the load and the check of the shipped set
                    rule = json.loads(raw)
                    _dynamic_rules_cache[rule["rule_id"]] = rule
                except (ValueError, KeyError, TypeError) as exc:
                    swallowed("correlation.rules.load", exc, logger)
            await _reconcile_shipped_rules(redis_client)
        else:
            default_rules = [r for r in SHIPPED_RULES if r["rule_id"] not in RETIRED_RULE_IDS]
            for d_rule in default_rules:
                await redis_client.raw.hset("sentinel:correlation:dynamic_rules", d_rule["rule_id"], json.dumps(d_rule))
                _dynamic_rules_cache[d_rule["rule_id"]] = d_rule


        logger.info(f"Loaded {len(_dynamic_rules_cache)} dynamic rules into memory.")
    except Exception as e:
        logger.error(f"Failed to load dynamic rules on startup: {e}")

    while True:
        pubsub = redis_client.raw.pubsub()
        try:
            await pubsub.subscribe(RULE_UPDATES_CHANNEL)
            await _refresh_rules(redis_client)           # after subscribing, so no change can fall between the two
            logger.info("Listening for dynamic rule hot-reloads...")
            while True:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=RULE_UPDATE_POLL_SEC)
                if message and message["type"] == "message":
                    _apply_rule_update(message["data"])
        except Exception as exc:
            swallowed("correlation.rules.listener", exc, logger)
        finally:
            try:
                await pubsub.close()
            except Exception as exc:
                swallowed("correlation.rules.listener_close", exc, logger)
        await asyncio.sleep(RULE_LISTENER_RETRY_SEC)


def _apply_rule_update(data) -> None:
    try:
        rule_data = json.loads(data)
        rule_id = rule_data.get("rule_id")

        if rule_data.get("deprecated"):
            if rule_id in _dynamic_rules_cache:
                del _dynamic_rules_cache[rule_id]
                logger.info(f"Hot-reloaded: Deprecated rule {rule_id}")
        else:
            _dynamic_rules_cache[rule_id] = rule_data
            logger.info(f"Hot-reloaded: Updated rule {rule_id}")
    except Exception as e:
        logger.error(f"PubSub message parse error: {e}")


def _silent_rules() -> frozenset:
    """Rules another one stands in for while a switch is on, and the stand-in while it is off."""
    news = news_then_move.REPLACES if switches.set_on(switches.HEADLINE_THEN_MOVE) else frozenset({news_then_move.RULE_ID})
    if switches.set_on(switches.OLD_HEADLINE_RULES_OFF):
        news |= news_then_move.REPLACES
    if switches.set_on(switches.HEADLINE_RULES_REPAIRED):
        news |= company_news.REPLACES
    return news | (ship_area_line.REPLACES if switches.set_on(switches.SHIP_ALERTS_BY_AREA) else frozenset())


def _rules_in_use() -> List[dict]:
    silent = _silent_rules()
    return [r for r in _dynamic_rules_cache.values() if r.get("rule_id") not in silent]


def _trigger_labels() -> Dict[str, frozenset]:
    """By event type, the labels that the loaded rules' trigger conditions require or refuse."""
    out: Dict[str, set] = {}
    for rule in _dynamic_rules_cache.values():
        cond = rule.get("conditions") or {}
        labels = {str(t) for name in ("tags_all", "tags_none") for t in cond.get(name) or []}
        types = rule.get("trigger_event_type")
        for event_type in ([types] if isinstance(types, str) else types or []):
            out.setdefault(event_type, set()).update(labels)
    # A dated copy cannot set off every rule its kind can (_order_unknown), so it never stands in for an event with a time.
    return {event_type: frozenset(labels | {feed_lateness.DATE_ONLY_TAG}) for event_type, labels in out.items()}


async def _alerts_of_batch(events: List[NormalizedEvent], store: EventStore) -> List[Tuple[NormalizedEvent, CorrelationCluster]]:
    """The alerts of one subject's events from a batch, strongest event first, at most one for each rule.

    A rule that has fired is left out of the later passes. It counted every label set as another firing, so one batch used up the repeat
    allowance and the hourly tier budget of the alerts after it (24 Dec 2026)."""
    out: List[Tuple[NormalizedEvent, CorrelationCluster]] = []
    fired: set = set()
    for event in events:
        rules = [r for r in _rules_in_use() if r.get("rule_id") not in fired]
        for cluster in await evaluate_dynamic_rules(event, store, rules=rules):
            fired.add(cluster.rule_id)
            out.append((event, cluster))
    return out


def _as_known(event: NormalizedEvent) -> NormalizedEvent:
    """An event that carries only a day, dated by when it reached the platform and labelled so, where its switch is on. Only this
    service's copy changes: the events table keeps the day, so the nightly counts and the rarity check still leave such events out."""
    sources = {source: hour for switch, dated in ((correlation_switches.DATED_RED_FLAGS, feed_lateness.DATED_RED_FLAGS),
                                                  (correlation_switches.DATED_RELEASES, feed_lateness.DATED_RELEASES))
               if correlation_switches.on(switch) for source, hour in dated.items()}
    known = feed_lateness.known_at(sources, event.source, event.occurred_at, event.collected_at, MAX_EVENT_AGE_SEC)
    if known is None:
        return event
    return event.model_copy(update={"occurred_at": known, "tags": [*(event.tags or ()), feed_lateness.DATE_ONLY_TAG]})


def _order_unknown(event: NormalizedEvent, rule: dict) -> bool:
    """The rule says something came before its trigger, and the trigger's own time is only its arrival: a fall at noon did not come
    before a filing made at eight and read at five."""
    return (feed_lateness.DATE_ONLY_TAG in (getattr(event, "tags", None) or ())
            and any(c.get("precedes_trigger") for c in rule.get("correlations") or []))


# Rules whose clause lists the kinds of story that could explain a move. One is the claim; the gate against a single observation held
# them until two stories, or two subjects, had been found (24 Dec 2026).
ONE_CAUSE_RULES = frozenset({"rule_trial_sector_wave_cause", "rule_crypto_sharp_move_cause"})


# Rules that claim a price moved. FINRA's short-volume spikes are market_anomaly events too, and say how much was sold short, not that the
# price moved. They carry only a day, so they reach this rule since DATED_RELEASES is on (25 Dec 2026).
PRICE_MOVE_RULES = frozenset({"rule_trial_move_before_filing"})
SHORT_VOLUME_TAG = "short_volume_spike"


def _excluded_tags(corr: Dict[str, Any], rule: Dict[str, Any]) -> Optional[List[str]]:
    """The clause's own excluded tags, and with SHORT_VOLUME_NOT_A_MOVE on, short-volume spikes where the rule claims a price move."""
    tags = corr.get("exclude_tags")
    if rule.get("rule_id") in PRICE_MOVE_RULES and correlation_switches.on(correlation_switches.SHORT_VOLUME_NOT_A_MOVE):
        return [*(tags or ()), SHORT_VOLUME_TAG]
    return tags


# Rules whose name claims a direction ("informed trading", "accumulation") while they joined trades pointing opposite ways.
SAME_SIDE_RULES = frozenset({"rule_informed_trading_sequence", "rule_options_darkpool_surge"})


def _side_to_share(rule: Dict[str, Any], event: NormalizedEvent) -> Optional[int]:
    """With SAME_SIDE on, the way this trigger points, which the evidence of a rule in SAME_SIDE_RULES must share (shared/utils/trade_side.py); 0 when
    the trigger does not say. None where the rule does not ask."""
    if rule.get("rule_id") not in SAME_SIDE_RULES or not correlation_switches.on(correlation_switches.SAME_SIDE):
        return None
    return trade_side.side_of(str(getattr(event.type, "value", event.type)), event.tags, event_move_pct(event))


def _reaction_test(rule: Dict[str, Any], event: NormalizedEvent) -> Optional[Callable[[dict], bool]]:
    """With NEWS_NEEDS_A_MOVE on, whether a market reading can be the reaction to this headline (shared/utils/news_move.py). None for other rules."""
    if rule.get("rule_id") == news_then_move.RULE_ID:
        move, at = news_then_move.big_enough(event), alert_facts.epoch_of(event)
        ticker = getattr(getattr(event, "primary_entity", None), "id", None)
        return lambda h: move is not None and news_then_move.about(h, ticker) and news_then_move.follows(h, at, move)
    if rule.get("rule_id") != news_move.RULE_ID or not switches.set_on(switches.NEWS_NEEDS_A_MOVE):
        return None
    story = getattr(event, "story", None)
    tone = story.tone if story is not None else None
    subject = instrument_identity(str(story.facts[0].ticker or "")) if story is not None and story.facts else ""      # whom the tone is about
    return lambda h: news_move.can_be_the_reaction(str(h.get("type") or ""), h.get("tags"), event_move_pct(h), tone=tone,
                                                   own_stock=bool(subject) and instrument_identity(str(h.get("entity_id") or "")) == subject)


# The key a headline alert holds for its story, kept on the alert so the block is given back if the alert is never stored.
STORY_CLAIM = "story_claim"
SWITCHED_LINE_TIMEOUT_SEC = 3.0


def _story_moved_on(stories: List[dict]) -> dict:
    """The story the alert is about: the last one told before the move."""
    return max(stories, key=lambda h: alert_facts.epoch_of(h) or 0.0)


async def _claim_story(redis_client: Any, story: dict) -> bool:
    """One alert a story. Failing to check lets the alert through."""
    if redis_client is None:
        return True
    try:
        return bool(await redis_client.raw.set(news_then_move.story_key(story), "1", nx=True, ex=news_then_move.STORY_TTL_SEC))
    except Exception as e:
        swallowed("correlation.story_claim", e, logger)
        return True


async def _release_story(redis_client: Any, key: Optional[str]) -> None:
    """The alert that held this story was refused or lost, so the next move after it may raise one."""
    if not key or redis_client is None:
        return
    try:
        await redis_client.raw.delete(key)
    except Exception as e:
        swallowed("correlation.story_release", e, logger)


_MARKET_SQL = """
    SELECT (SELECT close FROM tradfi_bars WHERE ticker = 'SPY' AND time < $1 AND time > $1 - INTERVAL '10 minutes' ORDER BY time DESC LIMIT 1) AS before,
           (SELECT close FROM tradfi_bars WHERE ticker = 'SPY' AND time < $2 AND time > $2 - INTERVAL '10 minutes' ORDER BY time DESC LIMIT 1) AS after"""


async def _area_hearing(redis_client: Any, event: NormalizedEvent, since: date) -> Tuple[List[date], Optional[float]]:
    """The whole days since `since` on which the live feed properly heard the waters around this ship, and when it last did if it has stopped.
    Unread or outside every area, no day counts, so no normal is stated."""
    if redis_client is None or event.latitude is None or event.longitude is None:
        return [], None
    try:
        record = await read_areas(redis_client)
        area = record.area_of(event.latitude, event.longitude) if record else None
        if record is None or area is None:
            return [], None
        now = datetime.now(timezone.utc)
        # One day further back than is used, so the first day's own eve is known.
        days = [now.date() - timedelta(days=n) for n in range(1, (now.date() - since).days + 2)]
        counts = (await read_counts(redis_client, record, days))[area] if days else []
        heard = ship_area_line.heard_days({date.fromisoformat(c["day"]): c["messages"] for c in counts})
        state = record.areas[area]
        return [d for d in heard if d >= since], state.last_message_at if state_of(state, now.timestamp()) == "silent" else None
    except Exception as e:
        swallowed("correlation.area_hearing", e, logger)
        return [], None


async def _heard_again(redis_client: Any, silent: List[dict]) -> set:
    """The ships among these whose last position is newer than the event that called them silent."""
    if redis_client is None or not silent:
        return set()
    try:
        blobs = await redis_client.raw.mget([f"vessel:last_seen:{s['number']}" for s in silent])
        out = set()
        for ship, blob in zip(silent, blobs):
            stamp = json.loads(blob).get("ts") if blob else None
            seen = datetime.fromisoformat(stamp) if stamp else None
            if seen is not None and (seen if seen.tzinfo else seen.replace(tzinfo=timezone.utc)) > ship["at"]:
                out.add(str(ship["number"]))
        return out
    except Exception as e:
        swallowed("correlation.heard_again", e, logger)
        return set()


async def _line_of_switched_rule(store: EventStore, rule_id: str, event: NormalizedEvent, story: Optional[dict]) -> Optional[str]:
    """The alert's own line for the two rules of news_then_move.py and ship_area_line.py. A figure that cannot be read is left out."""
    if story is None and not (rule_id == ship_area_line.RULE_ID and switches.set_on(switches.SHIP_ALERTS_BY_AREA)):
        return None
    try:
        if story is not None:
            move, at = news_then_move.big_enough(event), alert_facts.epoch_of(event)
            if move is None or at is None:
                return None
            market: Optional[float] = None
            try:
                end = datetime.fromtimestamp(at, timezone.utc)
                rows = await asyncio.wait_for(store._db.query(_MARKET_SQL, end - timedelta(minutes=move.span_minutes), end), SWITCHED_LINE_TIMEOUT_SEC)
                if rows and rows[0]["before"] and rows[0]["after"]:
                    market = (float(rows[0]["after"]) / float(rows[0]["before"]) - 1.0) * 100.0
            except Exception as e:
                swallowed("correlation.market_beside_move", e, logger)
            return news_then_move.line(move, story, at, market)
        if not event.region:
            return None
        since = max(ship_area_line.NORMAL_FROM, datetime.now(timezone.utc).date() - timedelta(days=ship_area_line.NORMAL_DAYS))
        start = datetime(since.year, since.month, since.day, tzinfo=timezone.utc)
        silent, days = await asyncio.wait_for(asyncio.gather(store._db.query(ship_area_line.SILENT_SQL, event.region),
                                                             store._db.query(ship_area_line.DAILY_SQL, event.region, start)), SWITCHED_LINE_TIMEOUT_SEC)
        redis_client = getattr(store, "_redis", None)
        (heard, no_data_since), again = await asyncio.wait_for(asyncio.gather(
            _area_hearing(redis_client, event, since), _heard_again(redis_client, silent or [])), SWITCHED_LINE_TIMEOUT_SEC)
        return ship_area_line.line(event.region, silent or [], ship_area_line.normal(days or [], heard), again, no_data_since)
    except Exception as e:
        swallowed("correlation.switched_rule_line", e, logger, detail=rule_id)
        return None


def _hit_side(hit: dict) -> int:
    return trade_side.side_of(str(hit.get("type") or ""), hit.get("tags"), event_move_pct(hit))


# Set at start-up; holds each rule's daily match counts for the alert's evidence fields.
_rarity_job: Optional[RarityJob] = None


def _coin_for_news_site(rule: dict, event: NormalizedEvent) -> Optional[str]:
    """The coin of a quantum or theft story that names nobody, where the alert would be filed under the site that published it."""
    if rule.get("rule_id") != "rule_crypto_threat_news" or not switches.set_on(switches.CRYPTO_NEWS_NAMES_COIN):
        return None
    kind = getattr(event.primary_entity, "type", None)
    return crypto_topics.coin_of(getattr(event, "tags", None) or []) if getattr(kind, "value", kind) == "media_source" else None


async def evaluate_dynamic_rules(event: NormalizedEvent, store: EventStore, rules: Optional[List[dict]] = None,
                                 matched: Optional[List[str]] = None) -> list[CorrelationCluster]:
    """The alerts this event raises. `rules` limits the pass to those rules. With `matched`, the ids of the rules that match are added
    to it and nothing is counted, claimed or returned (services/correlation/placebo_job.py)."""
    clusters = []
    try:
        now = int(time.time())
        event_type_str = event.type.value if hasattr(event.type, "value") else str(event.type)
        # A replay asks about old events (placebo_job.py, rarity_job.py); it is not a loss of live ones, so it adds to no counter.
        live = matched is None
        noise = ship_noise.reason(event_type_str, getattr(event, "headline", None))
        if noise:                     # sets off no rule; it is still stored
            if live:
                dropped("correlation.rules.ship_noise_trigger", f"not evidence: {noise}", logger, variant=event_type_str)
            return clusters
        if market_expiry.trade_sets_off_nothing(event, event_type_str):
            if live:
                dropped("correlation.rules.expired_bet_trigger", "a bet on a market past its deadline sets off no rule; it is still stored", logger)
            return clusters
        if event_type_str == "prediction_market_trade" and is_price_bet(getattr(event.primary_entity, "id", None)):
            if live:
                dropped("correlation.rules.price_bet_trigger", "a bet on a price sets off no rule; it is still stored", logger)
            return clusters
        subject_counted = False       # a non-company subject is dropped once per event, not once per matching rule
        for rule in list(_rules_in_use() if rules is None else rules):
            _episode_claimed = False
            _story_claimed: Optional[dict] = None
            try:
                if rule.get("expires_at", 0) < now:
                    continue
                    
                trig_spec = rule.get("trigger_event_type")
                if isinstance(trig_spec, list):
                    if event_type_str not in trig_spec:
                        continue
                elif isinstance(trig_spec, str):
                    if event_type_str != trig_spec:
                        continue
                else:
                    continue
                    
                cond = rule.get("conditions", {})
                if cond.get("min_anomaly", 0) > event.anomaly_score:
                    continue
                if _order_unknown(event, rule):
                    continue
                if cond.get("region") and event.region not in cond["region"]:
                    continue
                # Labels the trigger itself must carry, all of them (1 Dec 2026): an open-market insider buy is not "an insider trade".
                if cond.get("tags_all") and not set(cond["tags_all"]) <= set(getattr(event, "tags", None) or []):
                    continue
                if cond.get("tags_none") and set(cond["tags_none"]) & set(getattr(event, "tags", None) or []):
                    continue
                # A move the trigger itself must show: "heavy trading in AAPL" scores high and has not moved.
                if cond.get("min_abs_move_pct") and abs(event_move_pct(event) or 0.0) < float(cond["min_abs_move_pct"]):
                    continue
                # A band, where a bigger move already has its own rule (17 Dec 2026): the 5-8% story rule stops where the 8% rules start.
                if cond.get("max_abs_move_pct") and abs(event_move_pct(event) or 0.0) >= float(cond["max_abs_move_pct"]):
                    continue
                if cond.get("move_down") and (event_move_pct(event) or 0.0) >= 0:
                    continue
                if rule.get("rule_id") == news_then_move.RULE_ID and news_then_move.big_enough(event) is None:
                    continue
                if (rule.get("rule_id") == ship_area_line.RULE_ID and switches.set_on(switches.SHIP_ALERTS_BY_AREA)
                        and not ship_area_line.raises(event)):
                    if live:
                        dropped("correlation.rules.ship_not_named", "a stopped or unlisted small ship is counted for its waters, not alerted on", logger)
                    continue
                side = _side_to_share(rule, event)
                if side == 0:                      # nothing to agree with
                    continue
                    
                # Resolved before the correlation loop, which needs it for
                # same_entity clauses. It was computed further down, after the
                # loop that now reads it.
                entity_id = event.primary_entity.id if event.primary_entity else "UNKNOWN"
                coin = _coin_for_news_site(rule, event)
                entity_id = coin or entity_id
                # A bare term ("AI", "EPS") or a feed name is not a subject: "AI" anchored 283 correlations in seven days, NVDA 12.7%.
                if is_non_company_subject(entity_id):
                    if live and not subject_counted:
                        dropped("correlation.non_company_subject", "trigger subject is a term or a feed name, not a company", logger, detail=entity_id)
                        subject_counted = True
                    continue

                # The trigger's own time, against which "before" and "after"
                # are judged.
                try:
                    trigger_epoch = event.occurred_at.timestamp() if event.occurred_at else None
                except (AttributeError, ValueError, OSError):
                    trigger_epoch = None

                # Set when a rule asking for named subjects found its evidence under another company the story names.
                subject_by_name = coin
                supporting_events = []
                # Seeded with the trigger's own domain.
                #
                # This counted only the domains of the *evidence*, so a cluster
                # triggered by a BGP anomaly and evidenced by flight events
                # reported domain_count=1 and domains=["flight"] -- undercounting
                # every rule-path cluster by exactly one, and understating the
                # cross-domain rate that is the platform's headline claim. The
                # trigger is as much a part of the cluster as anything it pulled
                # in; it is the reason the cluster exists.
                domains_triggered = set()
                if event.type and getattr(event.type, "value", None):
                    domains_triggered.add(event_domain(event.type))
                # Which of the rule's own clauses actually produced evidence.
                #
                # A rule declaring three correlations is asserting that the three
                # co-occur. Firing on one of them is not a weaker version of that
                # claim, it is a different claim -- and it is published under the
                # name of the first.
                matched_clauses = 0
                # The events each matched clause selected, so one event cannot be counted for two.
                clause_hit_ids: list = []
                declared_clauses = len(rule.get("correlations", []) or [])
                # Per-clause type breadth, for the single-clause-many-types case.
                breadth_by_clause = []
                breadth_declared = []
                breadth_subjects = []
                for corr in rule.get("correlations", []):
                    if _join_cannot_apply(corr, event):
                        if live:
                            MetricsCollector.increment("correlation_join_not_applicable_total")
                        continue
                    # same_entity is opt-in, so every rule that does not ask
                    # for it behaves exactly as before. Geographic and
                    # cross-domain rules legitimately correlate across names --
                    # a headline moves many tickers, and vessels in a strait are
                    # related by the strait rather than by identity.
                    clause_query = dict(
                        event_types=corr.get("event_types"),
                        # Never the trigger as its own evidence. Events are
                        # stored before rules run, so a clause listing the
                        # trigger's own type and region found the trigger: one
                        # airliner losing ADS-B over the Gulf was published as
                        # an "Aviation Activity Surge" of one, 231 times a day.
                        exclude_event_id=str(event.event_id),
                        hours=_clause_hours(corr, event, trigger_epoch),
                        min_anomaly=corr.get("min_anomaly", 0.0),
                        min_abs_move_pct=corr.get("min_abs_move_pct"),
                        tags=corr.get("tags"),
                        exclude_tags=_excluded_tags(corr, rule),
                        # `region: True` means "wherever the trigger is", which is
                        # how a geographic join is expressed without naming a
                        # place in the rule. A literal string still names one.
                        region=(
                            getattr(event, "region", None)
                            if corr.get("region") is True
                            else corr.get("region")
                        ),
                        entity_id=(entity_id if corr.get("same_entity") else None),
                        # Pushed down, so the window is filtered before it is
                        # sorted by anomaly and cut to fifty.
                        #
                        # Both of these used to run on whatever survived that
                        # cut. A rule excluding position telemetry saw nothing
                        # whenever the fifty highest-scoring events happened to
                        # be position fixes, and a rule asking for evidence
                        # *before* its trigger discarded the top fifty and kept
                        # whichever of them happened to be early -- neither is
                        # the query the rule asked for.
                        exclude_types=sorted(POSITION_TELEMETRY_TYPES),
                        **_window_bounds(corr, trigger_epoch),
                    )
                    if corr.get("peer_of"):
                        clause_query["tags"] = peer_links.query_tags(entity_id, getattr(event, "tags", None))
                    clause_query["keep"] = _row_filter(corr, rule, event, entity_id)
                    clause_query["keep_before_cut"] = (correlation_switches.on(correlation_switches.JOIN_BEFORE_CUT)
                                                       or rule.get("rule_id") == news_then_move.RULE_ID)
                    hits = await store.get_recent(**clause_query)
                    # The other companies a story names (16 Dec 2026): "Morgan Stanley downgrades Tesla" is filed under Morgan
                    # Stanley, and Tesla's fall is the shock. Only where the rule asks, and only when its own subject found nothing.
                    if not hits and corr.get("same_entity") and rule.get("named_subjects"):
                        hits, named = await _hits_by_named_subject(store, clause_query, event, entity_id)
                        if named:
                            entity_id = subject_by_name = named
                    if hits:
                        # Routine position telemetry is not corroboration.
                        #
                        # A vessel or aircraft reporting where it is makes no
                        # claim, so nothing about it can support or contradict a
                        # BGP hijack. Accepting it meant a rule fired at CRITICAL
                        # named "Cyber Aviation Chokepoint Disruption" whose only
                        # evidence was fifty vessel position fixes over 48 hours
                        # -- no aviation event, no cyber correlation, and a name
                        # asserting both. Vessels are always somewhere; that is
                        # not a finding.
                        #
                        # Dark, spoofed and anomalous position events are still
                        # accepted: those are findings about a vessel or
                        # aircraft, and a finding is what a rule should correlate.
                        hits = [
                            h for h in hits
                            if str(h.get("type", "")) not in POSITION_TELEMETRY_TYPES
                        ]
                    # Sequence, where the rule asks for it.
                    #
                    # Every rule in this platform expressed co-occurrence: "these
                    # types appeared within N hours", with no notion of order.
                    # For the market-abuse patterns it exists to find, order is
                    # the signal -- an insider trade followed by options flow
                    # followed by a price move is a case; the same three shuffled
                    # is a coincidence. Granger causality was already in the tree
                    # and applied only to price series, never to event sequences.
                    #
                    # Opt-in, so every existing rule behaves exactly as before.
                    hits = _apply_temporal_constraint(hits, corr, trigger_epoch)
                    if corr.get("move_down"):          # a fall, where the claim is about one
                        hits = [h for h in hits if (event_move_pct(h) or 0.0) < 0]
                    if side is not None:
                        hits = [h for h in hits if _hit_side(h) == side]
                    reaction = _reaction_test(rule, event)
                    if reaction is not None:
                        hits = [h for h in hits if reaction(h)]
                    # A model-written clause whose only link is timing must be about an event rare enough for timing to mean something.
                    timing_ok = True
                    if hits and _rests_on_timing_alone(corr, rule):
                        timing_ok = timing_is_informative(corr, await _events_per_hour(corr))
                        if live and not timing_ok:
                            MetricsCollector.increment("correlation_timing_explained_by_chance_total")
                    hits = _apply_join_requirement(hits, corr, rule, event, timing_ok=timing_ok)
                    # Evidence from a different subject, for rules whose claim
                    # is "several of them" -- several aircraft, several vessels.
                    # Opt-in: the same name twice is the point of same_entity.
                    if corr.get("other_entity") and entity_id not in (None, "UNKNOWN"):
                        hits = [
                            h for h in hits
                            if str(h.get("entity_id") or "").upper() != str(entity_id).upper()
                        ]
                    # A stock on the trigger's stored peer list, or listing the trigger on its own (17 Dec 2026).
                    if corr.get("peer_of"):
                        hits = [h for h in hits if peer_links.linked(entity_id, getattr(event, "tags", None), h)]
                    # From an earlier session: a falling day sends a candle every half hour, and each is not a second fall.
                    if corr.get("min_age_hours") and trigger_epoch is not None:
                        cutoff = float(trigger_epoch) - float(corr["min_age_hours"]) * 3600.0
                        hits = [h for h in hits if h.get("occurred_at_epoch") is not None and float(h["occurred_at_epoch"]) <= cutoff]

                    hits = [h for h in hits if not market_expiry.sets_off_nothing(str(h.get("type") or ""), h.get("headline"), None, datetime.now(timezone.utc))]
                    hits, set_aside = ship_noise.kept(hits)
                    if live and set_aside:
                        dropped("correlation.rules.ship_noise_evidence", "vessel readings that are not evidence were left out of a clause", logger)

                    if hits:
                        matched_clauses += 1
                        clause_hit_ids.append({str(h.get("event_id")) for h in hits})
                        # How many of the clause's own declared types actually
                        # appeared, not merely that the clause matched at all.
                        #
                        # A conjunction can be written two ways. Several clauses
                        # is one; a single clause listing several event types is
                        # the other, and that one is an OR. The convergence
                        # requirement added earlier counted clauses, so
                        # rule_cyber_aviation_chokepoint -- one clause listing
                        # flight_position, flight_dark, flight_anomaly and
                        # vessel_position -- passed on a single flight position
                        # and fired nine times in six minutes at domain_count=1,
                        # under a name asserting cyber, aviation and a chokepoint
                        # together.
                        # Declared types the pipeline can actually return.
                        #
                        # Position telemetry is stripped from every result set
                        # above, unconditionally. Counting it in the denominator
                        # made rule_cyber_aviation_chokepoint look as though it
                        # declared four alternatives when two of its four --
                        # flight_position and vessel_position -- can never
                        # appear, so "2 of 4" was really "2 of 2" and the rule
                        # was far narrower than its definition read.
                        declared_types = (
                            set(corr.get("event_types") or []) - POSITION_TELEMETRY_TYPES
                        )
                        if len(declared_types) > 1:
                            matched_types = {
                                str(h.get("type")) for h in hits
                            } & declared_types
                            breadth_by_clause.append(len(matched_types))
                            breadth_declared.append(len(declared_types))
                            # Distinct subjects, as the other way a clause can
                            # converge. Three aircraft behaving anomalously in
                            # one corridor is corroboration; it is simply not
                            # corroboration of a *second kind*. Counting only
                            # types made the two indistinguishable from a single
                            # observation.
                            breadth_subjects.append(len({
                                str(h.get("entity_id") or h.get("entity_name") or h.get("event_id"))
                                for h in hits
                            }))
                        supporting_events.extend(hits)
                        domains_triggered.update(event_domain(h.get("type", "")) for h in hits)
                        
                # A convergence rule has to converge.
                #
                # This fired on `len(supporting_events) > 0` -- any single clause
                # matching was enough, however many the rule declared. Measured
                # live: "Cyber Aviation Chokepoint Disruption" averaged exactly
                # 1.00 distinct evidence types across 114 clusters, "Equity Block
                # & Options Convergence" 1.07 across 457 with supporting evidence
                # of 5,957 market_anomaly against 88 options_flow, and
                # "Cross-Domain Semantic Convergence" 1.01 across 657. Every one
                # of those names promises a conjunction and every one of them was
                # being published on a single term of it.
                #
                # A rule declaring one correlation is unaffected -- one clause is
                # all it asks for. A rule declaring several now needs at least two
                # of them, which is the smallest requirement that makes the word
                # in its name true.
                required_clauses = 1 if declared_clauses <= 1 else 2

                # A rule that expresses its conjunction inside one clause has to
                # satisfy more than one term of it, exactly as a multi-clause
                # rule does. A clause declaring a single type is unaffected.
                #
                # Converging on one type is allowed when it converges on more
                # than one *subject*. The failure this gate was built for was a
                # cluster resting on a single event -- one flight position, one
                # ransomware disclosure -- not on several independent
                # observations that happen to share a type. Three aircraft
                # squawking anomalies in one corridor is the second case, and
                # holding it back left the aviation and cyber rules able to fire
                # only on a coincidence of two different detectors.
                single_clause_or = (
                    declared_clauses == 1
                    and breadth_declared
                    and breadth_declared[0] > 1
                    and breadth_by_clause
                    and breadth_by_clause[0] < CONVERGENCE_TYPE_TARGET
                    and (not breadth_subjects or breadth_subjects[0] < CONVERGENCE_TYPE_TARGET)
                    and not (rule.get("rule_id") in ONE_CAUSE_RULES
                             and correlation_switches.on(correlation_switches.ONE_CAUSE_ENOUGH))
                )
                if supporting_events and single_clause_or:
                    if not live:
                        continue
                    MetricsCollector.increment("correlation_rule_held_single_type_total")
                    logger.debug(
                        "Rule %s declared %d event types in one clause and matched %d; "
                        "an OR is not a convergence, so not published.",
                        rule.get("rule_id", "unknown"),
                        breadth_declared[0], breadth_by_clause[0],
                    )
                    continue

                if supporting_events and matched_clauses < required_clauses:
                    if not live:
                        continue
                    # Counted as well as logged. A rule that stops firing and a
                    # rule that never matched look identical in a fired-only
                    # counter, which is the ambiguity this instrumentation
                    # exists to remove.
                    MetricsCollector.increment("correlation_rule_held_not_converged_total")
                    logger.debug(
                        "Rule %s declared %d correlations and matched %d; not a "
                        "convergence, so not published.",
                        rule.get("rule_id", "unknown"), declared_clauses, matched_clauses,
                    )
                    continue

                if supporting_events and declared_clauses > 1 and max_distinct_clauses(clause_hit_ids) < required_clauses:
                    if not live:
                        continue
                    # Two clauses answered by the same event are one observation, not a convergence.
                    MetricsCollector.increment("correlation_rule_held_shared_evidence_total")
                    logger.debug("Rule %s matched %d clauses on fewer distinct events than it needs; not published.",
                                 rule.get("rule_id", "unknown"), matched_clauses)
                    continue

                if matched is not None:
                    if supporting_events:
                        matched.append(str(rule.get("rule_id")))
                    continue

                if supporting_events or _is_single_event_rule(rule):
                    # Counted, so the next change here can be attributed.
                    #
                    # The same-entity clause was added and the market closed
                    # minutes later, so the drop in options-driven firing could
                    # not be told apart from the close itself, from the options
                    # feed ceasing to duplicate, or from equities ceasing to
                    # trade -- three explanations for one observation and no way
                    # to separate them after the fact.
                    #
                    # A per-rule counter, split by whether the rule asked for
                    # same_entity, makes the next such change measurable while it
                    # happens rather than reconstructable afterwards. These reach
                    # the gateway's /metrics through the bind below.
                    _rule_id = str(rule.get("rule_id") or rule.get("id") or "unknown")

                    _story = _story_moved_on(supporting_events) if _rule_id == news_then_move.RULE_ID else None
                    if _story is not None:
                        if not await _claim_story(getattr(store, "_redis", None), _story):
                            dropped("correlation.story_repeat", "this story already has its alert", logger, detail=entity_id)
                            continue
                        _story_claimed = _story
                    if await _episode_is_open(getattr(store, "_redis", None), _rule_id, event.region):
                        dropped("correlation.episode_repeat", "region already alerted in this window", logger,
                                detail=_rule_id)
                        continue
                    _episode_claimed = _rule_id in EPISODE_RULES

                    # Is this the first time, or the fortieth?
                    _recurrence = await _recurrence_count(store, _rule_id, entity_id)
                    # And how often the rule itself has fired, on anything.
                    #
                    # Keying only on (rule, entity) missed the shape actually
                    # observed: one rule firing nine times in six minutes on
                    # nine different entities, every one reporting
                    # recurrence_count=0 because each entity was new. The
                    # pathology being described is a rule flooding, so the rule
                    # needs its own counter.
                    _rule_recurrence = await _recurrence_count(store, _rule_id, "__rule__")
                    _recur_factor = min(
                        _recurrence_factor(_recurrence),
                        _recurrence_factor(_rule_recurrence // RULE_FLOOD_DIVISOR),
                    )
                    _same_entity = any(
                        c.get("same_entity") for c in (rule.get("correlations") or [])
                    )
                    MetricsCollector.increment("correlation_rule_fired_total")
                    MetricsCollector.increment(f"correlation_rule_fired:{_rule_id}")
                    MetricsCollector.increment(
                        "correlation_rule_fired_same_entity_total" if _same_entity
                        else "correlation_rule_fired_cross_entity_total"
                    )
                    MetricsCollector.set_gauge(
                        f"correlation_rule_evidence_types:{_rule_id}",
                        float(len(domains_triggered)),
                    )

                    rule_tier_str = str(rule.get("alert_tier", "ALERT")).strip().upper()
                    alert_tier = AlertTier[rule_tier_str] if rule_tier_str in AlertTier.__members__ else AlertTier.ALERT
                    alert_tier = await _tier_after_frequency(
                        getattr(store, "_redis", None),
                        str(rule.get("rule_id") or rule.get("id") or "unknown"),
                        alert_tier,
                    )
                    alert_tier = _capped_for_episode(_rule_id, alert_tier)
                    entity_name = subject_by_name or ((event.primary_entity.name or entity_id) if event.primary_entity else "UNKNOWN")

                    # Extract rich context from supporting events
                    supporting_entity_names = list(dict.fromkeys(
                        e.get("entity_name") or e.get("entity_id", "Unknown")
                        for e in supporting_events[:10]
                        if e.get("entity_name") or e.get("entity_id")
                    ))[:5]
                    # Each story quoted once, whichever feeds carried it. Every event still counts below, as before.
                    _stories = one_story.apart_from(event, supporting_events)
                    quoted = alert_cited.ranked(one_story.quotable(event, supporting_events))
                    supporting_headlines = alert_cited.lines(quoted)
                    # The quoted events lead the ids kept on the alert, so a case file can open what the text cites.
                    cited_first = list(dict.fromkeys(e["event_id"] for e in [*quoted, *supporting_events]))

                    # What the stream demonstrates, alongside what a rule asserts.
                    # Detached: learned structure must never delay the finding
                    # that produced it.
                    safe_create_task(
                        _record_cooccurrence(
                            store, [entity_name] + supporting_entity_names
                        ),
                        name="cooccurrence",
                    )

                    # The tier the evidence supports, capped by the rule's own.
                    _structure = _structural_completeness(
                        matched_clauses, declared_clauses,
                        breadth_by_clause, breadth_declared,
                        breadth_subjects,
                    )
                    _confidence = round(
                        _rule_confidence(
                            event, supporting_events, domains_triggered,
                            structure=_structure,
                        )
                        * _recur_factor,
                        4,
                    )
                    # The same score with copies of one story counted once. A record beside raw_confidence: no tier reads it.
                    _confidence_one_story = round(
                        _rule_confidence(event, [s.best for s in _stories], domains_triggered, structure=_structure) * _recur_factor, 4)
                    # Mapped onto the rate clusters at this score have actually
                    # confirmed at, where enough of them have resolved to say.
                    #
                    # _confidence is a weighted blend of three hand-chosen
                    # coefficients. It ranks clusters sensibly and it is not a
                    # probability, and it was being published as one and read as
                    # one by the tier reconciliation below. Until
                    # MIN_CALIBRATION_SAMPLES outcomes have resolved this
                    # returns the raw score unchanged, so an uncalibrated
                    # deployment behaves exactly as it did.
                    _raw_confidence, _confidence, _calib_metrics = await _calibrated(
                        getattr(store, "_redis", None), _confidence
                    )

                    alert_tier = _tier_supported_by(_confidence, alert_tier)
                    alert_tier = _tier_after_grades(
                        graded_name(rule.get("rule_id"), rule.get("rule_name", "Dynamic AI Rule")), alert_tier,
                        await _retired_rules(getattr(store, "_redis", None)))
                    # A model-written rule fires and is graded, but at WATCH and
                    # marked, until its family is graded to precede moves.
                    _flagging = await _flagging_families(getattr(store, "_redis", None))
                    _probation = rule_probation.on_probation(rule, _flagging)
                    alert_tier = AlertTier(rule_probation.capped_tier(
                        alert_tier.value, rule, _flagging, [t.value for t in _TIER_ORDER]))

                    _prior_repeats = await _prior_episode_repeats(getattr(store, "_redis", None), _rule_id, event.region)
                    _own_line = (await _line_of_switched_rule(store, _rule_id, event, _story)) or (alert_titles.line_for(_rule_id, event, [s.best for s in _stories] or supporting_events, _prior_repeats)
                                 if switches.set_on(switches.ALERT_TITLES_SAY_WHAT_MOVED) else None)
                    cluster = CorrelationCluster(
                        trace_id=event.trace_id,
                        rule_id=rule.get("rule_id", "DYN_UNKNOWN"),
                        code_version=code_version.of_rule(rule),
                        code_settings=correlation_switches.settings_now(),
                        rule_name=rule.get("rule_name", "Dynamic AI Rule"),
                        alert_tier=alert_tier,
                        primary_domain=resolve_event_domain(event),
                        # Discounted by how often this has already been said.
                        # The repeat is still published; it just stops competing
                        # with novel findings for the same inference slot.
                        confidence_score=_confidence,
                        # Names the domains actually matched. The rule name is a
                        # detector's name and may assert a combination the match
                        # never required -- "Cyber Aviation Chokepoint
                        # Disruption" fires on any one of four correlation
                        # types, so the title claimed aviation on evidence that
                        # contained none.
                        summary_headline=_own_line or (
                            f"{rule.get('rule_name', rule.get('rule_id'))}: {entity_name} "
                            f"[matched: {', '.join(sorted(domains_triggered)) or 'none'}]"
                            + (f" (+{_prior_repeats} more in this region's last window)" if _prior_repeats else "")
                        ),
                        supporting_headlines=supporting_headlines,
                        metrics_summary={
                            "supporting_event_count": len(supporting_events),
                            "episode_prior_repeats": _prior_repeats,
                            # What backed the trigger's own score, read by the
                            # reasoning budget's ranking.
                            "evidence_coverage": evidence_coverage(event),
                            # Stated, so a reader can tell a discounted repeat
                            # from a genuinely weak first sighting -- the two
                            # arrive at similar confidences by different routes.
                            # Both, so a reader can see how far the heuristic
                            # was off -- and so that a calibration doing nothing
                            # is visible rather than invisible.
                            **_calib_metrics,
                            # How much of the supporting evidence is
                            # independent, so a reader can tell three
                            # collectors agreeing from one collector repeating.
                            "distinct_sources": len({
                                e.get("source") for e in supporting_events if e.get("source")
                            }),
                            "independent_support": round(
                                _independent_support(supporting_events), 2
                            ),
                            "probation": _probation,
                            "recurrence_count": _recurrence,
                            "rule_recurrence_count": _rule_recurrence,
                            "recurrence_factor": _recur_factor,
                            "domain_count": len(domains_triggered),
                            "domains": sorted(list(domains_triggered)),
                            "trigger_anomaly_score": event.anomaly_score,
                            **({STORY_CLAIM: news_then_move.story_key(_story)} if _story is not None else {}),
                            alert_facts.KEY: alert_facts.build(event, quoted, _stories, _confidence_one_story,
                                                               _rarity_job.vs_earlier(_rule_id) if _rarity_job else None),
                        },
                        trigger_event_id=event.event_id,
                        supporting_event_ids=cited_first[:10],
                        primary_entity_id=entity_id,
                        primary_entity_name=entity_name,
                        # Deduplicated, as entity_names already was. The trigger
                        # entity appeared again in its own supporting events, so
                        # a cluster listed the same wallet twice and looked like
                        # two subjects.
                        entity_ids=list(dict.fromkeys(
                            [entity_id] + [e.get("entity_id", "") for e in supporting_events[:5] if e.get("entity_id")]
                        )),
                        entity_names=list(dict.fromkeys([entity_name] + supporting_entity_names)),
                        description=alert_titles.description(_own_line, event, [s.best for s in _stories] or supporting_events, supporting_headlines)
                        if _own_line else (
                            f"Rule '{rule.get('rule_name', rule.get('rule_id'))}' triggered by '{entity_name}'"
                            + (f": {' '.join(str(event.headline).split())[:200]}. " if event.headline else ". ")
                            + f"Correlated with {len(supporting_events)} events across {len(domains_triggered)} domains "
                            f"({', '.join(sorted(domains_triggered))}): {alert_cited.tally(supporting_events)}. "
                            f"Related: {'; '.join(supporting_headlines)}"
                        ),
                        tags=["dynamic_rule", "ai_generated", f"entity:{entity_name}", f"trigger_anomaly_{event.anomaly_score:.2f}"]
                            + [f"domain:{d}" for d in sorted(domains_triggered)]
                            + rule.get("tags", [])
                            + exposure_tags(event.tags, *(e.get("tags") for e in supporting_events))
                            + (alert_titles.group_tags(event) if _own_line else [])
                    )
                    clusters.append(cluster)
            except Exception as e:
                logger.error(f"Failed to parse or eval dynamic rule: {e}")
                if _story_claimed is not None:
                    await _release_story(getattr(store, "_redis", None), news_then_move.story_key(_story_claimed))
                if _episode_claimed:
                    await _release_unsent(getattr(store, "_redis", None), str(rule.get("rule_id")), event.region)
    except Exception as e:
        logger.error(f"Failed to evaluate dynamic rules: {e}")
    return clusters

# How late an observation may be and still be worth correlating.
#
# Correlation answers "what else is happening right now". Past this age the
# answer is a historical note, not an alert, and emitting it as an alert is
# what made this engine report yesterday's market as though it were live.
MAX_EVENT_AGE_SEC = int(os.getenv("CORRELATION_MAX_EVENT_AGE_SEC", "900"))


def _is_stale(event, now=None, count: bool = False) -> bool:
    """Thin wrapper over the shared rule, kept for this module's call sites.

    The rule lives in shared.utils.freshness because correlation is not the only
    stage that must refuse history: the reasoning service and every agent resume
    from a committed offset after any interruption and would otherwise work
    forward through a backlog. One definition, so the three cannot drift.

    A feed that is late by design is admitted when CORRELATION_LATE_FEEDS is on. `count` records each refusal by event type, and
    whether it was that delay or a backlog.
    """
    if not _shared_is_stale(event, MAX_EVENT_AGE_SEC, now):
        return False
    late = feed_lateness.late_by_design(getattr(event, "source", None), getattr(event, "occurred_at", None),
                                        getattr(event, "collected_at", None), MAX_EVENT_AGE_SEC, now)
    radar = getattr(event, "source", None) in feed_lateness.RADAR_DELAY_SEC
    if late and correlation_switches.on(correlation_switches.LATE_RADAR if radar else correlation_switches.LATE_FEEDS):
        return False
    # A flagged 8-K read more than 15 minutes after the SEC accepted it. The collector has marked it as sent, so it does not come again.
    if (correlation_switches.on(correlation_switches.DATED_RED_FLAGS)
            and feed_lateness.found_late(feed_lateness.DATED_RED_FLAGS, getattr(event, "source", None), getattr(event, "occurred_at", None),
                                         getattr(event, "collected_at", None), MAX_EVENT_AGE_SEC, now)):
        return False
    if count:
        kind = getattr(getattr(event, "type", None), "value", "unknown")
        dropped("correlation.stale_event", "too old to correlate when it was read", logger,
                variant=f"{kind} ({'late feed' if late else 'backlog'})")
    return True


# How a rule match's confidence is composed. See _rule_confidence.
RULE_CONF_BASE_WEIGHT = 0.45      # the trigger's own anomaly
RULE_CONF_BREADTH_WEIGHT = 0.30   # how much supporting evidence was gathered
RULE_CONF_DOMAIN_WEIGHT = 0.25    # whether it genuinely spans domains
# A rule match is a lead, never a verdict. Shared by every publisher in this
# file, because "nothing states certainty" is a property of the platform and not
# of one code path.
RULE_CONF_CEILING = 0.95

# Independent sources at which corroboration is complete.
#
# The breadth term was normalised so that 1.0 required fifty of them. Nothing
# in this platform can produce fifty: there are twelve collectors, and a
# cluster's evidence is drawn only from the types its own rule names. Measured
# over 24 hours of live output, 1,601 of 1,632 clusters drew every supporting
# event from a *single* source, averaging 1.02 distinct sources across 3.1
# events.
#
# So the term holding 30% of the confidence scale was scored against a
# denominator the system cannot approach, and it contributed 0.05 of its
# possible 0.30 to a cluster with two independent sources. That is most of why
# four rules could not reach the tier they declare -- the scale's top quarter
# was unoccupiable, and the CRITICAL floor sits in it.
#
# Seven, because that is the widest corroboration any shipped rule can gather:
# one source per event type it can draw on across all of its clauses, which is
# `rule_news_financial_impact`. Beyond it the curve is flat, the same shape as
# before.
#
# Deliberately a constant rather than derived from SHIPPED_RULES, so that
# widening a clause cannot silently move every confidence in the system. The
# accompanying test asserts the relationship instead, which makes the author of
# the next wider rule decide about it rather than discover it.
INDEPENDENT_SUPPORT_SATURATION = 7.0

# Tiers whose subject is worth offering to the swarm's focus set. A WATCH or
# MONITOR cluster is the engine saying "noted", which is not a reason to spend a
# second agent's inference on it.
_FOCUS_WORTHY_TIERS = frozenset({"ELEVATED", "INTELLIGENCE", "CRITICAL"})

# A resemblance is weaker evidence than a rule match. The semantic path's own
# description says shared wording is not itself a relationship, so it composes
# its confidence from the same terms and then stands below them.
SEMANTIC_CONF_FACTOR = 0.85

# The excitation at which a forecast is worth publishing at all, and the one at
# which it has said everything it can. Below the gate no cluster is emitted.
HAWKES_EXCITATION_GATE = 2.0
HAWKES_REFIRE_SEC = 3600          # one forecast per source -> target pair an hour
HAWKES_CONF_SATURATION = 20.0
HAWKES_CONF_FLOOR = 0.50

# Temporal operators a correlation clause may declare.
#
#   "precedes_trigger": true   the evidence must have happened BEFORE the
#                              trigger -- a cause, or at least a lead
#   "follows_trigger": true    the evidence must have happened AFTER it
#   "within_minutes": N        and within N minutes either way
#
# Absent all three, the clause behaves exactly as it always has: any event of
# the declared types inside the window, in any order.
# How often a rule has already fired on an entity, and what that is worth.
#
# The platform had first-story detection for news and nothing equivalent for its
# own output. A rule firing on an entity for the fortieth time this week was
# published at the same tier, with the same confidence, as the first -- and the
# fortieth is a different object. It is the *first* that carries information;
# the rest are the same observation restated, and each one costs an inference
# slot on a host that affords a few dozen an hour.
#
# This is not deduplication. The repeat is still published, still stored, still
# queryable -- a recurring pattern is a real finding and suppressing it would
# hide an escalating situation. What changes is its claim on attention.
RECURRENCE_KEY = "sentinel:correlation:recurrence:{rule}:{entity}"
RECURRENCE_WINDOW_SEC = 7 * 86400

# Firings after which a cluster is no longer novel. The second is still nearly
# as informative as the first; the tenth is not.
RECURRENCE_NOVEL_LIMIT = 2

# The floor a recurrence discount may take confidence to. A repeat is worth
# less, never nothing: the twentieth firing of a rule that matters still matters.
RECURRENCE_MIN_FACTOR = 0.55

# A rule is allowed to fire this many times per entity-equivalent before its
# rule-level count starts discounting. Firing on many distinct entities is
# legitimate for a broad rule, so the divisor keeps the rule-level signal
# weaker than the per-entity one rather than treating them alike.
RULE_FLOOD_DIVISOR = 5


async def _recurrence_count(store, rule_id: str, entity_id: str) -> int:
    """How many times this rule has fired on this entity inside the window.

    Counted before the current firing, so the first ever returns 0 and reads as
    novel. Best-effort: an unavailable counter means every cluster is treated as
    novel, which is the behaviour this replaces.
    """
    redis = getattr(store, "_redis", None)
    if not redis or not rule_id or not entity_id:
        return 0
    try:
        raw = getattr(redis, "raw", redis)
        key = RECURRENCE_KEY.format(rule=rule_id, entity=str(entity_id).upper())
        current = await raw.get(key)
        count = int(current) if current else 0
        pipe = raw.pipeline()
        pipe.incr(key)
        pipe.expire(key, RECURRENCE_WINDOW_SEC)
        await pipe.execute()
        return count
    except Exception:
        return 0


def _recurrence_factor(count: int) -> float:
    """What a cluster's confidence is worth given how often it has recurred.

    Decays with the log of the repeat count rather than linearly: the difference
    between the first and third firing is real, between the fortieth and the
    forty-second is not.
    """
    if count <= RECURRENCE_NOVEL_LIMIT:
        return 1.0
    excess = count - RECURRENCE_NOVEL_LIMIT
    factor = 1.0 / (1.0 + math.log1p(excess) * 0.35)
    return max(RECURRENCE_MIN_FACTOR, round(factor, 4))


# Which entities keep turning up together.
#
# The correlation layer evaluates each rule against a window and forgets. It has
# never accumulated the simplest learnable structure available to it: that two
# entities co-occur far more often than chance. That is a fact about the world
# the platform is watching, it costs one sorted-set increment per cluster, and
# it is exactly what the knowledge graph is for -- which currently learns only
# what a model asserts, never what the stream demonstrates.
#
# Deliberately a count and not an edge. A pair seen together twice is a
# coincidence; the graph should not carry it. Promotion to a real relationship
# is left to statistical_discovery, which already tests pairs properly -- this
# gives it a ranked list of candidates instead of the whole cross product.
COOCCURRENCE_KEY = "sentinel:cooccurrence:pairs"
COOCCURRENCE_TTL_SEC = 30 * 86400

# Entities per cluster considered. A cluster citing twenty names yields 190
# pairs, almost all of them incidental; the leading few are the ones the cluster
# is actually about.
COOCCURRENCE_MAX_ENTITIES = 6


async def _record_cooccurrence(store, entity_names) -> None:
    """Counts each pair of entities that appeared in one cluster.

    Best-effort and never raises: this is learned structure, not the finding,
    and a Redis failure must not cost the correlation that produced it.
    """
    redis = getattr(store, "_redis", None)
    if not redis:
        return
    names = []
    for n in (entity_names or []):
        cleaned = str(n or "").strip().upper()
        if cleaned and cleaned not in ("UNKNOWN", "") and cleaned not in names:
            names.append(cleaned)
        if len(names) >= COOCCURRENCE_MAX_ENTITIES:
            break
    if len(names) < 2:
        return

    try:
        raw = getattr(redis, "raw", redis)
        pipe = raw.pipeline()
        for i, a in enumerate(names):
            for b in names[i + 1:]:
                # Sorted, so (A,B) and (B,A) are one pair rather than two.
                pair = "|".join(sorted((a, b)))
                pipe.zincrby(COOCCURRENCE_KEY, 1, pair)
        pipe.expire(COOCCURRENCE_KEY, COOCCURRENCE_TTL_SEC)
        await pipe.execute()
    except Exception as e:
        logger.debug("Co-occurrence not recorded: %s", e)


# What confidence a tier has to be supported by.
#
# `alert_tier` is declared statically in each rule definition and
# `confidence_score` is computed from the evidence that firing actually
# gathered, and nothing reconciled them. Measured live across 211 clusters:
# corr(tier, confidence) = -0.204 -- the two ranking signals the platform
# publishes are not merely unrelated, they are mildly inverted. Tier 3 averaged
# 0.796 while tiers 4 and 5 averaged 0.602 and 0.630, and clusters went out
# reading "INTELLIGENCE, confidence 0.366, domain_count 1": the tier saying act
# and the number saying do not.
#
# A rule's declared tier is a ceiling, not a promise. It still cannot be
# exceeded -- a rule author's judgement about severity is not overridden upward
# by arithmetic -- but a firing that gathered little evidence is published at
# the tier that evidence supports.
TIER_CONFIDENCE_FLOOR = {
    AlertTier.CRITICAL: 0.75,
    AlertTier.INTELLIGENCE: 0.60,
    AlertTier.ELEVATED: 0.45,
    AlertTier.ALERT: 0.25,
    AlertTier.WATCH: 0.0,
}

# Descending, so the search below finds the highest tier the evidence supports.
_TIER_ORDER = [
    AlertTier.CRITICAL, AlertTier.INTELLIGENCE,
    AlertTier.ELEVATED, AlertTier.ALERT, AlertTier.WATCH,
]


# Rules the producer grades find uninformative against prices
# (shared/utils/producer_grades.py): over 90 days only the Hawkes rule was
# followed by bigger moves, while "Geopolitical Cascade" alerts on Microsoft,
# Nvidia and Apple took the top tier several times a day. Such a rule still
# fires and is stored, but no higher than ALERT, so the top tiers are kept for
# rules that have shown they precede something.
_GRADES_TTL_SEC = 3600
_GRADES_CACHE: Dict[str, Any] = {"at": 0.0, "retired": set(), "flagging": set()}
GRADED_CEILING = "ALERT"


async def _retired_rules(redis_client) -> set:
    if time.time() - _GRADES_CACHE["at"] < _GRADES_TTL_SEC:
        return _GRADES_CACHE["retired"]
    retired: set = set()
    flagging: set = set()
    try:
        from shared.utils.producer_grades import move_flagging_families, uninformative_rules
        from shared.utils.signal_store import PRODUCER_GRADES_KEY
        blob = await redis_client.raw.get(PRODUCER_GRADES_KEY) if redis_client is not None else None
        if blob:
            grades = json.loads(blob if isinstance(blob, str) else blob.decode("utf-8"))
            retired, flagging = uninformative_rules(grades), move_flagging_families(grades)
    except Exception as e:
        swallowed("correlation.producer_grades", e, logger)
    _GRADES_CACHE.update(at=time.time(), retired=retired, flagging=flagging)
    return retired


async def _flagging_families(redis_client) -> set:
    """Families graded to precede bigger moves; read with the retired set."""
    await _retired_rules(redis_client)
    return _GRADES_CACHE["flagging"]


async def _maybe_escalate(redis_client, published: "CorrelationCluster", at: Optional[float], publish) -> bool:
    """Record a published alert under its subject; when the third distinct rule family lands inside 24 hours, publish one
    escalation alert listing them (shared/utils/escalation.py). Once a subject a day. A failed read or write is counted, and
    nothing escalates. `publish` is the service's persist-then-publish."""
    if not ESCALATION or not escalation.counts(published.rule_id, published.rule_name):
        return False
    subject = str(published.primary_entity_id or "").strip().upper()
    raw = getattr(redis_client, "raw", redis_client)
    if not subject or subject == "UNKNOWN" or raw is None:
        return False
    now = float(at) if at else time.time()
    key = escalation.RECORDS_KEY.format(subject=subject)
    try:
        await raw.zadd(key, {escalation.member(published.rule_name, published.correlation_id): now})
        await raw.zremrangebyscore(key, 0, now - escalation.WINDOW_SEC)
        await raw.expire(key, escalation.WINDOW_SEC)
        rows = await raw.zrangebyscore(key, now - escalation.WINDOW_SEC, now, withscores=True)
    except Exception as exc:
        swallowed("correlation.escalation_records", exc, logger, detail=subject)
        return False
    records = []
    for m, score in rows or []:
        parsed = escalation.parse(m)
        if parsed:
            records.append((parsed[0], parsed[1], float(score)))
    fams = escalation.families(records, now)
    if len(fams) < escalation.MIN_FAMILIES:
        return False
    try:
        if not await raw.set(escalation.SENT_KEY.format(subject=subject), "1", nx=True, ex=escalation.WINDOW_SEC):
            return False
    except Exception as exc:
        swallowed("correlation.escalation_sent", exc, logger, detail=subject)
        return False
    rule = {"rule_id": escalation.RULE_ID, "rule_name": escalation.RULE_NAME, "ungraded": True, "trial": True}
    flagging = await _flagging_families(redis_client)
    tier = AlertTier(rule_probation.capped_tier(escalation.DECLARED_TIER, rule, flagging, [t.value for t in _TIER_ORDER]))
    names = [f for f, _ in fams]
    name = published.primary_entity_name or subject
    cluster = published.model_copy(deep=True, update={
        "correlation_id": str(uuid.uuid4()),
        "rule_id": escalation.RULE_ID,
        "rule_name": escalation.RULE_NAME,
        "alert_tier": tier,
        "summary_headline": escalation.headline(name, names),
        "description": f"{len(names)} independent findings on {name} inside 24 hours: {'; '.join(names)}. The latest: "
                       f"{published.description}",
        "metrics_summary": {**published.metrics_summary, "escalation_families": names,
                            "escalation_alert_ids": [cid for _, cid in fams],
                            "probation": rule_probation.on_probation(rule, flagging)},
        "tags": [*published.tags, "escalation"],
    })
    if not await publish(cluster):
        return False
    MetricsCollector.increment("correlation_escalation_total")
    logger.info(f"Escalation on {subject}: {'; '.join(names)}")
    return True


def _tier_after_grades(rule_name: str, declared: "AlertTier", retired: set) -> "AlertTier":
    """The tier, capped at GRADED_CEILING for a rule graded uninformative."""
    from shared.utils.producer_grades import is_uninformative
    ceiling = AlertTier[GRADED_CEILING]
    if not is_uninformative(rule_name, retired):
        return declared
    try:
        return declared if _TIER_ORDER.index(declared) >= _TIER_ORDER.index(ceiling) else ceiling
    except ValueError:
        return declared


def _tier_supported_by(confidence: float, declared: "AlertTier") -> "AlertTier":
    """The tier this confidence earns, never above the one the rule declared."""
    try:
        conf = float(confidence)
    except (TypeError, ValueError):
        return declared

    try:
        ceiling = _TIER_ORDER.index(declared)
    except ValueError:
        ceiling = _TIER_ORDER.index(AlertTier.ALERT)

    for idx, tier in enumerate(_TIER_ORDER):
        if idx < ceiling:
            continue
        if conf >= TIER_CONFIDENCE_FLOOR.get(tier, 0.0):
            return tier
    return AlertTier.WATCH


# What has to connect evidence to the trigger before a correlation is a claim.
#
# rule_cyber_aviation_chokepoint produced 27 of 39 live correlations -- 69% of
# everything the layer emitted -- carrying domains ["flight", "ransomware"].
# That label is accurate and the finding under it is not: the rule declares no
# same_entity and no region, so it correlated a ransomware disclosure about one
# company with the positions of unrelated aircraft, on nothing but both having
# happened inside 48 hours.
#
# Every guard it passed, it passed honestly. Two flight types satisfied the
# convergence requirement. A cyber trigger satisfied cross-domain. The tier
# reconciliation capped it at ALERT. None of them ask the question that matters,
# which is what makes these two events part of one story.
#
# A correlation needs a join. Three are available and the rules already express
# two of them:
#
#   same_entity   the trigger and its evidence concern one subject
#   region        they concern one place
#   proximity_km  they are near each other, for events carrying coordinates
#
# A rule declaring none of these is asserting that co-occurrence in a 48-hour
# window is itself the relationship. For a single-domain rule that is sometimes
# defensible -- several options prints on one name are related by the name. For
# a cross-domain rule it is not: the two sides share nothing but a clock.
#
# So the requirement is scoped to where the failure is. A clause is required to
# carry a join only when the rule spans domains, which is exactly the case that
# was producing evidence about unrelated subjects.
# The vocabulary lives in shared/models/correlation_rules.py, where the rule
# synthesiser that writes clauses can see the same list this evaluator reads.
# It was declared in both places, and they had drifted as far apart as it is
# possible to drift: the writer's model carried five of the eleven keys, so six
# of them -- every join except `region`, and every ordering -- were deleted in
# validation before a synthesised rule ever reached this function.
_JOIN_KEYS = JOIN_KEYS
_declares_temporal_join = declares_a_temporal_join
_clause_declares_join = declares_a_join


def _join_cannot_apply(corr: dict, event) -> bool:
    """A declared place or subject join that this trigger gives nothing to join on (31 Dec 2026). The clause then matched on whatever its
    other filters let through: a ship transfer with no region met a dark ship in the Panama Canal."""
    if not switches.set_on(switches.JOINS_MUST_APPLY):
        return False
    return bool((corr.get("region") is True and not names_a_place(getattr(event, "region", None)))
                or (corr.get("proximity_km") and not _coordinates(event))
                or (corr.get("shared_tags") and not _subject_tokens(event)))


def _join_is_usable(corr: dict, event) -> bool:
    """Whether the declared join can actually be applied to this trigger.

    `region: True` joins on the trigger's own region, and a trigger with no
    region cannot satisfy it -- the clause has declared a join it has no way to
    evaluate, which is the same position as declaring none. Saying so here
    keeps a rule from appearing to have a basis it does not.
    """
    if corr.get("region") is True and not getattr(event, "region", None):
        return False
    if corr.get("shared_tags") and not _subject_tokens(event):
        return False
    if corr.get("proximity_km") and not _coordinates(event):
        return False
    # A temporal join is only a join if the ordering can be enforced, and
    # `_apply_temporal_constraint` returns its input untouched when the trigger
    # has no usable timestamp -- deliberately, because dropping every hit would
    # turn a missing timestamp into a rule that never fires. But the same
    # clause then claimed a relationship nothing had checked, and skipped the
    # entity fallback on the strength of it: a cross-domain rule joined by
    # sequence alone would have passed everything in its window.
    if _declares_temporal_join(corr) and _trigger_epoch(event) is None:
        return False
    return True


def _trigger_epoch(event):
    """The event's time as an epoch, or None if it cannot be read.

    The same derivation the evaluator does, kept in one place so "can this
    ordering be enforced" and "was it enforced" cannot answer differently.
    """
    try:
        occurred = getattr(event, "occurred_at", None)
        return occurred.timestamp() if occurred else None
    except (AttributeError, ValueError, OSError):
        return None


# Tags that every event of a kind carries, and which therefore identify nothing.
#
# `shared_tags` is a claim that two events are about the same subject. The
# enrichers tag an equity block `["tradfi", "equity_block", "ba"]` and a
# headline with its extracted entities plus its category, so an intersection
# taken naively matches every tradfi event against every other tradfi event on
# the word "tradfi" -- which is the schema restating itself, not a relationship.
# The domain and event-type vocabularies are exactly the part of a tag set that
# is structural, so they are the part removed.
_STRUCTURAL_TAGS = frozenset(
    {d.value for d in Domain}
    | {t.value for t in EventType}
    | {"news", "markets", "market_structure", "baseline_data", "routing"}
)


# Words that are not subjects, however they got into named_entities.
#
# The ticker extractor used to accept any short alphabetic word, so THE
# (14,770), TO (12,271), OF (10,508) and AND (10,466) are among the most
# frequent "named entities" this platform has ever stored -- the first real
# subject, Iran, appears at rank 25 with a seventh of THE's count. The writer
# was corrected on 1 September with an 11,821-symbol allowlist and the daily
# share fell from 36% to 3%, the residual being entirely 'US', which spaCy
# correctly tags as a GPE for "United States".
#
# The corpus was never repaired, and it cannot be cheaply: `events` is a
# compressed hypertable, and rewriting named_entities on 21,256 historical rows
# asks TimescaleDB to decompress 1.9M tuples, which it refuses outright at the
# default per-transaction limit. So the repair belongs here, at the one place
# both token functions pass through, where it costs a set lookup.
#
# It matters because `_shares_a_subject` requires an overlap to reach one
# side's *identity*: two unrelated events that both stored THE were sharing a
# subject by this engine's own definition.
#
# 'US' is deliberately absent -- it is a real subject.
_NON_SUBJECT_TOKENS = frozenset({
    "of", "to", "the", "a", "an", "and", "in", "on", "for", "at", "by",
    "with", "as", "is", "it", "or", "be", "are", "from", "that", "this",
    "has", "have", "said", "says", "new", "more", "over", "its",
})


def _fold(raw) -> set:
    """Case-folded tokens, with the structural and non-subject vocabulary removed."""
    tokens = set()
    for token in raw:
        if not token:
            continue
        text = str(token).strip().lower()
        if (
            text
            and text not in _STRUCTURAL_TAGS
            and text not in _NON_SUBJECT_TOKENS
            and text != "unknown"
        ):
            tokens.add(text)
            # An exposure names its instrument. `exposes:cl=f` stayed a single
            # opaque token, so a tanker going dark in Hormuz, a radar reading
            # or an oil headline could never join a crude price move under
            # `shared_tags` -- every bridge reached the reasoning gate and none
            # reached a rule.
            if text.startswith("exposes:") and len(text) > len("exposes:"):
                tokens.add(text[len("exposes:"):])
            # A coin's price events are named by the pair (BTCUSDT) and its headlines by the coin, so neither ever joined the
            # other (13 Dec 2026).
            if text in ("btcusdt", "ethusdt"):
                tokens.add(text[:3])
    return tokens


def _identity_tokens(obj) -> set:
    """Who or what an event is *about*: its subject, not its classification.

    The primary entity and the extracted named entities. A tag is not enough
    on its own -- two unrelated companies both tagged "regulatory" are two
    companies in the same news category, which is not a relationship.
    """
    if isinstance(obj, dict):
        raw = list(obj.get("named_entities") or []) + [
            obj.get("entity_id"), obj.get("entity_name")
        ]
    else:
        raw = list(getattr(obj, "named_entities", None) or [])
        entity = getattr(obj, "primary_entity", None)
        if entity:
            raw += [entity.id, entity.name]
    return _fold(raw)


def _subject_tokens(obj) -> set:
    """Everything an event offers as a handle on its subject.

    Identity plus tags, because the producers use both: the enrichers put the
    ticker in `tags` (`["tradfi", "equity_block", "ba"]`) and the news path puts
    extracted entity names in `tags` *and* `named_entities`. Comparing only one
    of them is why a headline naming "Boeing" and a block trade tagged "ba"
    never joined.
    """
    if isinstance(obj, dict):
        tags = obj.get("tags") or []
    else:
        tags = getattr(obj, "tags", None) or []
    return _identity_tokens(obj) | _fold(tags)


def _shares_a_subject(trigger_identity: set, trigger_subjects: set, hit) -> bool:
    """Whether a hit names the same subject as the trigger those sets describe.

    Asymmetric on purpose: the overlap must reach one side's *identity*, so a
    ticker in a tag can match a named entity, but two tag vocabularies
    intersecting on a shared category cannot join anything by themselves.

    Takes the trigger's sets rather than the trigger, because the caller holds
    them constant across every hit in a clause and building them per hit was
    four set constructions per candidate on the hot path.
    """
    return bool(
        (trigger_identity & _subject_tokens(hit))
        or (trigger_subjects & _identity_tokens(hit))
    )


def _coordinates(obj):
    """(lat, lon) if the event carries a position, else None."""
    if isinstance(obj, dict):
        lat, lon = obj.get("latitude"), obj.get("longitude")
    else:
        lat, lon = getattr(obj, "latitude", None), getattr(obj, "longitude", None)
    if lat is None or lon is None:
        return None
    try:
        return float(lat), float(lon)
    except (TypeError, ValueError):
        return None


def _km_between(a, b) -> float:
    """Great-circle distance in kilometres."""
    lat1, lon1 = math.radians(a[0]), math.radians(a[1])
    lat2, lon2 = math.radians(b[0]), math.radians(b[1])
    dlat, dlon = lat2 - lat1, lon2 - lon1
    h = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 2 * 6371.0 * math.asin(min(1.0, math.sqrt(h)))


def _rule_is_cross_domain(rule: dict, event) -> bool:
    """Whether the rule's evidence is drawn from a different domain than its trigger."""
    try:
        trigger_domain = event_domain(event.type) if event.type else ""
    except AttributeError:
        return False
    if not trigger_domain:
        return False
    for corr in (rule.get("correlations") or []):
        for et in (corr.get("event_types") or []):
            if event_domain(et) != trigger_domain:
                return True
    return False


_CHANCE_RATE_TTL_SEC = 3600
_chance_rates: dict = {}
_RATE_SQL = ("SELECT count(*) AS n FROM events WHERE occurred_at > NOW() - INTERVAL '24 hours' AND type = ANY($1::text[]) "
             "AND anomaly_score >= $2")


def _is_single_event_rule(rule: dict) -> bool:
    """A shipped rule whose one labelled event is the finding (an opportunistic insider buy, an activist stake). Shipped only, and only with
    required labels: without them it would alert on every event of a type. A model-written rule always needs evidence."""
    return bool(rule.get("standalone") and is_seed_rule(rule) and not rule.get("correlations")
                and (rule.get("conditions") or {}).get("tags_all"))


def _rests_on_timing_alone(corr: dict, rule: dict) -> bool:
    """A clause of a model-written rule that names no shared subject and relies on order and a window. Shipped rules are left as they
    are: theirs are the market spill-overs timing joins were made for."""
    return (os.getenv("RULE_TIMING_NEEDS_RARITY", "1").strip() != "0" and not is_seed_rule(rule)
            and not declares_a_subject_join(corr) and _declares_temporal_join(corr))


async def _events_per_hour(corr: dict) -> Optional[float]:
    """How often such events have arrived over the last day, cached for an hour; None when it cannot be read."""
    types = tuple(sorted(str(t) for t in clause_event_types(corr)))
    floor = float(corr.get("min_anomaly") or 0.0)
    cached = _chance_rates.get((types, floor))
    if cached and time.monotonic() - cached[1] < _CHANCE_RATE_TTL_SEC:
        return cached[0]
    try:
        db = await get_timescale()
        rows = await db.query(_RATE_SQL, list(types), floor)
        rate = float(rows[0]["n"]) / 24.0
    except Exception as exc:
        swallowed("correlation.timing_chance_rate", exc, logger)
        return None
    _chance_rates[(types, floor)] = (rate, time.monotonic())
    return rate


async def _hits_by_named_subject(store, clause_query: dict, event, entity_id: str):
    """Evidence found through a company the story names rather than its primary subject: (hits, the ticker now the subject).

    A story as the trigger tries each other company it names. A stock's move as the trigger looks for stories that name the
    stock while being filed under someone else; the subject stays the stock."""
    if str(getattr(event.type, "value", event.type)) in ("headline", "filing", "breach_detected"):
        for ticker in named_subjects.named_tickers(getattr(event, "named_entities", None), getattr(event, "tags", None), entity_id):
            hits = await store.get_recent(**{**clause_query, "entity_id": ticker})
            if hits:
                return hits, ticker
        return [], None
    required_tags = list(clause_query.get("tags") or [])
    subject_tag = f"{named_subjects.STOCK_SUBJECT}{str(entity_id).upper()}"
    hits = await store.get_recent(**{**clause_query, "entity_id": None,
                                     "tags": [f"{named_subjects.EXPOSES}{entity_id}", subject_tag]})
    return [
        h for h in hits
        if (named_subjects.names(h.get("named_entities"), entity_id) or subject_tag in (h.get("tags") or []))
        and (not required_tags or any(t in (h.get("tags") or []) for t in required_tags))
    ], None


def _row_filter(corr: dict, rule: dict, event, entity_id: str) -> Optional[Callable[[dict], bool]]:
    """Whether one stored event could answer this clause, for the joins that are otherwise applied after the store has kept its
    strongest 50 rows; None when the store already applies every join the clause makes.

    The checks below are repeated on what comes back, so this only decides which 50 rows are kept."""
    checks: List[Callable[[dict], bool]] = []
    if corr.get("shared_tags"):
        identity = _identity_tokens(event)
        subjects = identity | _fold(getattr(event, "tags", None) or [])
        if subjects:
            checks.append(lambda h: _shares_a_subject(identity, subjects, h))
    origin = _coordinates(event) if corr.get("proximity_km") else None
    if origin:
        radius = float(corr["proximity_km"])
        checks.append(lambda h: (here := _coordinates(h)) is not None and _km_between(origin, here) <= radius)
    if corr.get("move_down"):
        checks.append(lambda h: (event_move_pct(h) or 0.0) < 0)
    side = _side_to_share(rule, event)
    if side is not None:
        checks.append(lambda h: _hit_side(h) == side)
    reaction = _reaction_test(rule, event)
    if reaction is not None:
        checks.append(reaction)
    if corr.get("other_entity") and entity_id not in (None, "UNKNOWN"):
        me = str(entity_id).upper()
        checks.append(lambda h: str(h.get("entity_id") or "").upper() != me)
    if corr.get("peer_of"):
        tags = getattr(event, "tags", None)
        checks.append(lambda h: peer_links.linked(entity_id, tags, h))
    if not _clause_declares_join(corr) and _rule_is_cross_domain(rule, event):
        names = _trigger_names(event)
        checks.append(lambda h: bool(_hit_names(h) & names))
    return (lambda h: all(check(h) for check in checks)) if checks else None


def _trigger_names(event) -> set:
    names = set()
    if getattr(event, "primary_entity", None):
        for v in (event.primary_entity.id, event.primary_entity.name):
            if v:
                names.add(str(v).strip().upper())
    for n in (getattr(event, "named_entities", None) or []):
        if n:
            names.add(str(n).strip().upper())
    names.discard("UNKNOWN")
    return names


def _hit_names(hit: dict) -> set:
    names = {str(hit.get("entity_id") or "").strip().upper(), str(hit.get("entity_name") or "").strip().upper()}
    names |= {str(x).strip().upper() for x in (hit.get("named_entities") or [])}
    return names - {"", "UNKNOWN"}


def _apply_join_requirement(hits, corr: dict, rule: dict, event, timing_ok: bool = True):
    """Drops evidence that shares nothing with the trigger but a time window.

    Applies to cross-domain clauses that declare no join, and, in any domain, to
    a clause whose only link is a timing that chance would supply (`timing_ok`
    False). Otherwise a single-domain rule, and any rule that says what connects
    its sides, is untouched.

    The fallback join is the entity itself: where the rule declares nothing, a
    hit is kept if it names a subject the trigger also names. That is the
    weakest defensible relationship and it is still a relationship, which is
    more than a shared 48 hours.
    """
    if not hits:
        return hits

    # The two joins the store cannot push down.
    #
    # `same_entity` becomes an entity_id filter and `region` a region filter,
    # both applied inside get_recent. `shared_tags` and `proximity_km` were
    # listed as join keys here and implemented nowhere -- so declaring either
    # one satisfied `_clause_declares_join`, returned every hit untouched, and
    # *disabled* the entity fallback that would otherwise have applied. A rule
    # asking for the weaker of the two joins got no join at all, and the only
    # shipped rule that asks for `shared_tags` is the one whose comment says it
    # exists to stop correlating any headline with any market move.
    if corr.get("shared_tags"):
        # Hoisted: this used to rebuild both of the trigger's token sets once
        # per hit, inside the comprehension, for every clause of every rule
        # against every event.
        trigger_identity = _identity_tokens(event)
        trigger_subjects = trigger_identity | _fold(getattr(event, "tags", None) or [])
        if trigger_subjects:
            hits = [
                h for h in hits
                if _shares_a_subject(trigger_identity, trigger_subjects, h)
            ]
    if corr.get("proximity_km"):
        origin = _coordinates(event)
        if origin:
            radius = float(corr["proximity_km"])
            kept = []
            for h in hits:
                here = _coordinates(h)
                if here is not None and _km_between(origin, here) <= radius:
                    kept.append(h)
            hits = kept
    if not hits:
        MetricsCollector.increment("correlation_join_unsatisfied_total")
        return hits

    if _clause_declares_join(corr) and _join_is_usable(corr, event) and (timing_ok or declares_a_subject_join(corr)):
        return hits
    # 1 Dec 2026: being in one domain excused meaningless timing too. "Filing to Market Anomaly" matched 88 filings in a day to price moves,
    # none of them in the filing's own stock, while about 115 such moves arrived in each 15 minutes.
    if timing_ok and not _rule_is_cross_domain(rule, event):
        return hits

    trigger_names = _trigger_names(event)
    if not trigger_names:
        # Nothing to join on. A cross-domain rule with no declared join and a
        # trigger naming no one cannot establish a relationship at all.
        MetricsCollector.increment("correlation_join_absent_total")
        return []

    kept = [h for h in hits if _hit_names(h) & trigger_names]
    if not kept:
        MetricsCollector.increment("correlation_join_unsatisfied_total")
    return kept


def _clause_hours(corr: dict, event, trigger_epoch) -> float:
    """The clause's look-back in wall-clock hours. On a US stock trigger, a window of up to three days skips days with no session,
    so a Friday-night story still reaches a Monday move (shared/utils/market_session.trading_day_span_hours). A clause with a
    minutes bound is a claim about minutes and keeps its window; so does a longer window, which is written in calendar time, and a
    clause marked `calendar_hours`."""
    hours = float(corr.get("hours", 48) or 48)
    if (not SESSION_WINDOWS or trigger_epoch is None or corr.get("within_minutes") is not None or corr.get("calendar_hours")
            or hours > market_session.SESSION_WINDOW_MAX_HOURS):
        return hours
    fd = getattr(event, "financial_data", None)
    ticker = getattr(fd, "ticker", None) or (event.primary_entity.id if getattr(event, "primary_entity", None) else None)
    if fd is None or not market_session.is_us_stock(ticker, getattr(fd, "instrument_type", None)):
        return hours
    return market_session.trading_day_span_hours(hours, datetime.fromtimestamp(float(trigger_epoch), timezone.utc))


def _window_bounds(corr: dict, trigger_epoch) -> dict:
    """Temporal bounds for the store query, from the clause's own constraint.

    Returns nothing when the clause declares no ordering, so an unconstrained
    rule queries exactly the window it did before. `_apply_temporal_constraint`
    still runs afterwards and is now a confirmation rather than the only place
    the constraint is applied -- it is cheap, and leaving it means a rule whose
    bounds cannot be pushed down is still enforced.
    """
    if trigger_epoch is None:
        return {}
    precedes = bool(corr.get("precedes_trigger"))
    follows = bool(corr.get("follows_trigger"))
    within = corr.get("within_minutes")
    try:
        window = float(within) * 60.0 if within is not None else None
    except (TypeError, ValueError):
        window = None

    bounds: dict = {}
    if precedes:
        bounds["before_epoch"] = float(trigger_epoch) - float(corr.get("min_age_hours") or 0.0) * 3600.0
        if window is not None:
            bounds["after_epoch"] = float(trigger_epoch) - window
    elif follows:
        bounds["after_epoch"] = float(trigger_epoch)
        if window is not None:
            bounds["before_epoch"] = float(trigger_epoch) + window
    elif window is not None:
        bounds["after_epoch"] = float(trigger_epoch) - window
        bounds["before_epoch"] = float(trigger_epoch) + window
    return bounds


def _apply_temporal_constraint(hits, corr, trigger_epoch):
    """Filters evidence to the ordering the clause asked for.

    Returns hits unchanged when the clause declares no temporal constraint, and
    when the trigger has no usable timestamp -- an ordering cannot be enforced
    against an unknown reference point, and silently dropping every hit would
    turn a missing timestamp into a rule that never fires.
    """
    precedes = bool(corr.get("precedes_trigger"))
    follows = bool(corr.get("follows_trigger"))
    within = corr.get("within_minutes")

    if not (precedes or follows or within):
        return hits
    if trigger_epoch is None:
        return hits

    try:
        window = float(within) * 60.0 if within is not None else None
    except (TypeError, ValueError):
        window = None

    kept = []
    for h in hits:
        ts = h.get("occurred_at_epoch")
        if ts is None:
            # Written before the store carried scores through. Not evidence
            # against the ordering, so it is dropped from a clause that asks
            # about ordering rather than counted as satisfying it.
            continue
        delta = float(ts) - trigger_epoch
        if precedes and delta > 0:
            continue
        if follows and (delta < 0 or feed_lateness.DATE_ONLY_TAG in (h.get("tags") or ())):
            continue
        if window is not None and abs(delta) > window:
            continue
        kept.append(h)
    return kept


def _structural_completeness(matched_clauses, declared_clauses,
                             breadth_by_clause, breadth_declared,
                             breadth_subjects=None) -> float:
    """How much of the claim this rule made, it actually demonstrated.

    A rule declaring two ordered clauses and matching both has demonstrated a
    conjunction. A single clause listing alternatives has demonstrated one when
    it matched more than one of them. Either is a statement about structure,
    and structure is what separates a finding from a coincidence -- the same
    thing the cross-domain term says, for rules that happen to span domains.

    Measured against the rule's own claim rather than an absolute scale,
    because a rule cannot exceed its own shape.
    `rule_informed_trading_sequence` declares one insider clause and one
    options clause, so a perfect instance of the pattern it exists to find is
    exactly two supporting events -- and on an absolute scale that is
    indistinguishable from a rule that found almost nothing.

    The alternatives in a clause are an OR, so the bar is
    CONVERGENCE_TYPE_TARGET of them and not all of them. Dividing by the full
    declared list instead made a rule score *lower* for being explicit about
    what it accepts: widening the chokepoint clause from four listed types to
    five dropped its structure from 0.5 to 0.4 on identical evidence, which
    penalises exactly the change that made the rule correct.

    Distinct subjects count the same way distinct types do, because the
    convergence gate accepts either: three aircraft squawking anomalies in one
    corridor is a convergence of evidence, not of kinds.
    """
    if not declared_clauses:
        return 0.0
    clause_share = min(1.0, matched_clauses / float(declared_clauses))
    if not breadth_declared:
        # Every clause declares a single type, so matching the clause is
        # matching all of what it offered.
        return clause_share

    def _share(counts) -> float:
        if not counts:
            return 0.0
        return min(1.0, (sum(counts) / len(counts)) / CONVERGENCE_TYPE_TARGET)

    return clause_share * max(_share(breadth_by_clause), _share(breadth_subjects))


def _rule_confidence(event, supporting_events, domains_triggered,
                     structure: float = 0.0) -> float:
    """How much a rule match is worth, from the evidence it actually gathered.

    This was `min(1.0, event.anomaly_score + 0.1)` -- one number about the
    trigger, plus a constant. Measured across 3,000 published correlations:
    1,346 carried exactly 0.85 and 1,026 carried 0.7999999999999999, which is
    0.7 + 0.1 in floating point. 79% of everything the correlation layer says
    rested on two values, and neither of them described the cluster: how many
    events supported it, how many domains it spanned, or whether its trigger
    could be corroborated at all reached the number not at all.

    The semantic path next to this one already derived its confidence from
    breadth and corroboration. This is the same shape, applied to the rule path
    that produces most of the volume.

      base        the trigger's own anomaly, which is what was there before
      breadth     more supporting events is more evidence, with sharply
                  diminishing returns -- the tenth adds far less than the second
      domains     a genuinely cross-domain match is the thing this platform
                  exists to find, so it is worth more than a deeper single-domain
                  one
      corroborate a single-sourced claim is discounted, not discarded

    Capped below 1.0: a rule match is a lead. 193 clusters were published at
    exactly 1.0 -- certainty -- by a system whose confirm/deny loop has never
    denied anything.
    """
    try:
        base = float(getattr(event, "anomaly_score", 0.0) or 0.0)
    except (TypeError, ValueError):
        base = 0.0
    base = max(0.0, min(1.0, base))

    # Breadth counts independent evidence, not events.
    #
    # Three reports from one collector and three collectors agreeing are the
    # same number to a count and are not the same evidence. Measured over 24
    # hours of live clusters: 1,601 of 1,632 drew every supporting event from a
    # single source, average 3.1 events across 1.02 distinct sources -- so this
    # term was reporting how chatty one feed is and calling it corroboration.
    #
    # Each distinct source counts fully; repeats within a source add
    # sub-linearly, because a second report from a feed that already reported is
    # weaker evidence than the first and is not worthless. Sources are unknown
    # for events stored before this was carried, and an unknown source falls
    # back to counting events rather than penalising history it cannot judge.
    effective_support = _independent_support(supporting_events)

    # log1p so the curve is steep where the counts live, saturating where full
    # corroboration actually is. A cluster citing fifty events is not fifty
    # times better evidenced than one citing one.
    breadth = min(
        1.0,
        math.log1p(max(0.0, effective_support - 1.0))
        / math.log1p(INDEPENDENT_SUPPORT_SATURATION - 1.0),
    )

    n_domains = len(domains_triggered or [])
    # Two domains is the whole point; a third adds less than the second did.
    cross_domain = 0.0 if n_domains <= 1 else min(1.0, (n_domains - 1) / 2.0)

    # Structure, whichever way the rule demonstrates it.
    #
    # This term was cross-domain breadth alone, and a rule whose evidence is in
    # the same domain as its trigger *by design* could never earn any of it.
    # Every rule declaring `same_entity` is such a rule -- one company's insider
    # filings, options and prints are all tradfi -- and so is every rule joined
    # by region within one domain. Measured across the shipped set, that put a
    # hard ceiling of 0.56 on four rules, three of which declare a tier whose
    # floor is 0.60 or 0.75: `rule_informed_trading_sequence` declares CRITICAL
    # and could not exceed 0.503 with a perfect trigger, every declared type
    # matched and every one from a separate source. The single most valuable
    # pattern the platform looks for was structurally incapable of publishing
    # at the tier it declares, and no amount of evidence could change that.
    #
    # A rule that satisfied every clause it declared has made its case as
    # completely as its own shape allows, which is the same statement about
    # structure that spanning domains makes. Taking the better of the two
    # leaves every cross-domain rule scoring exactly as it did.
    raw = (
        RULE_CONF_BASE_WEIGHT * base
        + RULE_CONF_BREADTH_WEIGHT * breadth
        + RULE_CONF_DOMAIN_WEIGHT * max(cross_domain, max(0.0, min(1.0, structure)))
    )
    scored = raw * _corroboration_weight(event)

    # Rounded, because 0.7999999999999999 was published to the wire 1,026 times
    # and a confidence is not meaningful past two decimal places.
    return round(min(RULE_CONF_CEILING, max(0.05, scored)), 4)


def _independent_support(supporting_events) -> float:
    """Effective independent evidence count behind a cluster.

    `k + log1p(n - k)` where k is the number of distinct sources and n the
    number of supporting events: each source counts once at full weight, and
    additional reports from a source already counted add less each time.

    An event whose source is unknown counts as its own full unit of evidence.
    That rule was applied only when NO event carried a source; when some did,
    every unknown-origin event was folded into the known ones by `n - k`, so a
    cluster was penalised for history it cannot judge -- the opposite of what
    this docstring promised. Measured: three events all-unknown gave 3.0, one
    known plus two unknown gave 2.099, and the mixed case is every cluster
    spanning the 48 hours after `source` was added to the correlation window.

    Sub-linear discounting is for repeats within a source that is actually
    known. Two reports from `reuters` are weaker than two sources; two reports
    of unknown origin might be two sources, and assuming otherwise invents a
    dependence nobody measured.
    """
    events = one_story.one_filing(supporting_events or [])
    n = len(events)
    if n == 0:
        return 0.0
    raw_sources = [
        (e.get("source") if isinstance(e, dict) else getattr(e, "source", None))
        for e in events
    ]
    known = {s for s in raw_sources if s}
    unknown_n = sum(1 for s in raw_sources if not s)
    known_n = n - unknown_n
    k = len(known)
    return float(k) + math.log1p(max(0, known_n - k)) + float(unknown_n)


def evidence_coverage(event) -> Optional[float]:
    """How much history backed the trigger's own anomaly score, if it says.

    The streaming detectors report coverage, the enrichers now carry it onto the
    event, and this is the first thing that reads it. Until this existed, the
    reporting half of that repair was done and the ranking half was not: a 0.4
    from a warm-up curve and a 0.4 from a full percentile window arrived at the
    inference budget as the same number.

    Returns None -- not 0.0 -- when the event carries no coverage, so an event
    from a path that does not report it is not penalised for a field it never
    had. Absent and zero are different claims.
    """
    breakdown = getattr(event, "anomaly_breakdown", None)
    if breakdown is None:
        return None
    fraction = getattr(breakdown, "coverage_fraction", None)
    if fraction is None and isinstance(breakdown, dict):
        fraction = breakdown.get("coverage_fraction")
    if fraction is None:
        return None
    try:
        return max(0.0, min(1.0, float(fraction)))
    except (TypeError, ValueError):
        return None


def _hawkes_confidence(excess_multiplier: float) -> float:
    """How much a cross-domain excitation forecast is worth.

    This was `min(1.0, 0.5 + 0.1 * excess_multiplier)` on a gate of
    `excess_multiplier >= 2.0`, so it reached certainty at 5x baseline -- which
    live forecasts clear routinely. Measured: 19 of 19 Hawkes clusters in 24
    hours published confidence exactly 1.000, and every one of them is a
    *forecast*, the least certain claim this platform makes.

    The ceilings already in this codebase all guard `anomaly_score` --
    FALLBACK_MAX_SCORE at 0.995, RULE_CONF_CEILING at 0.95, and a test named
    "no detector publishes certainty". Correlation `confidence_score` is a
    different field on a different model, and no ceiling was ever carried
    across.

    log1p so ordering survives at the top of the range instead of collapsing:
    2x -> 0.50, 5x -> 0.71, 10x -> 0.83, 20x -> 0.95. A forecast at 40x is not
    twice the claim of one at 20x.
    """
    try:
        m = float(excess_multiplier)
    except (TypeError, ValueError):
        return HAWKES_CONF_FLOOR
    excess = max(0.0, m - HAWKES_EXCITATION_GATE)
    span = math.log1p(HAWKES_CONF_SATURATION - HAWKES_EXCITATION_GATE)
    fraction = min(1.0, math.log1p(excess) / span) if span > 0 else 0.0
    return round(
        HAWKES_CONF_FLOOR + (RULE_CONF_CEILING - HAWKES_CONF_FLOOR) * fraction, 4
    )


# Whether a second independent outlet may raise a correlation's confidence. Off until graded: before 24 Dec 2026 nearly every story counted as
# single-sourced (1,778 of 1,780), so the raise below has no track record. Off, a corroborated story keeps the single-source weight it had.
CORROBORATION_RAISES = os.getenv("NEWS_CORROBORATION_WEIGHT", "0") == "1"
SINGLE_SOURCE_WEIGHT = 0.75


def _corroboration_weight(event) -> float:
    """Multiplier for a correlation's confidence, from its claim's support.

    Only events that can be corroborated carry an assessment -- news and OSINT.
    Market ticks and position fixes have no notion of a second source, so they
    are left unweighted rather than penalised for lacking a field that does not
    apply to them.

    A single-sourced claim is discounted rather than discarded: it is still a
    lead worth surfacing, just not one to act on as though it were confirmed.
    """
    assessment = getattr(event, "corroboration", None)
    if not isinstance(assessment, dict):
        return 1.0
    if assessment.get("is_single_sourced"):
        return SINGLE_SOURCE_WEIGHT
    score = assessment.get("corroboration_score")
    try:
        # Corroborated claims are trusted at face value and a little above, so a
        # well-supported story can clear a tier a single report would not.
        raised = 1.0 + 0.15 * float(score or 0.0)
    except (TypeError, ValueError):
        return 1.0
    return raised if CORROBORATION_RAISES else SINGLE_SOURCE_WEIGHT


async def main():
    logger.info("=" * 60)
    logger.info("SENTINEL  Correlation Engine (Dynamic AI Rules)")
    logger.info("=" * 60)

    redis_client = await get_redis()
    db_client = await get_timescale()
    neo4j_client = await get_neo4j()
    
    # Counters published to the gateway's /metrics.
    #
    # This service had no counters at all, and now has the ones that make rule
    # behaviour measurable. bind_redis is what moves a process-local counter
    # into the cross-process aggregate the gateway sums; without it they would
    # increment into a dict nothing reads and a restart discards.
    try:
        from shared.utils.metrics import bind_redis
        await bind_redis(redis_client, service_name=os.getenv("SENTINEL_SERVICE", "correlation"))
    except Exception as e:
        logger.debug("Metrics binding skipped: %s", e)

    safe_create_task(_listen_for_rule_updates(redis_client), name="correlation-rule-listener")

    # §1.1 Universal heartbeat
    hb_task = safe_create_task(start_heartbeat_task(redis_client, "correlation"))
    
    store    = EventStore(redis_client, db_client)
    producer = SentinelProducer(service_name="correlation")
    discovery_engine = StatisticalDiscoveryEngine(
        db_client=db_client,
        redis_client=redis_client,
        neo4j_client=neo4j_client,
        producer=producer,
    )
    consumer = SentinelConsumer(
        topics=[Topics.ENRICHED_EVENTS],
        group_id="correlation-engine",
        auto_offset_reset="latest",
        # SentinelConsumer defaults to 15 records a poll. This loop spends about
        # a second per cycle -- the getmany timeout plus processing -- so 15 a
        # poll is a hard ceiling of roughly 15 events/second, and measured it
        # was consuming 12.75/s against 12/s of production. Net drain of 0.75/s
        # against a 357,000-message backlog is five and a half days, which is
        # not a backlog, it is a permanent state.
        #
        # The cap was never a safety measure here: the pause/heartbeat dance
        # below already keeps the group membership alive across a long batch,
        # which is the thing a small poll size normally protects. Larger batches
        # also make the encoder cheaper, since embed_events() is roughly twice
        # as fast per event batched as called one at a time.
        max_poll_records=int(os.getenv("CORRELATION_MAX_POLL_RECORDS", "200")),
    )

    processed = 0
    corr_fired = 0
    errors = 0
    stale_skipped = 0
    stale_dropped = 0
    last_logged_stale = 0
    total_received = 0
    last_logged_received = 0

    await producer.start()
    await consumer.start()

    from shared.utils.ollama import OLLAMA_TIMEOUT
    connector = aiohttp.TCPConnector(limit=20)
    session = aiohttp.ClientSession(connector=connector, timeout=OLLAMA_TIMEOUT)
    ollama_client = OllamaClient(session, redis_client=redis_client)
    soft_correlator = SoftCorrelator(ollama_client)
    safe_create_task(soft_correlator._load())

    # Layer 3: Multivariate Hawkes cross-domain excitation engine
    hawkes_correlator = CrossDomainHawkesCorrelator(redis_client=redis_client, db_client=db_client)
    safe_create_task(hawkes_correlator.initialize())

    # Story-level deduplication: correlate at story cluster level, not headline level
    # Prevents the same event generating 5 near-duplicate soft-correlation hits
    first_story_detector = FirstStoryDetector(window_size=500, novelty_threshold=0.70)
    # Track active story cluster IDs to deduplicate correlation attempts
    _story_correlation_seen = set()

    cascade_engine = GeopoliticalCascadeEngine(
        window_seconds=3600, hawkes_tracker=hawkes_correlator._tracker,
        # A single-domain storm is a region busier than its own last 12 hours.
        storm_baseline_hours=12,
    )

    async def _seed_cascade_baseline() -> None:
        """The last 12 hours of per-key counts, from the events table.

        Keyed and filtered as ingest_event keys and filters, so the seeded
        history is the history the engine would have counted had it been up.
        """
        hours = cascade_engine.storm_baseline_hours
        now = time.time()
        start_hour = int(now // 3600) - hours
        try:
            async with db_client._pool.acquire() as conn:
                rows = await conn.fetch(
                    """SELECT lower(coalesce(nullif(region, ''), primary_entity_id, 'unknown')) AS key,
                              floor(extract(epoch from collected_at) / 3600)::bigint AS hour,
                              count(*) AS n
                       FROM events
                       WHERE collected_at >= to_timestamp($1 * 3600)
                         AND type <> 'crypto_transfer'
                         AND NOT (type IN ('vessel_position', 'flight_position') AND anomaly_score < 0.30)
                       GROUP BY 1, 2""",
                    start_hour, timeout=300,
                )
        except Exception as e:
            swallowed("correlation.cascade_baseline_seed", e, logger)
            return
        counts: Dict[str, Dict[int, int]] = {}
        for r in rows:
            counts.setdefault(r["key"], {})[int(r["hour"])] = int(r["n"])
        seeded = cascade_engine.seed_history(counts, start_hour, now)
        logger.info("Cascade storm baseline seeded for %d key(s) from the last %d hours.", seeded, hours)

    safe_create_task(_seed_cascade_baseline())

    # Made here so every alert raised below can be given its context; its own loop starts with the others.
    theme_watch = ThemeWatch(db_client, redis_client, lambda c: _persist_then_publish(c))

    async def _persist_then_publish(cluster: CorrelationCluster) -> bool:
        """Persist before publish: a message that names a row is sent only after the row exists."""
        theme_watch.annotate(cluster)                     # the moves, baskets, peers and headlines around its stocks (alerts only)
        # Says on the alert that its rule is graded as not preceding bigger moves (N16); the tier cap is applied where it is built.
        try:
            from shared.utils.producer_grades import with_noise_tag
            cluster.tags = with_noise_tag(graded_name(cluster.rule_id, cluster.rule_name), cluster.tags, await _retired_rules(getattr(store, "_redis", None)))
        except Exception as exc:
            swallowed("correlation.graded_noise_tag", exc, logger)
        if not await store.save_correlation(cluster):
            dropped("correlation.unpersisted_not_published", "correlation was not stored, so it was not published", logger,
                    detail=f"{cluster.correlation_id} {cluster.rule_id}")
            return False
        await _send_stored(cluster)
        return True

    async def _send_stored(cluster: CorrelationCluster) -> None:
        await producer.send(Topics.CORRELATIONS, cluster.model_dump(), key=cluster.correlation_id)
        await _stream_live_correlation(cluster)

    async def _stream_live_correlation(c: CorrelationCluster):
        # Offer this cluster's subject to the swarm's focus set.
        #
        # `sentinel:focus:entities` is how one agent tells the others what is
        # worth a second opinion, and consensus fuses by entity -- so it is the
        # only mechanism that can make two differently-filtering agents land on
        # the same subject. It was fed by published bulletins alone, which are
        # rare: four existed in Redis across nine agents, the set held twelve
        # entries on a 45-minute expiry, and the drift check reported 277 agent
        # pairs at Jaccard 0.00.
        #
        # A correlation the engine graded ELEVATED or above is exactly the shape
        # of thing worth a second look, and every agent tier already consumes
        # Topics.CORRELATIONS -- so this feeds the set from the abundant signal
        # rather than the scarce one. Conviction is the cluster's own
        # confidence, so a weakly-evidenced cluster does not crowd the twelve
        # slots; the cap and the TTL are unchanged.
        try:
            tier = getattr(c.alert_tier, "value", c.alert_tier)
            if str(tier).upper() in _FOCUS_WORTHY_TIERS:
                subject = c.primary_entity_name or c.primary_entity_id
                if subject:
                    safe_create_task(
                        offer_focus(
                            getattr(store, "_redis", None), subject,
                            conviction=float(getattr(c, "confidence_score", 0.0) or 0.0),
                            offered_by="correlation",
                            # So one loud domain cannot take every slot. The
                            # set held twelve entries and a burst of maritime
                            # correlations filled all of them, leaving the three
                            # equity/crypto agents that read it nothing usable.
                            domain=getattr(c, "primary_domain", None),
                        ),
                        name="correlation-offer-focus",
                    )
        except Exception as _exc:
            swallowed("correlation.main._stream_live_correlation.focus", _exc, logger)

        try:
            headline = c.summary_headline or f"CORRELATION ALERT: {c.rule_name} (Tier: {c.alert_tier.value if hasattr(c.alert_tier, 'value') else c.alert_tier})"
            pe_id = c.primary_entity_id or (c.entity_ids[0] if c.entity_ids else "CORRELATION")
            pe_name = c.primary_entity_name or (c.entity_names[0] if c.entity_names else (c.rule_name or c.rule_id))
            primary_entities_list = []
            if c.entity_ids or c.entity_names:
                max_len = max(len(c.entity_ids), len(c.entity_names))
                for i in range(max_len):
                    eid = c.entity_ids[i] if i < len(c.entity_ids) else (c.entity_names[i] if i < len(c.entity_names) else pe_id)
                    ename = c.entity_names[i] if i < len(c.entity_names) else eid
                    primary_entities_list.append({"id": str(eid), "name": str(ename)})

            payload = {
                "event_id": str(c.correlation_id),
                "type": "correlation_alert",
                "occurred_at": c.detected_at.isoformat() if hasattr(c.detected_at, 'isoformat') else str(c.detected_at),
                "source": "Correlation Engine",
                "primary_entity_id": pe_id,
                "primary_entity_name": pe_name,
                "primary_entity": {"id": pe_id, "name": pe_name},
                "primary_entities": primary_entities_list or [{"id": pe_id, "name": pe_name}],
                "entity_id": pe_id,
                "entity_name": pe_name,
                "entity_ids": c.entity_ids or [pe_id],
                "entity_names": c.entity_names or [pe_name],
                "headline": shown(headline),
                "summary": shown(c.description),
                "supporting_headlines": c.supporting_headlines,
                "primary_domain": c.primary_domain or "cross_domain",
                "confidence_score": c.confidence_score,
                "anomaly_score": 0.95,
                "region": "GLOBAL",
                "tags": c.tags or [],
                "metrics": c.metrics_summary,
            }
            await redis_client.raw.publish("sentinel:events:live", json.dumps(payload))
        except Exception as pub_err:
            logger.debug(f"Failed to stream correlation live: {pub_err}")

    async def _process_correlation_event(event: NormalizedEvent, precomputed_embedding=None,
                                         rule_events: Optional[List[NormalizedEvent]] = None):
        """`rule_events` are the batch's events of this subject and type as they arrived, one per set of labels; without them the rules
        read `event`."""
        nonlocal corr_fired, processed, stale_skipped
        # corr_fired is the service-lifetime total, read by the heartbeat;
        # fired_here is this event's own. It has to be a separate local rather
        # than a delta against corr_fired, because these handlers run together
        # under asyncio.gather -- a delta would absorb every correlation a
        # sibling event fired while this one was awaiting.
        fired_here = 0
        try:
            # 0. Refuse to correlate history.
            #
            # Everything below asks "what is happening at the same time as
            # this", and the answer is only worth anything while it is still
            # true. Running it over a backlog produces alerts about a market
            # that has since closed and a vessel that has since arrived --
            # measured here, the engine was 357,000 messages and 32 hours behind
            # and every cascade it fired described state from the previous day.
            #
            # Skipped, not seeked: the event is still consumed, still committed
            # and still counted, so nothing is silently dropped from the offset
            # record. It simply does not produce a correlation, which is the
            # honest outcome for an observation that arrived too late to
            # correlate. This is also what lets a backlog drain at parse speed
            # instead of encoder speed.
            if _is_stale(event):
                stale_skipped += 1
                return

            # 1. Evaluate Geopolitical Cascade Engine
            cascade_cluster = cascade_engine.ingest_event(event)
            if cascade_cluster:
                if not cascade_cluster.primary_domain:
                    # The trigger's own domain, not the literal "geopolitical".
                    #
                    # This read `= "geopolitical"`, and cascade.py never set the
                    # field, so the branch fired on every cluster: wallet
                    # clusters and BGP clusters alike were filed as geopolitical
                    # events. The engine now sets it from the domains actually
                    # present; this stays as a fallback and names the event that
                    # triggered the window rather than asserting a domain from
                    # nothing.
                    cascade_cluster.primary_domain = resolve_event_domain(event)
                # The cascade path was the one publisher never routed through
                # calibration -- 43% of the layer's output, mapped by nothing.
                _cas_raw, _cas_conf, _cas_calib = await _calibrated(
                    getattr(store, "_redis", None), cascade_cluster.confidence_score
                )
                cascade_cluster.confidence_score = _cas_conf
                if isinstance(cascade_cluster.metrics_summary, dict):
                    cascade_cluster.metrics_summary.update(_cas_calib)
                cascade_cluster.alert_tier = _tier_supported_by(
                    _cas_conf, cascade_cluster.alert_tier
                )
                cascade_cluster.alert_tier = _tier_after_grades(
                    cascade_cluster.rule_name, cascade_cluster.alert_tier,
                    await _retired_rules(getattr(store, "_redis", None)))
                await stock_strength.lower_if_weak(cascade_cluster, event, db_client)
                if not cascade_cluster.summary_headline:
                    cascade_cluster.summary_headline = f"Cascade Alert: {cascade_cluster.rule_name}"
                if await _persist_then_publish(cascade_cluster):
                    corr_fired += 1
                    fired_here += 1
                    logger.info(f"🚨 Geopolitical Cascade Alert Fired: {cascade_cluster.correlation_id}")

            # Pause the semantic path while reasoning is saturated.
            #
            # declare_pressure was wired on the consumer side and nothing ever
            # read it: reasoning announced that it could not keep up and the
            # correlation layer went on producing at full rate into it. The
            # producer half of the mechanism existed as throttled_interval and
            # had no call site -- the same built-and-unwired shape this audit
            # has found repeatedly, this time in its own work.
            #
            # Only the semantic path yields. Rule matches are cheap, deliberate
            # and bounded; semantic convergence is the highest-volume producer
            # and the least discriminating, so it is what should give way when
            # the consumer is drowning.
            _paused = await is_under_pressure(getattr(store, "_redis", None), "reasoning")

            dynamic_clusters = await _alerts_of_batch(rule_events or [event], store)
            for trigger, c in dynamic_clusters:
                # A macro-themed alert on a stock needs a measured exposure to that theme (shared/utils/exposure_gate.py).
                try:
                    _tbl = await _exposure_table()
                    if _tbl:
                        _ok, _why = exposure_gate.passes(c.rule_name, c.primary_entity_id, _tbl)
                        if not _ok:
                            dropped("correlation.macro_exposure_gate", f"macro-themed alert without measured exposure: {_why}", logger,
                                    detail=f"{c.primary_entity_id} {c.rule_id}")
                            await _release_unsent(getattr(store, "_redis", None), str(c.rule_id), trigger.region)
                            await _release_story(getattr(store, "_redis", None), c.metrics_summary.get(STORY_CLAIM))
                            continue
                except Exception as _exc:
                    swallowed("correlation.macro_exposure_gate", _exc, logger)
                await stock_strength.lower_if_weak(c, trigger, db_client)
                # One per stock, rule family and session unless more severe (shared/utils/alert_dedup.py).
                _dd_raw = getattr(getattr(store, "_redis", None), "raw", getattr(store, "_redis", None))
                _dd_claim = (c.primary_entity_id, c.rule_name, getattr(trigger, "occurred_at", None), c.alert_tier)
                _dd_held, _dd_previous = False, None
                try:
                    if _dd_raw is not None:
                        _dd_held, _dd_previous = await alert_dedup.claim_after_saves(_dd_raw, *_dd_claim)
                        if not _dd_held:
                            dropped("correlation.dynamic_rule_session_dedup", "same stock, rule family and session already alerted",
                                    logger, detail=f"{c.primary_entity_id} {c.rule_id}")
                            await _release_unsent(getattr(store, "_redis", None), str(c.rule_id), trigger.region)
                            await _release_story(getattr(store, "_redis", None), c.metrics_summary.get(STORY_CLAIM))
                            continue
                except Exception as _exc:
                    swallowed("correlation.dynamic_rule_session_dedup", _exc, logger)
                with alert_dedup.saving(*_dd_claim[:3]):
                    _stored = await _persist_then_publish(c)
                    if not _stored:
                        # Nobody was told: neither block may hold back the next one.
                        await _release_episode(getattr(store, "_redis", None), str(c.rule_id), trigger.region)
                        await _release_story(getattr(store, "_redis", None), c.metrics_summary.get(STORY_CLAIM))
                        if _dd_held:
                            try:
                                await alert_dedup.release(_dd_raw, *_dd_claim, _dd_previous)
                            except Exception as _exc:
                                swallowed("correlation.dynamic_rule_session_release", _exc, logger)
                if _stored:
                    _settle_episode(str(c.rule_id), trigger.region)
                    corr_fired += 1
                    fired_here += 1
                    logger.info(f"⚡ Dynamic Rule {c.rule_id} Fired for event {trigger.event_id}")
                    if await _maybe_escalate(getattr(store, "_redis", None), c, _trigger_epoch(trigger), _persist_then_publish):
                        corr_fired += 1
                        fired_here += 1
            
            # 2. Record event in Hawkes process and check for cross-domain excitation
            # Canonical domain, not the event type's leading token.
            #
            # `.split("_")[0]` minted a pseudo-domain per prefix -- "vessel",
            # "flight", "crypto", "market", "bgp" and so on, 29 of them against
            # the 8 real domains -- so the Hawkes tracker accumulated history
            # under names no other component used and five of the eight
            # canonical domains never registered any excitation at all.
            # The event, not just its type: MARKET_ANOMALY is emitted by
            # both the crypto and the equity candle paths, so the type
            # alone cannot say which domain excited which.
            event_domain = resolve_event_domain(event)

            # What this co-occurred with, for the rule candidates pass.
            #
            # Recorded for every notable event, not only for ones no rule
            # matched: a rule firing for this event does not mean the pair is
            # covered, and coverage is computed from the rule definitions
            # afterwards rather than guessed at here. Gated at 0.6 -- one hour
            # of live traffic is 64,750 events and 1,035 of them clear it.
            await record_notable_event(
                getattr(store, "_redis", None),
                event.type.value if hasattr(event.type, "value") else str(event.type),
                event_domain,
                float(getattr(event, "anomaly_score", 0.0) or 0.0),
            )
            # And whether the other kinds of event in the window concerned the same company, ship or place.
            await record_shared_subjects(
                getattr(store, "_redis", None),
                event.type.value if hasattr(event.type, "value") else str(event.type),
                event_domain,
                [event.primary_entity.id if event.primary_entity else None,
                 f"region:{event.region}" if getattr(event, "region", None) else None],
                float(getattr(event, "anomaly_score", 0.0) or 0.0),
            )
            # Only a true event time reaches the burst model: an event without one is not stamped with the poll time.
            event_ts = event.occurred_at.timestamp() if event.occurred_at else time.time()
            hawkes_state = hawkes_correlator.record_event(event_domain, event_ts) if event.occurred_at else {}

            # Generate excitation forecasts if any domain is elevated
            hawkes_forecasts = hawkes_correlator.get_excitation_forecasts(event_ts)
            if hawkes_forecasts:
                # Attach top forecast to the event stream for downstream consumers
                top_forecast = hawkes_forecasts[0]
                logger.info(
                    f"⚡ Hawkes Excitation Forecast: {top_forecast['narrative']}"
                )
                # Publish excitation forecasts as correlation alerts: once per
                # source -> target pair an hour. This fired on every event while
                # the pair stayed elevated -- 5,327 clusters in 30 days -- and
                # 51-59% of headlines, prediction trades and anomalies arrive in
                # collector bursts of ten or more a minute, so most of that
                # "excitation" is two pollers running close together.
                _hk_redis = getattr(getattr(store, "_redis", None), "raw", getattr(store, "_redis", None))
                _hk_new = True
                _hk_key = f"sentinel:hawkes:fired:{top_forecast['source_domain']}:{top_forecast['target_domain']}"
                if top_forecast["excess_multiplier"] >= 2.0 and _hk_redis is not None:
                    try:
                        _hk_new = bool(await _hk_redis.set(_hk_key, "1", nx=True, ex=HAWKES_REFIRE_SEC))
                    except Exception as _exc:
                        swallowed("correlation.hawkes_dedupe", _exc, logger)
                if top_forecast["excess_multiplier"] >= 2.0 and _hk_new:
                    import uuid as _uuid
                    _fc_raw, _fc_conf, _fc_calib = await _calibrated(
                        getattr(store, "_redis", None),
                        _hawkes_confidence(top_forecast["excess_multiplier"]),
                    )
                    forecast_cluster = CorrelationCluster(
                        code_version=code_version.matching_code(),
                        code_settings=correlation_switches.settings_now(),
                        correlation_id=str(_uuid.uuid4()),
                        trace_id=event.trace_id,
                        rule_id="HAWKES_EXCITATION",
                        rule_name="Cross-Domain Hawkes Excitation Forecast",
                        # A domain-level rate forecast names no instrument and
                        # was graded below a headline. It reached INTELLIGENCE
                        # 2,303 times in 30 days on the multiplier alone, and as
                        # ALERT still messaged about a subject nobody can look up
                        # or trade: recorded and published at WATCH (owner,
                        # 5 Dec 2026) until a forecast names an instrument.
                        alert_tier=AlertTier.WATCH,
                        primary_domain=top_forecast["source_domain"],
                        confidence_score=_fc_conf,
                        summary_headline=(
                            f"Hawkes Excitation: {top_forecast['source_domain']} → {top_forecast['target_domain']} "
                            f"({top_forecast['excess_multiplier']:.1f}x above baseline)"
                        ),
                        supporting_headlines=[top_forecast["narrative"]],
                        metrics_summary={
                            **_fc_calib,
                            "source_domain": top_forecast["source_domain"],
                            "target_domain": top_forecast["target_domain"],
                            "excess_multiplier": top_forecast["excess_multiplier"],
                            "branching_ratio": top_forecast["branching_ratio"],
                            "source_excitation_ratio": top_forecast["source_excitation_ratio"],
                            "hawkes_intensities": hawkes_state.get("intensities", {}) if isinstance(hawkes_state, dict) else {},
                            # Spelled the same as every other producer's, so
                            # "how much of this is cross-domain" is one query
                            # rather than three. A self-excitation forecast --
                            # a domain exciting itself -- is a real and useful
                            # thing to publish, but it is not cross-domain, and
                            # the tag below said it was.
                            "domain_count": len({
                                top_forecast["source_domain"], top_forecast["target_domain"]
                            }),
                            "domains": sorted({
                                top_forecast["source_domain"], top_forecast["target_domain"]
                            }),
                        },
                        trigger_event_id=event.event_id,
                        supporting_event_ids=[],
                        # The forecast is about two domains, not the event that
                        # happened to arrive while they were elevated. Naming
                        # that event's entity put an arbitrary stock on the
                        # alert, and the grader then scored the stock.
                        primary_entity_id="HAWKES",
                        primary_entity_name=f"{top_forecast['source_domain']} → {top_forecast['target_domain']}",
                        entity_ids=[],
                        entity_names=[],
                        description=top_forecast["narrative"],
                        tags=(
                            ["hawkes_excitation"]
                            + (["cross_domain"] if top_forecast["source_domain"] != top_forecast["target_domain"] else ["self_excitation"])
                            + [f"src:{top_forecast['source_domain']}", f"tgt:{top_forecast['target_domain']}"]
                        )
                    )
                    forecast_cluster.alert_tier = _tier_supported_by(_fc_conf, forecast_cluster.alert_tier)
                    forecast_cluster.alert_tier = _tier_after_grades(
                        forecast_cluster.rule_name, forecast_cluster.alert_tier,
                        await _retired_rules(getattr(store, "_redis", None)))
                    if await _persist_then_publish(forecast_cluster):
                        corr_fired += 1
                        fired_here += 1
                    elif _hk_redis is not None:
                        try:
                            await _hk_redis.delete(_hk_key)
                        except Exception as _exc:
                            swallowed("correlation.hawkes_release", _exc, logger)

            # 3. Story-level deduplication for news/headline events (§2.3)
            # Check if this is a news/headline event and if it's a duplicate story
            is_news_event = event_domain in ("news", "headline", "narrative")
            skip_soft_correlation = False
            if is_news_event:
                headline_text = event.headline or ""
                summary_text = getattr(event, "summary", "") or ""
                # Off the loop: it refits a text model over the last few hundred headlines.
                # Serialized with a lock because _process_correlation_event runs under asyncio.gather.
                async with _FIRST_STORY_LOCK:
                    novelty = await asyncio.to_thread(first_story_detector.score_novelty, headline_text, summary_text)
                if novelty < 0.30:
                    # This is a continuation of an existing story, not a first story.
                    # Skip soft correlation to avoid duplicate cross-domain hits.
                    skip_soft_correlation = True
                    logger.debug(f"Story dedup: skipping soft correlation for low-novelty event (novelty={novelty:.2f}): {headline_text[:80]}")

            # Routine telemetry is not worth embedding. The enricher already
            # capped these at 0.15 and marked them uninteresting; putting them
            # through the encoder spends ~945ms of CPU asking whether one
            # position fix is semantically like another. Measured, this is about
            # two thirds of the stream.
            if event.anomaly_score is not None and event.anomaly_score <= 0.15:
                skip_soft_correlation = True

            # 4. Soft embedding correlation (with conformal threshold + story dedup)
            #
            # Embedding happens *after* the decision to skip. It used to run
            # first, so a skipped event still paid the full encoder cost and the
            # result was then thrown away -- the most expensive call on the hot
            # path, made unconditionally.
            # The batch pass above will normally have supplied this. The
            # single-event call remains as a fallback for anything it could not
            # encode, so one bad event cannot silently drop the rest.
            if skip_soft_correlation:
                embedding = None
            elif precomputed_embedding is not None:
                embedding = precomputed_embedding
            else:
                embedding = await soft_correlator.embed_event(event)
            if embedding and not skip_soft_correlation:
                await soft_correlator.store(event, embedding)
                # The news model's live score, once its walk-forward has passed
                # (services/correlation/news_model_job.py).
                if getattr(event.type, "value", event.type) == "headline":
                    try:
                        from services.correlation import news_model_job
                        await news_model_job.score_live(getattr(store, "_redis", None), event.headline or "",
                                                        list(event.tags or []), embedding)
                    except Exception as _exc:
                        swallowed("correlation.news_model_live", _exc, logger)

                # While reasoning is saturated no new semantic cluster is made for it. The vector above is still stored, and the news
                # score and calibration still run: they feed other things, and a vector never stored can never be matched later.
                similar_events = []
                if _paused and switches.on(switches.SOFT_BACKPRESSURE):
                    dropped("correlation.semantic_paused_reasoning", "no semantic match sought while reasoning is saturated", logger)
                else:
                    similar_events = await soft_correlator.find_similar(
                        embedding,
                        exclude_domain=event_domain,
                    )

                # Feed same-domain similarity scores into the conformal calibrator
                # to build the null distribution for threshold calibration
                try:
                    same_domain_similar = await soft_correlator.find_similar(
                        embedding,
                        exclude_domain="__none__",  # Don't exclude any domain
                        limit=5,
                        for_calibration=True,
                    )
                    for sd_event in same_domain_similar:
                        # The event was stored just above, so its own vector comes back at similarity 1.0.
                        if switches.on(switches.CALIBRATION_SKIP_SELF) and str(sd_event.get("event_id")) == str(event.event_id):
                            continue
                        if sd_event.get("domain") == event_domain:
                            # A same-domain pair is the negative control: these
                            # events should NOT produce a cross-domain link, so
                            # their similarity is a draw from the null.
                            #
                            # This used to pass the calibrator its own threshold
                            # -- "use threshold as proxy" -- which made the
                            # quantile of the buffer reproduce the threshold
                            # exactly. Measured: 500 observations left it on
                            # 0.6500, its hardcoded default, while get_status()
                            # reported calibrated=True. Fed real scores it moves.
                            _sim = sd_event.get("_similarity")
                            if _sim is not None:
                                soft_correlator._similarity_calibrator.observe_null_score(float(_sim))
                except Exception as _exc:
                    swallowed("correlation._process_correlation_event", _exc)
                
                if similar_events:
                    logger.info(f"🧠 Semantic Match Found for event {event.event_id} -> rule: Cross-Domain Semantic Convergence")
                    
                    # The evidence actually kept. Everything downstream counts
                    # this list rather than `similar_events`, which is up to ten
                    # long: the description read "matched 10 highly similar
                    # cross-domain events" while three were stored and three
                    # were scored, so the alert overstated its own evidence
                    # threefold to anyone who went looking for the other seven.
                    kept = similar_events[:3]
                    supporting_ids = [e.get("event_id") for e in kept if e.get("event_id")]
                    # Says which event it could not describe, rather than
                    # describing it as "Unknown".
                    #
                    # The payload carried no headline, summary or entity_name,
                    # so this rendered f"{type}: Unknown" for every supporting
                    # event -- sampled live, every cluster's evidence read
                    # "flight_dark: Unknown ~~ flight_dark: Unknown ~~
                    # flight_dark: Unknown", and that is what the scenario
                    # generator was handed as the thing to reason about. The
                    # payload now carries all three; this is what remains for a
                    # point written before it did, and naming the event id is
                    # the difference between an unlabelled piece of evidence and
                    # a fabricated one.
                    supp_headlines = [
                        e.get("headline")
                        or e.get("summary")
                        or (
                            f"{e.get('type')}: {e.get('entity_name')}"
                            if e.get("entity_name")
                            else f"{e.get('type')} (event {str(e.get('event_id'))[:8]}, "
                                 f"no description stored)"
                        )
                        for e in kept
                    ]

                    # Distinct subjects, not raw matches. Three headlines about
                    # one vessel are one observation seen three times, and
                    # counting them as three is how a single flight alert came
                    # to corroborate dozens of separate correlations.
                    # Only events that actually name a subject are counted.
                    #
                    # This fell back to `idx` when neither entity_name nor
                    # entity_id was present -- and the Qdrant payload carried
                    # neither, so it fell back every time and `distinct_subjects`
                    # was ALWAYS len(kept), which is capped at 3. Every cluster
                    # reported "across 3 subject(s)" whether it held three
                    # subjects or one, and 1,201 of 1,243 clusters in 24 hours
                    # published the identical confidence 0.7999999999999999 --
                    # 0.35 + 0.15x3, where the 3 was never a measurement.
                    #
                    # An unnamed event is not a distinct subject; it is an event
                    # whose subject is unknown. Counting it as one invents
                    # breadth, which is the term this number feeds.
                    _named_subjects = {
                        str(e.get("entity_name") or e.get("entity_id"))
                        for e in kept
                        if (e.get("entity_name") or e.get("entity_id"))
                    }
                    _unnamed = sum(
                        1 for e in kept
                        if not (e.get("entity_name") or e.get("entity_id"))
                    )
                    distinct_subjects = len(_named_subjects)

                    # The domains actually spanned, measured rather than asserted.
                    #
                    # This path tagged every cluster "cross_domain" and recorded
                    # no domain count at all. Measured across 3,000 published
                    # correlations: 86% carried no `domain_count`, and the 5.3%
                    # that read as cross-domain were the rule path alone -- so
                    # the platform's central claim, that it finds relationships
                    # across domains, was unmeasurable on the path producing most
                    # of the volume, and asserted by a hardcoded tag on all of it.
                    #
                    # `find_similar` excludes the trigger's own domain, but the
                    # matches it returns may all come from one other domain, and
                    # a candidate whose domain Qdrant did not carry is not
                    # evidence of breadth either.
                    semantic_domains = {d for d in (
                        [event_domain] + [e.get("domain") for e in kept]
                    ) if d}
                    semantic_domain_count = len(semantic_domains)
                    
                    e_id = event.primary_entity.id if event.primary_entity else "UNKNOWN"
                    e_name = (event.primary_entity.name or e_id) if event.primary_entity else "UNKNOWN"

                    # Do not build a cluster around something that is not an actor.
                    #
                    # 0x0000...0000 is the burn and mint address: every token
                    # creation and destruction on the chain touches it. Thirty-two
                    # clusters a day were being keyed on it, which groups events
                    # by "a token was minted somewhere" -- the on-chain equivalent
                    # of clustering equities by "the trade cleared". Each one then
                    # consumed a slot on a model server that manages about
                    # forty-five inferences an hour.
                    #
                    # is_null_address is structural, not a watchlist: these are
                    # protocol constants. The enricher already recognises them and
                    # tags the event token_supply_event; the correlation layer was
                    # clustering on them anyway.
                    #
                    # A guard, not a `continue`: this block is inside `if
                    # similar_events:`, not inside a loop, so `continue` was a
                    # compile-time SyntaxError that crash-looped the service.
                    # ast.parse builds an AST without checking loop context and
                    # reported the file clean; compile() is what catches it.
                    # Nor around one subject resembling itself. "Semantic
                    # Resemblance: BTCUSDT across 1 subject(s) in 1 domain(s)"
                    # is BTC's candles worded like BTC's candles: 18,045 of them
                    # in the thirty days to 4 October, 112 scenarios, 1
                    # confirmed against 9 denied -- stories about maritime
                    # security behind an altcoin. A convergence needs two of
                    # something.
                    skip_semantic = (
                        is_null_address(e_id)
                        or e_id in ("UNKNOWN", "")
                        or is_non_company_subject(e_id)
                        or (distinct_subjects < 2 and semantic_domain_count < 2)
                        or await _semantic_rule_deprecated(redis_client)
                    )
                    if skip_semantic:
                        logger.debug(
                            "Skipped semantic cluster on %s: not an actor.", e_id
                        )

                    # Degree in the knowledge graph, looked up by the canonical
                    # identifier rather than by `.upper()`.
                    #
                    # This spelled the lookup `{"id": e_id.upper()}` while the
                    # writers had been corrected to canonical spelling, so it
                    # missed every wallet it was asked about and returned a
                    # degree of zero -- a centrality of exactly 1.0, which is
                    # the value that puts a cluster on the ALERT side of a
                    # boundary that falls between degree 1 and degree 2.
                    #
                    # `graph_node_id` is the same rule the supervisor and the
                    # knowledge-graph engine both write through, so the three
                    # now agree about how an identifier is spelled.
                    centrality_mult = 1.0
                    if not skip_semantic and e_id and e_id != "UNKNOWN":
                        try:
                            from shared.db import get_neo4j
                            import math
                            neo4j_client = await get_neo4j()
                            res = await neo4j_client.query(
                                # Companies carry no Entity label, so no stock ever had a degree (13 Dec 2026). Economic links only:
                                # counting holders and officers would make every listed company "central".
                                "CALL { MATCH (e:Company {name: $id})-[r:" + CENTRAL_LINKS + "]-() RETURN r "
                                "UNION MATCH (e:Entity {id: $id})-[r]-() RETURN r } RETURN count(r) as degree",
                                {"id": graph_node_id(e_id, "Entity")},
                            )
                            if res and res[0].get("degree"):
                                degree = float(res[0]["degree"])
                                centrality_mult = 1.0 + math.log(1.0 + degree)
                        except Exception as cx:
                            logger.debug(f"Centrality lookup fallback for {e_id}: {cx}")

                    effective_score = distinct_subjects * centrality_mult

                    # A resemblance is a lead, never a verdict, and the tier has
                    # to agree with the description a few lines below -- which
                    # already says in as many words that shared wording is not
                    # itself a relationship.
                    #
                    # Three distinct subjects and a centrality of 1.33 cleared
                    # 4.0 and became CRITICAL, so "QQQ appeared in three events"
                    # was filed at the top severity the system has. Measured
                    # live over three hours: 2,711 clusters at the two highest
                    # tiers, every one citing a single entity, against 2,464
                    # from the equity/options rule that cites ten supporting
                    # events and six entities. Each one is a candidate for an
                    # inference slot on a host that affords a few dozen an hour,
                    # so an over-graded rule does not merely mislabel -- it
                    # crowds out the correlations that earned their tier.
                    # Breadth as well as score.
                    #
                    # centrality is 1 + log(1 + degree), so degree 1 gives 1.69
                    # and degree 2 gives 2.10. With three distinct subjects that
                    # is 5.08 against 6.29 -- the INTELLIGENCE boundary falls
                    # exactly between one graph edge and two, and a single edge
                    # written by any producer flips the tier. Degree is a
                    # property of how much has been written about an entity, not
                    # of how strong this particular resemblance is.
                    #
                    # A cluster confined to one domain is not intelligence
                    # whatever its centrality: it is several sources wording the
                    # same story alike, which is what the ALERT tier is for. The
                    # score still has to clear the bar; it is no longer the only
                    # thing that has to.
                    tier = (
                        AlertTier.INTELLIGENCE
                        if effective_score >= SEMANTIC_INTELLIGENCE_SCORE
                        and semantic_domain_count > 1
                        else AlertTier.ALERT
                    )
                    # Graded uninformative: capped like every other producer (the one path that skipped it).
                    tier = _tier_after_grades(
                        "Cross-Domain Semantic Convergence", tier,
                        await _retired_rules(getattr(store, "_redis", None)))

                    # The busiest publisher in the file, scored the same way as
                    # every other one.
                    #
                    # This read `(0.35 + 0.15 * distinct_subjects) *
                    # corroboration`, capped at 0.95 and never rounded. It had
                    # no breadth term, no independence term and no cross-domain
                    # term -- and because `kept` is capped at three, almost
                    # every cluster landed on distinct_subjects=3 and published
                    # the literal 0.7999999999999999. Measured: 1,201 of 1,243
                    # semantic clusters in 24 hours carried that one value,
                    # which is the exact float `_rule_confidence` was written to
                    # eliminate. The repair landed on the rule path, which fired
                    # 39 times in 14 days against this path's 72,000.
                    #
                    # Calling _rule_confidence means one definition of what a
                    # correlation's confidence is, discounted because a
                    # resemblance is not a rule match.
                    _sem_raw, _sem_conf, _sem_calib = await _calibrated(
                        getattr(store, "_redis", None),
                        round(
                            _rule_confidence(event, kept, semantic_domains)
                            * SEMANTIC_CONF_FACTOR,
                            4,
                        ),
                    )
                    tier = _tier_supported_by(_sem_conf, tier)

                    cluster = None if skip_semantic else CorrelationCluster(
                        code_version=code_version.matching_code(),
                        code_settings=correlation_switches.settings_now(),
                        trace_id=event.trace_id,
                        rule_id="SEMANTIC_001",
                        rule_name="Cross-Domain Semantic Convergence",
                        alert_tier=tier,
                        primary_domain=resolve_event_domain(event),
                        # Weighted by how well the underlying claim is supported.
                        # A cross-domain convergence resting on a single-sourced
                        # report is a lead; the same convergence corroborated by
                        # several independent outlets is a finding, and reporting
                        # both at one confidence tells an analyst nothing about
                        # which is which.
                        # 0.35 + 0.15 per distinct subject, capped below 1.0.
                        #
                        # This read 0.70 + 0.1 * len(supporting_ids), and
                        # supporting_ids is capped at three -- so every semantic
                        # correlation that fired at all scored exactly 1.00 and
                        # the field ranked nothing. The floor of 0.70 was doing
                        # the same work as the ceiling: a match on one templated
                        # headline was already "highly confident" before any
                        # evidence was counted.
                        #
                        # The cap stays under 1.0 deliberately. This is an
                        # embedding's opinion that two sentences resemble each
                        # other; it should never present as certainty.
                        confidence_score=_sem_conf,
                        summary_headline=(
                            f"Semantic Resemblance: {e_name} across "
                            f"{distinct_subjects} subject(s) in "
                            f"{semantic_domain_count} domain(s)"
                        ),
                        supporting_headlines=supp_headlines,
                        metrics_summary={
                            **_sem_calib,
                            "supporting_event_count": len(supporting_ids),
                            # What backed the trigger's own score. Read by the
                            # reasoning budget's ranking, which until now could
                            # not tell a measurement from a warm-up.
                            "evidence_coverage": evidence_coverage(event),
                            "distinct_subjects": distinct_subjects,
                            # How many supporting events could not name their
                            # subject, so a reader can tell a narrow cluster
                            # from one assembled out of unlabelled points.
                            "unnamed_subjects": _unnamed,
                            "candidates_considered": len(similar_events),
                            "centrality_multiplier": round(centrality_mult, 2),
                            "effective_score": round(effective_score, 2),
                            # Named as the rule path names them, so one query
                            # answers "how much of this is genuinely
                            # cross-domain" across every producer.
                            "domain_count": semantic_domain_count,
                            "domains": sorted(semantic_domains),
                        },
                        trigger_event_id=event.event_id,
                        supporting_event_ids=supporting_ids,
                        primary_entity_id=e_id,
                        primary_entity_name=e_name,
                        entity_ids=[e_id],
                        entity_names=[e_name],
                        # The description is the field a person actually reads
                        # back out of the correlations table, so it states what
                        # was kept and what was merely considered. It claimed
                        # "matched 10 highly similar cross-domain events" while
                        # three were stored and three were scored -- an alert
                        # overstating its own evidence to the one reader in a
                        # position to check it.
                        #
                        # "Resembles" and not "converges": this is a sentence
                        # encoder reporting that two headlines are worded alike.
                        # A vessel and an aircraft that both name the Strait of
                        # Malacca score highly here and have nothing to do with
                        # each other, so the wording says what was measured
                        # rather than what it might mean.
                        description=(
                            f"Embedding resemblance: '{e_name}' matches "
                            f"{len(supporting_ids)} retained event(s) across "
                            f"{distinct_subjects} distinct subject(s), from "
                            f"{len(similar_events)} candidate(s) considered "
                            f"(centrality {centrality_mult:.2f}x). Textual similarity "
                            f"only -- shared wording or a shared place name is not "
                            f"itself a relationship."
                        ),
                        # "cross_domain" was in this list unconditionally, so a
                        # resemblance between two crypto headlines was filed
                        # under the tag an analyst filters on to find exactly
                        # what this platform is for. It is applied now only when
                        # the cluster actually spans more than one domain.
                        tags=(
                            ["semantic_match", "ai_cluster"]
                            + (["cross_domain"] if semantic_domain_count > 1 else ["single_domain"])
                            + [f"domain:{d}" for d in sorted(semantic_domains)]
                            + [f"entity:{e_name}", f"trigger_anomaly_{event.anomaly_score:.2f}", f"centrality_{centrality_mult:.2f}"]
                            + exposure_tags(event.tags, *(h.get("tags") for h in kept if isinstance(h, dict)))
                        )
                    )
                    
                    # The whole publish, or none of it. Guarding only the save
                    # would leave the send dereferencing a None cluster.
                    if cluster is not None:
                        if await _persist_then_publish(cluster):
                            corr_fired += 1
                            fired_here += 1

            if fired_here > 0:
                logger.info(
                    f"🔥 Event {event.event_id} generated {fired_here} correlation clusters."
                )

        except Exception as e:
            import traceback
            logger.error(f"Failed to process correlation for event {event.event_id}: {e}\n{traceback.format_exc()}")
            # The batch is committed after this returns, so the event is not redelivered: count it (it was lost uncounted).
            swallowed("correlation.event", e, logger, detail=str(event.event_id))
            # Review F4 (owner "execute", 21 Nov 2026): and parked in the DLQ, so the event can be replayed once the cause is fixed instead of being lost.
            try:
                await producer.send(Topics.DLQ, data={"topic": Topics.ENRICHED_EVENTS, "error": f"{type(e).__name__}: {str(e)[:300]}",
                                                      "raw": encode_dlq_payload(event.model_dump(mode="json"))})
            except Exception as dlq_err:
                swallowed("correlation.event_dlq", dlq_err, logger, detail=str(event.event_id))
            return

    # Background task: periodic Hawkes MLE refit
    async def _hawkes_refit_loop():
        """Periodically refit Hawkes parameters from historical event data."""
        await asyncio.sleep(60)  # Wait for initial data accumulation
        while True:
            try:
                result = await hawkes_correlator.maybe_refit()
                if result:
                    logger.info(
                        f"🔬 Hawkes refit complete: "
                        f"spectral_radius={result.get('spectral_radius', '?')}, "
                        f"non-zero branching pairs={len(result.get('branching_ratios', {}))}"
                    )

                    # What the model actually learned, not just that it ran.
                    #
                    # get_branching_ratio_matrix() and get_fit_summary() were
                    # built and never called, which is why "has the Hawkes model
                    # learned anything?" stayed unanswerable: the refit logged a
                    # count of pairs and a spectral radius, and the parameters
                    # themselves were reachable only from a Python shell inside
                    # the container. The strongest excitations are the whole
                    # point of fitting it.
                    matrix = hawkes_correlator.get_branching_ratio_matrix()
                    if matrix:
                        strongest = sorted(matrix.items(), key=lambda kv: -abs(kv[1]))[:5]
                        logger.info(
                            "🔬 Strongest cross-type excitations: %s",
                            ", ".join(f"{pair}={ratio:.4f}" for pair, ratio in strongest),
                        )
                    else:
                        logger.info(
                            "🔬 Hawkes refit produced no non-zero branching ratios: "
                            "no event type currently excites another above the fit's floor."
                        )
                else:
                    logger.debug("Hawkes refit skipped this cycle; not enough new history to refit.")
            except Exception as e:
                logger.error(f"Hawkes refit loop error: {e}")
            await asyncio.sleep(hawkes_correlator.REFIT_INTERVAL)

    # Discovered edges were registered for survival tracking and never looked at
    # again -- evaluate() and due_for_retest() had no callers. Registering an
    # edge is only worth doing if something later asks whether it held.
    async def _edge_retest_loop():
        await asyncio.sleep(600)
        while True:
            try:
                await discovery_engine.retest_due_edges()
            except Exception as e:
                logger.error(f"Edge retest loop error: {e}")
            await asyncio.sleep(3600)

    # Background task: Periodic Statistical Correlation & Granger Discovery (§4.1, §4.2)
    async def _statistical_discovery_loop():
        await asyncio.sleep(30)
        while True:
            try:
                discoveries = await discovery_engine.discover_pairwise_correlations()
                if discoveries:
                    logger.info(f"📊 Statistical Discovery Job completed: evaluated {len(discoveries)} candidate pairs.")
            except Exception as e:
                logger.error(f"Statistical discovery loop error: {e}")
            await asyncio.sleep(300)

    # Background task: the partial-correlation network, hourly.
    async def _partial_network_loop():
        await asyncio.sleep(120)
        while True:
            try:
                res = await discovery_engine.discover_partial_network()
                logger.info("Partial network job: %s", res)
            except Exception as e:
                logger.error(f"Partial network loop error: {e}")
            await asyncio.sleep(3600)

    # Background task: Peer derivation, so contagion has an edge to travel along
    async def _peer_graph_loop():
        """Derives PEER_OF from realised co-movement and publishes the proposals.

        Runs on the same series the discovery engine already fetches, and
        deliberately after it: the discovery engine answers "is there any
        relationship here", this answers the narrower "would a shock to one
        plausibly reach the other", which is the question an earnings surprise
        actually poses.

        Hourly. Peers are a property of how two issuers behave over weeks, not
        minutes, and re-deriving them every five would mostly re-publish the
        same edges while spending the collector's rate limit.
        """
        await asyncio.sleep(120)
        while True:
            try:
                tickers = await discovery_engine.build_candidate_pairs()
                names = sorted({t for pair in (tickers or []) for t in pair})

                # With the time of each bar: names miss different bars, and only bars both have can be compared.
                series, bar_times = {}, {}
                for name in names[:PEER_MAX_TICKERS]:
                    if name.startswith("MACRO:"):
                        continue                              # release surprises, not prices
                    bars = [(t, close) for t, close in await discovery_engine.fetch_timed_series(name, limit=PEER_SERIES_BARS)
                            if t is not None and not market_session.instrument_closed_at(name, t)]
                    if len(bars) > peer_graph.MIN_OVERLAP_BARS:
                        bar_times[name] = [t for t, _ in bars]
                        series[name] = [close for _, close in bars]

                # Structure corroborates a measured correlation; it never
                # creates one. Two names that co-move *and* share an index are a
                # better contagion path than two that merely co-move, and until
                # the daily refresh was wired every peer edge carried only the
                # realised half of its evidence.
                reference = {}
                for name in series:
                    try:
                        ref = await get_reference_data(redis_client, name)
                        if ref:
                            reference[name] = ref
                    except Exception as _exc:
                        # Absent reference data is the designed-for case, not an
                        # error: derive_peers works without it.
                        swallowed("correlation._peer_graph_loop", _exc)

                if len(series) < 2:
                    logger.info(
                        "Peer derivation skipped: %s ticker(s) carry a usable window. "
                        "A peer needs both legs measured over the same bars.",
                        len(series),
                    )
                else:
                    edges = await asyncio.to_thread(peer_graph.derive_peers, series, reference, bar_times)       # every pair of tickers
                    for edge in edges:
                        await producer.send(
                            Topics.ONTOLOGY_PROPOSALS,
                            edge.as_proposal(),
                            key=edge.source,
                        )
                    if edges:
                        s_links = peer_graph.shock_links(edges)
                        try:
                            await redis_client.raw.set(
                                "sentinel:peer_graph:shock_links",
                                json.dumps({"count": len(s_links), "edges": len(edges)}),
                                ex=7200,
                            )
                        except Exception as _exc:
                            swallowed("correlation._peer_graph_loop.shock_links", _exc)
                        logger.info(
                            "🔗 Peer graph: %s edge(s) published (%s inverse, %s shock links) from %s tickers.",
                            len(edges), sum(1 for e in edges if e.is_inverse), len(s_links), len(series),
                        )
            except Exception as e:
                logger.error(f"Peer graph loop error: {e}")
            await asyncio.sleep(3600)

    # Background task: Periodic Intra-TradFi Sector Hawkes Contagion (§4.3)
    async def _sector_hawkes_loop():
        await asyncio.sleep(60)
        while True:
            try:
                res = await discovery_engine.discover_sector_hawkes_contagion()
                excitations = res.get("significant_excitations", [])
                summary = res.get("excitation_summary") or {}
                if summary:
                    try:
                        await redis_client.raw.set(
                            HAWKES_SECTOR_SUMMARY_KEY,
                            json.dumps(summary),
                            ex=7200,
                        )
                    except Exception as _exc:
                        swallowed("correlation._sector_hawkes_loop.summary", _exc)
                if excitations:
                    logger.info(f"⚡ Intra-TradFi Sector Hawkes Job: discovered {len(excitations)} significant sector excitations.")
                else:
                    # A quiet engine and a dead one look identical without this.
                    # Both of these loops ran for the life of the container
                    # without emitting a line, which is exactly what a loop that
                    # was never scheduled looks like -- and telling them apart
                    # required reading the source to find the startup delay.
                    logger.debug("Sector Hawkes job ran; no significant excitations this cycle.")
            except Exception as e:
                logger.error(f"Sector Hawkes loop error: {e}")
            await asyncio.sleep(600)

    # Background task: Periodic Threshold Calibration (§4.4)
    async def _threshold_calibration_loop():
        await asyncio.sleep(15)
        while True:
            try:
                calibrated = await discovery_engine.run_threshold_calibration()
                if calibrated:
                    logger.info(f"🎯 Scheduled Threshold Calibration complete: min_corr={calibrated.get('min_correlation_coef')}")
                else:
                    logger.debug("Threshold calibration ran; not enough outcomes to recalibrate this cycle.")
            except Exception as e:
                logger.error(f"Threshold calibration loop error: {e}")
            await asyncio.sleep(1800)

    # Background task: propose rule candidates from uncovered co-occurrences.
    # Pass counter, so a quiet loop is audible without being noisy.
    _candidate_passes = [0]

    async def _rule_candidate_loop():
        # Past the startup burst, so the first pass reads a window that
        # describes the platform running rather than the platform starting.
        await asyncio.sleep(300)
        while True:
            try:
                rules = list(_dynamic_rules_cache.values()) + list(SHIPPED_RULES or [])
                candidates = await rule_candidates(redis_client, rules)
                if candidates:
                    for candidate in candidates:
                        await producer.send(
                            Topics.RULE_CANDIDATES,
                            {
                                "type": "rule_candidate",
                                **candidate,
                                "detected_at": datetime.now(timezone.utc).isoformat(),
                            },
                            key=candidate["pair_key"],
                        )
                    await mark_proposed(
                        redis_client, [c["pair_key"] for c in candidates]
                    )
                    logger.info(
                        "🧩 Proposed %d rule candidate(s) the rule set does not "
                        "cover: %s",
                        len(candidates),
                        ", ".join(
                            f"{c['event_type_a']}+{c['event_type_b']}"
                            f"({c['times_seen']}x)" for c in candidates
                        ),
                    )
                else:
                    # A quiet pass and a dead loop look identical without this
                    # -- and they still did, because DEBUG is not emitted by
                    # this deployment. The line existed to draw exactly this
                    # distinction and was written at a level nobody reads.
                    #
                    # Measured 2026-09-20: agents.rules.candidates holds 24
                    # messages for the platform's entire life, and there was no
                    # way to tell from the logs whether the loop was running and
                    # finding nothing or had stopped. The rule synthesiser is
                    # the platform's learning loop and this topic is what the
                    # main.py comment calls "the signal that makes this agent
                    # able to learn anything".
                    #
                    # First pass and then every tenth, so a healthy quiet loop
                    # is audible without a line every thirty minutes forever.
                    _candidate_passes[0] += 1
                    if _candidate_passes[0] == 1 or _candidate_passes[0] % 10 == 0:
                        logger.info(
                            "Rule candidate pass #%s ran; no uncovered pair has "
                            "reached the threshold. %s rule(s) in the cache.",
                            _candidate_passes[0], len(rules),
                        )
            except Exception as e:
                logger.error(f"Rule candidate loop error: {e}")
            await asyncio.sleep(1800)

    # Background task: drop vector points whose event has aged out.
    #
    # Daily, and offset past startup so a restart loop cannot turn this into a
    # delete storm. Nothing has ever pruned this index -- 596,154 points against
    # a table that keeps ninety days -- so the first pass removes a backlog and
    # every pass after it removes a day.
    async def _vector_retention_loop():
        await asyncio.sleep(900)
        while True:
            try:
                await soft_correlator.prune_expired_vectors()
            except Exception as e:
                logger.error(f"Vector retention loop error: {e}")
            await asyncio.sleep(86400)

    async def _failed_correlation_loop() -> None:
        while True:
            await asyncio.sleep(600)
            try:
                done = await store.replay_failed_correlations()
                if any(done.values()):
                    logger.info("Parked correlations replayed to the database: %s", done)
            except Exception as exc:
                swallowed("correlation.failed_replay_loop", exc, logger)

    safe_create_task(_failed_correlation_loop())
    safe_create_task(_vector_retention_loop())
    from services.correlation import news_model_job
    safe_create_task(news_model_job.run_forever(soft_correlator, redis_client))
    # FinBERT tone for the stock news feed (services/correlation/stock_news_scorer.py).
    from services.correlation.stock_news_scorer import StockNewsScorer

    def _embed_headlines(texts):
        # The soft correlator's sentence model, once it has loaded.
        model = getattr(soft_correlator, "_model", None)
        if model is None:
            return None
        lock = getattr(soft_correlator, "_encode_lock", None)
        if lock is not None:
            with lock:
                return model.encode(texts, normalize_embeddings=True, show_progress_bar=False)
        return model.encode(texts, normalize_embeddings=True, show_progress_bar=False)

    async def _alpaca_news_to_rules(events):
        # Into the rule window and through the rules, like a consumed event (E1, reports/Everyday coverage
        # pre-registration - 16 Dec.md). Off with ALPACA_NEWS_RULES=0.
        await asyncio.gather(*[store.add_event(e) for e in events], return_exceptions=True)
        for e in events:
            await _process_correlation_event(e)

    safe_create_task(StockNewsScorer(embed=_embed_headlines,
                                     on_live=_alpaca_news_to_rules if switches.on("ALPACA_NEWS_RULES") else None).run_forever(), name="stock-news-scorer")
    safe_create_task(_rule_candidate_loop())
    safe_create_task(_hawkes_refit_loop())
    safe_create_task(_statistical_discovery_loop())
    safe_create_task(_partial_network_loop())
    safe_create_task(_edge_retest_loop())
    safe_create_task(_sector_hawkes_loop())
    safe_create_task(_peer_graph_loop())
    from services.correlation.placebo_job import PlaceboJob
    safe_create_task(PlaceboJob(db_client, evaluate_dynamic_rules, _rules_in_use,
                                 MAX_EVENT_AGE_SEC).run(), name="rule-placebo")
    global _rarity_job
    _rarity_job = RarityJob(db_client, evaluate_dynamic_rules, _rules_in_use, MAX_EVENT_AGE_SEC)
    safe_create_task(_rarity_job.run(), name="rule-rarity")
    safe_create_task(_threshold_calibration_loop())
    # Baskets that move far outside their habit, tied to the news behind them, and linked context on every alert (theme_watch.py, owner 5 Dec 2026).
    # THEME_WATCH=0 turns it off.
    if os.getenv("THEME_WATCH", "1").strip() != "0":
        safe_create_task(theme_watch.run(), name="theme-watch")
    if switches.set_on(switches.BREAKING_NEWS):
        safe_create_task(BreakingWatch(db_client, store.save_correlation, _send_stored, _stream_live_correlation).run(), name="breaking-watch")
    if switches.set_on(switches.HEADLINE_RULES_REPAIRED):
        safe_create_task(CompanyNewsWatch(db_client, redis_client.raw, _persist_then_publish, _send_stored, store.save_correlation,
                                          _stream_live_correlation).run(), name="company-news-watch")
    # Container sizes go to the log every quarter hour, to find what grows (memory reached 95% of the limit on 3 Dec 2026).
    run_recorder.watch(lambda: {
        "main": sys.modules[__name__], "story_seen": _story_correlation_seen, "store": store, "soft": soft_correlator,
        "hawkes": hawkes_correlator, "cascade": cascade_engine, "first_story": first_story_detector, "discovery": discovery_engine,
    })

    try:
        while True:
            # Partitions of this poll whose messages still have to be read again if the pass stops here.
            unfinished: Dict[Any, Any] = {}
            try:
                batches = await consumer.get_batch(timeout_ms=1000)
                
                if not batches:
                    continue

                unfinished = dict(batches)
                for tp, messages in batches.items():
                    total_received += len(messages)
                    if total_received - last_logged_received >= 500:
                        logger.debug(f"Received batch of {len(messages)} events to correlate on partition {tp.topic}:{tp.partition}")
                        last_logged_received = total_received
                    
                    all_events = []
                    tp_ok = True
                    
                    for message in messages:
                        try:
                            raw_data = json.loads(message.value.decode('utf-8'))
                            event = NormalizedEvent(**raw_data)
                            # Context-only readings stop here: no window, vector, cascade or rule sees them.
                            if event.type.value in CONTEXT_ONLY_TYPES:
                                continue
                            event = _as_known(event)
                            all_events.append(event)

                        except Exception as e:
                            errors += 1
                            # Counted and collapsed, not shouted once per event.
                            #
                            # A model change deployed to the producer and not to
                            # this consumer made every enriched event fail
                            # validation here. That is the right outcome -- the
                            # event genuinely did not match the schema -- but it
                            # logged one full pydantic report per event: 3,652
                            # failures and 21,022 log lines in twenty minutes,
                            # roughly three a second, each one a paragraph. The
                            # signal was there and buried in its own volume.
                            #
                            # `dropped` counts every occurrence, logs the first,
                            # then powers of ten, then once an interval -- so a
                            # sustained schema break is one loud line and a
                            # rising number rather than a wall.
                            dropped(
                                "correlation.event_parse",
                                "an enriched event did not parse; sent to the DLQ",
                                logger,
                                detail=f"{type(e).__name__}: {str(e)[:200]}",
                                variant=type(e).__name__,
                            )
                            try:
                                await park(producer, Topics.DLQ, {"topic": Topics.ENRICHED_EVENTS, "error": str(e), "raw": encode_dlq_payload(message.value)})
                            except Exception as dlq_err:
                                tp_ok = False
                                swallowed("correlation.parse_dlq", dlq_err, logger)

                    if not tp_ok:           # an unreadable event is parked nowhere yet: read the partition again before any work is spent on it
                        break
                    
                    # Stale events are dropped here, before any work is spent
                    # on them.
                    #
                    # The guard inside _process_correlation_event was too late:
                    # store.add_event and the batch encoder both run before
                    # dispatch, so a backlog still paid for the event store and
                    # the sentence encoder -- the two most expensive things in
                    # this loop -- and only then discovered the event was a day
                    # old. Filtering at the top took the drain rate from ~12/s
                    # to parse speed.
                    #
                    # It also keeps the windowed rules honest: feeding
                    # yesterday's events into a one-hour sliding window is what
                    # makes a backlog look like a burst.
                    # Without the switch the batch is merged first, as it always was: a stale event that scored highest took a fresh one of
                    # its stock and type out with it.
                    rules_by_label = correlation_switches.on(correlation_switches.SEPARATE_LABELS)
                    representative_events = {} if rules_by_label else batch.merge(all_events)
                    fresh_events = [e for e in all_events if not _is_stale(e, count=True)]
                    stale_count = len(all_events) - len(fresh_events)
                    if stale_count:
                        stale_dropped += stale_count
                        if stale_dropped - last_logged_stale >= 5000:
                            logger.warning(
                                "Skipped %s events older than %ss while catching up; "
                                "correlating a backlog would describe state that has "
                                "already changed.",
                                stale_dropped, MAX_EVENT_AGE_SEC,
                            )
                            last_logged_stale = stale_dropped

                    all_events = fresh_events
                    representative_events = batch.merge(all_events) if rules_by_label else {
                        k: v for k, v in representative_events.items() if not _is_stale(v)
                    }
                    rule_events = batch.by_labels(all_events, _trigger_labels()) if rules_by_label else {}

                    if all_events:
                        try:
                            await asyncio.gather(*[store.add_event(e) for e in all_events], return_exceptions=True)

                            # Encode the batch inside the paused-partition heartbeat block
                            # so long MPNet inference never exceeds max.poll.interval.ms.
                            to_embed = [
                                e for e in representative_events.values()
                                if e.anomaly_score is None or e.anomaly_score > 0.15
                            ]

                            # Run embedding + processing in a background task
                            async def _run_tasks():
                                precomputed = await soft_correlator.embed_events(to_embed) if to_embed else {}
                                tasks = [
                                    _process_correlation_event(e, precomputed.get(str(e.event_id)), rule_events.get(k))
                                    for k, e in representative_events.items()
                                ]
                                await asyncio.gather(*tasks, return_exceptions=True)

                            # Partitions stay paused and the consumer keeps polling until the work is done. The batch is in the window
                            # already, so one read of it answers every clause.
                            with store.one_window():
                                await consumer.poll_while(safe_create_task(_run_tasks()))

                            processed += len(all_events)
                            if processed % 100 < len(all_events):
                                logger.info(f"Heartbeat | Processed {processed} events | Total correlations: {corr_fired}")
                        except Exception as part_err:
                            tp_ok = False
                            swallowed("correlation.partition_batch", part_err, logger, detail=str(tp))

                    if not tp_ok:
                        break
                    # Done before the commit: a refused commit (a rebalance) is not a reason to correlate the events again.
                    unfinished.pop(tp, None)
                    if messages:
                        await consumer.commit({tp: messages[-1].offset + 1})

                if unfinished:
                    # The failed partition and every later one of this poll: the consumer has read past them all.
                    consumer.rewind(unfinished)
                    await asyncio.sleep(5)

            except Exception as outer_err:
                logger.error(f"Kafka consumer network/batch error. Backing off. {outer_err}")
                swallowed("correlation.consumer_loop", outer_err, logger)
                consumer.rewind(unfinished)
                await asyncio.sleep(5)
                
    except asyncio.CancelledError:
        logger.info("Shutting down correlation engine...")
    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        hb_task.cancel()
        await producer.close()
        await consumer.close()
        await session.close()
        logger.info(f"Final — processed: {processed}  correlations: {corr_fired}  errors: {errors}")


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    from shared.utils.shutdown import run_service
    run_service(run_recorder.recorded("correlation", main(), get_redis))