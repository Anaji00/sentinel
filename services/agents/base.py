import asyncio
import json
import logging
import os
import re
import time
import uuid

from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, FrozenSet, List, Optional, Tuple, Type

import aiohttp
from pydantic import BaseModel, Field, field_validator

from shared.kafka import Topics
from shared.utils.regime import current_regime as shared_current_regime
# Moved to prediction_scoring.py. Imported back so every existing
# `from services.agents.base import AgentPrediction` still resolves.
from services.agents.prediction_scoring import (  # noqa: F401 -- re-exported: callers import these from base
    CURRENT_ANSWERED_BY,
    DIRECTION_DOWN,
    DIRECTION_FLAT,
    DIRECTION_UP,
    MIN_CONSENSUS_WEIGHT,
    UNPROVEN_BRIER,
    _as_probability_value,
    PREDICTION_RESOLUTION_BUFFER_SEC,
    AgentPrediction,
    AgentScorecard,
    PredictionScoringMixin,
    _QuoteCacheMiss,
    _is_resolvable,
    canonical_direction,
    calibrated_conviction,
    consensus_weight_for,
)
from shared.utils.quiet_failures import dropped, noted, swallowed, heartbeat_line as quiet_heartbeat_line  # noqa: F401 -- kept importable from here
from shared.utils.metrics import MetricsCollector
from shared.utils.freshness import is_stale
from shared.utils.live_feed import agent_narrative
from shared.utils.inference_budget import (
    DEFAULT_COOLDOWN_SEC,
    InferenceBudget,
    InferenceShed,
    hosted_gate_fix_enabled,
)
from shared.utils.llm_policy import agent_pool, briefs_per_hour, llm_disabled_for, local_model_on
from shared.utils.llm_rotation import plan_for
from shared.utils import hosted_llm, switches

# Ceiling on detached dispatches. Most finish in milliseconds; only the few
# the inference budget admits run long, so this is rarely approached. It
# exists so a slow model cannot convert backlog into unbounded memory.
MAX_INFLIGHT_DISPATCHES = 64

# How often an agent checks whether it can run its best held candidate.
#
# A slot opens every couple of minutes on this host, so this is generous
# rather than tight: the cost of checking is one Redis EXISTS, and the cost
# of checking too eagerly is putting this loop back on the hot path the
# buffer exists to keep it off.
CANDIDATE_DRAIN_INTERVAL_SEC = float(os.getenv("AGENT_CANDIDATE_DRAIN_SEC", "5"))

# How far a candidate is lifted when another agent has already put its subject
# in focus. Anomaly scores sit in [0, 1], so a lift of 1.0 ranks every such
# candidate above every unfocused one in its domain while keeping their order
# among themselves. Domain fairness still applies across domains.
FOCUS_CANDIDATE_LIFT = 1.0
# How long an agent reuses its read of the focus set. Candidates are offered
# hundreds of times a minute; the set changes a few times an hour.
FOCUS_CACHE_SEC = 30.0


def _message_subject(message: Dict[str, Any]) -> str:
    """The instrument or entity a message is about, upper-cased, or ""."""
    pe = message.get("primary_entity")
    pe_id = ""
    if isinstance(pe, dict):
        pe_id = pe.get("id") or pe.get("name") or ""
    elif isinstance(pe, str):
        pe_id = pe
    fd = message.get("financial_data")
    fd_ticker = fd.get("ticker") if isinstance(fd, dict) else ""
    raw = message.get("ticker") or message.get("primary_entity_id") or pe_id or fd_ticker or ""
    return str(raw).strip().upper() if isinstance(raw, (str, int)) else ""


def _message_score(message: Dict[str, Any]) -> Optional[float]:
    """How important this message claims to be, for inference admission.

    Read from whatever the producer supplied. None when nothing usable is
    present, which the budget treats as "cannot rank, do not refuse" -- a
    caller that does not score its work must not be silently starved by a
    selection rule it never participated in.
    """
    for key in ("anomaly_score", "confidence_score", "severity", "conviction"):
        value = message.get(key)
        if value is None:
            continue
        try:
            score = float(value)
        except (TypeError, ValueError):
            continue
        # severity is authored on a 1-5 scale; the rest are already 0-1.
        return max(0.0, min(1.0, score / 5.0 if key == "severity" else score))
    trigger = message.get("trigger")
    if isinstance(trigger, dict):
        return _message_score(trigger)
    return None


def _message_domain(message: Dict[str, Any]) -> str:
    """Best-effort domain for a message, for inference prioritisation.

    Messages reach the swarm as correlations, briefs, scenarios and raw events,
    and each names its domain differently. Guessing wrong only changes how long
    a slot is held, never whether the work is correct, so this reads whatever is
    present rather than demanding one shape.
    """
    for key in ("primary_domain", "domain", "source_domain"):
        value = message.get(key)
        if value:
            return str(value)
    # Event types encode the domain in their prefix: "headline", "equity_block",
    # "vessel_position", "flight_anomaly".
    event_type = message.get("type") or message.get("event_type")
    if event_type:
        return str(event_type)
    source = message.get("source")
    return str(source) if source else ""

from shared.utils.tasks import safe_create_task
from services.agents.gate_log import GateLog
from shared.utils.gate_log import row as gate_row
from shared.utils.inference_budget import random_admit_share
from shared.utils.figure_check import check_answer
from shared.utils.llm_output_checks import output_problems
from shared.utils.dlq_payload import encode_dlq_payload
from shared.utils.candidate_buffer import (
    DEFERRED_KEY,
    CandidateBuffer,
    strip_deferred,  # noqa: F401 -- kept importable from here
)
from shared.utils.focus import focus_offers, offer_focus, prioritise  # noqa: F401 -- kept importable from here
from shared.utils.quote_cache import quote_key  # noqa: F401 -- kept importable from here
# The same set the correlation layer refuses to treat as corroboration. One
# definition of "this is a position report, not a claim", used by both.
from shared.models.events import CONTEXT_ONLY_TYPES, POSITION_TELEMETRY_TYPES as ROUTINE_TELEMETRY_TYPES
from shared.utils.heartbeat import stall_seconds, touch_heartbeat
from shared.utils.text import clip
from shared.utils.untrusted_text import quote_untrusted_block, sanitize_untrusted  # noqa: F401 -- kept importable from here
from shared.utils.ollama import (
    DEFAULT_MODEL, LARGE_MODEL_MAX_TOKENS, answer_budget,
    OllamaClient, SchemaViolationError, InferenceError,
    OLLAMA_MODEL, OLLAMA_FALLBACK_MODEL, OLLAMA_URL, before_local_inference, last_answered_by  # noqa: F401 -- kept importable from here
)

# How long a subject stays "already considered", by how fast the subject moves.
#
# Five different windows were in use -- 600s in the stock correlation agent,
# 1800s in the quant engine and the volatility surface, 3600s in the rates
# engine and the knowledge graph -- and three were bare literals with nothing
# stating why one subject deserves ten minutes and another an hour. They may all
# have been right; there was no way to tell, and no way to change one without
# guessing at what it was for.
#
# Named by what they are about rather than by their duration, so a future change
# is an argument about the subject rather than about a number:
#
#   FAST    a price or a correlation, which can genuinely be new within minutes
#   MEDIUM  a position or a surface, which re-derives on a slower cadence
#   SLOW    a regime or an ontology, where a second look inside the hour is
#           almost always the same look
DEDUP_WINDOW_FAST_SEC = 600
DEDUP_WINDOW_MEDIUM_SEC = 1800
DEDUP_WINDOW_SLOW_SEC = 3600

# Task Queue Keys
TASK_QUEUE_HIGH   = "sentinel:tasks:high"
TASK_QUEUE_NORMAL = "sentinel:tasks:normal"
TASK_QUEUE_LOW    = "sentinel:tasks:low"

# Heartbeat interval in seconds for agent health reporting
HEARTBEAT_INTERVAL = 60

# How long an agent's state digest outlives its last refresh.
#
# Must exceed AGENT_DIGEST_STALE_AFTER_SEC, or a digest expires before it can be
# seen to be stale. Both live here so the pair cannot drift apart again.
AGENT_DIGEST_STALE_AFTER_SEC = 300
AGENT_DIGEST_TTL_SEC = AGENT_DIGEST_STALE_AFTER_SEC * 3

# ── STRUCTURED AGENT COMMUNICATION PROTOCOL ──────────────────────────────────

# One direction vocabulary, for the three readers that each had their own.
#
# `expected_direction` was gated on ("up", "down") by the prediction recorder,
# understood as up/bullish/long and down/bearish/short by the Subjective Logic
# mapper, and as sixteen words by the resolver. The macro engine publishes
# "bearish": consensus fused it as a directional opinion and moved the swarm's
# view on it, the recorder did not match it, so it was never stored, never
# scored, and never fed the base rate or the scorecard that decides how heavily
# its own author counts. It influenced the fusion and was exempt from being
# graded by it. The quant engine publishes "uncertain", which no reader knew
# and which the field's own comment does not declare.
#
# Normalising once, here, is what stops the three drifting again.




def is_scoreable_direction(value) -> bool:
    """Whether a bulletin's stated direction is a claim worth recording.

    Deliberately up/down only, not flat. Every publisher in this codebase uses
    "neutral" to mean *no directional claim* rather than a prediction that the
    price will not move -- the radar says so in as many words, because its
    decision is {investigate, rationale} and recording a direction there would
    invent a claim and then score a track record against it.

    `canonical_direction` still maps flat words to "flat", because the resolver
    must grade a prediction that was deliberately recorded as flat: the quant
    engine records one for a HOLD play, and that is a real claim.
    """
    return canonical_direction(value) in ("up", "down")


# Confidence assigned to an agent result that states none.
#
# Was 0.85, which put every silent agent above most measured findings.
AGENT_UNSTATED_CONFIDENCE = 0.30


# How much of one swarm-written entry reaches another agent's prompt.
#
# The counts in the global context were always capped -- five memories, five
# bulletins -- but the length of each was not, and the entries are written by
# the model. Measured 2026-09-19: memories and bulletins were 2,518 and 1,634
# characters, 73% of a 5,711-character block that three agents pay for on every
# call, and four of the five memories restated the same two ticker pairs.
#
# 200 matches what the macro brief has always used one section above
# (`sanitize_untrusted(headline, max_chars=200)`). A claim survives that; the
# model's rationale for the claim does not, and the rationale was the growth.
PROMPT_ENTRY_MAX_CHARS = int(os.getenv("AGENT_PROMPT_ENTRY_MAX_CHARS", "200"))


def _prompt_entry_topic(text: object) -> str:
    """What an entry is *about*, for collapsing restatements of one finding.

    Memories and bulletins are written as "<claim>: <reasoning>", and the
    reasoning is regenerated per call while the claim stays put -- so five
    entries become two distinct findings and three near-duplicates of them.
    Keyed on the claim the duplicates collapse, and the slots they held go to
    findings the reader has not already seen.
    """
    raw = str(text or "").strip()
    # `publish_bulletin` mirrors into memory as "[alert] <claim>: <reasoning>",
    # so the same claim reaches the two stores with and without its type tag.
    # Without stripping it the de-duplication compares "[alert] Correlation X"
    # against "Correlation X" and concludes they are different findings.
    if raw.startswith("["):
        closed = raw.find("]")
        if 0 < closed < 40:
            raw = raw[closed + 1:].lstrip()
    # ...and it appends " (conviction 0.60)" on the way in, so the same claim
    # differs at its tail as well as its head. A summary with no colon at all
    # -- "SELL GOOGL @ $7.16 -> $6.89 (Kelly 2.0%)" is one -- is compared whole,
    # which is precisely where that suffix decides the answer.
    raw = re.sub(r"\s*\(conviction\s+[0-9.]+\)\s*$", "", raw)
    head = raw.split(":", 1)[0]
    return re.sub(r"\s+", " ", head).strip().lower()[:120]


class _NoBriefToPublish(Exception):
    """The agent returned no prose, so there is nothing to show a person."""






class AgentBulletin(BaseModel):
    """Typed inter-agent communication message. Replaces free-text episodic memory."""
    agent_name: str
    bulletin_type: str  # "regime_change", "signal", "alert", "thesis", "contradiction"
    primary_entity_id: Optional[str] = None
    primary_entity_name: Optional[str] = None
    ticker: Optional[str] = None
    conviction: float = 0.5  # 0.0 - 1.0

    @field_validator("conviction", mode="before")
    @classmethod
    def _bulletin_probability(cls, value):
        """The same contract AgentPrediction.conviction enforces.

        That validator was added because a model filled a bare float field with
        55.0 and every consumer read it as 0-1. AgentBulletin carried the
        identical field, with the identical "# 0.0 - 1.0" comment and no
        validator, and it is fed by the same models -- macro's
        tail_risk_conviction is a bare float the model writes, and it reaches
        publish_bulletin unchanged.

        Bulletins land in the consensus engine's Subjective Logic fusion, where
        a conviction above 1.0 does not merely overweight the opinion, it breaks
        the algebra. For a bearish bulletin at conviction 85:

            r = (1.0 - 85.0) * evidence_count * 0.3   ->  negative
            b = r / (r + s + W)                       ->  -0.419

        Belief, disbelief and uncertainty are masses in [0,1] summing to 1, so a
        negative belief is not a wrong answer, it is not an answer.
        """
        return _as_probability_value(value)
    expected_direction: Optional[str] = None  # "up", "down", "neutral"
    payload: Dict[str, Any] = Field(default_factory=dict)
    summary: str = ""
    published_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    expires_at: Optional[str] = None  # ISO timestamp
    ttl_seconds: int = 3600  # Default 1 hour




# A prediction record with nothing in it. 0.5 is the Brier score of a forecaster
# who says "even chance" every time -- uninformative rather than wrong.

# How long a directional bulletin's claim is given before it is resolved.
#
# A day: long enough that intraday noise is not what decides the Brier score,
# short enough that an agent accumulates a record within a week of running.
BULLETIN_PREDICTION_HORIZON_HOURS = int(os.getenv("AGENT_BULLETIN_HORIZON_HOURS", "24"))
# Admission weight for an agent whose graded record is worse than a coin flip,
# and how long its standing is cached (SentinelAgent._budget_weight).
DEMOTED_BUDGET_WEIGHT = 0.5
BUDGET_WEIGHT_TTL_SEC = 600
# Each agent's share of hosted calls an hour, so one agent cannot spend the
# free quotas every other caller shares (SentinelAgent._hosted_turn). Shares
# follow importance, measured 29 Oct 2026: the shadow analyst is the trial
# that decides whether judgments move off the CPU (3 samples x 24 alerts a day,
# in bursts); the stock correlation agent was 732 of the day's calls with no
# graded record yet; any other agent gets the default. HOSTED_SHARES overrides
# ("agent=calls,...").
HOSTED_CALLS_PER_AGENT_HOUR = int(os.getenv("HOSTED_CALLS_PER_AGENT_HOUR", "8"))
DEFAULT_HOSTED_SHARES = {"analyst_shadow": 12, "analyst_agent": 12, "stock_correlation_agent": 10,
                         # the hosted wargamer: a daily cap of 150 (WARGAMER_DAILY_CAP) binds before 8 an hour would
                         "adversarial_wargamer_v2_hosted": 8}
# Agents that may use a hosted model's whole quota; the rest leave
# HOSTED_RESERVE of every limit for them and for the headline scorer, which
# stopped at 08:32 on 29 Oct when one agent had spent the day's allowance.
DEFAULT_HOSTED_PRIORITY = ("analyst_shadow", "analyst_agent")
HOSTED_RESERVE = float(os.getenv("HOSTED_RESERVE", "0.3"))


def hosted_share(agent: str) -> int:
    """An agent's hosted calls an hour: HOSTED_SHARES, then the defaults. News briefs have their own under BRIEFS_BEST_FIRST."""
    if agent == "knowledge_graph_engine" and switches.set_on(switches.BRIEFS_BEST_FIRST):
        return briefs_per_hour()
    shares = dict(DEFAULT_HOSTED_SHARES)
    for part in (os.getenv("HOSTED_SHARES") or "").split(","):
        name, _, n = part.partition("=")
        if name.strip() and n.strip().isdigit():
            shares[name.strip()] = int(n)
    return shares.get(agent, HOSTED_CALLS_PER_AGENT_HOUR)


def hosted_priority() -> FrozenSet[str]:
    """Agents exempt from the reserve: HOSTED_PRIORITY, else the defaults."""
    raw = os.getenv("HOSTED_PRIORITY")
    names = raw.split(",") if raw is not None else DEFAULT_HOSTED_PRIORITY
    return frozenset(n.strip() for n in names if n.strip())


# The floor keeps a consistently wrong agent contributing something rather than
# being silenced outright; being reliably wrong is information.





class ThrottledLogger:
    """
    Prevents log swarming during high-frequency data bursts.
    Throttles repeated log entries by key so they log at most once per interval_sec seconds.
    """
    def __init__(self, logger_instance: logging.Logger, default_interval_sec: float = 10.0):
        self.logger = logger_instance
        self.default_interval = default_interval_sec
        self._last_logged: Dict[str, float] = {}

    def info(self, key: str, msg: str, *args, interval_sec: Optional[float] = None, **kwargs):
        now = time.time()
        ttl = interval_sec if interval_sec is not None else self.default_interval
        if key not in self._last_logged or (now - self._last_logged[key]) >= ttl:
            self._last_logged[key] = now
            self.logger.info(msg, *args, **kwargs)

    def warning(self, key: str, msg: str, *args, interval_sec: Optional[float] = None, **kwargs):
        now = time.time()
        ttl = interval_sec if interval_sec is not None else self.default_interval
        if key not in self._last_logged or (now - self._last_logged[key]) >= ttl:
            self._last_logged[key] = now
            self.logger.warning(msg, *args, **kwargs)

# How long a prediction outlives its horizon, waiting to be resolved.
#
# Twelve hours, not two: the window has to survive an outage, not just a sweep
# interval. An expired prediction is an inference already spent and a scorecard
# entry never made.


def _default_max_stall_sec() -> float:
    """How long a batched caller must be prepared to wait.

    The model client tries the primary model and then the fallback, each under
    OLLAMA_TIMEOUT, so the worst case a flush can occupy is two full timeouts.
    A caller that gives up sooner releases its dispatch slot and leaves the
    flush holding `_inflight`, which blocks every subsequent batch for the
    remainder -- the wedge this class exists to prevent.
    """
    try:
        model_timeout = float(os.getenv("OLLAMA_TIMEOUT", "600"))
    except (TypeError, ValueError):
        model_timeout = 600.0
    model_timeout = max(60.0, model_timeout)
    # Two attempts, plus the batch window, plus a margin for the queue.
    return (model_timeout * 2.0) + 60.0


class InferenceBatcher:
    """Collects like questions so that one inference answers all of them.

    The scarce resource on this deployment is not tokens, it is *calls*. A
    single inference takes three to six minutes on a CPU-only host, and the
    shared budget releases one slot every 600 seconds -- so the swarm gets
    roughly twenty model decisions an hour against an input of about a hundred
    and fifty thousand events. RadarAgent was spending one whole slot deciding
    whether to track one ticker.

    Ten tickers in one prompt is ten decisions for the price of one, and the
    prompt grows by a line each while the expensive part -- loading the model,
    evaluating the system prompt, waiting for a slot -- is paid once. The same
    budget then buys an order of magnitude more coverage without asking the
    hardware for anything it cannot do.

    Callers do not see any of this. `submit()` awaits a single item's answer
    exactly as a direct call would, so an agent's handler reads the same way it
    did before.

    Flushes on whichever comes first:
      * `max_items`, so a busy stream does not build an unbounded prompt, and
      * `max_wait_sec`, so a quiet one does not leave a lone candidate waiting
        for company that never arrives.
    """

    def __init__(
        self,
        name: str,
        flush_fn,
        max_items: int = 10,
        max_wait_sec: float = 20.0,
        logger: Optional[logging.Logger] = None,
        max_waiters: Optional[int] = None,
        max_stall_sec: Optional[float] = None,
    ):
        self.name = name
        self._flush_fn = flush_fn
        # Clamped by the caller's stated capacity for simultaneous waiters. A
        # batch that needs more callers than can exist never fills by size and
        # silently degrades to "always wait the full timer", which is the slow
        # path plus a stall.
        if max_waiters is not None and max_items > max_waiters:
            max_items = max(1, int(max_waiters))
        self.max_items = max(1, int(max_items))
        self.max_wait_sec = max(0.5, float(max_wait_sec))
        self.flushes = 0
        self.items_batched = 0
        self.largest_batch = 0
        self.singleton_flushes = 0
        # Flushes the budget declined, each retried rather than lost.
        self.shed_retries = 0
        # Ceiling on how long any one caller waits.
        #
        # This defaulted to 420 seconds, and the work it waits on can run far
        # longer: docker-compose sets OLLAMA_TIMEOUT=600, and on a timeout the
        # client offloads to the fallback model, which gets its own 600-second
        # ceiling. So a failing batch occupied the flush for up to 1,200 seconds
        # while every caller in it had given up at 420 -- and `_flush()` returns
        # early for that whole window because `self._inflight` is still true, so
        # nothing else could start either.
        #
        # Live, that reproduced the exact condition `submit()` was written to
        # end: 188 stall lines in two hours, radar_agent at rate=0.00/s with
        # STALLED climbing, and every committed Kafka offset frozen while the
        # end offsets advanced -- lag 20,765 -> 21,764 in 45 seconds.
        #
        # A caller must outlast the work, not undercut it. Derived from the
        # model timeout rather than set beside it, so the two cannot drift:
        # both attempts plus the batch window plus headroom.
        self.max_stall_sec = float(
            max_stall_sec if max_stall_sec is not None
            else os.getenv("BATCH_MAX_STALL_SEC", str(_default_max_stall_sec()))
        )
        self.logger = logger or logging.getLogger(f"agents.batcher.{name}")
        self._pending: List[tuple] = []
        self._lock = asyncio.Lock()
        self._timer: Optional[asyncio.Task] = None
        # Whether a flush is currently inside the model call.
        #
        # The batch window is 20 seconds and an inference on this host takes
        # 400+, so the timer fired about twenty more times while the first call
        # was still running, and each firing started its own inference on
        # whatever had accumulated in the meantime. They did not run in
        # parallel -- the budget serialises them -- they queued, and every
        # caller in every queued batch was counting down the same 420-second
        # stall timeout while waiting for its turn.
        #
        # Measured over ninety minutes: 13 inferences answering 1, 1, 1, 3,
        # four-six-times, 9 and 10 candidates, against 149 callers that timed
        # out having never been answered at all. Three whole inferences spent
        # on one candidate each, while 149 candidates got nothing.
        #
        # Holding new candidates back while a call is in flight costs them
        # nothing -- a batch started now would queue behind that same call
        # anyway -- and it means the next inference answers ten candidates
        # instead of one.
        self._inflight = False

    async def submit(self, key: str, item: Any) -> Any:
        """Queues one question and waits for its answer.

        Returns None when the batch could not be answered -- shed by the
        budget, timed out, malformed. None means "no decision was reached",
        which is what the caller would have got from a failed direct call, and
        is deliberately distinct from a decision of False.
        """
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        async with self._lock:
            self._pending.append((key, item, future))
            should_flush = len(self._pending) >= self.max_items and not self._inflight
            if should_flush and self._timer:
                self._timer.cancel()
                self._timer = None
            elif not self._timer:
                self._timer = safe_create_task(self._flush_after_wait())

        if should_flush:
            # Detached, not awaited inline. Awaiting here put the whole flush --
            # a multi-minute inference -- ahead of the bounded wait below, so
            # the caller that happened to complete the batch was unbounded while
            # every other caller was protected. It also made one arbitrary
            # caller bear the cost of the batch on behalf of the rest.
            safe_create_task(self._flush())

        # Bounded, always.
        #
        # A caller parked here is holding a dispatch slot, and the consume loop
        # blocks once MAX_INFLIGHT_DISPATCHES of them accumulate -- so a batch
        # that never resolves does not merely lose its own answers, it stops the
        # agent reading its topic at all. Observed: radar_agent at processed=5
        # in 29 minutes, consumer live and assigned, offsets frozen across all
        # three partitions while lag climbed past 9,000.
        #
        # Timing out to None is the same outcome the caller already handles for
        # a shed or malformed batch: no verdict was reached. An unanswered
        # candidate costs one inference later; a wedged consumer costs
        # everything behind it.
        try:
            return await asyncio.wait_for(future, timeout=self.max_stall_sec)
        except asyncio.TimeoutError:
            self.logger.warning(
                "%s: no verdict for %s after %.0fs; releasing the dispatch slot. "
                "The batch is still in flight and its answer will be discarded.",
                self.name, key, self.max_stall_sec,
            )
            return None


    def snapshot(self) -> Dict[str, Any]:
        """Fill statistics, so the saving is measured rather than assumed."""
        return {
            "flushes": self.flushes,
            "items": self.items_batched,
            "avg_fill": round(self.items_batched / self.flushes, 2) if self.flushes else 0,
            "largest": self.largest_batch,
            # The number that decides whether batching this agent was worth it.
            "singletons": self.singleton_flushes,
            "shed_retries": self.shed_retries,
            "max_items": self.max_items,
        }

    async def _flush_after_wait(self):
        try:
            await asyncio.sleep(self.max_wait_sec)
            await self._flush()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            self.logger.warning("Batch timer for %s failed: %s", self.name, e)

    async def _flush(self):
        async with self._lock:
            # Never cancel the task we are running on.
            #
            # _flush_after_wait calls this, so self._timer is frequently the
            # current task; cancelling it delivered CancelledError at the next
            # await -- which is the inference itself, minutes long. The flush
            # died mid-call and the futures below were never resolved, so every
            # caller waited forever and the agent silently stopped producing
            # decisions. It survived unit testing because a flush that returns
            # instantly finishes before the cancellation is delivered; only real
            # latency exposes it.
            current = asyncio.current_task()
            if self._timer is not None and self._timer is not current:
                self._timer.cancel()
            self._timer = None

            # Someone is already inside the model call. Leave the pending queue
            # alone: it keeps filling, and the running flush re-arms below when
            # it finishes, so these candidates go out together in the next
            # inference instead of starting a rival one that would queue behind
            # it. The timer reference is cleared above, so the next submit()
            # arms a fresh one.
            #
            # This check has to come BEFORE the queue is drained. Draining
            # first and then returning would take the batch out of _pending and
            # abandon it -- its futures never resolved, every caller in it
            # waiting out the full stall timeout for an answer no longer being
            # computed. That is the exact failure the timer-cancel comment
            # above describes, reintroduced one line lower down.
            if self._inflight or not self._pending:
                return
            # At most max_items, the rest left queued for the re-arm below.
            #
            # This took the whole queue. While a call is in flight the queue
            # keeps filling -- and since a shed batch is now put back at the
            # front, it can reach every dispatch slot the agent has (24) --
            # so live batches ran past their own ceiling: 23 for radar against
            # 10, 4 for headline extraction against 3. Extraction's token
            # budget is sized for three briefs; twenty-four would truncate and
            # be retried at double a budget that already cannot finish.
            batch = self._pending[: self.max_items]
            self._pending = self._pending[self.max_items:]
            self._inflight = True

        # How full the batches actually run.
        #
        # Batching pays by charging one prompt evaluation instead of N, and on
        # this host prompt evaluation is 44-67% of a call -- so a batcher that
        # mostly flushes one item saves nothing while looking like an
        # optimisation. Nothing recorded the fill size, which made "should more
        # agents batch?" unanswerable without guessing. Counted here so the
        # answer is measured before anything is built on it.
        self.flushes += 1
        self.items_batched += len(batch)
        self.largest_batch = max(self.largest_batch, len(batch))
        if len(batch) == 1:
            self.singleton_flushes += 1

        keys = [k for k, _, _ in batch]
        try:
            # Bounded, so `_inflight` cannot be held forever.
            #
            # The caller-side wait is now sized above the model's worst case,
            # which stops callers giving up on work that is still running. This
            # is the other half: if the flush itself never returns -- a hung
            # socket, a model server that accepts and never answers -- nothing
            # would clear `_inflight`, and `_flush()` returns early while it is
            # set, so every later batch is blocked behind a call that will never
            # finish. That is the wedge, and a ceiling here is what makes it
            # impossible rather than merely unlikely.
            answers = await asyncio.wait_for(
                self._flush_fn([(k, item) for k, item, _ in batch]),
                timeout=self.max_stall_sec,
            )
            answers = answers or {}
            self.logger.info(
                "%s: one inference answered %s candidate(s) -- %s",
                self.name, len(batch), ", ".join(keys[:8]) + ("..." if len(keys) > 8 else ""),
            )
        except InferenceShed:
            # The budget declined the slot: put the batch back and try again.
            #
            # InferenceShed is a BaseException, deliberately, so the
            # `except Exception` below never saw it. It escaped this method with
            # every future unresolved and `_inflight` still True -- and since
            # `_flush()` returns early while `_inflight` is set, no batch could
            # ever start again. Every later caller parked a dispatch slot on a
            # future nothing would resolve, until all of them were held and the
            # consumer stopped reading. `safe_create_task` counts a shed as the
            # budget working and logs nothing, so the wedge was silent.
            #
            # Live, 1 October: radar answered ten candidates at 17:30:37, the
            # re-armed flush for what arrived meanwhile was shed in the same
            # second, and radar then sat at processed=87, STALLED 789s, lag
            # climbing past the retention edge. It completed 10 inferences in
            # the whole of 20-21 September.
            #
            # A shed means "not now", not "no": nothing was asked, so the
            # candidates are still worth asking about. Callers that gave up in
            # the meantime are left out; the rest go back to the front of the
            # queue, and the timer retries after one batch window.
            self.flushes -= 1
            self.items_batched -= len(batch)
            if len(batch) == 1:
                self.singleton_flushes -= 1
            self.shed_retries += 1
            async with self._lock:
                self._pending = [b for b in batch if not b[2].done()] + self._pending
                self._inflight = False
                if self._pending and self._timer is None:
                    self._timer = safe_create_task(self._flush_after_wait())
            return
        except asyncio.TimeoutError:
            self.logger.warning(
                "%s: batch of %s exceeded %.0fs and was abandoned so the next "
                "batch can start. Every caller is answered 'no decision'.",
                self.name, len(batch), self.max_stall_sec,
            )
            answers = {}
        except Exception as e:
            # One failure resolves the whole batch to "no decision" rather than
            # leaving callers awaiting a future that will never complete. A
            # hung handler is a worse failure than an unanswered question.
            self.logger.warning("%s: batch of %s failed: %s", self.name, len(batch), e)
            answers = {}

        for key, _, future in batch:
            if not future.done():
                future.set_result(answers.get(key))

        # Released here, not before the resolution above: a flush that started
        # while these futures were still being settled would be answering a
        # queue this one had already taken.
        async with self._lock:
            self._inflight = False
            # Anything that arrived during the call goes out now. It has waited
            # the length of a full inference already; making it wait another
            # batch window on top of that is latency with nothing bought by it.
            if self._pending and self._timer is None:
                self._timer = safe_create_task(self._flush())




def _candidate_score(message: Dict[str, Any]) -> float:
    """How good a candidate this message is, from whatever it carries.

    The agents receive correlations, briefs, scenarios and raw events, and each
    states its significance under a different name -- which is the same reason
    `_is_worth_simulating` reads four keys. Absent all of them the score is 0.0,
    which is the honest answer: an unscored candidate should not outrank a
    measured one, and the buffer keeps it only while nothing better is held.
    """
    for key in ("anomaly_score", "confidence_score", "severity_score"):
        value = message.get(key)
        if value is None:
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            continue
    severity = message.get("severity")
    if severity is not None:
        try:
            # Intel briefs use 1-5; put it on the same scale as the rest.
            return max(0.0, min(1.0, float(severity) / 5.0))
        except (TypeError, ValueError) as e:
            # A severity that is present and not a number is a producer
            # sending the wrong type, and scoring it 0.0 buries the best
            # candidate it has underneath every routine one. Counted, because
            # a candidate ranked at zero and a candidate with no score look
            # identical from the buffer.
            swallowed(
                "agents.candidate_score.severity_not_numeric", e,
                detail=f"severity={severity!r}", variant=type(severity).__name__,
            )
    return 0.0


def retry_model(model: str, fallback: Optional[str], backup: Optional[str] = None) -> str:
    """The model a failed call is retried on: a hosted model on its hosted backup if it has one, else itself; a local one on its fallback."""
    if hosted_llm.is_hosted(model):
        return backup if backup and hosted_llm.is_hosted(backup) else model
    return fallback or model


class SentinelAgent(PredictionScoringMixin, ABC):
    _global_received_count = 0
    def __init__(self, agent_name: str, input_topics: List[str], redis_client, db_client, neo4j_client, producer, consumer, dlq, model=DEFAULT_MODEL, fallback_model: Optional[str] = None):
        self.name = agent_name
        self.input_topics = input_topics
        self.redis = redis_client 
        self.redis_client = redis_client
        self.db = db_client
        self.neo4j = neo4j_client
        self._producer = producer
        self._consumer = consumer
        self._dlq = dlq
        self.model = model
        self.fallback_model = fallback_model
        self.logger = logging.getLogger(f"agent.{agent_name}")
        self._processed = 0
        self._errors = 0
        self._dispatch_started: Dict[int, float] = {}          # dispatch token -> monotonic start, for the heartbeat's hung-handler check
        self._started_at = datetime.now(timezone.utc)
        
        # Declared here for IDE support; instantiated inside the async event loop in run().
        self._session: Optional[aiohttp.ClientSession] = None
        self._llm: Optional[OllamaClient] = None
        
        # Concurrency bound: Limit inflight tasks to prevent memory explosion and LLM timeouts
        # Concurrency has to exceed the largest batch an agent assembles.
        #
        # A batching agent parks each caller on a future until the batch flushes,
        # and those callers hold a dispatch slot while they wait. With
        # concurrency 5 and a batch size of 10 the size trigger is unreachable
        # by construction: only five callers can ever be waiting, so every batch
        # falls through to its timer while holding every slot the agent has.
        # Observed live -- radar_agent's processed count froze at 5,292 with
        # 4,902 messages of lag behind it.
        #
        # These are idle awaits, not work, so the bound is about bookkeeping
        # rather than load; it needs to be comfortably above the batch size.
        self.dispatch_concurrency = int(os.getenv("AGENT_CONCURRENCY", "24"))
        self._dispatch_semaphore = asyncio.Semaphore(self.dispatch_concurrency)

        # Cross-agent state synchronization (§3.3):
        # Track recently processed event IDs and entities for context drift detection.
        # ConsensusEngine reads these digests to detect when agents have
        # divergent world-states before fusing their bulletins.
        from collections import deque
        self._recent_event_ids: deque = deque(maxlen=20)
        self._recent_entities: deque = deque(maxlen=20)
        self._current_regime: Optional[str] = None  # Set by subclass if applicable

        # The best candidate this agent has seen while it could not run.
        #
        # Measured 2026-09-20: 94% of candidates that clear an agent's own
        # gates are refused at the budget peek, because five agents queue
        # for one slot and `is_available()` yields to whoever asked first.
        # The percentile bar then ranks the 6% that got through. Ranking
        # applied after a timing lottery is not ranking; this holds the
        # best of what was refused so the next free slot gets it.
        self._candidates = CandidateBuffer(agent_name)
    @abstractmethod
    async def handle(self, message: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        pass

    @property
    @abstractmethod
    def output_topic(self) -> str:
        pass

    async def broadcast_brief(self, result: Any) -> None:
        """Shows a result on the live screen. It sends nothing to Kafka: an agent that sent a result to a topic itself calls
        this and returns None, because whatever handle() returns is sent to output_topic."""
        # Broadcast agent decision brief to Redis PubSub for live WebSocket UI streaming
        try:
            res_dict = result if isinstance(result, dict) else (result.model_dump() if hasattr(result, "model_dump") else {})

            # An agent that produced no prose has no brief to show.
            #
            # The summary fell back to str(res_dict)[:200], so a
            # graph-write confirmation reached the feed as an
            # executive summary:
            #
            #   {'agent': 'supervisor', 'action': 'single_commit',
            #    'entity_id': '8881EF'}
            #
            # scored 0.85 because that was the default when an
            # agent stated no confidence. Bookkeeping presented as
            # intelligence, ranked above most real findings.
            narrative = agent_narrative(res_dict)
            if not narrative:
                raise _NoBriefToPublish

            stated_confidence = res_dict.get("confidence")
            if stated_confidence is None:
                stated_confidence = res_dict.get("anomaly_score")

            agent_pub_payload = {
                "event_id": str(res_dict.get("agent_run_id") or uuid.uuid4()),
                "type": f"agent_{self.name}",
                "occurred_at": datetime.now(timezone.utc).isoformat(),
                "source": f"Agent Swarm ({self.name})",
                "primary_entity_id": str(res_dict.get("primary_entity") or res_dict.get("ticker") or self.name),
                "primary_entity_name": str(res_dict.get("primary_entity") or res_dict.get("name") or self.name.replace("_", " ").title()),
                "entity_name": str(res_dict.get("primary_entity") or res_dict.get("name") or self.name.replace("_", " ").title()),
                "headline": f"🤖 AGENT [{self.name.upper()}]: {res_dict.get('headline') or clip(narrative, 120)}",
                "summary": narrative,
                # No invented confidence. An agent that did not
                # state one gets the floor rather than 0.85, which
                # ranked every silent agent above most measured
                # findings.
                "anomaly_score": float(stated_confidence) if stated_confidence is not None else AGENT_UNSTATED_CONFIDENCE,
                "region": "GLOBAL",
                "tags": ["agent_output", f"agent:{self.name}"],
            }
            await self.redis.raw.publish("sentinel:events:live", json.dumps(agent_pub_payload))
        except _NoBriefToPublish:
            self.logger.debug(
                "%s produced no narrative; nothing to put in the feed.", self.name
            )
        except Exception as pub_err:
            self.logger.debug(f"Agent live feed pub bypass: {pub_err}")

    @property
    def producer(self):
        return self._producer

    async def run(self):
        from shared.utils.ollama import OLLAMA_TIMEOUT
        connector = aiohttp.TCPConnector(limit=5, ttl_dns_cache=300)
        self._session = aiohttp.ClientSession(connector=connector, timeout=OLLAMA_TIMEOUT)
        self._llm = OllamaClient(self._session, self.model, redis_client=self.redis_client)

        self.logger.info("=" * 60)
        self.logger.info(f"SENTINEL Agent: {self.name} | Model: {self.model} @ {OLLAMA_URL}")
        self.logger.info("=" * 60)

        await self._consumer.start()
        await self._producer.start()
        await self._dlq.start()
        # Before anything can resolve a prediction against an empty card.
        try:
            await self.rebuild_scorecard_if_missing()
        except Exception as exc:
            swallowed(f"agents.{self.name}.scorecard_rebuild", exc, self.logger)
        heartbeat_task = safe_create_task(self._heartbeat_loop())
        # Without this, predictions expire unscored and every scorecard
        # stays at its default -- see _resolve_predictions_loop.
        resolver_task = safe_create_task(self._resolve_predictions_loop())
        # Offers the best deferred candidate whenever capacity appears.
        drain_task = safe_create_task(self._candidate_drain_loop())

        # Run the scheduled review, if this agent defines one.
        #
        # `run_scheduled_review` is defined on the quant trading engine and on
        # the consensus engine and was called by nothing -- no scheduler, no
        # dynamic dispatch, no caller anywhere in the tree. So the quant
        # engine's sweep across watched equities had never run, the consensus
        # engine's scheduled analysis had never run, and the backtest refresh
        # added earlier in this audit sat inside a method that could not
        # execute, which is why sentinel:backtest:* was still empty after
        # thirty-five minutes of live running.
        # A one-time startup task, for agents that define one.
        #
        # Added because the graph type backfill was written into
        # start_supervisor(), which is only reachable from that module's
        # __main__ and which no compose service runs -- GraphSupervisor is
        # constructed through build_agent like every other agent. That is the
        # second time in this audit a repair was placed in a function with no
        # caller; a declared hook is what stops it being the third.
        if hasattr(self, "on_start"):
            self._on_start_task = safe_create_task(
                self.on_start(), name=f"{self.name}-on-start"
            )

        if hasattr(self, "run_scheduled_review"):
            # Held on the instance so the task is not garbage-collected mid-flight
            # and so shutdown can cancel it, matching how the resolver is kept.
            self._review_task = safe_create_task(
                self._scheduled_review_loop(), name=f"{self.name}-scheduled-review"
            )

        try:
            await self._consume_loop()
        except asyncio.CancelledError:
            self.logger.info(f"{self.name} cancelled — shutting down")
        finally:
            heartbeat_task.cancel()
            resolver_task.cancel()
            drain_task.cancel()
            # Dispatches now outlive the loop that started them, so give them a
            # bounded chance to finish before the HTTP session they are using is
            # closed underneath them. Anything still running after this is
            # cancelled rather than left to fail noisily on a dead session.
            inflight = set(getattr(self, "_inflight", set()))
            if inflight:
                self.logger.info(f"Draining {len(inflight)} in-flight dispatches...")
                done, pending = await asyncio.wait(inflight, timeout=30)
                for task in pending:
                    task.cancel()
            if self._session:
                await self._session.close()
            await self._consumer.close()
            await self._producer.close()
            await self._dlq.close()


    # Event types this agent can act on, or None for "everything".
    #
    # Declared per agent and enforced before the dispatch semaphore, so an agent
    # is not spending its concurrency limit deserialising and queueing telemetry
    # it will reject on the first line of handle(). None is the safe default:
    # an agent whose interests have not been written down keeps receiving
    # everything it did before.
    INTERESTED_EVENT_TYPES = None

    # Types an agent will still receive despite the routine-telemetry denylist.
    # Empty for every agent today; the hook exists so that adding one is a
    # declaration on the agent rather than an edit to the shared filter.
    ACCEPTS_TELEMETRY: frozenset = frozenset()

    async def _consume_loop(self):
        self._inflight: set = getattr(self, "_inflight", set())
        while True:
            try:
                batches = await self._consumer.get_batch(timeout_ms=1000)
                if not batches:
                    continue
                for tp, msg_list in batches.items():
                    batch_size = len(msg_list)
                    SentinelAgent._global_received_count += batch_size
                    if SentinelAgent._global_received_count >= 500:
                        logging.getLogger("agents.swarm").info("Swarm processed 500 messages across all agent services.")
                        SentinelAgent._global_received_count = 0
                    # Each task carries the message it came from.
                    #
                    # tasks was a bare list appended to only on valid JSON, then
                    # zipped against the full msg_list. A single poison pill
                    # offset the two for the rest of the batch, so every
                    # subsequent dispatch was accounted for against the wrong
                    # message -- and _account_for writes that message to the
                    # dead-letter queue on failure, so the DLQ recorded a
                    # payload that had nothing to do with the error.
                    tasks = []
                    for msg in msg_list:
                        try:
                            payload = json.loads(msg.value.decode('utf-8'))
                            tasks.append((safe_create_task(self._dispatch(payload)), msg))
                        except (ValueError, AttributeError) as e:
                            # JSONDecodeError and UnicodeDecodeError are ValueErrors; a null value is an AttributeError (review L2).
                            self.logger.error(f"POISON PILL dropped: {e}")
                            await self._send_dlq({"raw": encode_dlq_payload(msg.value)}, type(e).__name__, self.input_topics[0])

                    # Reading is decoupled from thinking. Awaiting the batch here
                    # meant one slow inference froze the loop: a single measured
                    # call took 482 seconds, during which this consumer neither
                    # polled nor committed, so its lag grew while it sat idle
                    # holding one message. Agents that never call a model were
                    # stalled by agents that did.
                    #
                    # Tasks now run detached and are accounted for as they finish.
                    # Nothing about an agent's own logic changes -- the same
                    # handler runs with the same model on the same message -- only
                    # who waits for it.
                    topic_name = tp.topic if hasattr(tp, "topic") else (
                        self.input_topics[0] if self.input_topics else "unknown"
                    )
                    for task, msg in tasks:
                        self._inflight.add(task)
                        task.add_done_callback(self._inflight.discard)
                        task.add_done_callback(
                            lambda t, m=msg, tn=topic_name: self._account_for(t, m, tn)
                        )

                    # Bounded, so a slow model cannot turn unread backlog into
                    # unbounded memory. Waiting for the *first* completion rather
                    # than all of them keeps the loop moving as soon as capacity
                    # frees up.
                    while len(self._inflight) >= MAX_INFLIGHT_DISPATCHES:
                        await asyncio.wait(
                            set(self._inflight), return_when=asyncio.FIRST_COMPLETED
                        )

                # Committed once the work is accepted rather than once it is
                # finished. The at-least-once guarantee is deliberately not
                # extended to model output: the event itself is already persisted
                # and correlated upstream, so a crash mid-inference loses one
                # opinion, which is what the budget sheds by design anyway.
                try:
                    # Scoped to the partitions this poll actually accepted, so
                    # a partition whose dispatch loop raised is not committed
                    # alongside the ones that succeeded.
                    offsets = {
                        tp: msgs[-1].offset + 1
                        for tp, msgs in batches.items()
                        if msgs
                    }
                    if offsets:
                        await self._consumer.commit(offsets)
                except Exception as commit_err:
                    self.logger.warning(f"Consumer commit skipped (partition rebalance/timeout): {commit_err}")

            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.logger.error(f"Consume loop error: {e}", exc_info=True)
                await asyncio.sleep(5)

    def _account_for(self, task: "asyncio.Task", msg, topic_name: str) -> None:
        """Records the outcome of a detached dispatch.

        Runs on the event loop as each task finishes, so the consume loop never
        waits on it. The DLQ send is itself scheduled rather than awaited,
        because a done-callback cannot await.
        """
        if task.cancelled():
            return
        err = task.exception()
        if err is None:
            return
        if isinstance(err, InferenceShed):
            # Capacity, not failure: no DLQ, no error counter.
            self._shed = getattr(self, "_shed", 0) + 1
            if self._shed % 1000 == 1:
                self.logger.info(
                    "%s: shed %s messages to stay within the inference budget",
                    self.name, self._shed,
                )
            return
        self.logger.error(f"Dispatch task failed with unhandled exception: {err}", exc_info=err)
        try:
            payload = json.loads(msg.value.decode("utf-8"))
        except Exception:
            payload = {"raw": encode_dlq_payload(msg.value)}
        safe_create_task(
            self._send_dlq(payload, f"UnhandledException: {type(err).__name__}: {err}", topic_name)
        )

    # A reserved slot in the inference budget, or None to share the common one.
    #
    # The default is to share: eight agents against a single-threaded model
    # server, one slot every ten minutes, and a shared key is what stops them
    # queueing behind each other. An agent gets its own lane only when sharing
    # demonstrably starves it -- see RadarAgent, whose batched decisions never
    # landed because knowledge_graph_engine, rule_synthesizer and
    # stock_correlation_agent kept winning the common slot.
    #
    # Each lane is one more inference that can be in flight, so this is a real
    # cost paid against a real host. Adding lanes without measuring the
    # starvation first would rebuild the queue the budget exists to prevent.
    INFERENCE_LANE: Optional[str] = None

    # How late an event may be and still be worth an agent's attention.
    #
    # An hour, not the correlation engine's fifteen minutes. Copying that window
    # here was wrong twice over. Correlation asks "what co-occurred inside a
    # sliding window", so fifteen minutes is the question itself; an agent asks
    # "is this worth watching", which an hour-old signal still answers.
    #
    # And agents consume the whole enriched.events firehose while caring about a
    # small slice of it, so they run steadily behind -- radar_agent sat ~15,600
    # messages back. Everything it read was therefore older than 900s and every
    # single event was dropped: "radar_agent skipped 10,001 event(s) older than
    # 900s", including a $479,668 GOOGL block that passed every other gate. A
    # guard meant to stop the system reasoning about yesterday was instead
    # stopping it reasoning at all.
    MAX_EVENT_AGE_SEC = int(os.getenv("AGENT_MAX_EVENT_AGE_SEC", "3600"))

    async def _dispatch(self, raw: Dict[str, Any]):
        # Refuse to act on history.
        #
        # An agent resuming after any interruption -- a deploy, a crash, a
        # laptop suspending overnight -- works forward from its committed
        # offset through everything that arrived while it was gone. Measured
        # after one such gap: the radar orchestrator held ~44,000 events. Acting
        # on those means escalating tickers whose flow finished hours ago and
        # spending the swarm's scarcest resource, an inference slot, to do it.
        #
        # Skipped, not seeked: the message is still consumed, committed and
        # counted, so the lag figure stays honest and the backlog drains at
        # parse speed instead of at inference speed.
        if is_stale(raw, self.MAX_EVENT_AGE_SEC):
            self._stale_skipped = getattr(self, "_stale_skipped", 0) + 1
            if self._stale_skipped % 2000 == 1:
                self.logger.warning(
                    "%s skipped %s event(s) older than %ss while catching up.",
                    self.name, self._stale_skipped, self.MAX_EVENT_AGE_SEC,
                )
            return

        # Type filtering before the dispatch slot, not inside handle().
        #
        # Every agent subscribes to ENRICHED_EVENTS, which is 90% position and
        # transfer telemetry, and each agent then rejects what it does not want
        # on the first lines of its own handle(). That rejection is correct and
        # it happens too late: the message has already taken a slot on the
        # dispatch semaphore, so the whole firehose is serialised through a
        # concurrency limit sized for real work.
        #
        # The radar orchestrator was 68,937 messages behind and diverging at 7.8
        # a second on exactly this. An agent that declares the event types it
        # can act on now drops the rest at parse speed. Agents that declare
        # nothing are unaffected, so this cannot silently narrow an agent whose
        # interests were never written down.
        # Routine telemetry, dropped for every agent.
        #
        # The allowlist below is opt-in and only radar_agent had ever filled it
        # in, so nine of ten agents took the whole firehose onto the dispatch
        # semaphore. An allowlist cannot safely be written for the others --
        # they route on source, ticker and payload shape as much as on type, so
        # declaring their interests as a type set would silently drop work they
        # currently do.
        #
        # A denylist can. These three types are position reports: a vessel or an
        # aircraft saying where it is. No agent's handle() references any of
        # them -- verified across all ten -- and they are the bulk of
        # ENRICHED_EVENTS. Dropping them here is the difference between an
        # agent's concurrency limit being sized for real work and being sized
        # for the firehose.
        #
        # An agent that later needs them declares them in ACCEPTS_TELEMETRY and
        # this stops applying to it.
        etype_raw = raw.get("type") or raw.get("event_type")
        # Context-only readings reach no agent, so they can start no model call.
        if etype_raw and str(etype_raw) in CONTEXT_ONLY_TYPES:
            return
        if etype_raw and str(etype_raw) in ROUTINE_TELEMETRY_TYPES:
            if str(etype_raw) not in getattr(self, "ACCEPTS_TELEMETRY", frozenset()):
                self._telemetry_dropped = getattr(self, "_telemetry_dropped", 0) + 1
                if self._telemetry_dropped % 50000 == 1:
                    self.logger.debug(
                        "%s: %s routine position report(s) dropped before dispatch.",
                        self.name, self._telemetry_dropped,
                    )
                return

        interests = getattr(self, "INTERESTED_EVENT_TYPES", None)
        if interests:
            etype = raw.get("type") or raw.get("event_type")
            # Only filter messages that carry a type. A correlation cluster, a
            # bulletin and an agent brief have their own shapes, and an agent
            # subscribing to those topics must keep receiving them.
            if etype and str(etype) not in interests:
                self._filtered_out = getattr(self, "_filtered_out", 0) + 1
                if self._filtered_out % 50000 == 1:
                    self.logger.debug(
                        "%s: %s message(s) dropped before dispatch as uninteresting types.",
                        self.name, self._filtered_out,
                    )
                return

        async with self._dispatch_semaphore:
            t0 = time.monotonic()
            token = id(raw) ^ int(t0 * 1e6)
            self._dispatch_started[token] = t0
            try:
                # Named per message, so any call this handler records can be traced to what it read. Each dispatch is its own task.
                from services.agents.prediction_scoring import set_prediction_source
                set_prediction_source(raw)
                result = await self.handle(raw)
                if result is not None:
                    await self._producer.send(
                        self.output_topic,
                        result,
                        key=result.get("agent_run_id", str(uuid.uuid4())),
                    )
                    await self.broadcast_brief(result)
                self._processed += 1

                # Track event ID & entity for cross-agent state synchronization (§3.3)
                event_id = raw.get("event_id") or raw.get("agent_run_id")
                if event_id:
                    self._recent_event_ids.append(str(event_id))

                ent = raw.get("primary_entity_id") or raw.get("ticker") or raw.get("asset") or raw.get("primary_entity")
                if ent:
                    if isinstance(ent, dict):
                        ent = ent.get("id") or ent.get("name")
                    if ent:
                        self._recent_entities.append(str(ent))

                elapsed = time.monotonic() - t0
                if elapsed > 10:
                    # Counted, because a batched agent logs this once per item.
                    #
                    # radar_agent submits to an InferenceBatcher, so eight
                    # messages wait on one flush and all eight exceed the
                    # threshold at the same instant: observed as eight identical
                    # "Slow dispatch: 376.2s" lines at one timestamp, against a
                    # single Ollama call that took 47.9 seconds. Read literally
                    # that says the system is eight times slower than it is,
                    # when it is in fact one inference amortised across eight
                    # decisions -- which is the batcher working exactly as
                    # designed.
                    #
                    # `dropped` collapses the repeats into a count and logs the
                    # first, then powers of ten, so a genuine change in dispatch
                    # latency is still visible without a batch flush looking
                    # like a fault.
                    noted(
                        f"agents.{self.name}.slow_dispatch",
                        "dispatch completed, slower than the slow-dispatch threshold",
                        self.logger,
                        detail=f"{elapsed:.1f}s",
                    )
            except SchemaViolationError as e:
                self._errors += 1
                await self._send_dlq(raw, f"SchemaViolationError: {str(e)}", self.input_topics[0])
            except InferenceError as e:
                self._errors += 1
                self.logger.error(f"Inference error in agent {self.name}: {e}")
                await self._send_dlq(raw, f"InferenceError: {str(e)}", self.input_topics[0])
            except ValueError as e:
                self._errors += 1
                await self._send_dlq(raw, f"ValueError: {str(e)}", self.input_topics[0])
            except Exception as e:
                self.logger.error(f"Transient or unhandled dispatch error: {e}", exc_info=True)
                # Re-raise to crash the batch, skip commit, and preserve At-Least-Once delivery
                raise
            finally:
                self._dispatch_started.pop(token, None)

    async def capacity_or_defer(
        self, message: Dict[str, Any], score: Optional[float] = None
    ) -> bool:
        """True when this candidate should be worked now.

        False means it has been offered to this agent's candidate buffer and
        the caller should return -- the work is not lost, it is queued behind
        whatever is currently better.

        Replaces a bare `is_available()` peek. The peek itself is unchanged and
        still does what it was written for: avoid building expensive context
        for work that cannot run. What changes is the answer to "and then
        what": discarding the candidate meant the slot went to whatever
        arrived next, rather than to the best thing seen while waiting.

        A message that has already waited its turn proceeds unconditionally.
        It is still subject to the atomic claim and the admission bar, so this
        is not a way round either -- it only stops a drained candidate being
        offered straight back into the buffer it came from.
        """
        # An agent whose model calls are switched off has no inference to wait
        # for: it is told "not now" without the message being buffered for a
        # retry that could never be admitted.
        if llm_disabled_for(getattr(self, "name", "")):
            return False
        # A message that is not a dict still gets an honest capacity answer.
        #
        # `stock_correlation_agent.handle_message(None)` is a supported path --
        # it builds its own candidate set from the quote cache rather than from
        # the message -- and the peek this replaces never touched the message at
        # all. Deferring is meaningless for something the buffer cannot hold, so
        # such a caller falls through to the plain capacity question.
        if not isinstance(message, dict):
            return await self._inference_budget.is_available()
        if message.get(DEFERRED_KEY):
            return True
        if await self._inference_budget.is_available():
            return True
        value = score if score is not None else _candidate_score(message)
        # A subject another agent is already examining goes first.
        #
        # The focus module's contract is that agents "consult the focus set
        # first", and the candidate buffers -- where each agent actually picks
        # its next inference -- never did. Measured on 1 October: 18 consensus
        # signals, every one from a single agent, because each agent ranked
        # purely by anomaly score and so rarely chose a subject a second agent
        # had an opinion on. Only another agent's offer counts: preferring a
        # subject you put there yourself is not a second opinion.
        subject = _message_subject(message)
        if subject and subject in await self._focused_by_others():
            value = float(value) + FOCUS_CANDIDATE_LIFT
            self._focus_lifted = getattr(self, "_focus_lifted", 0) + 1
        self._candidates.offer(message, value)
        return False

    async def _focused_by_others(self) -> set:
        """Focused subjects offered by an agent other than this one, cached."""
        now = time.monotonic()
        if now - getattr(self, "_focus_cache_at", -FOCUS_CACHE_SEC) < FOCUS_CACHE_SEC:
            return getattr(self, "_focus_cache", set())
        self._focus_cache_at = now
        try:
            offers = await focus_offers(
                self.redis, domains=getattr(self, "FOCUS_DOMAINS", None)
            )
            self._focus_cache = {s for s, who in offers.items() if who != self.name}
        except Exception as exc:
            swallowed("agents.focus_lift", exc, self.logger)
            self._focus_cache = getattr(self, "_focus_cache", set())
        return self._focus_cache

    async def _candidate_drain_loop(self):
        """Hands the best held candidate to the agent when a slot frees.

        Deliberately slower than the poll it replaces. A slot opens every
        couple of minutes on this host, so checking every few seconds is ample
        and keeps this loop off the hot path entirely.
        """
        while True:
            try:
                await asyncio.sleep(CANDIDATE_DRAIN_INTERVAL_SEC)
                if not len(self._candidates):
                    continue
                if not await self._inference_budget.is_available():
                    continue
                best = self._candidates.take_best()
                if best is None:
                    continue
                # Through the normal path, so staleness, the telemetry
                # denylist, the type filter and dedup all re-apply. A candidate
                # that aged out while waiting is dropped exactly as a fresh
                # arrival would be.
                await self._dispatch(best)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                swallowed(f"agents.{self.name}.candidate_drain", exc, self.logger)

    async def _send_dlq(self, raw: Dict, error: str, topic: str):
        try:
            await self._dlq.send(Topics.DLQ, {"error": error, "topic": topic, "raw": raw, "agent": self.name})
        except Exception as e:
            self.logger.error(f"DLQ send failed: {e}")

    async def _heartbeat_loop(self):
        # Last sample, so the rate below can be windowed rather than lifetime.
        last_processed = self._processed
        last_sample_at = datetime.now(timezone.utc)
        stalled_since = None
        # Previous sample's lag, so "growing" is a comparison rather than
        # another absent attribute.
        previous_lag: Optional[int] = None

        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL)
            now = datetime.now(timezone.utc)
            elapsed = (now - self._started_at).total_seconds()

            # The rate was `processed / uptime` -- a lifetime average.
            #
            # Over a five-hour run a total stall moves that figure by a rounding
            # error, so radar_agent printed an unchanged processed=15738 on two
            # consecutive lines a minute apart and reported rate=0.80/s on both.
            # The heartbeats exist to make a silent agent audible and the metric
            # chosen could not express the condition they were added to detect.
            window_s = max(1e-9, (now - last_sample_at).total_seconds())
            window_delta = self._processed - last_processed
            window_rate = window_delta / window_s
            lifetime_rate = self._processed / elapsed if elapsed > 0 else 0.0

            if window_delta == 0:
                stalled_since = stalled_since or last_sample_at
            else:
                stalled_since = None
            idle_seconds = (now - stalled_since).total_seconds() if stalled_since else 0.0
            # No input is not a stall: a sparse subscription is idle for hours with nothing unread (572 STALLED lines up to 2,368 s while the
            # blocked-loop sampler found two reports under 1.5 s). A stall needs unread messages, read from the consumer's own lag.
            try:
                lag_report = await self._consumer.lag_report()
            except Exception as exc:
                swallowed(f"agents.{self.name}.lag_report", exc, self.logger)
                lag_report = {}
            oldest_dispatch = (time.monotonic() - min(self._dispatch_started.values())) if self._dispatch_started else 0.0
            stalled_seconds = stall_seconds(idle_seconds, lag_report.get("lag"), oldest_dispatch)

            stall_note = f" STALLED {int(stalled_seconds)}s" if stalled_seconds >= HEARTBEAT_INTERVAL else ""

            # `errors=0` is not a statement of health when nothing was attempted.
            #
            # Observed live: `radar_agent | processed=0 errors=0 rate=0.00/s
            # STALLED 606s`. Every number on that line is literally correct and
            # the line as a whole reads as a healthy agent, because "no errors"
            # is what a working component says. An agent that has never
            # processed a single message has no error rate to report -- it has
            # an absence, and absence and zero are different readings.
            #
            # So the count is qualified rather than dropped, and a stall is
            # logged at WARNING. A heartbeat exists to make a silent agent
            # audible; at INFO, among a heartbeat a minute from nine agents, it
            # was audible only to somebody already looking.
            if self._processed == 0:
                error_note = "errors=0 (nothing attempted)"
            else:
                error_note = f"errors={self._errors}"

            line = (
                f"♥ {self.name} | processed={self._processed} {error_note} "
                f"rate={window_rate:.2f}/s (lifetime {lifetime_rate:.2f}/s){stall_note}"
                f"{quiet_heartbeat_line()}"
            )
            if stall_note:
                self.logger.warning(line)
            else:
                self.logger.info(line)

            last_processed = self._processed
            last_sample_at = now

            # What the platform health surface grades this agent on. Without it
            # a component is scored on liveness alone, which is what let a
            # consumer 68,000 messages behind report HEALTHY.
            try:
                error_rate = (self._errors / self._processed) if self._processed else 0.0
                # Measured, not read off an attribute nothing assigns.
                #
                # `consumer_lag` came from getattr(self, "_consumer_lag", None)
                # against a name that appears nowhere else in the tree, so every
                # heartbeat ever published carried null and the health surface
                # graded a consumer 68,000 messages behind on liveness alone.
                #
                # `lag_growing` now compares against the previous sample instead
                # of another absent attribute, and `retention_headroom` is the
                # measurement that was missing entirely: Kafka deletes by
                # retention rather than by consumption, so a consumer that falls
                # far enough behind sees its own backlog deleted and its lag
                # *drop*, which reads as recovery.
                current_lag = lag_report.get("lag")
                lag_growing = None
                if isinstance(current_lag, int) and isinstance(previous_lag, int):
                    lag_growing = current_lag > previous_lag
                previous_lag = current_lag if isinstance(current_lag, int) else previous_lag

                if lag_report.get("at_retention_edge"):
                    self.logger.error(
                        f"⚠ {self.name} is at the Kafka retention edge: unread messages "
                        f"are being deleted before this consumer reaches them "
                        f"(lag={current_lag})."
                    )

                await touch_heartbeat(
                    self.redis, self.name,
                    metadata={
                        "processed": self._processed,
                        "window_rate": round(window_rate, 4),
                        "stalled_seconds": round(stalled_seconds, 1),
                        "error_rate": round(error_rate, 4),
                        "consumer_lag": current_lag,
                        "lag_growing": lag_growing,
                        # What the agent held back and what it later ran.
                        #
                        # Without this the buffer is invisible: a candidate
                        # deferred and a candidate discarded look identical
                        # from outside, which is the condition this whole
                        # mechanism exists to end. `snapshot()` was written and
                        # reached nothing -- the shape this audit has recorded
                        # more than any other, in code added to fix it.
                        "candidates": self._candidates.snapshot(),
                        # Candidates lifted because another agent had focused
                        # their subject -- the input consensus needs.
                        "focus_lifted": getattr(self, "_focus_lifted", 0),
                        # Whichever batchers this agent declares. A mechanism
                        # whose output nothing reads is the shape this audit
                        # has recorded more than any other, and the batcher had
                        # no output at all until now.
                        "batchers": {
                            b.name: b.snapshot()
                            for b in vars(self).values()
                            if isinstance(b, InferenceBatcher)
                        },
                        "retention_headroom": lag_report.get("retention_headroom"),
                        "at_retention_edge": bool(lag_report.get("at_retention_edge")),
                    },
                )
            except Exception as hb_err:
                self.logger.debug(f"Progress heartbeat failed for {self.name}: {hb_err}")
            # Per-agent processed/errors/uptime already reach the product:
            # the agent tier's heartbeat carries an `agent_detail` block with
            # both counters, and /agents/processes reads it. This key was a
            # second store of the same fact, written every beat and read by
            # nothing -- two writers for one number, which is how they drift.
            # Publish state digest for cross-agent context drift detection (§3.3)
            try:
                digest = {
                    "agent_name": self.name,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "recent_event_ids": list(self._recent_event_ids),
                    "recent_entities": list(self._recent_entities),
                    "input_topics": self.input_topics,
                    "processed_count": self._processed,
                    "current_regime": self._current_regime,
                    "model": self.model,
                }
                # The TTL has to outlive the staleness threshold it is judged by.
                #
                # This was ex=300 against a consensus-engine test of
                # `age_seconds > 300`, so a digest was evicted from Redis at the
                # exact moment it would first qualify as stale -- there was no
                # window in which the condition could be observed. The reader
                # then treats "no digests at all" as "nothing to penalise", so
                # `stale_agents` was always empty and the 0.3x downweight for a
                # drifted agent had never once applied.
                #
                # Three times the threshold: a dead agent's last digest stays
                # readable, and visibly old, for ten minutes after it stops
                # being refreshed.
                await self.redis.raw.set(
                    f"sentinel:agent:digest:{self.name}",
                    json.dumps(digest),
                    ex=AGENT_DIGEST_TTL_SEC,
                )
            except Exception as _exc:
                swallowed("agents.base._heartbeat_loop", _exc)

    def state_key(self, *parts: str) -> str:
        return f"sentinel:agents:{self.name}:{':'.join(parts)}"

    async def write_agent_memory(self, memory_text: str, ttl: int = 86400):
        """
        Writes a timestamped episodic memory to a shared Redis sorted set.
        Allows cross-agent asynchronous communication (e.g. Quant -> News).
        """
        try:
            now = time.time()
            memory_payload = json.dumps({
                "agent": self.name,
                "text": memory_text,
                "ts": datetime.now(timezone.utc).isoformat()
            })
            
            # Use ZADD with current timestamp as score for easy chronological retrieval
            await self.redis.raw.zadd("sentinel:agents:episodic_memory", mapping={memory_payload: now})
            
            # Trim the memory stream to keep only the 100 most recent memories to prevent bloat
            await self.redis.raw.zremrangebyrank("sentinel:agents:episodic_memory", 0, -101)
            
            # Note: We don't set TTL on the ZSET itself because it's a shared stream, 
            # we just prune old entries by rank. Alternatively could prune by score.
            
            self.logger.debug(f"Episodic memory stored: {memory_text[:50]}...")
        except Exception as e:
            self.logger.warning(f"Failed to write agent memory: {e}")

    async def read_agent_memories(self, limit: int = 5) -> str:
        """
        Reads the most recent cross-agent episodic memories.
        Returns a formatted string ready for LLM prompt injection.
        """
        try:
            # ZREVRANGE to get most recent first
            raw_memories = await self.redis.raw.zrevrange("sentinel:agents:episodic_memory", 0, limit - 1)
            
            if not raw_memories:
                return "No recent agent memories."
                
            context = "\n### CROSS-AGENT MEMORIES ###\n"
            for raw in raw_memories:
                try:
                    mem = json.loads(raw if isinstance(raw, str) else raw.decode("utf-8"))
                    ts = str(mem.get('ts', ''))[:19]
                    context += f"• [{ts}] {mem.get('agent', 'UnknownAgent')}: {mem.get('text', '')}\n"
                except Exception as _exc:
                    swallowed("agents.base.read_agent_memories", _exc)
            return context
        except Exception as e:
            self.logger.warning(f"Failed to read agent memories: {e}")
            return "Failed to fetch memories."

    async def get_cross_agent_context(self, ticker: Optional[str] = None, entity_id: Optional[str] = None, limit: int = 3) -> str:
        """Peer intelligence for prompt injection: bulletins, consensus, memories.

        Measured on the running deployment 2026-09-19 this block was 3,264
        characters -- about 816 tokens -- carried by six agents, which made it
        larger than the global context block that only three carry. Three
        things were wrong with it and all three are fixed here.

        Uncapped. Entries are model-written and the cap that the global block
        gained applies just as much one function away.

        Doubled. `publish_bulletin` mirrors every bulletin into episodic
        memory, so the same claim arrived once under Active Bulletins and again
        verbatim under Cross-Agent Memories -- roughly half the block was one
        set of claims printed twice. The mirror is worth keeping (a conclusion
        is worth recalling), so the de-duplication belongs here, at the read.

        Silent for its own author. The peer filter is right -- this is
        cross-agent context -- but the agent producing nearly all of the
        swarm's output received 338 characters where its peers received 3,264,
        and with nothing to read it re-derived the same correlation every ten
        minutes. When there are no peers to quote, its own recent conclusions
        are the thing that stops it repeating them.
        """
        lines: List[str] = []
        lookup_key = ticker or entity_id
        shown_topics = set()
        own_memories: List[str] = []

        try:
            bulletins = await self.read_bulletins(ticker=lookup_key)
            if bulletins:
                # Exclude self-bulletins for pure cross-agent context
                peer_bulletins = [b for b in bulletins if b.agent_name != self.name]
                bulletin_strs = []
                for b in peer_bulletins[:3]:
                    topic = _prompt_entry_topic(b.summary)
                    if topic:
                        shown_topics.add(topic)
                    summary = sanitize_untrusted(b.summary, max_chars=PROMPT_ENTRY_MAX_CHARS)
                    bulletin_strs.append(f"[{b.agent_name}->{b.bulletin_type}] {summary}")
                if bulletin_strs:
                    lines.append("Active Bulletins:\n- " + "\n- ".join(bulletin_strs))
        except Exception as e:
            self.logger.debug(f"Bulletin fetch error: {e}")

        try:
            raw_consensus = await self.redis.raw.get("sentinel:consensus:latest")
            if raw_consensus:
                cons = json.loads(raw_consensus if isinstance(raw_consensus, str) else raw_consensus.decode("utf-8"))
                summary = cons.get("summary") or cons.get("consensus_summary")
                if summary:
                    lines.append(f"Swarm Consensus: {clip(summary, 200)}")
        except Exception as e:
            self.logger.debug(f"Consensus fetch error: {e}")

        try:
            raw_mems = await self.redis.raw.zrevrange("sentinel:agents:episodic_memory", 0, limit * 4)
            if raw_mems:
                mem_strs = []
                for raw in raw_mems:
                    try:
                        m = json.loads(raw if isinstance(raw, str) else raw.decode("utf-8"))
                        text = m.get('text', '')
                        agent_name = m.get('agent', 'Agent')
                        if not text:
                            continue
                        body = sanitize_untrusted(text, max_chars=PROMPT_ENTRY_MAX_CHARS)
                        if agent_name == self.name:
                            if len(own_memories) < limit:
                                own_memories.append(f"- {body}")
                            continue
                        topic = _prompt_entry_topic(text)
                        # Already said once, in the section above.
                        if topic and topic in shown_topics:
                            continue
                        if topic:
                            shown_topics.add(topic)
                        mem_strs.append(f"[{agent_name}]: {body}")
                    except Exception as _exc:
                        swallowed("agents.base.get_cross_agent_context", _exc)
                if mem_strs:
                    lines.append("Cross-Agent Memories:\n- " + "\n- ".join(mem_strs[:limit]))
        except Exception as e:
            self.logger.debug(f"Memory fetch error: {e}")

        # Nothing from anyone else. Labelled as its own so the model does not
        # read its previous conclusion as independent corroboration of itself.
        if not lines and own_memories:
            lines.append("Your Own Recent Conclusions (do not restate):\n" + "\n".join(own_memories))

        return "\n".join(lines) if lines else ""

    # ── STRUCTURED BULLETIN SYSTEM ──────────────────────────────────────────


    async def _record_bulletin_prediction(
        self, ticker: str, direction: str, conviction: float, strategy: Optional[str] = None
    ) -> None:
        """Record a directional bulletin as a scoreable prediction.

        The entry price is fetched rather than taken from the caller: a bulletin
        does not carry one, and a prediction without a usable entry cannot be
        resolved -- which is exactly how the only six predictions ever stored
        came to be retired unscored.
        """
        try:
            entry = await self._latest_price(ticker)
        except Exception as _exc:
            swallowed(f"agents.{self.name}._record_bulletin_prediction", _exc, self.logger)
            return
        if not isinstance(entry, (int, float)) or entry <= 0:
            # No quote, so no resolvable claim. Counted, because a swarm whose
            # subjects are never quotable would otherwise look identical to one
            # that is simply quiet.
            MetricsCollector.increment("agent_prediction_unpriced_total")
            return
        await self.record_prediction(
            ticker=ticker,
            direction=direction,
            conviction=conviction,
            entry_price=float(entry),
            time_horizon_hours=BULLETIN_PREDICTION_HORIZON_HOURS,
            strategy=strategy,
        )

    async def publish_bulletin(
        self,
        bulletin_type: str,
        summary: str,
        ticker: Optional[str] = None,
        primary_entity_id: Optional[str] = None,
        primary_entity_name: Optional[str] = None,
        conviction: float = 0.5,
        expected_direction: Optional[str] = None,
        payload: Optional[Dict[str, Any]] = None,
        ttl_seconds: int = 3600,
        record_prediction: bool = True,
        strategy: Optional[str] = None,
    ) -> None:
        """
        Publishes a structured AgentBulletin to Redis.
        Other agents can query this via read_bulletins() or subscribe_bulletins().
        """
        # Published at what this agent's record supports. The consensus engine,
        # alerts and every reader of this bulletin take the number as stated.
        try:
            conviction = calibrated_conviction(conviction, await self.get_scorecard())
        except Exception as _exc:
            swallowed(f"agents.{self.name}.calibrate_bulletin", _exc, self.logger)

        # Offer this subject to the rest of the swarm.
        #
        # Consensus fuses by entity and has never had two opinions on one --
        # six live bulletins, five agents, six distinct tickers. Nothing asked a
        # second agent to look at what the first found. This does, without
        # compelling anything: the other agents consult the focus set when
        # choosing and are free to ignore it.
        safe_create_task(
            offer_focus(
                self.redis, ticker or primary_entity_id, conviction, offered_by=self.name,
                # Every agent declares the domain it reasons about, so a
                # bulletin's subject is filed where the agents that could act on
                # it will look.
                domain=getattr(self, "FOCUS_DOMAIN", None),
            ),
            name=f"{self.name}-offer-focus",
        )
        try:
            ent_id = primary_entity_id or ticker
            ent_name = primary_entity_name or ent_id
            bulletin = AgentBulletin(
                agent_name=self.name,
                bulletin_type=bulletin_type,
                primary_entity_id=ent_id,
                primary_entity_name=ent_name,
                ticker=ticker,
                conviction=conviction,
                expected_direction=expected_direction,
                payload=payload or {},
                summary=summary,
                ttl_seconds=ttl_seconds,
            )
            # The key carries a subject, always.
            #
            # This appended the ticker only when one was supplied, so every
            # bulletin an agent published without one landed on the same key and
            # overwrote the last. The macro engine's decoupling alert is exactly
            # that shape: all of them collapsed into a single
            # `sentinel:bulletins:macro_intelligence_engine:alert`, so the
            # consensus engine could never see more than one and the rest were
            # gone before anything read them.
            subject = (ticker or ent_id or ent_name or "").strip().upper()
            key = f"sentinel:bulletins:{self.name}:{bulletin_type}"
            if subject:
                key += f":{subject}"
            else:
                # Genuinely unattributed. Keyed by a digest of its own summary
                # so two different findings cannot silently become one, and
                # still bounded by the TTL below.
                import hashlib as _hashlib
                digest = _hashlib.sha256((summary or "").encode("utf-8")).hexdigest()[:12]
                key += f":unattributed:{digest}"
            await self.redis.raw.set(key, bulletin.model_dump_json(), ex=ttl_seconds)

            # A directional bulletin is a prediction, so it is recorded as one.
            #
            # The scorecard machinery is complete -- `_resolve_predictions_loop`
            # runs, `_score_directional` fetches a realised price,
            # `update_scorecard` folds the outcome into a Brier score, and the
            # consensus engine weights every agent by it. It had one producer,
            # the quant engine, whose advisory path is gated behind an LLM call
            # and a price lookup. Measured: `sentinel:agents:scorecard*` held
            # ZERO keys, the only predictions ever stored were six retired for a
            # non-positive entry price, and every agent in the swarm therefore
            # carried the identical unproven weight -- so the Subjective Logic
            # fusion was uniform by construction and Kelly sized every position
            # as unproven, permanently.
            #
            # Hooked here for the same reason the episodic memory write is: an
            # agent that publishes a directional conclusion has, by
            # construction, made a claim that can be scored. Detached and
            # best-effort -- a bulletin must not fail because its prediction
            # could not be recorded -- and `record_prediction` itself declines
            # anything without a usable entry price, so a subject with no quote
            # is skipped rather than stored unresolvable.
            if record_prediction and ticker and is_scoreable_direction(expected_direction):
                safe_create_task(
                    self._record_bulletin_prediction(
                        ticker=ticker,
                        direction=canonical_direction(expected_direction),
                        conviction=conviction,
                        strategy=strategy,
                    ),
                    name=f"{self.name}-bulletin-prediction",
                )

            # A bulletin is the agent's conclusion, so it is also the memory
            # worth sharing.
            #
            # write_agent_memory had no call site anywhere, so
            # sentinel:agents:episodic_memory held zero entries -- while
            # read_agent_memories is called by the macro engine on every
            # relevant dispatch and therefore returned nothing, every time.
            # Both halves were built; only the write was never wired.
            #
            # Hooking it here rather than asking each agent to remember
            # separately keeps the two in step: an agent that publishes a
            # conclusion has, by construction, something worth recalling.
            await self.write_agent_memory(
                f"[{bulletin_type}] {summary}"
                + (f" (conviction {bulletin.conviction:.2f})" if bulletin.conviction else "")
            )

            # There is no PubSub fan-out here any more.
            #
            # This published `bulletin.model_dump_json()` to
            # `sentinel:bulletins:stream` on every bulletin. That channel name
            # appeared exactly once in the tree -- at the publish -- and
            # `PUBSUB NUMSUB` answered 0 on the running deployment. PUBLISH to
            # a channel with no subscriber is discarded by Redis, so this
            # serialised every bulletin to JSON in order to drop it.
            #
            # Bulletins reach their readers through the per-agent keys that
            # `read_bulletins` scans, which is what the consensus engine and
            # the prompt builders actually use.
            self.logger.debug(f"Published bulletin: {bulletin_type} | {summary[:60]}")
        except Exception as e:
            self.logger.warning(f"Failed to publish bulletin: {e}")

    def safe_create_task(self, coro, task_name: Optional[str] = None) -> asyncio.Task:
        """
        Launches an async coroutine as a background task with exception logging callback.
        """
        task = safe_create_task(coro, name=task_name)
        def _on_done(t: asyncio.Task):
            try:
                if not t.cancelled() and t.exception():
                    self.logger.warning(f"Background task '{t.get_name()}' failed: {t.exception()}")
            except Exception as ex:
                self.logger.debug(f"Task callback error: {ex}")
        task.add_done_callback(_on_done)
        return task

    async def read_bulletins(
        self,
        agent_name: Optional[str] = None,
        bulletin_type: Optional[str] = None,
        ticker: Optional[str] = None,
    ) -> List[AgentBulletin]:
        """
        Reads active agent bulletins from Redis.
        Filters by agent_name, bulletin_type, and/or ticker.
        Returns typed AgentBulletin objects with automatic expiry filtering.
        """
        try:
            pattern_parts = ["sentinel:bulletins"]
            pattern_parts.append(agent_name if agent_name else "*")
            pattern_parts.append(bulletin_type if bulletin_type else "*")
            if ticker:
                pattern_parts.append(ticker.upper())
            else:
                pattern_parts.append("*")
            return await self._scan_bulletins(":".join(pattern_parts))
        except Exception as e:
            self.logger.warning(f"Failed to read bulletins: {e}")
            return []

    async def _scan_bulletins(self, pattern: str) -> List[AgentBulletin]:
        """Every readable bulletin whose key matches, newest first. COUNT is large because SCAN walks the whole keyspace (91,500 keys on 28 Nov 2026,
        11 of them bulletins) whatever the pattern."""
        bulletins: List[AgentBulletin] = []
        cursor = 0
        while True:
            cursor, keys = await self.redis.raw.scan(cursor=cursor, match=pattern, count=1000)
            if keys:
                for val in await self.redis.raw.mget(keys):
                    if val:
                        try:
                            raw = val if isinstance(val, str) else val.decode("utf-8")
                            bulletins.append(AgentBulletin(**json.loads(raw)))
                        except Exception as _exc:
                            swallowed("agents.base.read_bulletins", _exc)
            if cursor == 0:
                break
        bulletins.sort(key=lambda b: b.published_at, reverse=True)
        return bulletins

    async def subscribe_bulletins(self, types: List[str], limit: int = 10) -> List[AgentBulletin]:
        """
        Convenience: reads bulletins matching any of the given types across all agents.
        Returns sorted by recency, limited to `limit` results.
        """
        wanted = set(types)
        if not wanted:
            return []
        try:
            found = await self._scan_bulletins("sentinel:bulletins:*")       # one pass for all types, not one per type
        except Exception as e:
            self.logger.warning(f"Failed to read bulletins: {e}")
            return []
        return [b for b in found if b.bulletin_type in wanted][:limit]

    async def get_bulletins_for_prompt(self, types: Optional[List[str]] = None, limit: int = 5) -> str:
        """
        Returns a formatted string of active bulletins for LLM prompt injection.

        Four filters, all about what is worth another agent's context window
        rather than about what is true:

        - A bulletin at zero conviction asserts nothing. The field defaults to
          0.5, so zero is a value an agent set deliberately rather than one it
          left unset, and printing it spends tokens saying "no opinion, and
          here is the reasoning behind having none".
        - One finding restated is one finding. The quant and correlation
          engines re-derive the same call every run and the model rewords the
          rationale each time, so recency alone fills the section with a single
          claim wearing several coats.
        - One agent is not a swarm. Sorted by recency, the section belongs to
          whichever agent runs most often: measured 2026-09-19, four of five
          live bulletins were `stock_correlation_agent`, and the consensus
          engine reported `contributing_agents: 1` on every signal it had.
          Round-robin does not make a quiet agent publish, but it does stop a
          prolific one from burying it once it has.
        - A claim needs its subject, not its argument. Capped at the same 200
          characters the macro brief one section above has always used.
        """
        types = types or ["regime_change", "signal", "alert", "thesis", "insider_cluster"]
        # Over-read, for the reason the memory block over-reads: filtering a
        # five-row read would shrink this section instead of sharpening it.
        bulletins = await self.subscribe_bulletins(types, limit=max(limit * 4, 20))
        if not bulletins:
            return ""

        # Distinct claims, newest first.
        by_agent: Dict[str, List[AgentBulletin]] = {}
        seen = set()
        for b in bulletins:
            if b.conviction <= 0:
                continue
            key = (b.agent_name, b.bulletin_type, b.ticker, _prompt_entry_topic(b.summary))
            if key in seen:
                continue
            seen.add(key)
            by_agent.setdefault(b.agent_name, []).append(b)

        # One from each agent, then a second from each, until the section is
        # full. Insertion order is recency order, so the most recent publisher
        # still leads; what it can no longer do is take every row.
        ordered: List[AgentBulletin] = []
        while len(ordered) < limit and any(by_agent.values()):
            for name in list(by_agent):
                if not by_agent[name]:
                    continue
                ordered.append(by_agent[name].pop(0))
                if len(ordered) >= limit:
                    break

        if not ordered:
            return ""
        shown = []
        for b in ordered:
            direction_str = f" ({b.expected_direction})" if b.expected_direction else ""
            ticker_str = f" [{b.ticker}]" if b.ticker else ""
            summary = sanitize_untrusted(b.summary, max_chars=PROMPT_ENTRY_MAX_CHARS)
            shown.append(
                f"- [{b.agent_name}] {b.bulletin_type}{ticker_str}{direction_str} "
                f"(conviction: {b.conviction:.0%}): {summary}\n"
            )
        return "\n### ACTIVE AGENT BULLETINS ###\n" + "".join(shown) + "\n"

    # ── AGENT SELF-CALIBRATION & PREDICTION TRACKING ───────────────────────



    async def current_regime(self) -> str:
        """The prevailing market regime, or "unknown".

        Published by the macro intelligence engine. Used to partition
        performance history: a hit rate earned in a bull-steepening regime says
        little about the same strategy under inversion, and Kelly sizing treats
        whatever it is handed as the true win probability.
        """
        # One definition, in shared/utils/regime.py.
        #
        # This read `regime`, `rates_regime` or `state` out of the cached brief.
        # RatesRegimeBrief defines none of the three, so every call returned
        # "unknown" and the partitioning this docstring describes has never
        # happened -- a reader and a writer built against different schemas,
        # the same defect as the telemetry worker reading five keys the
        # wargamer never sent.
        return await shared_current_regime(self.redis)

    def _scorecard_key(self, strategy: Optional[str] = None, regime: Optional[str] = None) -> str:
        """Redis key for a scorecard partition.

        The unpartitioned key is preserved so existing history is not orphaned
        and remains the fallback when a partition is too thin to trust.
        """
        if not strategy and not regime:
            return f"sentinel:agents:scorecard:{self.name}"
        return f"sentinel:agents:scorecard:{self.name}:{strategy or 'any'}:{regime or 'any'}"

    async def get_scorecard(
        self,
        strategy: Optional[str] = None,
        regime: Optional[str] = None,
    ) -> AgentScorecard:
        """Retrieves a performance scorecard, optionally partitioned.

        With no arguments this returns the global card, unchanged. Passing a
        strategy and/or regime returns performance conditioned on that context,
        which is what a position sizer actually needs: pooling a macro equity
        call with a crypto funding trade makes both denominators meaningless.
        """
        key = self._scorecard_key(strategy, regime)
        try:
            raw = await self.redis.raw.get(key)
            if raw:
                data = json.loads(raw if isinstance(raw, str) else raw.decode("utf-8"))
                return AgentScorecard(**data)
        except Exception as e:
            self.logger.debug(f"Scorecard fetch failed for {key}: {e}")
        return AgentScorecard(agent_name=self.name)

    async def _hosted_share_left(self, raw: Any) -> bool:
        """Whether this agent's hourly share of hosted calls has room, without counting one."""
        if raw is None:
            return True
        key = f"sentinel:hosted:calls:{self.name}:{time.strftime('%Y%m%d%H', time.gmtime())}"
        try:
            used = int(await raw.get(key) or 0)
        except Exception as e:
            swallowed(f"agents.{self.name}.hosted_share_left", e, self.logger)
            return True
        return used < hosted_share(self.name)

    async def _hosted_turn(self, raw: Any) -> bool:
        """Counts one hosted call against this agent's hourly share
        (hosted_share); False once the share is spent."""
        if raw is None:
            return True
        key = f"sentinel:hosted:calls:{self.name}:{time.strftime('%Y%m%d%H', time.gmtime())}"
        try:
            n = int(await raw.incr(key))
            if n == 1:
                await raw.expire(key, 7200)
        except Exception as e:
            swallowed(f"agents.{self.name}.hosted_turn", e, self.logger)
            return True
        return n <= hosted_share(self.name)

    async def _budget_weight(self) -> float:
        """How much this agent's candidates count at inference admission.

        Calls go where they have paid off: a demoted agent -- a proven record
        worse than a coin flip -- enters the admission percentile at half its
        message score, so its work is held back first. Earning and unproven
        agents are unchanged. Read from the scorecard at most every
        BUDGET_WEIGHT_TTL_SEC, so admission costs no Redis read per call."""
        now = time.monotonic()
        cached = getattr(self, "_budget_weight_cache", None)
        if cached and now - cached[0] < BUDGET_WEIGHT_TTL_SEC:
            return cached[1]
        try:
            from services.agents.prediction_scoring import standing
            w = DEMOTED_BUDGET_WEIGHT if standing(await self.get_scorecard()) == "demoted" else 1.0
        except Exception as e:
            swallowed(f"agents.{self.name}.budget_weight", e, self.logger)
            w = 1.0
        self._budget_weight_cache = (now, w)
        return w

    async def get_conditional_scorecard(
        self,
        strategy: Optional[str] = None,
        min_samples: int = 20,
    ) -> Tuple[AgentScorecard, str]:
        """Best available scorecard for the current regime, and its provenance.

        Falls back deliberately rather than silently: a partition with fewer
        than *min_samples* observations produces a win rate too noisy to size
        on, so the broader card is used instead and the caller is told which it
        got. Returns (card, source) where source is one of
        "strategy_regime", "strategy", or "global".
        """
        regime = await self.current_regime()

        if strategy and regime != "unknown":
            card = await self.get_scorecard(strategy=strategy, regime=regime)
            if card.predictions_made >= min_samples:
                return card, "strategy_regime"

        if strategy:
            card = await self.get_scorecard(strategy=strategy)
            if card.predictions_made >= min_samples:
                return card, "strategy"

        return await self.get_scorecard(), "global"



    async def is_recently_processed(self, entity_id: str, window_seconds: int = 3600) -> bool:
        res = await self.redis.raw.exists(self.state_key("seen", entity_id))
        return bool(res) if isinstance(res, (bool, int)) else False

    async def mark_processed(self, entity_id: str, window_seconds: int = 3600):
        await self.redis.raw.set(self.state_key("seen", entity_id), "1", ex=window_seconds)

    async def claim_processing(self, entity_id: str, ttl_seconds: int) -> bool:
        """Take an exclusive claim on an entity, or report that someone holds it.

        is_recently_processed() + mark_processed() is a check followed by an act,
        and the gap between them is however long the work takes. In the radar
        agent that gap is an LLM dispatch: 440 seconds, live. Every message for
        the same ticker arriving inside those seven minutes read an absent key,
        passed the guard, and bought its own inference slot -- META was
        evaluated three times in two seconds, at Z=4.20, Z=0.77 and Z=2.55,
        three separate dispatches of the scarcest resource the platform has to
        answer one question.

        SET NX collapses the two operations into one. The first caller gets the
        key and proceeds; the rest are told it exists and stop.

        The TTL is deliberately the in-flight window rather than the full
        cooldown. A claim is not a verdict: if the work escalates, the caller
        promotes it with mark_processed() and the entity is quiet for the whole
        cooldown; if the work declines or raises, the claim expires on its own
        and the entity can be reconsidered. Nothing has to release it, which
        matters because the paths that decline are the ones most likely to
        return early or raise.
        """
        res = await self.redis.raw.set(
            self.state_key("seen", entity_id), "1", ex=ttl_seconds, nx=True
        )
        return bool(res)

    async def enqueue_task(self, task_type: str, payload: Dict, priority: str = "normal"):
        queue = {"high": TASK_QUEUE_HIGH, "normal": TASK_QUEUE_NORMAL, "low": TASK_QUEUE_LOW}.get(priority, TASK_QUEUE_NORMAL)
        task = {
            "task_id": str(uuid.uuid4()), "task_type": task_type, "agent": self.name,
            "payload": payload, "created_at": datetime.now(timezone.utc).isoformat(),
        }
        await self.redis.raw.rpush(queue, json.dumps(task))

    async def fetch_entity_context(self, entity_name: str) -> str:
        """
        Surgically fetches recent ML anomalies and news that explicitly mention the entity.
        Prevents cross-domain context pollution while giving the LLM deep awareness.
        """
        try:
            # Two indexed lookups, not one OR that can use neither.
            #
            # This was a single scan with `primary_entity_id ILIKE $1 OR
            # headline ILIKE $2`. An OR across two columns forces one access
            # path, so the planner fell back to the occurred_at index and
            # filtered everything else by hand: measured on this deployment,
            # 454,020 rows removed by filter and 37.5 seconds of execution, for
            # a ticker with no matches.
            #
            # It runs inline while an agent is processing a message, so those
            # 37 seconds are 37 seconds the agent is not consuming anything.
            # radar_agent was logging "STALLED 182s" during an open market with
            # this as the last thing it did, and the exception it raised had an
            # empty message -- asyncio.TimeoutError stringifies to "" -- so the
            # log line read "Failed to fetch entity context for EPRT: " and
            # named neither the cause nor the cost.
            #
            # Split, each branch uses an index that already exists:
            # events_entity_id_upper_time_idx for the identifier, the GIN
            # trigram index from migration 0027 for the headline. Measured after:
            # EPRT 39.4s -> 0.18s, WDC 36.6s -> 0.02s, NVDA 11.1s -> 0.06s, with
            # the same rows returned.
            #
            # `upper(...) = upper(...)` rather than ILIKE because the caller
            # passes a bare entity name: with no wildcards ILIKE is equality
            # that no index can serve, and the expression index is built on
            # exactly this shape.
            query = """
                WITH by_entity AS (
                    SELECT type, headline, anomaly_score, occurred_at
                    FROM events
                    WHERE upper(primary_entity_id) = upper($1)
                      AND occurred_at > NOW() - INTERVAL '24 hours'
                      AND (anomaly_score >= 0.5 OR type = 'headline')
                    ORDER BY occurred_at DESC
                    LIMIT 5
                ), by_headline AS (
                    SELECT type, headline, anomaly_score, occurred_at
                    FROM events
                    WHERE headline ILIKE $2
                      AND occurred_at > NOW() - INTERVAL '24 hours'
                      AND (anomaly_score >= 0.5 OR type = 'headline')
                    ORDER BY occurred_at DESC
                    LIMIT 5
                )
                SELECT DISTINCT ON (occurred_at, headline)
                       type, headline, anomaly_score, occurred_at
                FROM (SELECT * FROM by_entity UNION ALL SELECT * FROM by_headline) u
                ORDER BY occurred_at DESC, headline
                LIMIT 5
            """
            rows = await self.db.query(query, entity_name, f"%{entity_name}%")
            if not rows:
                return ""
                
            context = f"\n### RECENT ML ANOMALIES & NEWS FOR {entity_name.upper()} ###\n"
            for r in rows:
                score = f"(Anomaly Score: {r['anomaly_score']:.2f})" if r.get('anomaly_score') else ""
                context += f"- [{r['type']}] {sanitize_untrusted(r['headline'])} {score}\n"
            return context + "\n"
        except Exception as e:
            # The type, not only the message.
            #
            # `asyncio.TimeoutError` stringifies to the empty string, so this
            # line read "Failed to fetch entity context for EPRT: " and stopped
            # -- an error that names the subject and not the failure. It is the
            # same shape as the "SEC Form 4 error: " that hid a connection
            # timeout for nine days. There are ~125 `logger.error(f"...: {e}")`
            # sites in this tree and any of them can produce a blank tail; this
            # is the one that was costing an agent three minutes at a time.
            self.logger.error(
                "Failed to fetch entity context for %s: %s: %s",
                entity_name, type(e).__name__, e,
            )
            return ""

    async def fetch_global_context(self) -> str:
        """
        Fetches the top ML anomalies, latest news, and live outputs from upstream swarm agents
        (Yield Curve Rates, News Intel, Quant Researcher) to build a unified World State context.
        """
        try:
            anomaly_query = """
                SELECT type, headline, anomaly_score, occurred_at
                FROM events
                WHERE occurred_at > NOW() - INTERVAL '24 hours'
                  AND anomaly_score >= 0.65
                ORDER BY anomaly_score DESC
                LIMIT 5
            """
            anomalies = await self.db.query(anomaly_query)
            
            news_query = """
                SELECT type, headline, occurred_at
                FROM events
                WHERE occurred_at > NOW() - INTERVAL '24 hours'
                  AND type = 'headline'
                ORDER BY occurred_at DESC
                LIMIT 5
            """
            news = await self.db.query(news_query)
            
            context = "\n### GLOBAL SENTINEL SWARM WORLD STATE (LAST 24 HOURS) ###\n"
            context += "TOP ML ANOMALIES:\n"
            for r in anomalies:
                context += f"- [{r['type']}] {sanitize_untrusted(r['headline'])} (Score: {r['anomaly_score']:.2f})\n"
                
            context += "\nLATEST GLOBAL NEWS:\n"
            for r in news:
                context += f"- {sanitize_untrusted(r['headline'])}\n"

            # Ingest live rate regime & macro state from Redis cache
            try:
                rates_raw = await self.redis.raw.get("sentinel:macro:rates_regime:latest")
                if rates_raw:
                    rates_data = json.loads(rates_raw.decode("utf-8") if isinstance(rates_raw, bytes) else rates_raw)
                    context += "\nLATEST RATES & CREDIT REGIME (YieldCurveMacroRatesAgent):\n"
                    context += f"- Curve State: {rates_data.get('curve_state', 'N/A')} | Spread: {rates_data.get('yield_spread_2y10y_bps', 0):+.1f} bps\n"
                    context += f"- Breakeven Inflation: {rates_data.get('breakeven_inflation_bps', 0):.1f} bps | TIPS Yield: {rates_data.get('tips_yield', 0):.2f}%\n"
                    context += f"- Credit Risk: {rates_data.get('credit_spread_widening_signal', 'Stable')} | Macro Risk: {rates_data.get('macro_risk_level', 'LOW')}\n"
            except Exception as rx:
                self.logger.debug(f"Rates regime cache miss in global context: {rx}")

            # Credit spreads and financial conditions (FRED) and the curve (Treasury).
            # One line: the measured levels and their weekly change, where the
            # block above carries only a derived "widening" signal.
            try:
                from shared.utils.rates import FRED_CONTEXT_KEY
                ctx_raw = await self.redis.raw.get(FRED_CONTEXT_KEY)
                if ctx_raw:
                    line = json.loads(ctx_raw.decode("utf-8") if isinstance(ctx_raw, bytes) else ctx_raw).get("line")
                    if line:
                        context += f"- Market conditions: {sanitize_untrusted(line, max_chars=200)}\n"
            except Exception as fx:
                self.logger.debug(f"FRED context cache miss in global context: {fx}")

            # The macro engine's latest synthesis, as ambient context.
            #
            # This brief already goes to Topics.INTEL_BRIEFS, which six agents
            # subscribe to -- but that is event-driven, so an agent sees it only
            # while it happens to be processing that message. The Redis copy was
            # written on every macro review and read by nothing, which left the
            # other nine agents with no view of the macro regime unless a brief
            # arrived in their queue at the right moment. Reading it here makes
            # the macro engine's conclusions available to every agent building
            # any prompt, which is what the key was evidently written for.
            try:
                brief_raw = await self.redis.raw.get("sentinel:macro:latest_brief")
                if brief_raw:
                    payload = json.loads(
                        brief_raw.decode("utf-8") if isinstance(brief_raw, bytes) else brief_raw
                    )
                    brief_body = payload.get("brief") or {}
                    headline = brief_body.get("headline") or brief_body.get("strategic_summary")
                    if headline:
                        context += "\nLATEST STRATEGIC MACRO BRIEF (MacroIntelligenceEngine):\n"
                        context += f"- {sanitize_untrusted(headline, max_chars=200)}\n"
                        summary = brief_body.get("summary") or brief_body.get("strategic_summary")
                        if summary and summary != headline:
                            context += f"- {sanitize_untrusted(summary, max_chars=240)}\n"
                        context += f"- Severity: {payload.get('computed_severity', 'N/A')} | As of: {payload.get('created_at', 'unknown')}\n"
            except Exception as bx:
                self.logger.debug(f"Macro brief cache miss in global context: {bx}")

            # Ingest recent shared agent memories
            try:
                # The key that is actually written. This read sentinel:memory:shared,
                # which appears exactly once in the tree -- here -- and is written
                # by nothing, so this section has always been empty while
                # write_agent_memory wrote to a key nothing in this path read.
                # Twenty read, five shown. Reading only five and then dropping
                # duplicates would shrink the section rather than improve it;
                # the surplus refills the slots a collapsed restatement frees.
                mems = await self.redis.raw.zrevrange("sentinel:agents:episodic_memory", 0, 19)
                if mems:
                    shown, seen_topics = [], set()
                    for m in mems:
                        text = m.decode("utf-8") if isinstance(m, bytes) else str(m)
                        agent = "?"
                        # Stored as JSON by write_agent_memory.
                        try:
                            _entry = json.loads(text)
                            agent = _entry.get("agent", "?")
                            text = _entry.get("text", "")
                        except (ValueError, TypeError) as _exc:
                            swallowed("agents.base.fetch_global_context", _exc)
                        topic = _prompt_entry_topic(text)
                        if topic and topic in seen_topics:
                            continue
                        seen_topics.add(topic)
                        # Sanitised as well as capped. This text is written by a
                        # model out of ingested headlines, so it is laundered
                        # untrusted input on its way into another agent's prompt,
                        # and every other ingested string in this method already
                        # passes through here.
                        body = sanitize_untrusted(text, max_chars=PROMPT_ENTRY_MAX_CHARS)
                        shown.append(f"- [{agent}] {body}\n")
                        if len(shown) >= 5:
                            break
                    if shown:
                        context += "\nSHARED SWARM MEMORIES & INTEL:\n"
                        context += "".join(shown)
            except Exception as mx:
                self.logger.debug(f"Shared memory miss in global context: {mx}")

            # Other agents' active conclusions.
            #
            # get_bulletins_for_prompt builds exactly this block and had no
            # call site anywhere, so no agent has ever seen another agent's
            # bulletins in its own prompt -- the mechanism by which the swarm
            # would be a swarm rather than ten independent readers of one
            # event stream.
            try:
                context += await self.get_bulletins_for_prompt(limit=5)
            except Exception as bx:
                self.logger.debug(f"Bulletin context unavailable: {bx}")

            return context + "\n"
        except Exception as e:
            self.logger.error(f"Failed to fetch global context: {e}")
            return ""

    @property
    def _inference_budget(self) -> InferenceBudget:
        """Model-scoped budget, created on first use and shared through Redis."""
        budget = getattr(self, "_budget_instance", None)
        if budget is None:
            # getattr rather than attribute access: agents are sometimes built
            # partially (tests, out-of-band dispatch) and a budget that raises
            # on a missing model would break callers that never reach a model.
            budget = InferenceBudget(
                getattr(self, "redis", None),
                getattr(self, "model", None) or "default",
                cooldown_sec=(
                    int(os.getenv("AGENT_LANE_COOLDOWN_SEC", "120"))
                    if self.INFERENCE_LANE else DEFAULT_COOLDOWN_SEC
                ),
                lane=self.INFERENCE_LANE,
                # So the budget can tell callers apart and take turns between
                # them. Without a name every claim looks the same, and the
                # agent with the busiest input stream wins every slot.
                owner=getattr(self, "name", None),
            )
            self._budget_instance = budget
        return budget


    # ── Closing the prediction loop ──────────────────────────────────────────
    #
    # Predictions were recorded with a TTL and then expired unresolved:
    # update_scorecard() existed and had no callers anywhere in the codebase.
    # Every agent's scorecard therefore sat at its constructed default forever,
    # which matters beyond bookkeeping -- the consensus engine fuses opinions
    # *weighted by these scorecards*, so a weighting that never moves is no
    # weighting at all, and an agent that is consistently wrong carried exactly
    # as much influence as one that is consistently right.
    #
    # Each agent resolves its own predictions. That keeps the work where the
    # scorecard and the agent name already are, and needs no cross-process
    # coordination.
    PREDICTION_SWEEP_INTERVAL_SEC = 900

    # Moves smaller than this are noise, not a direction. Scoring them credits an
    # agent for a call the market never made.
    FLAT_BAND = 0.002

    # A categorical market is only treated as settled when the leader is clear of
    # the field by this much. Two candidates at 0.34 and 0.33 have not resolved
    # anything.
    OUTCOME_DECISION_MARGIN = 0.15

    # How often an agent that defines run_scheduled_review is asked to run it.
    #
    # Long, because a review is a sweep rather than a reaction and each one may
    # spend inference. The first run waits a full interval so an agent starting
    # up is not competing with its own backlog for the model.
    SCHEDULED_REVIEW_INTERVAL_SEC = int(os.getenv("AGENT_SCHEDULED_REVIEW_SEC", "1800"))

    # How long after start the first review runs.
    #
    # Sleeping a whole interval first meant an agent redeployed more often than
    # every thirty minutes never ran its review at all. Short enough that a
    # restart does not lose the cycle, long enough that the agent is not
    # sweeping while its consumer and pools are still coming up.
    SCHEDULED_REVIEW_FIRST_RUN_SEC = int(os.getenv("AGENT_SCHEDULED_REVIEW_FIRST_SEC", "180"))

    async def _scheduled_review_loop(self) -> None:
        """Calls run_scheduled_review on an interval, for agents that define it."""
        await asyncio.sleep(self.SCHEDULED_REVIEW_FIRST_RUN_SEC)
        while True:
            try:
                result = await self.run_scheduled_review()
                if result:
                    self.logger.info(
                        "%s scheduled review produced a result.", self.name
                    )
            except asyncio.CancelledError:
                raise
            except Exception as e:
                # A failed review must not end the loop; the next interval
                # tries again.
                self.logger.warning("%s scheduled review failed: %s", self.name, e)
            await asyncio.sleep(self.SCHEDULED_REVIEW_INTERVAL_SEC)

    async def _resolve_predictions_loop(self) -> None:
        while True:
            await asyncio.sleep(self.PREDICTION_SWEEP_INTERVAL_SEC)
            try:
                await self.resolve_due_predictions()
            except Exception as e:
                self.logger.warning(f"Prediction resolution sweep failed: {e}")


    async def _durable_price(self, ticker: str) -> Optional[float]:
        """Last known close from storage, when the quote cache has expired."""
        symbol = str(ticker or "").upper().strip()
        if not symbol:
            return None

        # Crypto: newest entry of the one-minute candle list.
        try:
            newest = await self.redis.raw.lindex(f"sentinel:candles:1m:{symbol}", 0)
            if newest:
                text = newest if isinstance(newest, str) else newest.decode("utf-8")
                close = json.loads(text).get("close")
                if close is not None:
                    return float(close)
        except Exception as _exc:
            swallowed("agents.base._durable_price", _exc)

        # Equities: the most recent bar this platform recorded.
        try:
            if self.db:
                rows = await self.db.query(
                    "SELECT close FROM tradfi_bars WHERE ticker = $1 "
                    "ORDER BY time DESC LIMIT 1",
                    symbol,
                )
                if rows and rows[0].get("close") is not None:
                    return float(rows[0]["close"])
        except Exception as e:
            self.logger.debug(f"Durable price lookup failed for {symbol}: {e}")

        return None



    # What counts as an entity having been targeted. Matches the partial index
    # on events(anomaly_score DESC, occurred_at DESC) WHERE anomaly_score > 0.5,
    # so the lookup below uses it rather than scanning.
    APPEARANCE_ANOMALY_FLOOR = 0.5

    @staticmethod
    def _entity_claim(text: str) -> str:
        """The entity a free-text prediction is actually naming.

        Deliberately narrow. Two annotations recur because the model appends its
        own commentary to the name -- "CSN5086 (Centrality Multiplier: 1.00x)"
        and "MEA305 Entity" -- and both name a real entity that an exact match
        would miss. Nothing fuzzier is done here on purpose: keyword and
        substring matching is what made the old resolution signals fire on 89%
        of events and resolve nothing honestly.
        """
        claim = str(text or "").strip()
        if "(" in claim:
            claim = claim.split("(", 1)[0].strip()
        if claim.lower().endswith(" entity"):
            claim = claim[: -len(" entity")].strip()
        return claim

    async def _score_entity_appearance(self, pred: "AgentPrediction") -> Optional[bool]:
        """Was the entity the agent named actually targeted inside the horizon?

        Unlike a price call, absence is a real answer here: the horizon elapsed
        and the named entity did not turn up in anything anomalous. That is what
        lets these predictions score wrong rather than merely go unresolved, and
        it is the whole reason the wargamer's record could never move.

        The distinction that makes the negative honest is between an entity the
        platform never sees at all and one it sees and had nothing to report.
        The first cannot be judged and returns None; only the second is False.
        Scoring an unmatchable name as wrong would grade the agent on whether
        its phrasing happened to match a database column.
        """
        if not self.db:
            return None

        claim = self._entity_claim(pred.ticker)
        if not claim:
            return None

        try:
            created = datetime.fromisoformat(pred.created_at)
            if created.tzinfo is None:
                created = created.replace(tzinfo=timezone.utc)
            deadline = created + timedelta(hours=pred.time_horizon_hours)

            # Is this an entity this platform can observe at all? Asked without
            # a time bound, because the question is whether it is visible, not
            # whether it was busy.
            known = await self.db.query(
                """
                SELECT 1 FROM events
                WHERE upper(primary_entity_name) = upper($1)
                   OR upper(primary_entity_id)   = upper($1)
                LIMIT 1
                """,
                claim,
            )
            if not known:
                self.logger.debug(
                    "Prediction %s names %r, which this platform has never "
                    "observed; left unresolved rather than scored wrong.",
                    pred.prediction_id[:8], claim,
                )
                return None

            hit = await self.db.query(
                """
                SELECT 1 FROM events
                WHERE occurred_at > $1 AND occurred_at <= $2
                  AND anomaly_score > $3
                  AND (upper(primary_entity_name) = upper($4)
                       OR upper(primary_entity_id) = upper($4))
                LIMIT 1
                """,
                created, deadline, self.APPEARANCE_ANOMALY_FLOOR, claim,
            )
            return bool(hit)
        except Exception as e:
            # Uncounted rather than guessed, the same rule the price scorers use.
            self.logger.debug("Could not score entity appearance for %s: %s",
                              pred.prediction_id[:8], e)
            return None

    async def _score_categorical(self, pred: "AgentPrediction") -> Optional[bool]:
        """Did the predicted outcome lead its field at the horizon?

        Resolved against the market's own closing distribution, which is the only
        settlement signal this deployment actually receives. None whenever the
        distribution is missing or too close to call, so an unresolved race is
        uncounted rather than guessed.
        """
        if not pred.predicted_outcome:
            return None
        distribution = await self._latest_outcome_distribution(pred.market_key or pred.ticker)
        if not distribution:
            return None

        ranked = sorted(distribution.items(), key=lambda kv: kv[1], reverse=True)
        leader, leader_p = ranked[0]
        runner_up_p = ranked[1][1] if len(ranked) > 1 else 0.0
        if leader_p - runner_up_p < self.OUTCOME_DECISION_MARGIN:
            return None             # still a contest, not a result

        pred.resolved_outcome = leader
        correct = leader.strip().lower() == pred.predicted_outcome.strip().lower()

        # Close the calibration loop. Without a settled outcome the tracker can
        # compute divergence but never a Brier score, which is why skill_report()
        # answered with an explicit "no resolved markets" note instead of a
        # number -- the one thing it exists to produce.
        try:
            from services.reasoning.market_calibration import MarketCalibrationTracker
            tracker = MarketCalibrationTracker(self.redis)
            await tracker.resolve(
                f"{pred.market_key or pred.ticker}:{pred.predicted_outcome}",
                1 if correct else 0,
            )
        except Exception as e:
            self.logger.debug(f"Could not resolve paired forecast: {e}")

        return correct

    async def _latest_outcome_distribution(self, market_key: str) -> Optional[Dict[str, float]]:
        """Current odds across a market's outcomes, as written by enrichment."""
        if not market_key:
            return None
        try:
            raw = await self.redis.raw.get(f"sentinel:prediction:outcomes:{market_key}")
            if not raw:
                return None
            parsed = json.loads(raw if isinstance(raw, str) else raw.decode("utf-8"))
            if not isinstance(parsed, dict) or not parsed:
                return None
            out: Dict[str, float] = {}
            for name, prob in parsed.items():
                try:
                    out[str(name)] = float(prob)
                except (TypeError, ValueError):
                    continue
            return out or None
        except Exception:
            return None




    async def _execute_with_telemetry(
        self,
        message: dict,
        system_prompt: str,
        user_prompt: str,
        schema: Optional[Type[BaseModel]] = None,
        temperature: float = 0.1,
        model: Optional[str] = None,
        fallback_model: Optional[str] = None,      # None: the agent's own
        num_predict: Optional[int] = None,
        cache_ttl: Optional[int] = None,
    ) -> Any:
        
        # Budget first: before telemetry, before the producer starts, before any
        # work at all. One inference on this host measured 482 seconds, so the
        # swarm can perform roughly 180 a day against an input of tens of
        # thousands. Without a limit each agent queued behind an eight-minute
        # call, committed nothing, and its consumer fell further behind than it
        # advanced -- 395,000 messages of backlog on one topic alone.
        #
        # The budget is shared per model, not per agent: these processes talk to
        # one single-threaded Ollama, so a per-agent limit would multiply by the
        # number of agents and rebuild the queue it exists to prevent.
        # The message's own anomaly score decides whether this candidate is
        # worth the slot. Passing it is what turns the budget from
        # first-come-first-served into a selection: the parameter existed and no
        # caller had ever filled it, so "which twenty events of a hundred and
        # fifty thousand get analysed" was answered by arrival timing alone.
        # Agents whose model calls are switched off answer "no verdict" at once,
        # before the budget is touched, so they never queue ahead of the stock
        # tier. None is the same answer every caller already handles for an
        # inference that reached no decision -- unlike a shed, it is not retried.
        if llm_disabled_for(getattr(self, "name", "")):
            return None
        _score = _message_score(message)
        if _score is not None:
            _score = _score * await self._budget_weight()
        # The budget meters the local CPU. A call a hosted route can take now
        # skips the slot but not the importance bar, and only within this
        # agent's hourly share of hosted calls: on 29 Oct, with neither, the
        # stock correlation agent made 732 calls and spent every free quota
        # by mid-morning. Past its share, or when no hosted step has room, a
        # call is admitted through the local budget as before.
        _raw = getattr(self.redis, "raw", self.redis)
        _reserve = 0.0 if self.name in hosted_priority() else HOSTED_RESERVE
        # HOSTED_GATE_FIX (default off): the share is only looked at here and counted after the bar, so a refused candidate spends
        # none of it. Off, the share is counted before the bar, as before.
        _gate_fix = hosted_gate_fix_enabled()
        _share = self._hosted_share_left if _gate_fix else self._hosted_turn
        # The random draw (RANDOM_ADMIT_SHARE, off by default): some admissions skip the ranking so that ranking can be tested against chance.
        _random = False
        if random_admit_share():
            _picked = await self._inference_budget.random_pick(_score)
            if _picked is False:
                self._log_gate(message, _score, False, "random_slot", "not_drawn", True)
                raise InferenceShed(self.name, model or self.model)
            _random = _picked is True
        # A hosted model with a hosted backup moves to it when its own quota has no room; the client alone only retries the same model.
        _backup = getattr(self, "fallback_model", None)
        if (_backup and hosted_llm.is_hosted(_backup) and hosted_llm.is_hosted(model or self.model)
                and not await hosted_llm.has_capacity(_raw, model or self.model, reserve=_reserve)):
            # The backup, else whichever pool model has room; with none, the backup as before.
            for _step in dict.fromkeys((_backup, *agent_pool())):
                if await hosted_llm.has_capacity(_raw, _step, reserve=_reserve):
                    model = _step
                    break
            else:
                model = _backup
        # Every model is full: an agent that may (llm_rotation.py) waits for the first to reopen, once its candidate has passed the bar.
        _bar_passed = False
        _plan = plan_for(self.name)
        if (_plan.wait_sec and not local_model_on() and _backup and hosted_llm.is_hosted(model or self.model)
                and not await hosted_llm.has_capacity(_raw, model or self.model, reserve=_reserve) and await self._hosted_share_left(_raw)):
            _bar_passed = _random or await self._inference_budget.passes_bar(_score, _message_domain(message))
            if not _bar_passed:
                self._log_gate(message, _score, False, "hosted", "below_bar")
                raise InferenceShed(self.name, model or self.model)
            model = await hosted_llm.wait_for_any(_raw, dict.fromkeys((self.model, _backup, *agent_pool())), 1000, _plan.wait_sec, _reserve) or model
        _hosted = (await hosted_llm.has_capacity(_raw, model or self.model, reserve=_reserve)
                   and await _share(_raw))
        if _hosted and not _random and not _bar_passed and not await self._inference_budget.passes_bar(_score, _message_domain(message)):
            self._log_gate(message, _score, False, "hosted", "below_bar")
            raise InferenceShed(self.name, model or self.model)
        if _hosted and _gate_fix:
            _hosted = await self._hosted_turn(_raw)
        if not _hosted and (hosted_llm.is_hosted(model or self.model) or not local_model_on()):
            self._log_gate(message, _score, False, "hosted", "hosted_unavailable", _random)
            raise InferenceShed(self.name, model or self.model)
        if not _hosted and not await self._inference_budget.try_acquire(
            score=_score,
            domain=_message_domain(message),
            **({"skip_bar": True} if _random else {}),
        ):
            self._log_gate(message, _score, False, "local", getattr(self._inference_budget, "last_refusal", "") or "refused", _random)
            raise InferenceShed(self.name, model or self.model)
        _why = "random" if _random else getattr(self._inference_budget, "last_pass", "")
        self._log_gate(message, _score, True, "hosted" if _hosted else "local", _why if isinstance(_why, str) and _why else "admitted", _random)
        if random_admit_share():
            self._inference_budget.mark_admitted()

        start_time = time.monotonic()
        # Fallback to a UUID if no event_id is present (e.g., scheduled tasks)
        run_id = message.get("event_id", str(uuid.uuid4())[:8])
        
        try:
            if not getattr(self._producer, "_started", False):
                await self._producer.start()

            await self._producer.send(
                Topics.TELEMETRY, 
                {
                    "agent": self.name, 
                    "status": "THINKING", 
                    "task_id": run_id,
                    "trace_id": message.get("trace_id", "unknown"),
                    "system_prompt_length": len(system_prompt),
                    "user_prompt_length": len(user_prompt)
                }
            )
        except Exception as telemetry_err:
            # A status message only. Raised here it skipped the release of the model slot claimed above.
            swallowed("agents.base.thinking_telemetry", telemetry_err, self.logger)
        
        # Lazy initialize LLM client if agent was dispatched out-of-band without run()
        if self._llm is None:
            from shared.utils.ollama import OllamaClient, OLLAMA_TIMEOUT
            if self._session is None or self._session.closed:
                connector = aiohttp.TCPConnector(limit=5, ttl_dns_cache=300)
                self._session = aiohttp.ClientSession(connector=connector, timeout=OLLAMA_TIMEOUT)
            self._llm = OllamaClient(self._session, self.model, redis_client=self.redis_client)

        # A hosted admission holds no local slot. If the client falls to the local model (a 429, an error, a retry on a local fallback), it claims the
        # slot first, once, or the work is shed like any other candidate that finds the slot busy.
        _fell_to_local = False

        async def _claim_local_slot() -> None:
            nonlocal _fell_to_local
            if _fell_to_local:
                return
            if not await self._inference_budget.try_acquire(score=_score, domain=_message_domain(message), skip_bar=True):      # the bar was passed above
                self._log_gate(message, _score, False, "local", "hosted_unavailable_slot_busy")
                raise InferenceShed(self.name, model or self.model)
            _fell_to_local = True

        _gate_token = before_local_inference.set(_claim_local_slot) if _hosted else None

        # MODEL_ANSWERS_WHOLE: an agent that names no budget gets one that fits its schema, and the second round is one call, not three.
        _whole = switches.set_on(switches.MODEL_ANSWERS_WHOLE)
        _predict = num_predict or 512
        _second: Dict[str, Any] = {"num_predict": max(768, _predict * 2)}
        if _whole:
            _predict = num_predict or answer_budget(schema.model_json_schema() if schema is not None else None)
            _second = {"num_predict": max(_predict, min(max(768, _predict * 2), LARGE_MODEL_MAX_TOKENS)), "max_retries": 1}

        # 2. Execute LLM with Pydantic Enforcement & Truncation Fallback Retry
        try:
            response = await self._llm.infer(
                system_prompt=system_prompt,
                user_prompt=user_prompt,
                schema=schema,
                temperature=temperature,
                model=model or self.model,
                fallback_model=fallback_model or self.fallback_model,
                num_predict=_predict,
                cache_ttl=cache_ttl,
                allow_hosted=_hosted,
            )
        except SchemaViolationError as err:
            self.logger.warning(f"LLM inference schema/truncation error ({err}). Executing temperature-decayed fallback retry...")
            try:
                response = await self._llm.infer(
                    system_prompt=system_prompt + "\nIMPORTANT: Return valid, complete, and un-truncated JSON adhering strictly to the schema.",
                    user_prompt=user_prompt,
                    schema=schema,
                    temperature=0.0,
                    # A hosted model's retry stays on that model. This call's own default is the local model, so an agent built with no
                    # fallback was still retried locally and the local answer graded as the hosted one (until 29 Nov 2026).
                    model=retry_model(model or self.model, fallback_model or self.fallback_model, _backup),
                    fallback_model=fallback_model or self.fallback_model,
                    **_second,
                    cache_ttl=cache_ttl,
                    allow_hosted=_hosted,
                )
            except Exception as retry_err:
                await self._producer.send(
                    Topics.TELEMETRY,
                    {
                        "agent": self.name,
                        "status": "FAILED",
                        "task_id": run_id,
                        "latency_ms": round((time.monotonic() - start_time) * 1000, 2),
                        "error": f"Original: {err} | Retry: {retry_err}",
                    }
                )
                raise
        except Exception as err:
            await self._producer.send(
                Topics.TELEMETRY,
                {
                    "agent": self.name,
                    "status": "FAILED",
                    "task_id": run_id,
                    "latency_ms": round((time.monotonic() - start_time) * 1000, 2),
                    "error": str(err),
                }
            )
            raise
        finally:
            # The slot was claimed for the worst case -- a worker that claims and
            # never returns -- and that is the only thing the full cooldown is
            # protecting against. This inference has now either produced
            # something or failed, so continuing to hold the slot for the
            # remaining minutes rations nothing and idles the model server.
            #
            # In `finally` rather than after the success path because a failed
            # inference held the budget exactly as long as a successful one, and
            # a tier that is erroring is the last one that should also be
            # blocking every other agent from trying. Only when this call
            # claimed the slot: a hosted call did not, and shortening the key
            # would cut another agent's claim short.
            if _gate_token is not None:
                before_local_inference.reset(_gate_token)
            if not _hosted or _fell_to_local:
                await self._inference_budget.finish()

        answered_by = last_answered_by.get()
        CURRENT_ANSWERED_BY.set(answered_by)
        if hasattr(response, "model_dump"):
            output_payload = response.model_dump()
        elif hasattr(response, "dict"):
            output_payload = response.dict()
        else:
            output_payload = {"raw_text": str(response)}

        # Counted, never rejected or rewritten: numbers outside their scale and repeated list entries (shared/utils/llm_output_checks.py).
        for problem in output_problems(output_payload):
            noted(f"agents.{self.name}.model_output_check", "a model answer holds a number outside its scale or a repeated entry; kept as answered",
                  self.logger, detail=problem, variant=problem.split("=")[0])

        # Counted beside the answer and stored with it; never a reason to withhold one (shared/utils/figure_check.py).
        try:
            figures = (await asyncio.to_thread(check_answer, output_payload, f"{system_prompt}\n{user_prompt}", str(run_id)))._asdict()
        except Exception as e:
            swallowed("agents.base.figure_check", e, self.logger)
            figures = {}

        # 3. Log beginning snippet of agent output and emit telemetry
        elapsed_ms = round((time.monotonic() - start_time) * 1000, 2)
        try:
            out_str = json.dumps(output_payload, separators=(',', ':'), default=str)
        except Exception:
            out_str = str(output_payload)
        preview_text = out_str[:10] + "..." if len(out_str) > 10 else out_str
        self.logger.info(f"✅ [{self.name}] Inference completed ({elapsed_ms}ms) | Output: {preview_text}")

        await self._producer.send(
            Topics.TELEMETRY, 
            {
                "agent": self.name, 
                "status": "COMPLETE",
                "task_id": run_id,
                "latency_ms": elapsed_ms,
                "answered_by": answered_by,
                "figures_checked": figures.get("checked"),
                "figures_unsupported": figures.get("unsupported"),
                "figure_inputs": figures.get("inputs"),
                "output_payload": output_payload
            }
        )
        return response


    def _log_gate(self, message: Dict[str, Any], score: Optional[float], admitted: bool, route: str, reason: str,
                  random_control: bool = False) -> None:
        """Records one model-gate decision. It never changes the decision, and never raises into the call."""
        try:
            log = getattr(self, "_gate_log", None)
            if log is None:
                log = self._gate_log = GateLog(getattr(self, "db", None))
            log.add(gate_row(self.name, message, score, admitted, route, reason, random_control=random_control))
        except Exception as e:
            swallowed(f"agents.{self.name}.log_gate", e, self.logger)

    async def close(self):
        """Cleanly close all Kafka connections upon agent shutdown."""
        if getattr(self, "_gate_log", None) is not None:
            await self._gate_log.flush()
        if hasattr(self, "_consumer") and self._consumer:
            try:
                await self._consumer.close()
            except Exception as _exc:
                swallowed("agents.base.close", _exc)
        if hasattr(self, "_producer") and self._producer:
            try:
                await self._producer.close()
            except Exception as _exc:
                swallowed("agents.base.close", _exc)
        if hasattr(self, "_dlq") and self._dlq:
            try:
                await self._dlq.close()
            except Exception as _exc:
                swallowed("agents.base.close", _exc)
