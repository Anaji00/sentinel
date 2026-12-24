"""Recording a prediction, and finding out whether it was right.

Extracted from `base.py`, which carried 3,356 lines and 53 methods on one class
that every agent inherits whole. Four defects in this audit were changes to
shared behaviour that could not be reasoned about locally, and this group is
the most self-contained seam in it: a prediction is recorded, a horizon
elapses, a price or an outcome settles it, and a scorecard moves.

A mixin rather than a collaborator object, deliberately. The methods here call
siblings that stayed behind -- `_scorecard_key`, `_durable_price`,
`_score_categorical`, `_execute_with_telemetry`, `current_regime` -- and read
`self.redis`, `self.db`, `self.name` and `self.logger`. A mixin keeps every one
of those resolving exactly as before, so this move changes no behaviour and no
call site. Threading those dependencies through a constructor would have been a
rewrite wearing a refactor's clothes.

`base.py` imports the module-level names back, so every existing
`from services.agents.base import AgentPrediction` still resolves.
"""

from __future__ import annotations

import json
import math
from contextvars import ContextVar
import logging
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field, field_validator

from shared.utils.candles import candle_cache_key
from shared.utils.deadline_price import deadline_of, is_late, oldest_acceptable_bar, oldest_benchmark_bar
from shared.utils.ollama import DEFAULT_MODEL
from shared.utils import context_tag, grade_rule
from shared.utils.agent_standing import influences
from shared.utils.excess_return import sessions_held
from shared.utils.quiet_failures import dropped, noted, swallowed
from shared.utils.equities import asset_class, is_macro_asset, is_major_crypto
from shared.utils.market_cap import DEFAULT_MIN_MARKET_CAP_USD, is_large_cap
from shared.utils.quote_cache import parse_quote, quote_key

# SPY's last minute bar at or before a moment, no older than deadline_price allows: the market's price when a prediction was made, for grading it net of
# the market. Unbounded, a gap in the bars gave a days-old price as that moment's, and the gap's whole market move was netted into the call.
_SPY_AT_SQL = "SELECT close FROM tradfi_bars WHERE ticker = 'SPY' AND time <= $1 AND time >= $2 ORDER BY time DESC LIMIT 1"
# The bar that stands for a late call's deadline: not after it, and no older than deadline_price allows.
_PRICE_AT_SQL = "SELECT close FROM tradfi_bars WHERE ticker = $1 AND time <= $2 AND time >= $3 ORDER BY time DESC LIMIT 1"

# How far an entry may sit from the ticker's live quote and still be its price.
MAX_ENTRY_DEVIATION = 0.15

logger = logging.getLogger("agent.predictions")


DIRECTION_UP = frozenset({"up", "bullish", "long", "buy", "positive"})


DIRECTION_DOWN = frozenset({"down", "bearish", "short", "sell", "negative"})


DIRECTION_FLAT = frozenset({"flat", "neutral", "unchanged", "hold", "sideways"})


def _as_probability_value(value):
    """A model-supplied probability, normalised to 0-1.

    Shared by AgentPrediction and AgentBulletin so the two cannot diverge
    again. Normalises rather than raises: both recorders swallow exceptions and
    return quietly, so raising would convert a recoverable value into a
    silently missing record.
    """
    try:
        number = float(value)
    except (TypeError, ValueError):
        return value
    if 1.0 < number <= 100.0:
        number /= 100.0
    return min(1.0, max(0.0, number))


UNPROVEN_BRIER = 0.5


MIN_CONSENSUS_WEIGHT = 0.1




def canonical_direction(value) -> Optional[str]:
    """"up", "down", "flat", or None when the word says nothing directional.

    None is a real answer: "uncertain" is not a direction, and turning it into
    one would invent a claim in order to score it.
    """
    token = str(value or "").strip().lower()
    if token in DIRECTION_UP:
        return "up"
    if token in DIRECTION_DOWN:
        return "down"
    if token in DIRECTION_FLAT:
        return "flat"
    return None


class _QuoteCacheMiss(Exception):
    """The one-hour quote cache had nothing. Storage is asked next."""


# The correlation a handler is working on, so the predictions it records can name their source. Set by the handler per message (a ContextVar, so concurrent messages do not
# mix); read in record_prediction. 99% of resolved predictions had no correlation_id before this, so no replay could say which correlation produced a call (13 Nov 2026).
CURRENT_CORRELATION_ID: ContextVar[Optional[str]] = ContextVar("current_correlation_id", default=None)


def with_correlation_id(features: Optional[Dict[str, Any]], current: Optional[str]) -> Dict[str, Any]:
    """The features with the source correlation id added when one is known and the caller did not set it."""
    out = dict(features or {})
    if current and "correlation_id" not in out:
        out["correlation_id"] = str(current)
    return out


# What the handler was reading when it made a call: a raw event or a correlation. Most calls start from an event, which has no correlation_id, so the id above alone
# left almost every call untraceable (10 of 686 baseline calls, 14 to 21 Nov 2026). Set for every agent in SentinelAgent._dispatch.
CURRENT_SOURCE: ContextVar[Optional[Dict[str, Any]]] = ContextVar("current_prediction_source", default=None)


def source_of(message: Any) -> Dict[str, Any]:
    """The source fields a message supports: kind, the event id (a correlation's trigger), its type (a correlation's rule) and the score it
    carried when the agent read it. Empty when the message names no event."""
    if not isinstance(message, dict):
        return {}
    is_correlation = bool(message.get("correlation_id") and message.get("rule_id"))
    event_id = message.get("trigger_event_id") if is_correlation else message.get("event_id")
    if not event_id:
        return {}
    out: Dict[str, Any] = {"source_kind": "correlation" if is_correlation else "event", "source_event_id": str(event_id)}
    kind = message.get("rule_id") if is_correlation else message.get("type")
    if kind:
        out["source_type"] = str(kind)
    # A message without a numeric score is ordinary, not a failure: the field is simply left out.
    score = message.get("confidence_score" if is_correlation else "anomaly_score")
    if isinstance(score, (int, float)) and not isinstance(score, bool):
        out["source_score"] = float(score)
    return out


def with_source(features: Optional[Dict[str, Any]], source: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """The features with the source fields added; anything the caller set is kept."""
    return {**(source or {}), **(features or {})}


# What shared context the current model answer's prompt carried (shared/utils/context_tag.py). Set by the agent after its answer, cleared with each message.
CURRENT_SHARED_CONTEXT: ContextVar[Optional[Dict[str, Any]]] = ContextVar("current_shared_context", default=None)

# The model whose answer the current calls come from (shared/utils/ollama.last_answered_by); None for a call no model made.
CURRENT_ANSWERED_BY: ContextVar[Optional[str]] = ContextVar("current_answered_by", default=None)

# The kinds of evidence that answer cited (shared/utils/stock_evidence.cited_kinds); None where the agent has no evidence card.
CURRENT_EVIDENCE_CITED: ContextVar[Optional[List[str]]] = ContextVar("current_evidence_cited", default=None)


def set_prediction_source(message: Any) -> None:
    """Names the message the current task is working on. Every variable is always set, so nothing carries over to the next message."""
    CURRENT_CORRELATION_ID.set(str(message.get("correlation_id") or "") or None if isinstance(message, dict) else None)
    CURRENT_SOURCE.set(source_of(message))
    CURRENT_SHARED_CONTEXT.set(None)
    CURRENT_ANSWERED_BY.set(None)
    CURRENT_EVIDENCE_CITED.set(None)


_CALL_COLUMNS = ("prediction_id, predicted_target, confidence, occurred_at, agent_name, ticker, direction, entry_price, horizon_hours, "
                 "correlation_id, source_event_id, source_type, source_score, related_correlation_id, stated_confidence, answered_by")
_CALL_PARAMS = ", ".join(f"${i}" for i in range(1, 17))
# The strongest, newest alert on the stock in the day before a call. Pattern records restate other alerts and a person's
# request is not one.
_RELATED_ALERT_SQL = """
    SELECT correlation_id::text AS id FROM correlations
    WHERE primary_entity_id = $1 AND detected_at > NOW() - INTERVAL '24 hours'
      AND rule_id IS DISTINCT FROM 'USER_SCENARIO_REQUEST' AND coalesce(rule_id, '') NOT LIKE 'PATTERN\\_%'
    ORDER BY alert_tier DESC, detected_at DESC LIMIT 1
"""
_INSERT_PENDING_SQL = f"INSERT INTO agent_predictions ({_CALL_COLUMNS}) VALUES ({_CALL_PARAMS}) ON CONFLICT DO NOTHING"
_EVIDENCE_SQL = "UPDATE agent_predictions SET evidence_cited = $2::text[] WHERE prediction_id = $1"
_COMPLETE_SQL = ("UPDATE agent_predictions SET resolved_at = NOW(), outcome_correct = $3, brier_score = $4 "
                 "WHERE prediction_id = $1 AND agent_name = $2 AND resolved_at IS NULL RETURNING id")
_INSERT_RESOLVED_SQL = (f"INSERT INTO agent_predictions ({_CALL_COLUMNS}, resolved_at, outcome_correct, brier_score) "
                        f"VALUES ({_CALL_PARAMS}, NOW(), $17, $18) ON CONFLICT DO NOTHING")


_BAR_ROW_SQL = ("SELECT after_call_spy, after_call_graded_at, after_call_attempts FROM agent_predictions "
                "WHERE prediction_id = $1 AND agent_name = $2 LIMIT 1")
# Used only when AGENT_GRADE_RULE is on: they name the rule a row was judged under (migration for agent_predictions.grade_rule).
_COMPLETE_RULE_SQL = ("UPDATE agent_predictions SET resolved_at = NOW(), outcome_correct = $3, brier_score = $4, grade_rule = $5 "
                      "WHERE prediction_id = $1 AND agent_name = $2 AND resolved_at IS NULL RETURNING id")
_INSERT_RESOLVED_RULE_SQL = (f"INSERT INTO agent_predictions ({_CALL_COLUMNS}, resolved_at, outcome_correct, brier_score, grade_rule) "
                             f"VALUES ({_CALL_PARAMS}, NOW(), $17, $18, $19) ON CONFLICT DO NOTHING")
# A call recorded without a verdict keeps resolved_at empty, so no hit rate counts it as a miss.
_MARK_SQL = "UPDATE agent_predictions SET grade_rule = $3 WHERE prediction_id = $1 AND agent_name = $2 AND resolved_at IS NULL"


class AgentPrediction(BaseModel):
    """Tracked prediction for self-calibration."""
    prediction_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    agent_name: str
    ticker: str
    direction: str  # "up", "down", "flat" -- price predictions only
    conviction: float

    @field_validator("conviction", mode="before")
    @classmethod
    def _as_probability(cls, value):
        """Conviction is a probability. Some callers hand it a percentage.

        The first prediction this system ever recorded read:

            quant_trading_engine  DOTUSDT  up  conviction=55.0

        Every consumer treats this as 0-1 -- the wargamer divides its cascade
        probability by 100 before arriving here, and the quant engine's own risk
        tiering tests `< 0.6` and `< 0.8`. A 55.0 is therefore not merely
        weighted 55x too heavily: it is above every threshold, so a model saying
        "55% confident" was read as maximum conviction and given the widest
        risk-reward tier.

        The value came from a model filling a bare `float` field, so the fix
        belongs on the shared contract rather than on the one caller that
        happened to expose it -- the next recorder would have the same problem.
        Normalised rather than rejected: record_prediction swallows exceptions
        and returns "", so raising here would turn a recoverable value into a
        silently missing prediction, which is the failure this whole path was
        just dug out of.
        """
        return _as_probability_value(value)
    time_horizon_hours: int = 24
    entry_price: float = 0.0
    target_price: float = 0.0
    # What was known when the call was made, kept with its outcome. This is the
    # training set meta-labeling needs (Lopez de Prado): a classifier over these
    # features, fitted on scored predictions, estimates which computed plays are
    # worth taking. Empty for predictions that carry none.
    features: Dict[str, Any] = Field(default_factory=dict)
    # Categorical predictions. Not every question the platform reasons about is a
    # two-sided price bet: a nomination race prices one leg per candidate, and
    # "up or down on candidate X" is not the claim an analyst is making. When
    # outcome_space is populated the prediction is about *which* outcome wins,
    # and `direction` does not describe it.
    # What kind of claim this is, so the resolver does not have to infer it.
    #
    # The wargamer names an entity it expects to be targeted next; that is not a
    # price bet, and it was being handed to the directional scorer, which asks
    # for a price on "airlines, airports" and gives up. It also passes
    # entry_price=0.0, and the scorer's first guard rejects a falsy entry price,
    # so those predictions returned None before anything was even looked up.
    # Recorded, stored, never once resolved.
    #
    # Defaulted to "price" so every prediction already in Redis keeps the exact
    # behaviour it had.
    prediction_kind: str = "price"
    # Which performance partition this claim belongs to.
    #
    # `update_scorecard(strategy=...)` writes the strategy and strategy/regime
    # cards that `get_conditional_scorecard` reads, and nothing in the tree ever
    # passed one -- so those partitions never existed, every lookup fell through
    # to the global card, and the quant engine's Kelly sizing used the 0.55
    # prior for every position it has ever sized. The prediction has to carry
    # the partition for the resolver to be able to write it.
    strategy: Optional[str] = None
    outcome_space: List[str] = Field(default_factory=list)
    predicted_outcome: Optional[str] = None
    market_key: Optional[str] = None
    resolved_outcome: Optional[str] = None
    created_at: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    verified: bool = False
    outcome_correct: Optional[bool] = None


# A coin flip's Brier score on a yes/no call: the bar an agent's record must beat.
COIN_FLIP_BRIER = 0.25

# Strategies whose claims are graded apart from the agent's own record: their
# outcomes write only the strategy card, and the resolved row is stored under
# "<agent>.<label>", so neither the consensus weight nor the inference budget
# moves on them. Sympathy movers (30 Oct 2026) are the stock correlation
# agent's second claim per assessment, about other stocks.
# The exposure baseline (4 Nov 2026) is the same pairs' answer with no model: what
# the agent has to beat for its direction call to be worth a slot.
# The evidence baseline (5 Nov 2026) is the two stored signals with a measured
# next-session reading, also with no model.
# The analyst's calls on sharp moves (18 Dec 2026) have their own pass mark, so they are kept out of its ordinary record.
# The stock agent's own calls on pairs where the free rules disagree or the board flags the stock (registered 15 Dec 2026, item 5) are their own series.
SIDE_STRATEGIES = {"disagree:": "disagree", "sympathy:": "sympathy", "baseline:": "baseline", "evidence:": "evidence", "analyst_shock": "shock"}

NO_MODEL_LABELS = ("baseline", "evidence")


def side_label(strategy: Optional[str]) -> Optional[str]:
    """The label a side claim is graded under, or None for the agent's own calls."""
    for prefix, label in SIDE_STRATEGIES.items():
        if strategy and str(strategy).startswith(prefix):
            return label
    return None


def consensus_weight_for(brier_score: float, resolved: Optional[int] = None) -> float:
    """How much an agent's opinion counts, given its calibration.

    One function so the stored default and the value written at calibration
    time cannot drift apart, which is exactly what had happened: the default
    said 1.0 and this formula says 0.5 for the same Brier score.

    Once an agent has CALIBRATION_MIN_RESOLVED resolved calls its weight is its
    Brier skill against a coin flip, 1 - Brier / 0.25, floored at zero (28 Oct
    2026). As 1 - Brier, an agent worse than chance (Brier 0.30) still counted
    0.70 in the consensus; now it counts nothing until its record recovers.
    """
    try:
        bs = float(brier_score)
    except (TypeError, ValueError):
        bs = UNPROVEN_BRIER
    if not math.isfinite(bs):
        return 0.0 if (resolved is not None and resolved >= CALIBRATION_MIN_RESOLVED) else MIN_CONSENSUS_WEIGHT
    if resolved is not None and resolved >= CALIBRATION_MIN_RESOLVED:
        return round(max(0.0, min(1.0, 1.0 - bs / COIN_FLIP_BRIER)), 4)
    return max(MIN_CONSENSUS_WEIGHT, 1.0 - bs)


def standing(card: "AgentScorecard") -> str:
    """earning (better than a coin flip on a proven record), demoted (worse), or unproven."""
    if card.predictions_made < CALIBRATION_MIN_RESOLVED:
        return "unproven"
    return "earning" if card.brier_score < COIN_FLIP_BRIER else "demoted"


# Resolved predictions before an agent's record caps what it may claim.
CALIBRATION_MIN_RESOLVED = 20


def calibrated_conviction(stated: float, card: "AgentScorecard") -> float:
    """Stated conviction, capped at the hit rate the agent's record supports.

    Measured over the thirty days to 4 October: the wargamer stated 0.89 on
    average and was right 54% of the time; quant stated 1.00 on calls that went
    0 for 8 on the downside. Both scored a Brier worse than a coin flip (0.346
    and 0.463 against 0.25), and that stated number is what bulletins, alerts
    and the consensus engine read. The cap is the Laplace-smoothed hit rate, so
    a short record moves it gently; below CALIBRATION_MIN_RESOLVED it does not
    apply. An agent whose record is below 0.5 says so.
    """
    try:
        stated = float(stated)
    except (TypeError, ValueError):
        return stated
    if not math.isfinite(stated):
        return 0.5
    made = int(getattr(card, "predictions_made", 0) or 0)
    if made < CALIBRATION_MIN_RESOLVED:
        return stated
    supported = (int(getattr(card, "predictions_correct", 0) or 0) + 1) / (made + 2)
    return round(min(stated, supported), 4)


class AgentScorecard(BaseModel):
    """Performance tracking for agent self-calibration."""
    agent_name: str
    predictions_made: int = 0
    predictions_correct: int = 0
    predictions_wrong: int = 0
    mean_conviction_on_correct: float = 0.0
    mean_conviction_on_wrong: float = 0.0
    brier_score: float = UNPROVEN_BRIER  # Lower is better (0=perfect, 1=worst)
    # Derived from the starting Brier rather than set to 1.0.
    #
    # It was 1.0, and update_scorecard sets it to consensus_weight_for(brier).
    # An agent that had never resolved a prediction therefore carried the weight
    # of a flawless one -- only a Brier of 0.0 reaches 1.0 -- and the moment it
    # resolved its first prediction the weight halved to 0.5.
    #
    # The consensus engine multiplies this by 10 to get an evidence count for
    # Subjective Logic fusion, so an unevaluated agent moved the fused opinion
    # twice as hard as one measured at the same Brier it starts from. Absence of
    # evidence was being read as evidence of accuracy, and it was not a
    # theoretical exposure: there are no scorecards in Redis at all, so every
    # agent in the swarm is currently weighted through this default.
    consensus_weight: float = consensus_weight_for(UNPROVEN_BRIER)
    # earning | unproven | demoted (standing()); a demoted agent's weight is zero.
    standing: str = "unproven"
    last_calibrated_at: Optional[str] = None


# Seven days from 26 Nov 2026 (was 12 h): the host slept 44 h and every open call expired unjudged, with no row anywhere. Safe because a late call is
# now priced at its own deadline (shared/utils/deadline_price.py), however late the sweep gets to it.
PREDICTION_RESOLUTION_BUFFER_SEC = int(
    os.getenv("PREDICTION_RESOLUTION_BUFFER_SEC", str(7 * 86400))
)


def _is_resolvable(pred) -> bool:
    """Whether a prediction could ever be scored, however long it is held.

    A directional price prediction needs a positive entry to compare against.
    Categorical and entity-appearance predictions do not, so they are never
    retired on this basis.
    """
    kind = str(getattr(pred, "prediction_kind", "") or "price")
    if kind != "price" or (getattr(pred, "outcome_space", None) or []):
        return True
    try:
        entry = float(getattr(pred, "entry_price", 0) or 0)
    except (TypeError, ValueError):
        return False
    return entry > 0


# How long a scorecard survives without a new outcome.
#
# Seven days, and the platform was then down for nine: every scorecard in Redis
# expired, the API returned an empty list, and every agent's consensus weight
# fell back to the unproven default -- the platform forgot which of its agents
# had been right. A track record is the long-run asset here; it also has a
# durable copy in agent_predictions, which `rebuild_scorecard_if_missing` reads.
SCORECARD_TTL_SEC = 90 * 86400


def fold_outcome(card: "AgentScorecard", prediction_correct: bool, conviction: float) -> "AgentScorecard":
    """Apply one resolved outcome to a scorecard. Pure; the caller persists it.

    One function for the live update and the rebuild from history, so the two
    cannot compute a track record differently.
    """
    card.predictions_made += 1
    if prediction_correct:
        card.predictions_correct += 1
        n = card.predictions_correct
        card.mean_conviction_on_correct = (card.mean_conviction_on_correct * (n - 1) + conviction) / n
    else:
        card.predictions_wrong += 1
        n = card.predictions_wrong
        card.mean_conviction_on_wrong = (card.mean_conviction_on_wrong * (n - 1) + conviction) / n
    outcome = 1.0 if prediction_correct else 0.0
    total = card.predictions_made
    card.brier_score = (card.brier_score * (total - 1) + (conviction - outcome) ** 2) / total
    card.consensus_weight = consensus_weight_for(card.brier_score, total)
    card.standing = standing(card)
    card.last_calibrated_at = datetime.now(timezone.utc).isoformat()
    return card


class PredictionScoringMixin:
    """Everything about making a forecast and being graded on it."""

    async def _related_alert(self, ticker: str) -> Optional[str]:
        if not getattr(self, "db", None):
            return None
        try:
            row = await self.db.query_one(_RELATED_ALERT_SQL, str(ticker).upper())
            return str(row["id"]) if row else None
        except Exception as e:
            swallowed(f"agents.{self.name}.related_alert", e, self.logger)
            return None

    async def record_prediction(
        self,
        ticker: str,
        direction: str,
        conviction: float,
        entry_price: float,
        target_price: float = 0.0,
        time_horizon_hours: int = 24,
        prediction_kind: str = "price",
        strategy: Optional[str] = None,
        outcome_space: Optional[List[str]] = None,
        predicted_outcome: Optional[str] = None,
        market_key: Optional[str] = None,
        features: Optional[Dict[str, Any]] = None,
        min_cap_usd: float = DEFAULT_MIN_MARKET_CAP_USD,
    ) -> str:
        """
        Records a prediction for later verification.
        Returns the prediction_id.

        A repeat of a standing call is not a second forecast. The quant engine
        re-derives the same plays on every run, and with nothing to stop it the
        same claim was stored again each time: of six predictions recorded, two
        pairs were byte-identical duplicates of one another. That inflates the
        count, and it double-weights the scorecard that the consensus engine
        reads -- an agent repeating itself would outrank one that was right.
        """
        # Phase 6 hard boundary: bar-less physical entities (flight callsigns, vessel
        # names, towns, agencies where asset_class is None) MUST NEVER enter price-graded
        # agent_predictions.
        if prediction_kind == "price" and asset_class(ticker) is None:
            dropped(
                f"agents.{self.name}.barless_entity",
                "non-tradable physical entity (asset_class is None); not recorded in price predictions",
                self.logger,
                detail=str(ticker),
            )
            return ""

        # Calls only on companies of at least $10bn (raised from $1bn 11 Nov 2026). Macro
        # instruments and crypto are not company stocks and are not gated; an
        # unknown capitalisation is not large (market_cap.is_large_cap). Only the analyst's
        # sharp-move series passes a lower floor ($1bn, A1 of 16 Dec 2026).
        if prediction_kind == "price" and not is_macro_asset(ticker) and not is_major_crypto(ticker) \
                and not await is_large_cap(self.redis, ticker, min_cap_usd):
            dropped(f"agents.{self.name}.below_min_market_cap", "a call on a company under the size floor; not recorded",
                    self.logger, detail=str(ticker))
            return ""

        # An entry price that is not this ticker's price is not a prediction.
        #
        # Under the model-written advisory a play could name a peer while its
        # entry was the triggering ticker's price: BP, GE and EWZ all recorded at
        # 38.41, AAPL at 11.02 against 334. Each resolved against its own
        # ticker's moves and polluted the scorecard Kelly reads. Refused here,
        # whoever the caller is, when a live quote says the entry is far off.
        if prediction_kind == "price" and entry_price and entry_price > 0:
            try:
                quoted = parse_quote(await self.redis.raw.get(quote_key(ticker)))
            except Exception as e:
                quoted = None
                swallowed(f"agents.{self.name}.entry_sanity_quote", e, self.logger)
            if quoted and abs(entry_price / quoted - 1.0) > MAX_ENTRY_DEVIATION:
                dropped(
                    f"agents.{self.name}.entry_not_this_ticker",
                    "entry price far from the ticker's own quote; not recorded",
                    self.logger,
                    detail=f"{ticker} entry {entry_price} vs quote {quoted}",
                )
                return ""
        try:
            # One standing call per agent, ticker and direction. A genuine
            # change of view -- a reversal, or a new entry after the last
            # horizon lapsed -- still gets through, because the claim expires
            # with the prediction it guards.
            # A side claim (baseline, evidence, sympathy) is a different forecaster. On one shared key the baseline, recorded first, blocked the agent's own
            # call whenever the two agreed, so its record kept only its disagreements (0 of 64 same-day pairs shared a direction, 26 Nov 2026).
            label = side_label(strategy)
            claim_key = (
                f"sentinel:predictions:claim:{self.name}{f'.{label}' if label else ''}:"
                f"{str(ticker).upper()}:{str(direction).lower()}"
            )
            # A call over another horizon is another claim. The 24 h default keeps the unsuffixed key, so claims already standing still hold.
            if int(time_horizon_hours) != 24:
                claim_key += f":{int(time_horizon_hours)}h"
            claim_ttl = max(int(time_horizon_hours) * 3600, 3600)
            try:
                is_new = await self.redis.raw.set(claim_key, "1", nx=True, ex=claim_ttl)
                if not is_new:
                    # Counted: while this was a debug line, an agent's calls were dropped here for weeks with nothing to show it.
                    dropped(f"agents.{self.name}.{f'{label}.' if label else ''}duplicate_claim", "the same call already stands; not recorded again",
                            self.logger, detail=f"{ticker} {direction}")
                    return ""
            except Exception as e:
                # A failed claim must not lose the prediction. Recording a
                # duplicate is a smaller harm than dropping a forecast.
                self.logger.debug(f"Prediction dedupe claim failed for {ticker}: {e}")

            features = with_source(with_correlation_id(features, CURRENT_CORRELATION_ID.get()), CURRENT_SOURCE.get())
            # Most calls start from a raw event or a timed run, so they named no alert even when the stock had one that day
            # (10% linked, 13 Dec 2026).
            related = features.get("correlation_id") or (
                await self._related_alert(ticker) if prediction_kind == "price" else None)
            if related:
                features["related_correlation_id"] = str(related)
            # Kept because the cap below leaves nearly every call on one number.
            if isinstance(conviction, (int, float)) and math.isfinite(conviction):
                features["stated_confidence"] = float(conviction)

            # One series could mix the pool's models with nothing to tell them apart (24 Dec 2026).
            if label not in NO_MODEL_LABELS and CURRENT_ANSWERED_BY.get():
                features["answered_by"] = CURRENT_ANSWERED_BY.get()
            if label not in NO_MODEL_LABELS and CURRENT_EVIDENCE_CITED.get():
                features["evidence_cited"] = CURRENT_EVIDENCE_CITED.get()

            # Claimed at what this agent's record supports, not what it said.
            try:
                conviction = calibrated_conviction(conviction, await self.get_scorecard())
            except Exception as e:
                swallowed(f"agents.{self.name}.calibrate_conviction", e, self.logger)

            pred = AgentPrediction(
                agent_name=self.name,
                ticker=ticker.upper(),
                direction=direction,
                conviction=conviction,
                entry_price=entry_price,
                target_price=target_price,
                time_horizon_hours=time_horizon_hours,
                prediction_kind=prediction_kind,
                strategy=strategy,
                # A categorical claim -- which of several outcomes wins -- is
                # the only shape this platform can compare against a prediction
                # market, and the recorder had no parameter for it. So
                # outcome_space was always empty, `_record_paired_forecast`
                # returned at its first guard, `_score_categorical` was
                # unreachable, and MarketCalibrationTracker never recorded or
                # resolved anything, against thirteen live market-odds keys.
                outcome_space=list(outcome_space or []),
                predicted_outcome=predicted_outcome,
                market_key=market_key,
                features=features,
            )
            key = f"sentinel:predictions:{self.name}:{pred.prediction_id}"
            # Horizon plus a generous window to be resolved in.
            #
            # This was a two-hour buffer. The resolver sweeps every fifteen
            # minutes, so two hours is ample while the agent is running -- and
            # the agent is frequently not: deploys, restarts, a laptop
            # suspending overnight. Any of those spanning the wrong two hours
            # expires the prediction unresolved, and an unresolved prediction is
            # a wasted inference on a host that affords about twenty an hour.
            # The scorecards it would have fed are what weight the consensus
            # engine, so the loss compounds.
            #
            # Redis storage for a few extra hours is the cheapest thing in this
            # system. The buffer is sized for the outage, not the sweep.
            # The daily-bar rule holds a call for sessions, not days: thirty of them take six weeks.
            held_days = math.ceil(sessions_held(time_horizon_hours) * 1.5) if grade_rule.enabled() else 0
            ttl = max(
                time_horizon_hours * 3600 + PREDICTION_RESOLUTION_BUFFER_SEC,
                held_days * 86400 + PREDICTION_RESOLUTION_BUFFER_SEC,
                86400,
            )
            await self.redis.raw.set(key, pred.model_dump_json(), ex=ttl)
            await self._persist_pending_prediction(pred)
            await self._store_context_tag(pred)
            await self._publish_side_series(pred, label)

            # Index by ticker for fast lookup
            idx_key = f"sentinel:predictions:by_ticker:{ticker.upper()}"
            await self.redis.raw.sadd(idx_key, key)
            await self.redis.raw.expire(idx_key, ttl)

            # A categorical call on a market that prices the same outcome is a
            # paired forecast: Sentinel's probability for a named outcome beside
            # the market's, on one proposition and on the same 0-1 scale. That
            # is the only pairing in this system where both sides are answering
            # an identical question, so it is the one recorded.
            await self._record_paired_forecast(pred)

            self.logger.debug(f"Recorded prediction {pred.prediction_id}: {ticker} {direction} @ {conviction:.0%}")
            return pred.prediction_id
        except Exception as e:
            self.logger.warning(f"Failed to record prediction: {e}")
            return ""

    async def _publish_side_series(self, pred: "AgentPrediction", label: Optional[str]) -> None:
        """A side series the owner named in AGENT_PROVEN speaks under its own name, for as long as its call stands. None does while that is blank."""
        producer = f"{self.name}.{label}"
        if not label or pred.prediction_kind != "price" or not influences(producer):
            return
        from services.agents.base import AgentBulletin       # base imports this module

        ttl = max(int(pred.time_horizon_hours) * 3600, 3600)
        bulletin = AgentBulletin(agent_name=producer, bulletin_type="signal", primary_entity_id=pred.ticker, primary_entity_name=pred.ticker,
                                 ticker=pred.ticker, conviction=pred.conviction, expected_direction=canonical_direction(pred.direction),
                                 summary=f"{label} series: {pred.direction} on {pred.ticker}", ttl_seconds=ttl)
        try:
            await self.redis.raw.set(f"sentinel:bulletins:{producer}:signal:{pred.ticker}", bulletin.model_dump_json(), ex=ttl)
        except Exception as e:
            swallowed(f"agents.{producer}.bulletin", e, self.logger)

    async def _store_context_tag(self, pred: "AgentPrediction") -> None:
        """Keeps the shared-context tag beside a model call. The no-model side series carry none. Best-effort and counted."""
        tag = CURRENT_SHARED_CONTEXT.get()
        if not tag or side_label(pred.strategy) in NO_MODEL_LABELS:
            return
        try:
            await self.redis.raw.hset(context_tag.TAGS_KEY, pred.prediction_id, json.dumps(tag))
        except Exception as e:
            swallowed(f"agents.{self.name}.context_tag", e, self.logger)

    async def _record_paired_forecast(self, pred: "AgentPrediction") -> bool:
        """Files a Sentinel/market probability pair, when one genuinely exists.

        Only categorical predictions qualify. A price-direction call ("up on
        NVDA") has no market quoting the same proposition, and grading it
        against one would produce a Brier score for a question nobody asked --
        which is why MarketCalibrationTracker had no callers rather than a
        convenient one.
        """
        if not pred.outcome_space or not pred.predicted_outcome:
            return False
        market_key = pred.market_key or pred.ticker
        distribution = await self._latest_outcome_distribution(market_key)
        if not distribution:
            return False

        # The market's price for the very outcome the agent named.
        market_p = None
        target = pred.predicted_outcome.strip().lower()
        for name, price in distribution.items():
            if str(name).strip().lower() == target:
                market_p = float(price)
                break
        if market_p is None:
            return False

        try:
            from services.reasoning.market_calibration import (
                MarketCalibrationTracker,
                PairedForecast,
            )
        except Exception as e:
            self.logger.debug(f"Calibration tracker unavailable: {e}")
            return False

        tracker = MarketCalibrationTracker(self.redis)
        return await tracker.record_forecast(PairedForecast(
            market_id=f"{market_key}:{pred.predicted_outcome}",
            question=f"{market_key}: does '{pred.predicted_outcome}' win?",
            sentinel_probability=max(0.0, min(1.0, float(pred.conviction))),
            market_probability=max(0.0, min(1.0, market_p)),
            ticker=pred.ticker,
        ))

    async def update_scorecard(
        self,
        prediction_correct: bool,
        conviction: float,
        strategy: Optional[str] = None,
    ) -> None:
        """Updates the agent's scorecard with a verified prediction outcome.

        Writes both the global card and, when a strategy is named, the
        strategy/regime partition. Without the partitioned write the conditional
        cards would stay permanently empty and always fall back to global.
        """
        if not side_label(strategy):
            await self._apply_outcome(self._scorecard_key(), prediction_correct, conviction)

        if strategy:
            regime = await self.current_regime()
            await self._apply_outcome(
                self._scorecard_key(strategy=strategy), prediction_correct, conviction
            )
            if regime != "unknown":
                await self._apply_outcome(
                    self._scorecard_key(strategy=strategy, regime=regime),
                    prediction_correct, conviction,
                )

    async def rebuild_scorecard_if_missing(self) -> Optional[int]:
        """Rebuilds this agent's scorecard from agent_predictions when Redis lost it.

        Returns how many resolved predictions were folded in, or None when a
        scorecard already exists or there is no database to read. Also folds in
        outcomes that were graded straight into the table and never reached the
        scorecard -- the wargamer's next-target predictions are resolved by the
        telemetry worker, so 91 graded rows had never moved its record.

        A stored confidence of 0.0 is read as no stated confidence, at 0.5, the
        same rule the entity resolver applies: 29 early wargamer rows carry 0.0
        because the field was not filled, not because the agent was certain it
        was wrong.
        """
        key = self._scorecard_key()
        if not getattr(self, "db", None) or await self.redis.raw.exists(key):
            return None
        rows = await self.db.query(
            """
            SELECT confidence, outcome_correct
            FROM agent_predictions
            WHERE agent_name = $1 AND resolved_at IS NOT NULL AND outcome_correct IS NOT NULL
            ORDER BY resolved_at
            """,
            self.name,
        )
        if not rows:
            return 0
        card = AgentScorecard(agent_name=self.name)
        for r in rows:
            conf = r["confidence"]
            conviction = float(conf) if conf is not None and float(conf) > 0 else 0.5
            fold_outcome(card, bool(r["outcome_correct"]), max(0.0, min(1.0, conviction)))
        await self.redis.raw.set(key, card.model_dump_json(), ex=SCORECARD_TTL_SEC)
        self.logger.info(
            "Rebuilt %s's scorecard from %d resolved prediction(s): Brier %.3f, weight %.2f.",
            self.name, len(rows), card.brier_score, card.consensus_weight,
        )
        return len(rows)

    async def _apply_outcome(
        self,
        key: str,
        prediction_correct: bool,
        conviction: float,
    ) -> None:
        """Applies one outcome to the scorecard stored at *key*."""
        try:
            raw = await self.redis.raw.get(key)
            card = (AgentScorecard(**json.loads(raw if isinstance(raw, str) else raw.decode("utf-8")))
                    if raw else AgentScorecard(agent_name=self.name))
            fold_outcome(card, prediction_correct, conviction)

            await self.redis.raw.set(key, card.model_dump_json(), ex=SCORECARD_TTL_SEC)

            if card.predictions_made % 10 == 0:
                accuracy = card.predictions_correct / max(1, card.predictions_made)
                self.logger.info(
                    f"📊 SCORECARD [{self.name}] | Accuracy: {accuracy:.0%} "
                    f"| Brier: {card.brier_score:.3f} | Weight: {card.consensus_weight:.2f} "
                    f"| Correct Conviction: {card.mean_conviction_on_correct:.0%} "
                    f"| Wrong Conviction: {card.mean_conviction_on_wrong:.0%}"
                )

                # Overconfidence alert
                if card.mean_conviction_on_wrong > 0.7 and card.predictions_wrong > 5:
                    self.logger.warning(
                        f"⚠️ OVERCONFIDENCE DETECTED [{self.name}]: Mean conviction on wrong predictions "
                        f"is {card.mean_conviction_on_wrong:.0%}. Consider reducing conviction thresholds."
                    )
        except Exception as e:
            self.logger.warning(f"Failed to update scorecard: {e}")

    async def _latest_price(self, ticker: str) -> Optional[float]:
        """Most recent quote for a ticker, or None when nothing is known.

        None is a real answer here: resolving a prediction against a price we do
        not have would manufacture a track record out of nothing.
        """
        try:
            # The shared helper, which also strips. Building the key by hand here
            # dropped the .strip() the writer applies, so a ticker arriving
            # with whitespace looked up a key that is present and missed it.
            raw = await self.redis.raw.get(quote_key(ticker))
            if not raw:
                # A cache miss is the ordinary case, not the end of the search:
                # this key expires after an hour and predictions are resolved a
                # day later. Returning here is what made the fallback below
                # unreachable for exactly the tickers that needed it.
                raise _QuoteCacheMiss
            text = raw if isinstance(raw, str) else raw.decode("utf-8")

            # The collectors write a bare number here -- "93.23" -- not an
            # object. json.loads() parses that to a float perfectly happily, and
            # the old code then called .get("price") on it, raising
            # AttributeError into a bare `except Exception: return None`. So
            # this returned None for every ticker that existed, every time, and
            # the prediction resolver read that as "unverifiable, so uncounted":
            # no prediction was ever scored and no scorecard ever moved.
            try:
                quote = json.loads(text)
            except (ValueError, TypeError):
                quote = text

            if isinstance(quote, (int, float)):
                return float(quote)
            if isinstance(quote, str):
                return float(quote.strip())
            if isinstance(quote, dict):
                for field in ("price", "close", "last", "c"):
                    if quote.get(field) is not None:
                        return float(quote[field])
        except _QuoteCacheMiss:
            pass
        except Exception as _exc:
            swallowed("agents.base._latest_price", _exc)

        # The cache is not a price history.
        #
        # sentinel:quotes:latest carries a one-hour TTL, and a prediction with a
        # 24-hour horizon is resolved the next day -- by which time the key has
        # expired. Measured after the close: two quote keys survived for a
        # fifty-symbol watchlist. _score_directional reads None as "unverifiable,
        # so uncounted", so a prediction that survived eviction would still
        # never be scored, and no scorecard could ever move.
        #
        # Both fallbacks read what the system already stores durably rather than
        # adding anything: the crypto candle lists are trimmed rather than
        # expired, and tradfi_bars is the equity history the rest of the
        # platform measures against.
        return await self._durable_price(ticker)

    async def _retire_prediction(self, key: str, pred, reason: str) -> None:
        """Moves a permanently unresolvable prediction out of the resolver's path."""
        try:
            payload = pred.model_dump_json()
        except Exception:
            payload = "{}"
        try:
            pipe = self.redis.raw.pipeline()
            pipe.set(
                f"sentinel:predictions:retired:{self.name}:{pred.prediction_id}",
                payload, ex=7 * 86400,
            )
            pipe.delete(key)
            await pipe.execute()
            self.logger.info(
                "Retired prediction %s on %s: %s. It could not resolve at any "
                "point in the future, so it is no longer swept.",
                str(pred.prediction_id)[:8], pred.ticker, reason,
            )
        except Exception as e:
            self.logger.debug("Could not retire prediction %s: %s", key, e)

    async def _score_directional(self, pred: "AgentPrediction") -> Optional[bool]:
        """Was a price-direction call right? None when it cannot be judged.

        A flat close is not a win for "down". The original scoring said
        `moved_up = current > entry`, so an unchanged price scored every bearish
        call correct -- a free record for predicting nothing happens. An
        unchanged price answers no directional question and is left uncounted,
        unless the agent actually predicted flat.

        Resolved late, the call is priced at its own deadline or left unjudged
        (shared/utils/deadline_price.py).
        """
        late_deadline = self._late_deadline(pred)
        if late_deadline is None:
            current = await self._latest_price(pred.ticker)
        else:
            current = await self._price_at(pred.ticker, late_deadline)
            if current is None and self._first_report("no_deadline_price", pred):
                dropped(f"agents.{self.name}.no_deadline_price", "resolved late with no stored price at the deadline; left unresolved",
                        self.logger, detail=str(pred.ticker))
        if current is None:
            return None

        # `not pred.entry_price` was the guard here, and 0.0 is falsy.
        #
        # That was written for the wargamer, which records an entity claim with
        # entry_price=0.0 and has since been given its own scoring path. The
        # quant engine then began publishing price predictions with a zero
        # entry, and every one of them returned here before a price was looked
        # up -- unjudgeable, uncounted, so no scorecard was ever written and
        # every agent stayed pinned at the 0.5 unproven default in the fusion.
        #
        # A zero entry price is now a defect to report rather than a silent
        # skip: the producer is guarded, so one arriving means the guard was
        # bypassed. None is still returned, because scoring against a zero
        # denominator would be arithmetic on nothing.
        if pred.entry_price is None:
            return None
        if not isinstance(pred.entry_price, (int, float)) or pred.entry_price <= 0:
            self.logger.warning(
                "Prediction %s on %s carries a non-positive entry price (%r) and "
                "cannot be resolved. The producer should not have recorded it.",
                getattr(pred, "prediction_id", "?"), pred.ticker, pred.entry_price,
            )
            return None

        # Stored bars are re-downloaded after a split; the entry is the quote of the day. A late call is judged only if the bar at its creation still
        # agrees with that entry, or a 3:1 split would read as a 66% fall. Crypto does not split.
        if late_deadline is not None and not is_major_crypto(pred.ticker):
            made = await self._price_at(pred.ticker, late_deadline - timedelta(hours=pred.time_horizon_hours))
            if made is None or abs(made / pred.entry_price - 1.0) > MAX_ENTRY_DEVIATION:
                dropped(f"agents.{self.name}.entry_not_on_stored_bars", "late call whose entry the stored bars no longer confirm; left unresolved",
                        self.logger, detail=f"{pred.ticker} entry {pred.entry_price} bar {made}")
                return None

        direction = canonical_direction(pred.direction)
        # Relative, so the threshold means the same thing for a $3 stock and a
        # $3,000 one.
        move = (current - pred.entry_price) / abs(pred.entry_price)
        # And net of the market, for a stock. Graded on its raw move, every
        # "up" call on a stock was right in a rally whatever the stock did
        # against the market -- and these hit rates size positions (the quant
        # engine's Kelly) and weight agents in the consensus. The track record
        # already grades the same calls against SPY; the scorecards now agree.
        # Where SPY's move over the window is unknown, the call is left unjudged: on the raw move, a rally made every "up" call right (27 Nov 2026; until
        # then an on-time call was graded raw when either SPY price was missing). Crypto, macro instruments and SPY itself are not netted.
        if self._netted_against_market(pred):
            bench = await self._benchmark_move(pred, late_deadline)
            if bench is None:
                if self._first_report("no_benchmark", pred):
                    dropped(f"agents.{self.name}.no_benchmark", "no SPY price for the call's window; left unjudged", self.logger,
                            detail=str(pred.ticker))
                return None
            move -= bench

        if direction == "flat":
            return abs(move) <= self.FLAT_BAND
        if abs(move) <= self.FLAT_BAND:
            pred.resolved_outcome = "flat"     # priced and inside the band, unlike the other reasons for None (read by the judge-once rule)
            return None             # no move to judge a directional call against
        if direction == "up":
            return move > 0
        if direction == "down":
            return move < 0
        # An unrecognised direction used to be silently scored as "down", which
        # credited the agent for a word the resolver did not understand.
        self.logger.debug("Unscoreable direction %r on %s", pred.direction, pred.ticker)
        return None

    def _first_report(self, site: str, pred: "AgentPrediction") -> bool:
        """True the first time this process reports `site` for this call. An unjudged call is swept again every 15 minutes, and counting each sweep
        reported one call as hundreds."""
        seen = getattr(self, "_reported_calls", None)
        if seen is None:
            seen = self._reported_calls = set()
        key = (site, pred.prediction_id)
        if key in seen:
            return False
        seen.add(key)
        return True

    def _late_deadline(self, pred: "AgentPrediction") -> Optional[datetime]:
        """The call's deadline when it is being resolved too late for the live quote to stand for it, else None."""
        try:
            created = datetime.fromisoformat(pred.created_at) if isinstance(pred.created_at, str) else pred.created_at
            deadline = deadline_of(created, pred.time_horizon_hours)
        except (TypeError, ValueError) as e:
            swallowed("agents.prediction_scoring.deadline", e, self.logger)
            return None
        return deadline if is_late(deadline, datetime.now(timezone.utc)) else None

    async def _price_at(self, ticker: str, when: datetime) -> Optional[float]:
        """The stored price that stands for `when`, or None. Crypto reads the one-minute candle list, which keeps only the last few hours;
        everything else reads minute bars."""
        symbol = str(ticker or "").upper().strip()
        if not symbol:
            return None
        crypto = is_major_crypto(symbol)
        oldest = oldest_acceptable_bar(when, continuous=crypto)
        try:
            if crypto:
                for item in await self.redis.raw.lrange(candle_cache_key(symbol, "1m"), 0, -1) or []:
                    candle = json.loads(item if isinstance(item, str) else item.decode("utf-8"))
                    start = datetime.fromisoformat(candle["start_ts"])
                    if start <= when:                  # newest first: the first one not after the deadline decides
                        return float(candle["close"]) if start >= oldest else None
                return None
            if getattr(self, "db", None) is None:
                return None
            row = await self.db.query_one(_PRICE_AT_SQL, symbol, when, oldest)
            return float(row["close"]) if row and row.get("close") else None
        except Exception as e:
            swallowed("agents.prediction_scoring.price_at", e, self.logger)
            return None

    @staticmethod
    def _netted_against_market(pred: "AgentPrediction") -> bool:
        """Whether this call is graded net of SPY: a stock other than SPY itself."""
        from shared.utils.equities import asset_class

        ticker = str(pred.ticker or "").upper().strip()
        return bool(ticker) and ticker != "SPY" and asset_class(ticker) == "equity"

    async def _benchmark_move(self, pred: "AgentPrediction", until: Optional[datetime] = None) -> Optional[float]:
        """SPY's return from the prediction's creation to now (or to `until`, a late
        call's deadline), for a stock prediction; None for anything else or when
        either price is unknown."""
        db = getattr(self, "db", None)
        if not self._netted_against_market(pred) or db is None:
            return None
        try:
            created = datetime.fromisoformat(pred.created_at) if isinstance(pred.created_at, str) else pred.created_at
            row = await db.query_one(_SPY_AT_SQL, created, oldest_benchmark_bar(created))
            then = float(row["close"]) if row and row.get("close") else None
        except Exception as e:
            swallowed("agents.prediction_scoring.benchmark_then", e, self.logger)
            return None
        now = await self._latest_price("SPY") if until is None else await self._price_at("SPY", until)
        if not then or not now or then <= 0:
            return None
        return (now - then) / then

    async def _record_unresolvable(self, pred) -> None:
        """Track predictions that reached their horizon and could not be scored.

        Exposed beside the scorecard so a reader can tell a 70% hit rate over
        everything from a 70% hit rate over the two thirds that happened to be
        checkable.
        """
        try:
            raw = getattr(self.redis, "raw", self.redis)
            # Once per prediction, not once per sweep: an unjudged call is swept again every 15 minutes until it expires.
            first = await raw.set(f"sentinel:unjudged_counted:{pred.prediction_id}", "1", nx=True,
                                  ex=int(pred.time_horizon_hours) * 3600 + PREDICTION_RESOLUTION_BUFFER_SEC)
            if not first:
                return
            day = datetime.now(timezone.utc).strftime("%Y%m%d")
            key = f"sentinel:scorecard:{self.name}:unresolvable:{day}"
            pipe = raw.pipeline()
            pipe.incr(key)
            pipe.expire(key, 30 * 86400)
            await pipe.execute()
        except Exception as e:
            self.logger.debug("Could not record an unresolvable prediction: %s", e)

    async def resolve_due_predictions(self) -> int:
        """Scores this agent's predictions whose horizon has elapsed.

        Returns how many were resolved. A prediction with no price to check
        against is left alone rather than guessed at; it expires on its own TTL
        and simply never counts, which is the honest outcome for something that
        cannot be verified.
        """
        resolved = 0
        try:
            pattern = f"sentinel:predictions:{self.name}:*"
            keys = [k async for k in self.redis.raw.scan_iter(match=pattern, count=200)]
        except Exception as e:
            self.logger.debug(f"Could not scan predictions: {e}")
            return 0

        now = datetime.now(timezone.utc)
        for key in keys:
            try:
                raw = await self.redis.raw.get(key)
                if not raw:
                    continue
                pred = AgentPrediction(**json.loads(
                    raw if isinstance(raw, str) else raw.decode("utf-8")
                ))
                if pred.verified:
                    continue

                created = datetime.fromisoformat(pred.created_at)
                if created.tzinfo is None:
                    created = created.replace(tzinfo=timezone.utc)
                if (now - created).total_seconds() < pred.time_horizon_hours * 3600:
                    continue        # still open; the market has not answered yet

                judged_under = None
                if grade_rule.enabled() and self._graded_on_bars(pred):
                    verdict = await self._bar_verdict(pred)
                    if verdict == grade_rule.WAIT:
                        continue        # the daily-bar grade is not in yet; nothing has failed
                    if verdict == grade_rule.UNPRICED:
                        await self._record_unresolvable(pred)
                    if verdict in (grade_rule.FLAT, grade_rule.UNPRICED):
                        await self._record_without_verdict(key, pred, verdict)
                        continue
                    correct, judged_under = verdict == grade_rule.RIGHT, grade_rule.BAR
                elif pred.prediction_kind == "entity_appearance":
                    correct = await self._score_entity_appearance(pred)
                elif pred.outcome_space:
                    # Only the latest odds are stored, so a late categorical call cannot be settled as of its deadline.
                    correct = None if self._late_deadline(pred) else await self._score_categorical(pred)
                else:
                    correct = await self._score_directional(pred)
                if correct is None:
                    # Unverifiable *this time* is not the same as unverifiable
                    # forever. A prediction whose entry price is non-positive
                    # can never resolve however long it is kept, and six of the
                    # eight records in the live corpus were exactly that --
                    # re-read, re-judged and re-logged on every fifteen-minute
                    # sweep, keeping three quarters of the corpus the scorecards
                    # depend on permanently unusable.
                    #
                    # Retired rather than deleted: the record is kept briefly
                    # under a distinct key so a person can see what was
                    # discarded and why, and it stops being offered to the
                    # resolver.
                    if grade_rule.enabled() and pred.resolved_outcome == "flat" and pred.prediction_kind == "price" and not pred.outcome_space:
                        await self._record_without_verdict(key, pred, grade_rule.FLAT)      # judged once (audit R3)
                        continue

                    if not _is_resolvable(pred):
                        await self._retire_prediction(key, pred, "non-positive entry price")
                        continue

                    # Uncounted, and now counted as uncounted.
                    #
                    # Skipping these silently is a selection filter if
                    # verifiability correlates with outcome, and it does:
                    # _score_directional returns None when a durable price
                    # cannot be fetched, and prices go missing for illiquid,
                    # halted and delisted names -- disproportionately where a
                    # directional call goes wrong. Failures were therefore
                    # dropped from the denominator more often than successes,
                    # and the resulting win rate feeds kelly_criterion as
                    # win_probability. A survivorship-biased hit rate becomes a
                    # position size.
                    #
                    # The prediction still is not scored -- inventing an outcome
                    # would be worse -- but the rate is now visible beside the
                    # scorecard, so the bias can be seen instead of inferred.
                    await self._record_unresolvable(pred)
                    continue        # unverifiable for now, so uncounted

                # P4 (owner-approved 20 Nov 2026): a prediction whose durable row is already resolved moves no scorecard a second time. The
                # Redis copy can be rewritten unverified after resolution, and the sweep then resolves it again: SR-20261117-001 was persisted
                # 6 times with outcomes t,t,t,t,f,t, and each pass folded one more outcome into the Brier score, the hit rate and, through
                # them, the consensus weight and Kelly's win probability.
                if await self._already_resolved(pred):
                    dropped(f"agents.{self.name}.re_resolved", "prediction already has a resolved durable row; the scorecard was not updated twice",
                            self.logger, detail=str(pred.prediction_id))
                    pred.verified = True
                    pred.outcome_correct = correct
                    await self.redis.raw.set(key, pred.model_dump_json(), ex=86400)
                    continue
                await self.update_scorecard(
                    prediction_correct=correct,
                    conviction=pred.conviction,
                    # The partition the claim was made under, so the
                    # strategy and strategy/regime cards actually get written.
                    strategy=pred.strategy,
                )

                pred.verified = True
                pred.outcome_correct = correct
                # Durable, not only in Redis.
                #
                # update_scorecard writes to Redis; three readers query
                # `agent_predictions` in Postgres for resolved_at, direction,
                # ticker and outcome_correct, and nothing ever wrote them.
                # measured_base_rate returned the non-informative 0.5 prior for
                # every Subjective Logic projection the platform has ever made,
                # _observed_win_rate returned None for every Kelly fraction, and
                # the swarm route saw nothing. The outcome exists here; this is
                # where it becomes durable.
                if grade_rule.enabled() and judged_under is None:
                    judged_under = grade_rule.LIVE
                await self._persist_resolved_prediction(pred, correct, judged_under)
                # Kept briefly after resolution so a scorecard dispute can be
                # traced back to the predictions behind it.
                await self.redis.raw.set(key, pred.model_dump_json(), ex=86400)
                resolved += 1
            except Exception as e:
                self.logger.debug(f"Could not resolve prediction {key}: {e}")

        if resolved:
            self.logger.info(
                "Resolved %s prediction(s) for %s against realised prices", resolved, self.name
            )
        return resolved

    def _graded_on_bars(self, pred: "AgentPrediction") -> bool:
        """Whether the daily-bar grade covers this call: a stock other than SPY, called up or down (services/agents/excess_grading.py)."""
        return (pred.prediction_kind == "price" and not pred.outcome_space and canonical_direction(pred.direction) in ("up", "down")
                and self._netted_against_market(pred) and getattr(self, "db", None) is not None)

    async def _bar_verdict(self, pred: "AgentPrediction") -> str:
        """The daily-bar rule's answer for a call past its horizon (shared/utils/grade_rule.py). A call with no stored row (made before rows were stored at
        record time, or whose first write failed) gets one, so the grader can reach it."""
        try:
            row = await self.db.query_one(_BAR_ROW_SQL, str(pred.prediction_id), self._row_values(pred)[4])
        except Exception as e:
            swallowed(f"agents.{self.name}.bar_verdict", e, self.logger)
            return grade_rule.WAIT
        if not row:
            await self._persist_pending_prediction(pred)
        return grade_rule.bar_verdict(canonical_direction(pred.direction), row, self.FLAT_BAND)

    async def _record_without_verdict(self, key: str, pred: "AgentPrediction", rule: str) -> None:
        """Flat, or never priceable: recorded once, moves no scorecard, and is not looked at again."""
        if getattr(self, "db", None) is not None:
            try:
                await self.db.execute(_MARK_SQL, str(pred.prediction_id), self._row_values(pred)[4], rule)
            except Exception as e:
                swallowed(f"agents.{self.name}.record_without_verdict", e, self.logger)
        noted(f"agents.{self.name}.judged_without_verdict", "a call recorded flat or as never priceable; no scorecard moved", self.logger,
              detail=f"{pred.ticker} {rule}", variant=rule)
        pred.verified = True
        pred.resolved_outcome = rule
        await self.redis.raw.set(key, pred.model_dump_json(), ex=86400)

    async def _already_resolved(self, pred: "AgentPrediction") -> bool:
        """True when `agent_predictions` already holds a resolved row for this prediction under this agent's name (the same name the insert writes).
        An unreadable table is not evidence either way: counted, and the old behaviour (score it) stands."""
        if not self.db:
            return False
        try:
            name = str(self.name) + (f".{side_label(pred.strategy)}" if side_label(pred.strategy) else "")
            row = await self.db.query_one(
                "SELECT 1 AS found FROM agent_predictions WHERE prediction_id = $1 AND agent_name = $2 AND resolved_at IS NOT NULL LIMIT 1",
                str(pred.prediction_id), name)
            return bool(row)
        except Exception as e:
            swallowed(f"agents.{self.name}._already_resolved", e, self.logger)
            return False

    def _row_values(self, pred: "AgentPrediction") -> tuple:
        """The columns a call's durable row holds from the moment it is made, in _CALL_COLUMNS order."""
        features = pred.features or {}
        label = side_label(pred.strategy)
        return (
            str(pred.prediction_id),
            str(pred.ticker),
            float(pred.conviction),
            datetime.fromisoformat(pred.created_at) if isinstance(pred.created_at, str) else pred.created_at,
            str(self.name) + (f".{label}" if label else ""),
            str(pred.ticker),
            canonical_direction(pred.direction) or str(pred.direction or ""),
            float(pred.entry_price or 0.0),
            int(pred.time_horizon_hours or 0),
            str(features.get("correlation_id")) if features.get("correlation_id") else None,
            features.get("source_event_id"),
            features.get("source_type"),
            features.get("source_score"),
            features.get("related_correlation_id"),
            features.get("stated_confidence"),
            features.get("answered_by"),
        )

    async def _persist_pending_prediction(self, pred: "AgentPrediction") -> None:
        """Writes the call's durable row when it is made, unresolved (27 Nov 2026).

        The row used to be written only at resolution, so a call whose Redis copy expired while nothing could score it left no trace (a laptop asleep
        from 24 to 26 Nov lost a session of calls). With the row stored, the daily-bar grader can grade it whatever happens to the live resolver.
        Price calls only: other kinds have no stock return to grade. Best-effort and counted: the Redis copy still drives the resolver."""
        if not getattr(self, "db", None) or pred.prediction_kind != "price" or pred.outcome_space:
            return
        if canonical_direction(pred.direction) not in ("up", "down"):
            return
        try:
            await self.db.execute(_INSERT_PENDING_SQL, *self._row_values(pred))
        except Exception as e:
            swallowed(f"agents.{self.name}._persist_pending_prediction", e, self.logger)
            return
        cited = (pred.features or {}).get("evidence_cited")
        if not cited:
            return
        try:                                                 # its own write: a call is never lost over what it cited
            await self.db.execute(_EVIDENCE_SQL, str(pred.prediction_id), cited)
        except Exception as e:
            swallowed(f"agents.{self.name}.evidence_cited", e, self.logger)

    async def _persist_resolved_prediction(self, pred: "AgentPrediction", correct: bool, rule: Optional[str] = None) -> None:
        """Writes a resolved prediction to the durable record its readers query.

        The row written when the call was made is completed; a call with none (made before 27 Nov, or whose first write failed) is inserted whole.
        Best-effort: a scorecard that has already been updated must not be lost
        because the archive write failed, and the Redis copy remains the
        authority for the resolver itself.
        """
        if not self.db:
            return
        try:
            brier = round((float(pred.conviction) - (1.0 if correct else 0.0)) ** 2, 6)
            values = self._row_values(pred)
            named = () if rule is None else (rule,)
            completed = await self.db.query_one(_COMPLETE_SQL if rule is None else _COMPLETE_RULE_SQL, values[0], values[4], bool(correct), brier, *named)
            if not completed:
                await self.db.execute(_INSERT_RESOLVED_SQL if rule is None else _INSERT_RESOLVED_RULE_SQL, *values, bool(correct), brier, *named)
        except Exception as e:
            # Counted, not whispered. This is the durable record three separate
            # readers depend on -- the measured base rate, the per-ticker win
            # rate behind Kelly, and the swarm view -- so losing a write here
            # silently is how they came to be empty in the first place.
            swallowed(f"agents.{self.name}._persist_resolved_prediction", e, self.logger)

    async def verify_ticker_with_reasoning(self, ticker: str) -> bool:
        """
        Reasoning Service:
        Uses an LLM agentic verification step to double-check that a symbol is a valid 
        primary US common equity (or BTC) and NOT a derivative ETF, option, or crypto altcoin.
        """
        from shared.utils.equities import is_major_crypto, is_supported_asset, is_valid_primary_equity

        if not ticker or not isinstance(ticker, str):
            return False

        clean_ticker = ticker.strip().upper()
        if not is_supported_asset(clean_ticker):
            return False

        # A crypto major needs no model call: membership of the collected set is
        # the whole question, and it is answered deterministically above.
        if is_major_crypto(clean_ticker):
            return True

        class TickerVerificationDecision(BaseModel):
            valid: bool
            asset_type: str
            rationale: str

        prompt = f"""
        You are an institutional market metadata verification service.
        Verify if the symbol '{clean_ticker}' is a valid primary US common equity (e.g. AAPL, NVDA, TSLA) or Bitcoin (BTC).
        
        Strict Rules:
        - If '{clean_ticker}' is a YieldMax, Roundhill, Defiance, T-REX, GraniteShares, or any derivative ETF of a primary equity, set valid=false.
        - If '{clean_ticker}' is a crypto token this platform does not collect, set valid=false.
        - If '{clean_ticker}' is an option, warrant, preferred share, or invalid token, set valid=false.
        - If '{clean_ticker}' is a legitimate primary operating company stock or BTC, set valid=true.
        
        Return ONLY valid JSON.
        Schema: {{"valid": boolean, "asset_type": "string", "rationale": "string"}}
        """

        try:
            decision = await self._execute_with_telemetry(
                message={"system": "ticker_verification", "ticker": clean_ticker},
                system_prompt="You are an institutional market metadata verification service.",
                user_prompt=prompt,
                schema=TickerVerificationDecision,
                temperature=0.0,
                num_predict=128,
                fallback_model=DEFAULT_MODEL
            )

            if decision.valid:
                self.logger.info(f"✅ REASONING VERIFICATION PASSED: {clean_ticker} verified as {decision.asset_type}. Rationale: {decision.rationale}")
                return True
            else:
                self.logger.warning(f"⚠️ REASONING VERIFICATION REJECTED: {clean_ticker} rejected as {decision.asset_type}. Rationale: {decision.rationale}")
                return False
        except Exception as e:
            self.logger.warning(f"Ticker reasoning verification fallback for {clean_ticker}: {e}")
            return is_valid_primary_equity(clean_ticker)

