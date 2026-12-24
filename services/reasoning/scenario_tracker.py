"""
services/reasoning/scenario_tracker.py
 
Monitors active scenarios for resolution signals.
 
Every 30 minutes:
  - Fetches all HYPOTHESIS and DEVELOPING scenarios from DB
  - For each scenario, checks if any watch or deny signals have appeared
  - Updates status and confidence accordingly
  - Confirms or denies based on threshold
 
Watch signal = specific observable event that would confirm a hypothesis.
Deny signal  = specific observable event that would refute it.
 
Both are written by the scenario writer. The words are matched against recent
headlines, so "confirmed" means the words were found, not that the forecast was
right. Since 24 Dec 2026 nothing learns from it (shared/utils/scenario_labels.py),
and a signal with a direction, a size or a stored measure is not matched here at
all: shared/utils/scenario_claims.py settles those on daily bars.
"""
 
import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Optional, Tuple
 
from shared.utils import scenario_claims, scenario_labels, switches
from shared.db import get_redis
from shared.utils.confidence_calibration import backfill_from_resolved, record_resolution
from shared.utils.focus import offer_focus
from shared.utils.quiet_failures import swallowed
from shared.models import ScenarioStatus
from shared.kafka import Topics
from shared.utils.source_scorecard import update_source_scorecard
from .pattern_library import PatternLibrary
 
logger = logging.getLogger("reasoning.tracker")

_REFRESH_NARRATIVE_SQL = r"""
    UPDATE scenarios SET narrative_summary = regexp_replace(narrative_summary, 'Overall confidence \d{1,3}\s*%', 'Overall confidence ' || $1::int || '%')
    WHERE scenario_id = $2 AND narrative_summary ~ 'Overall confidence \d'
"""

from .calibration_harness import DynamicBayesianCalibrator

CONFIRM_THRESHOLD = 65  # Confidence % above which we confirm a scenario
DENY_THRESHOLD = 25     # Confidence % below which we deny a scenario

# ── EXPIRY DECAY ─────────────────────────────────────────────────────────────
#
# A forecast that did not happen is wrong, and nothing here was saying so.
#
# Confidence moved only when a signal matched: a watch hit raised it, a deny hit
# lowered it. But the ordinary way a scenario is wrong is that the thing it
# predicted simply never occurs -- no deny signal fires, because nothing
# happened at all. Absence of the predicted event moved the number not at all.
#
# Measured over the corpus: 723 scenarios, 219 confirmed, 0 denied, and the
# lowest confidence ever recorded was 34 against a deny threshold of 25. The
# threshold was unreachable, so the confirm/deny loop was a confirm loop, and
# every calibration statistic derived from it -- the pattern library's outcome
# records, the Brier scores, the source scorecards -- was computed over a
# population from which the losses had been silently excluded.
#
# Decay is what makes DENY_THRESHOLD reachable. Past its own stated horizon, a
# scenario whose watch signals have not fired loses confidence per elapsed
# horizon, so a prediction that never came true eventually resolves as denied
# instead of sitting at "hypothesis" indefinitely -- the oldest was ten days old
# and still open.
SCENARIO_HORIZON_HOURS = {
    "immediate": 6,
    "24h": 24,
    "72h": 72,
    "1week": 168,
    "1month": 720,
}

# Used when a scenario states no horizon, or states one that is not recognised.
DEFAULT_HORIZON_HOURS = 72

# Confidence points lost per horizon elapsed without the predicted signals
# firing. At 12 a 50-point scenario reaches the deny threshold after roughly two
# unfulfilled horizons, which is a fair hearing rather than a hair trigger.
EXPIRY_DECAY_PER_HORIZON = 12

# Decay never starts before the horizon the scenario itself claimed. A 1-month
# forecast is not wrong on day two.
EXPIRY_GRACE_HORIZONS = 1.0

# An hour counts toward a horizon only if the platform was collecting in it.
#
# Decay measured wall-clock time, so an outage read as a forecast failing. On
# 1 October the platform came back after nine days down; the first sweeps
# denied 64 scenarios "with no predicted signal in 330-390h against a stated
# 72h horizon", each published as a rule_failure verdict -- and those verdicts
# retired three rules. Over the preceding thirty days only 239 of 720 hours had
# the platform collecting at all. Silence while nothing listened is not evidence.
OBSERVED_HOUR_MIN_EVENTS = 100
# The observed-hours query scans the events hypertable (~10s over 30 days), so
# one read serves a whole sweep.
OBSERVED_HOURS_CACHE_SEC = 600

# Decay already applied, read from the notes it left. Each sweep wrote the
# total overdue decay and subtracted it again, so a scenario that survived one
# decay lost the whole amount again thirty minutes later. Summing the notes
# gives what was actually taken; only the increase beyond it is applied now.
_DECAY_NOTE = re.compile(r"-(\d+) for an unfulfilled forecast")
# Decay handed back by a repair, so it is not counted as taken. Written when a
# denial measured across an outage was reversed on 1 October.
_RETURNED_NOTE = re.compile(r"\+(\d+) returned to an unobserved horizon")


def _applied_decay(history) -> int:
    """Total decay points this scenario's history records as already applied."""
    total = 0
    for entry in history or []:
        if isinstance(entry, str):
            try:
                entry = json.loads(entry)
            except ValueError:
                continue
        note = entry.get("notes") if isinstance(entry, dict) else None
        for m in _DECAY_NOTE.finditer(str(note or "")):
            total += int(m.group(1))
        for m in _RETURNED_NOTE.finditer(str(note or "")):
            total -= int(m.group(1))
    return max(0, total)


def _counted_signals(history) -> set:
    """Keys of the signals this scenario's history already counted. One event used to be counted again on every sweep for two days."""
    out = set()
    for entry in history or []:
        if isinstance(entry, str):
            try:
                entry = json.loads(entry)
            except ValueError:
                continue
        if isinstance(entry, dict):
            out.update(str(k) for k in entry.get("counted") or [])
    return out


def _signal_key(index: int, side: str, text) -> str:
    return f"{index}:{side}:{str(text).strip().lower()}"


def _matchable_by_words(signal) -> bool:
    """Whether finding the signal's words in a headline could say that it happened.

    Not when it carries a direction, a size or "absent", which a word search ignores, nor when stored daily data settles it. A bare
    sentence stored before signals had a shape still gets its keyword pass."""
    entity, text = _signal_parts(signal)
    if not entity:
        return bool(text)
    get = signal.get if isinstance(signal, dict) else lambda name: getattr(signal, name, None)
    if str(get("comparator") or "occurs") != "occurs" or get("threshold") is not None:
        return False
    return bool(_keywords(text)) and not scenario_claims.measured_by_rule(text)


def _keywords(text: str) -> list:
    """The words that must all appear: four letters or more, five at most. "deal" and "halt" used to be dropped as too short."""
    return [w for w in (raw.strip(".,;:()\"'").lower() for raw in text.split()) if len(w) > 3][:5]


def _signal_parts(signal) -> tuple:
    """(entity, text) from either shape a signal can arrive in.

    Structured signals are what the generator emits now: an entity, an
    observable, and optionally a comparator and threshold. Everything already
    stored is a bare sentence, and those keep working -- with no entity, which
    is exactly why they resolve so rarely.
    """
    # The observable is returned empty rather than falling back to the entity.
    # Substituting it made the entity its own keyword, so the query demanded
    # `headline ILIKE '%ethusdt%' AND primary_entity_id = 'ETHUSDT'` -- the same
    # fact twice, rejecting events correctly attributed to the entity whose
    # headline happens not to spell it.
    if isinstance(signal, dict):
        return (str(signal.get("entity") or "").strip(),
                str(signal.get("observable") or "").strip())
    entity = getattr(signal, "entity", None)
    if entity is not None:
        return (str(entity).strip(),
                str(getattr(signal, "observable", "") or "").strip())
    return "", str(signal or "")


def _checkable(signals) -> list:
    """The subset of signals that name something to look for.

    Returns everything when nothing is structured, so a scenario written before
    ResolutionSignal existed still gets its keyword pass rather than silently
    becoming unresolvable. It is only when a hypothesis has *some* named signals
    that the unnamed ones are dropped -- there, the named ones are strictly
    better evidence and the sentences only add noise.
    """
    named = [s for s in signals if _signal_parts(s)[0]]
    return named or list(signals)


def _as_datetime(value) -> Optional[datetime]:
    """A timezone-aware datetime from whatever the row actually carried.

    This was `if not isinstance(created, datetime): return 0, ""`, written as a
    defensive guard and behaving as an off switch: the database client returns
    `created_at` as a **string**, so every call returned zero and the expiry
    decay -- the mechanism that makes denial reachable at all -- did nothing
    from the moment it was deployed. Verified in the running container:
    `created_at type: str`. The tracker sweep examined a hundred scenarios aged
    between 113 and 272 hours, every one of them overdue, and updated none.
    Scenario status stayed at 219 confirmed and 0 denied.

    The logic had been driven against a synthetic datetime and never against the
    type production supplies. Accepting both is the fix; returning None only
    when the value genuinely cannot be read is what keeps the guard defensive
    without letting it be silent.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        # Postgres renders UTC as "+00" and ISO-8601 as "Z"; fromisoformat on
        # this runtime accepts neither without help.
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        elif len(text) > 3 and text[-3] in "+-" and ":" not in text[-3:]:
            text = text + ":00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            logger.debug("Could not read a timestamp from %r; no decay applied.", value)
            return None
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    return None


def _horizon_hours(hypotheses) -> int:
    """The longest horizon any of this scenario's hypotheses claimed.

    The longest, not the shortest: a scenario is not overdue until every branch
    of it is.
    """
    hours = 0
    for h in (hypotheses or []):
        if not isinstance(h, dict):
            continue
        raw = str(h.get("time_horizon") or "").strip().lower()
        hours = max(hours, SCENARIO_HORIZON_HOURS.get(raw, 0))
    return hours or DEFAULT_HORIZON_HOURS


def _expiry_decay(
    scenario: Dict,
    hypotheses,
    now: datetime,
    observed_hours: Optional[List[datetime]] = None,
    already_applied: int = 0,
) -> Tuple[int, str]:
    """Confidence lost to a horizon that passed without the predicted signals.

    Returns (points to apply now, note). Zero and an empty note while the
    scenario is still within the time it gave itself, or when the decay it has
    accrued has already been applied.

    `observed_hours` are the hours in which the platform was collecting; when
    given, only those count toward the horizon. `already_applied` is the decay
    previous sweeps took, so the same overdue time is never charged twice.
    """
    created = _as_datetime(scenario.get("created_at"))
    if created is None:
        return 0, ""

    horizon = _horizon_hours(hypotheses)
    wall_hours = (now - created).total_seconds() / 3600.0
    if observed_hours is not None:
        start = created.replace(minute=0, second=0, microsecond=0)
        elapsed_hours = float(sum(1 for h in observed_hours if h >= start))
    else:
        elapsed_hours = wall_hours
    horizons_elapsed = elapsed_hours / max(1.0, float(horizon))

    overdue = horizons_elapsed - EXPIRY_GRACE_HORIZONS
    if overdue <= 0:
        return 0, ""

    points = int(round(overdue * EXPIRY_DECAY_PER_HORIZON)) - int(already_applied or 0)
    if points <= 0:
        return 0, ""
    observed = (
        f" of collection ({wall_hours:.0f}h elapsed)" if observed_hours is not None else ""
    )
    return points, (
        f"No predicted signal in {elapsed_hours:.0f}h{observed} against a stated "
        f"{horizon}h horizon ({horizons_elapsed:.1f} horizons); "
        f"-{points} for an unfulfilled forecast"
    )



# How many open questions may be offered per sweep, and at what weight.
#
# Bounded because the focus set is a scarce, short-lived list and a sweep over
# five hundred scenarios would otherwise fill it with every entity any of them
# ever named. The conviction sits below an agent's own escalation: a scenario
# waiting on an entity is a reason to prefer it between equals, not a reason to
# outrank something an agent has actually judged urgent.
OPEN_QUESTION_LIMIT = 40
OPEN_QUESTION_CONVICTION = 0.55


def scenario_written_at(scenario: Dict) -> Optional[datetime]:
    """When the scenario was written, from its row (a datetime or an ISO string); None when it cannot be read."""
    value = scenario.get("created_at")
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _parse_hypotheses(raw) -> List[Dict]:
    """Safely decode hypotheses whether Postgres returned a list or a JSONB text string."""
    if raw is None:
        return []
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (ValueError, TypeError):
            return []
    if not isinstance(raw, list):
        return []
    return [h for h in raw if isinstance(h, dict)]


class ScenarioTracker:
    def __init__(self, db, producer=None, redis=None):
        self._db = db
        self._library = PatternLibrary(db)
        self._producer = producer
        self._redis = redis

    async def check_all(self):
        active = await self._fetch_active_scenarios()
        if not active:
            return
        
        # Both of these run before the sweep, not after it.
        #
        # They were at the end of this method, and in sixty minutes of live
        # running they fired zero times while two sweeps started. Each scenario
        # costs up to ten database queries and the sweep carries a hundred of
        # them against a 5.8 GB events table, so a pass does not finish inside
        # the 1,800-second interval -- and anything placed after the loop is
        # reached at the loop's cadence rather than the sweep's, which here
        # meant never.
        #
        # Neither depends on the loop's results: the open questions come from
        # `active`, which is already fetched, and the backfill reads resolved
        # scenarios straight from the database. Putting them first costs
        # nothing and makes them run every sweep.
        #
        # Third time this session I have written something correct into a place
        # nothing reaches. It is the defect this audit records more than any
        # other, and knowing that did not stop me doing it.
        await self._offer_open_questions(active)
        if scenario_labels.teach():
            try:
                await backfill_from_resolved(self._db, self._redis)
            except Exception as e:
                swallowed("reasoning.scenario_tracker.calibration_backfill", e, logger)

        logger.info(f"Checking {len(active)} active scenarios for resolution signals")
        for scenario in active:
            try:
                await self._check_scenario(scenario)
            except Exception as e:
                # A scenario here is a row (a mapping): reading it as an object raised again, inside the handler, and ended the whole sweep.
                logger.error(f"Error checking scenario {scenario.get('scenario_id')}: {e}")

    async def _offer_open_questions(self, active) -> None:
        """Publish the subjects unresolved scenarios are waiting on."""
        if self._redis is None:
            return
        wanted = set()
        for scenario in active:
            for h in _parse_hypotheses(scenario.get("hypotheses")):
                for sig in list(h.get("watch_signals") or []) + list(h.get("deny_signals") or []):
                    entity, _observable = _signal_parts(sig)
                    if entity:
                        wanted.add(entity)

        for entity in sorted(wanted)[:OPEN_QUESTION_LIMIT]:
            try:
                await offer_focus(
                    self._redis, entity,
                    conviction=OPEN_QUESTION_CONVICTION,
                    offered_by="scenario_tracker",
                )
            except Exception as e:
                swallowed("reasoning.scenario_tracker.offer_open_question", e, logger, detail=entity)

        if wanted:
            logger.info(
                "Open questions: %s entit(y/ies) that unresolved scenarios are "
                "waiting on, offered to the focus set. An event about one of "
                "these would move a belief rather than add another.",
                len(wanted),
            )
                
    async def _check_scenario(self, scenario: Dict):
        scenario_id = str(scenario["scenario_id"])
        hypotheses  = _parse_hypotheses(scenario.get("hypotheses"))
        original_confidence = int(scenario.get("confidence_overall") or 50)
        confidence = original_confidence

        watch_hits_by_index = {}
        deny_hits_by_index = {}
        notes = []
        counted = _counted_signals(scenario.get("confidence_history"))
        newly_counted = []
        any_watch_matchable = False

        for idx, h in enumerate(hypotheses):
            w_sigs = h.get("watch_signals") or []
            d_sigs = h.get("deny_signals") or []

            # Only signals that can actually be looked up count as evidence.
            #
            # A signal with no entity is a sentence, and a sentence that fails
            # to match is not evidence of absence -- it is evidence that nobody
            # said what to look for. Feeding those into the recalibrator as
            # misses is the same conflation that caused the original defect
            # here: a query that could not run and a signal that genuinely did
            # not fire produced identical silence.
            #
            # Several hundred scenarios were generated before ResolutionSignal
            # existed and their signals have no entity. They stay unresolved,
            # which is honest, rather than accumulating false negatives against
            # hypotheses nobody can check.
            w_matchable = [s for s in _checkable(w_sigs) if _matchable_by_words(s)]
            any_watch_matchable = any_watch_matchable or bool(w_matchable)
            w_checkable = [s for s in w_matchable if _signal_key(idx, "watch", _signal_parts(s)[1]) not in counted]
            d_checkable = [s for s in _checkable(d_sigs)
                           if _matchable_by_words(s) and _signal_key(idx, "deny", _signal_parts(s)[1]) not in counted]

            since = scenario_written_at(scenario) if switches.on(switches.SCENARIO_NO_LOOKBACK) else None
            w_hits = await self._match_signals(w_checkable, since) if w_checkable else []
            if w_hits:
                watch_hits_by_index[idx] = w_hits

            d_hits = await self._match_signals(d_checkable, since) if d_checkable else []
            if d_hits:
                deny_hits_by_index[idx] = d_hits
            newly_counted += [_signal_key(idx, "watch", t) for t in w_hits] + [_signal_key(idx, "deny", t) for t in d_hits]

        counted.update(newly_counted)
        status_change = None

        if watch_hits_by_index or deny_hits_by_index:
            updated_hypotheses, confidence, bayes_notes = DynamicBayesianCalibrator.recalibrate_hypotheses(
                hypotheses, watch_hits_by_index, deny_hits_by_index
            )
            hypotheses = updated_hypotheses
            notes.append(bayes_notes)

            leader = max(range(len(hypotheses)), key=lambda i: hypotheses[i].get("probability") or 0, default=None)
            if confidence >= CONFIRM_THRESHOLD:
                # Only on the leading hypothesis's own watch signal: evidence against a rival used to confirm a scenario nothing had borne out.
                if any(k.startswith(f"{leader}:watch:") for k in counted):
                    status_change = ScenarioStatus.CONFIRMED
                    notes.append(f"confirmed on H{leader + 1}: {str(hypotheses[leader].get('label') or '')[:80]}")
            elif confidence <= DENY_THRESHOLD:
                status_change = ScenarioStatus.DENIED

        # An overdue forecast loses confidence whether or not anything fired.
        # Applied AFTER Bayesian recalibration (and only when no watch hit fired)
        # so expiry decay is never overwritten by a concurrent deny update while
        # still being permanently recorded in confidence_history.
        decay_note = ""
        # Silence is evidence only when something was being looked for by its words, and none of it ever turned up.
        silence_counts = any_watch_matchable and not any(":watch:" in k for k in counted)
        observed_hours = await self._observed_hours() if silence_counts else None
        if observed_hours is not None:
            decay, decay_note = _expiry_decay(
                scenario, hypotheses, datetime.now(timezone.utc),
                observed_hours=observed_hours,
                already_applied=_applied_decay(scenario.get("confidence_history")),
            )
            if decay:
                confidence = max(0, confidence - decay)
                notes.append(decay_note)
                if confidence <= DENY_THRESHOLD:
                    status_change = ScenarioStatus.DENIED

            # Score the published probabilities against what happened.
            #
            # Scenarios reach a reader as competing hypotheses with numbers on
            # them -- H1 45%, H2 30%, H3 25% -- produced by a class called
            # DynamicBayesianCalibrator in a module called calibration_harness.
            # Nothing recorded which hypothesis occurred, so there was no Brier
            # score, no reliability curve and no way to discover the numbers
            # were wrong. A probability shown to a human is a calibration claim,
            # and this was the one number in the product that nobody graded.
            #
            # The machinery already existed: agent convictions are Brier-scored
            # in base.py against realised outcomes. This applies the same test
            # to the scenario layer.

        # Every resolution, including one reached only by running out of time: leaving those out overstated how often forecasts hold.
        if status_change is not None and scenario_labels.teach():
            # The cluster's published confidence, scored against what
            # happened to the scenario it produced.
            #
            # RULE_CONF_BASE_WEIGHT and its two siblings are hand-chosen
            # weights, so the confidence they compose ranks clusters
            # sensibly and is not a probability. Recording the pair is what
            # lets the isotonic mapping learn the difference; until enough
            # have resolved the mapping declines to exist and the raw score
            # is published unchanged.
            await self._record_correlation_confidence_outcome(
                scenario_id, confirmed=(status_change == ScenarioStatus.CONFIRMED)
            )
            await self._record_hypothesis_outcome(
                scenario_id, hypotheses, watch_hits_by_index, deny_hits_by_index,
                confirmed=(status_change == ScenarioStatus.CONFIRMED),
            )

        if (
            confidence != original_confidence
            or status_change
            or watch_hits_by_index
            or deny_hits_by_index
            or decay_note
        ):
            await self._update_scenario(
                scenario_id, 
                confidence, 
                status_change, 
                "; ".join(notes),
                hypotheses=hypotheses,
                counted=newly_counted,
            )
            logger.info(
                f"Scenario {scenario_id[:8]}: "
                f"confidence {original_confidence}→{confidence} "
                f"{'→ ' + status_change.value if status_change else ''}"
            )
 
            if status_change in (ScenarioStatus.CONFIRMED, ScenarioStatus.DENIED):
                await self._library.record_outcome(
                    scenario_id,
                    status_change.value,
                    "; ".join(notes),
                )
                if not scenario_labels.teach():
                    return
                try:
                    sources = await self._get_scenario_event_sources(scenario_id)
                    redis_client = self._redis or (await get_redis())
                    if sources and redis_client:
                        story_confirmed = (status_change == ScenarioStatus.CONFIRMED)
                        conviction_float = float(confidence) / 100.0 if confidence > 1.0 else float(confidence)
                        for src in sources:
                            await update_source_scorecard(redis_client, src, story_confirmed, conviction_float)
                except Exception as e:
                    logger.error(f"Failed to update source scorecard for scenario {scenario_id}: {e}")
                
            # Both verdicts, for every rule.
            #
            # This published only on DENIED, so 282 confirmations produced no
            # message and a rule could be penalised but never credited -- the
            # record a curator reads was negative by construction.
            #
            # It also filtered on `startswith("syn_") or startswith("rule_")`,
            # which excludes SEMANTIC_001 and HAWKES_EXCITATION. Those two are
            # 81% of the correlation stream and account for 203 of the 536
            # denials this platform has recorded -- 37.9% of all the negative
            # evidence there is, dropped before it was sent, from the two rules
            # whose weight most needs measuring.
            if status_change in (ScenarioStatus.DENIED, ScenarioStatus.CONFIRMED) and self._producer:
                try:
                    rows = await self._db.query("""
                        SELECT c.rule_id
                        FROM scenarios s
                        JOIN correlations c ON s.correlation_id = c.correlation_id
                        WHERE s.scenario_id = $1 AND coalesce(s.initial_state->>'origin', '') = ''
                    """, scenario_id)

                    if rows and rows[0].get("rule_id"):
                        rule_id = rows[0]["rule_id"]
                        denied = status_change == ScenarioStatus.DENIED
                        await self._producer.send(Topics.RULES_FEEDBACK, {
                            "type": "rule_failure" if denied else "rule_success",
                            "rule_id": rule_id,
                            "scenario_id": scenario_id,
                            "reason": (
                                f"Scenario denied. {'; '.join(notes)}" if denied
                                else "Scenario confirmed."
                            ),
                        })
                        logger.info(
                            "Published rule_%s feedback for rule %s",
                            "failure" if denied else "success", rule_id,
                        )
                except Exception as e:
                    logger.error(f"Failed to publish rule feedback: {e}")

    async def _match_signals(self, signals: List[str], since: Optional[datetime] = None) -> List[str]:
        """
        Check if any signals have appeared in recent events.
        Simple keyword match on headlines and named_entities.
        Returns list of signals that found matches.
        """
        if not signals:
            return []
        
        matched = []
        cutoff = datetime.now(timezone.utc) - timedelta(hours = 48)  # Look back 48 hours
        if since is not None:
            cutoff = max(cutoff, since)                              # never the events the scenario was written from
        
        # CRITICAL THINKING: Resource constraints.
        # Querying text inside a database loop is an "N+1 query" anti-pattern and can 
        # exhaust database resources. We slice `signals[:10]` to strictly limit the 
        # maximum number of database queries executed per scenario.
        # ALL, not ANY -- and the difference is the whole meaning of the result.
        #
        # Once the cast above was fixed and matching actually ran, the tracker
        # confirmed 185 scenarios and denied none. Measured over 303 distinct
        # watch signals against 48 hours of events:
        #
        #     any keyword matches   271 / 303   (89%)
        #     all keywords match      7 / 303   (2.3%)
        #
        # A rule that fires on 89% of signals is not evidence, it is a rubber
        # stamp: the same wording appears in a scenario's watch signals and its
        # deny signals, both hit, and the Bayesian recalibrator nets out
        # positive on noise. Dropping corpus-common words first barely moves it
        # (87%), because the frequency is in the corpus rather than the
        # vocabulary -- "wallet" and "watched" each appear in 59,063 headlines
        # of position telemetry.
        #
        # Worth stating plainly, because this fix is necessary and not
        # sufficient: at 2.3% the signals are still not really checkable. They
        # are model-generated prose -- "Significant price movements on
        # cryptocurrency exchanges" -- which matches everything under ANY and
        # nothing under ALL. The generator needs to emit signals with a named
        # entity and a threshold before resolution means much. Until it does,
        # under-resolving is the honest failure and over-confirming is not:
        # these outcomes feed the confidence calibration and the pattern
        # library, so a false confirmation is worse than no confirmation.
        for signal in signals[:10]:  # Check up to 10 signals to limit DB load
            entity, text = _signal_parts(signal)
            keywords = _keywords(text)

            # Naming the entity is not enough. A signal with no usable words was
            # looked up by its entity alone, so "NVDA opens a new office" met
            # "price up".
            if not keywords:
                continue

            # A named entity turns a keyword search into a lookup. Signals
            # generated from now on carry one because ResolutionSignal requires
            # it; the ones already in the table are plain strings and do not,
            # so both shapes have to work -- there are hundreds of stored
            # scenarios and rewriting their hypotheses would be inventing
            # entities they never named.
            if entity:
                rows = await self._match_on_entity(entity, keywords, cutoff)
                if rows:
                    matched.append(text)
                continue

            try:
                # `events.tags` and `events.named_entities` are text[], and this
                # cast said varchar[]. Postgres has no `text[] && varchar[]`
                # operator, so the statement raised every time it ran -- caught
                # below and logged at debug, which is why nothing showed at INFO.
                #
                # _match_signals therefore returned [] for every signal of every
                # scenario since the tracker was written. Nothing could ever
                # confirm or deny, and all 231 scenarios sat at `hypothesis`
                # while the loop reported "Checking 100 active scenarios" every
                # thirty minutes. The confidence numbers this system produces
                # have never once been scored against an outcome.
                # One ILIKE per keyword, ANDed -- not ILIKE ALL($n).
                #
                # The semantics are identical: every keyword must appear. The
                # plan is not. ALL() over an array is a ScalarArrayOp, and no
                # index can serve one, so the branch forced a sequential scan
                # of the whole 48-hour window -- and because it sits in an OR,
                # it dragged the two GIN indexes on `tags` and `named_entities`
                # down with it. Measured here: 21.2 seconds per signal across
                # 917,000 rows, returning nothing, against a client that gives
                # up at 60. On a 200,000-row copy carrying the trigram index
                # added in migration 0027, ALL() stays a sequential scan at
                # 229ms while this form is a bitmap index scan at 0.281ms.
                #
                # Built from range(), so the interpolation carries integers and
                # never a keyword; the keywords stay bound parameters.
                like_clause = " AND ".join(
                    f"headline ILIKE ${n}" for n in range(4, 4 + len(keywords))
                ) or "FALSE"
                rows = await self._db.query(f"""
                    SELECT 1 FROM events
                    WHERE occurred_at > $1
                      AND (
                        ({like_clause})
                        OR tags @> $2::text[]
                        OR named_entities @> $3::text[]
                      )
                    LIMIT 1
                """,
                    cutoff,
                    keywords,
                    keywords,
                    *[f"%{k}%" for k in keywords],
                )
                
                if rows: 
                    matched.append(text)
            except Exception as e:
                # Not debug. A query that cannot execute is not a signal that
                # did not match, and the two were indistinguishable here for the
                # lifetime of the service.
                logger.warning("Signal match query failed for %r: %s", str(signal)[:60], e)
 
        return matched
    
    async def _match_on_entity(self, entity: str, keywords: list, cutoff) -> list:
        """Events about a named entity, narrowed by the observable's words.

        Keyed on primary_entity_id rather than scanning headlines, so this is an
        index lookup instead of a text match across the whole window. The
        keywords still have to all appear, for the reason given above -- naming
        the entity removes the ambiguity about *what* the signal is about, not
        about whether the thing described actually happened.
        """
        try:
            return await self._db.query("""
                SELECT 1 FROM events
                WHERE occurred_at > $1
                  AND (upper(primary_entity_id) = upper($2)
                       OR upper(primary_entity_name) = upper($2))
                  AND (
                    $5::boolean
                    OR headline ILIKE ALL($3)
                    OR tags @> $4::text[]
                    OR named_entities @> $4::text[]
                  )
                LIMIT 1
            """, cutoff, entity, [f"%{k}%" for k in keywords] or [""], keywords, not keywords)
        except Exception as e:
            logger.warning("Entity signal match failed for %r: %s", entity[:40], e)
            return []

    async def _observed_hours(self) -> Optional[List[datetime]]:
        """Hours in the last 30 days in which the platform was collecting.

        None when it cannot be read, and the caller then skips decay for that
        sweep: falling back to wall-clock time would reintroduce the outage
        defect exactly when the database is struggling. A failure is not cached,
        so the next sweep asks again.
        """
        cached = getattr(self, "_observed_cache", None)
        if cached is not None and time.monotonic() - cached[0] < OBSERVED_HOURS_CACHE_SEC:
            return cached[1]
        try:
            rows = await self._db.query("""
                SELECT date_trunc('hour', occurred_at) AS h
                FROM events
                WHERE occurred_at > $1
                GROUP BY 1
                HAVING count(*) >= $2
            """, datetime.now(timezone.utc) - timedelta(days=30), OBSERVED_HOUR_MIN_EVENTS)
            hours = sorted(
                d for d in (_as_datetime(r["h"] if not isinstance(r, (list, tuple)) else r[0]) for r in (rows or []))
                if d is not None
            )
        except Exception as exc:
            swallowed("reasoning.scenario_tracker.observed_hours", exc, logger)
            return None
        self._observed_cache = (time.monotonic(), hours)
        return hours

    async def _fetch_active_scenarios(self) -> List[Dict]:
        """The open scenarios due for evaluation, least recently touched first.

        This was ORDER BY confidence_overall DESC, which made the window a
        one-way door. Being evaluated lowers confidence; lower confidence falls
        out of a window ordered by confidence; and outside the window a scenario
        is never evaluated again. Measured against 494 open scenarios: of the
        top 100, not one had ever been revisited, while 111 of the other 394
        had -- and those averaged 66.1 confidence against the window's 85.8. The
        scenarios that had started to look doubtful were exactly the ones the
        ordering removed from the process that would have refuted them.

        Ordering by staleness sweeps the whole corpus round-robin: evaluating a
        scenario sets updated_at, which sends it to the back of the queue, so
        every open scenario is reached regardless of what its confidence does.
        """
        try:
            return await self._db.query("""
                SELECT scenario_id, headline, status, confidence_overall,
                       hypotheses, created_at, updated_at, confidence_history
                FROM scenarios
                WHERE status IN ('hypothesis', 'developing')
                  AND created_at > NOW() - INTERVAL '30 days'
                ORDER BY updated_at ASC NULLS FIRST
                LIMIT 100
            """)
        except Exception as e:
            logger.error(f"fetch_active_scenarios failed: {e}")
            return []
 
    async def _record_correlation_confidence_outcome(self, scenario_id, confirmed: bool) -> None:
        """Pair the originating cluster's confidence with this scenario's outcome."""
        try:
            # The heuristic score, not the published one.
            #
            # This read `c.confidence_score`, which is what the correlation
            # engine writes *after* calibrating it -- so every outcome trained
            # the isotonic map on its own output. Once fitted, the published
            # numbers are calibrated values, those are fed back as raw inputs,
            # and the mapping converges toward identity while reporting itself
            # calibrated. That is the defect this audit already recorded for
            # the similarity calibrator, one layer up.
            #
            # `raw_confidence` sits in metrics_summary because the engine keeps
            # both. The fallback to confidence_score covers rows written before
            # it did, where the two are the same number -- calibration had
            # never run on a published cluster, so nothing is contaminated.
            rows = await self._db.query(
                """
                SELECT c.confidence_score,
                       (c.metrics_summary->>'raw_confidence')::float8 AS raw_confidence
                FROM scenarios s
                JOIN correlations c ON s.correlation_id = c.correlation_id
                WHERE s.scenario_id = $1 AND coalesce(s.initial_state->>'origin', '') = ''
                """,
                scenario_id,
            )
            if not rows:
                return
            raw = rows[0].get("raw_confidence")
            if raw is None:
                raw = rows[0].get("confidence_score")
            if raw is None:
                return
            # `self._redis`, and a fallback, as line 411 already does.
            #
            # This read `self.redis` -- no underscore, an attribute this class
            # has never defined -- so every call raised AttributeError into the
            # handler below and logged at DEBUG, which the deployment does not
            # print. The calibration loop has therefore never recorded an
            # outcome, independently of the constructor defect above.
            redis_client = self._redis or (await get_redis())
            await record_resolution(redis_client, scenario_id, float(raw), confirmed)
        except Exception as e:
            # A lost calibration sample degrades the fit slowly; it must not
            # disturb the path that resolved the scenario.
            logger.debug("Could not record a confidence outcome for %s: %s", scenario_id, e)

    async def _record_hypothesis_outcome(
        self, scenario_id, hypotheses, watch_hits_by_index, deny_hits_by_index, confirmed: bool
    ) -> None:
        """Brier-score the published hypothesis probabilities against the outcome.

        The realised hypothesis is taken to be the one carrying watch hits and
        no deny hits -- the only evidence of which explanation actually held
        that this layer collects. Where that is ambiguous, nothing is scored:
        an invented outcome would be worse than an unscored one, and would
        corrupt the reliability record it is meant to build.
        """
        try:
            realised = [
                i for i in range(len(hypotheses or []))
                if watch_hits_by_index.get(i) and not deny_hits_by_index.get(i)
            ]
            if len(realised) != 1:
                return
            winner = realised[0]

            # Brier over the full probability vector: sum (p_i - o_i)^2, where
            # o_i is 1 for the realised hypothesis and 0 otherwise. Lower is
            # better; 0 is a perfect call.
            brier = 0.0
            for i, h in enumerate(hypotheses):
                p = float(h.get("probability", 0) or 0) / 100.0
                o = 1.0 if i == winner else 0.0
                brier += (p - o) ** 2

            _r = self._redis or (await get_redis())
            raw = getattr(_r, "raw", _r)
            day = datetime.now(timezone.utc).strftime("%Y%m%d")
            pipe = raw.pipeline()
            pipe.incrbyfloat(f"sentinel:scenario_calibration:brier_sum:{day}", brier)
            pipe.incr(f"sentinel:scenario_calibration:count:{day}")
            # Reliability bucket for the leading hypothesis, so a diagram can be
            # drawn later: did the things called 70% happen 70% of the time?
            lead_p = max(
                (float(h.get("probability", 0) or 0) / 100.0 for h in hypotheses),
                default=0.0,
            )
            bucket = min(9, int(lead_p * 10))
            pipe.incr(f"sentinel:scenario_calibration:bucket:{bucket}:n")
            if winner == max(range(len(hypotheses)), key=lambda i: float(hypotheses[i].get("probability", 0) or 0)):
                pipe.incr(f"sentinel:scenario_calibration:bucket:{bucket}:hit")
            for k in (f"sentinel:scenario_calibration:brier_sum:{day}",
                      f"sentinel:scenario_calibration:count:{day}"):
                pipe.expire(k, 90 * 86400)
            await pipe.execute()

            logger.info(
                "Scenario %s resolved: hypothesis %s realised, Brier %.4f "
                "(leading probability %.0f%%)",
                str(scenario_id)[:8], winner + 1, brier, lead_p * 100,
            )
        except Exception as e:
            logger.debug("Could not record hypothesis outcome for %s: %s", scenario_id, e)

    async def _update_scenario(
        self,
        scenario_id:    str,
        new_confidence: int,
        new_status:     Optional[ScenarioStatus],
        notes:          str,
        hypotheses:     Optional[List[Dict]] = None,
        counted:        Optional[List[str]] = None,
    ):
        try:
            # The objects themselves, not json.dumps(...) of them.
            #
            # The pool registers a jsonb codec whose encoder is already
            # json.dumps (shared/db/__init__.py), so a pre-serialised string is
            # encoded a second time. The insert path in reasoning/main.py was
            # corrected for exactly this; these two writes were missed because
            # they carry an explicit ::jsonb cast, which looks like it settles
            # the question and does not.
            #
            # What it cost: every appended confidence_history entry landed as a
            # JSON *string* inside the array rather than an object, so
            # `entry->>'confidence'` returned null on all 672 scenarios. The
            # tracker computes watch/deny hits and Bayesian confidence updates
            # and then wrote them where nothing could read them back -- the
            # learning loop recorded its results in a form it cannot itself
            # consume. Measured live: hypotheses came back as jsonb "string" on
            # 324 of 672 rows, and confidence_history on every row that had one.
            # The narrative states "Overall confidence N%" from the day it was written; keep it equal to the stored field (layer audit 18 Nov, finding 10).
            try:
                await self._db.execute(_REFRESH_NARRATIVE_SQL, new_confidence, scenario_id)
            except Exception as e:
                swallowed("reasoning.scenario_tracker.narrative_confidence", e, logger, detail=scenario_id)
            history_entry = [{
                "ts": datetime.now(timezone.utc).isoformat(),
                "confidence": new_confidence,
                "notes": notes,
                "rule": scenario_labels.MATCH_RULE,
                **({"counted": counted} if counted else {}),
            }]

            hyp_json = hypotheses if hypotheses else None

            if new_status:
                if hyp_json:
                    await self._db.execute("""
                        UPDATE scenarios
                        SET confidence_overall = $1,
                            status            = $2,
                            hypotheses        = $3::jsonb,
                            updated_at        = NOW(),
                            confidence_history = confidence_history || $4::jsonb
                        WHERE scenario_id = $5
                    """, new_confidence, new_status.value, hyp_json, history_entry, scenario_id)
                else:
                    await self._db.execute("""
                        UPDATE scenarios
                        SET confidence_overall = $1,
                            status            = $2,
                            updated_at        = NOW(),
                            confidence_history = confidence_history || $3::jsonb
                        WHERE scenario_id = $4
                    """, new_confidence, new_status.value, history_entry, scenario_id)
            else:
                if hyp_json:
                    await self._db.execute("""
                        UPDATE scenarios
                        SET confidence_overall = $1,
                            hypotheses        = $2::jsonb,
                            status            = CASE
                                WHEN status = 'hypothesis' AND $1 >= 60 THEN 'developing'
                                ELSE status
                            END,
                            updated_at        = NOW(),
                            confidence_history = confidence_history || $3::jsonb
                        WHERE scenario_id = $4
                    """, new_confidence, hyp_json, history_entry, scenario_id)
                else:
                    await self._db.execute("""
                        UPDATE scenarios
                        SET confidence_overall = $1,
                            status            = CASE
                                WHEN status = 'hypothesis' AND $1 >= 60 THEN 'developing'
                                ELSE status
                            END,
                            updated_at        = NOW(),
                            confidence_history = confidence_history || $2::jsonb
                        WHERE scenario_id = $3
                    """, new_confidence, history_entry, scenario_id)
        except Exception as e:
            logger.error(f"update_scenario failed ({scenario_id}): {e}")

    async def _get_scenario_event_sources(self, scenario_id: str) -> List[str]:
        """
        Finds distinct event sources originating/supporting a scenario.

        Two indexed steps rather than one join. The join matched events on a
        three-way OR across the trigger and both supporting-id arrays, which
        the planner can only answer by scanning the 5.8 GB events hypertable
        -- once per resolved scenario, inside a sweep this module already
        records as not finishing in its interval.
        """
        try:
            rows = await self._db.query("""
                SELECT c.trigger_event_id, c.supporting_event_ids AS c_ids,
                       s.supporting_event_ids AS s_ids
                FROM scenarios s
                LEFT JOIN correlations c ON s.correlation_id = c.correlation_id
                WHERE s.scenario_id = $1::uuid
            """, scenario_id)
            ids = set()
            for r in rows or []:
                if r.get("trigger_event_id"):
                    ids.add(r["trigger_event_id"])
                for key in ("c_ids", "s_ids"):
                    ids.update(i for i in (r.get(key) or []) if i)
            if not ids:
                return []
            rows = await self._db.query("""
                SELECT DISTINCT source FROM events
                WHERE event_id = ANY($1::uuid[]) AND source IS NOT NULL AND source != ''
            """, list(ids))
            return [r["source"] for r in rows if r.get("source")]
        except Exception as e:
            logger.error(
                f"Failed to query scenario event sources ({scenario_id}): "
                f"{type(e).__name__}: {e}"
            )
            return []


            