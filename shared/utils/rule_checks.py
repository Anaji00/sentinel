"""
shared/utils/rule_checks.py

Whether a model-written correlation rule could mean anything, judged from its definition before it is deployed (1 Dec 2026,
reports/Rules review - 1 Dec.md). These are stricter than the rules the build ships under: a shipped rule is reviewed by a person.

  - Every clause names what the two sides share. Timing alone let "Filing to Market Anomaly" raise 88 alerts in a day, none with the
    price move in the filing's own stock.
  - No clause asks for evidence from after the trigger. A rule is evaluated when its trigger arrives, so that evidence is normally not there.
  - A join both sides can satisfy: a vessel and a stock never share a name, and a stock event carries no place.
  - Thresholds and windows inside their ranges, an alert tier that exists, event types that something produces.
  - Not the same rule again: same triggers, evidence types and joins as a live one, whatever its name, thresholds or windows.

Pure: a rule dict and the live rules in, a reason (or None) out.
"""
from __future__ import annotations

from typing import Annotated, Any, FrozenSet, Iterable, List, Mapping, Optional, Set, Tuple

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from shared.models.correlation_rules import JOIN_KEYS, ORDER_KEYS, clause_event_types, trigger_event_types
from shared.models.events import POSITION_TELEMETRY_TYPES, AlertTier, event_domain

MAX_CLAUSES = 3
MAX_HOURS = 168
# Domains whose events are about listed companies, so one ticker can name both sides.
TICKER_DOMAINS = frozenset({"tradfi", "news"})
# Domains whose events can carry a place.
PLACED_DOMAINS = frozenset({"maritime", "aviation", "macro", "news"})
PLACE_JOINS = ("region", "proximity_km")
# Joins the evaluator reads that the rule writer's model does not declare, so only a shipped rule carries one (17 Dec 2026).
#   peer_of   the two stocks list each other as peers (shared/utils/peer_links.py): a link, not timing alone
BUILD_JOINS = ("peer_of",)
_JOINS = JOIN_KEYS + BUILD_JOINS


def _domains(types: Iterable[str]) -> Set[str]:
    return {event_domain(t) for t in types} - {""}


def _share_names(trigger: Set[str], evidence: Set[str]) -> bool:
    return bool(trigger & evidence) or bool(trigger & TICKER_DOMAINS and evidence & TICKER_DOMAINS)


def can_share(type_a: str, type_b: str) -> bool:
    """Whether a rule connecting these two event types could name something they share. News and economy-wide events join anything by subject
    words; otherwise the two must name the same kind of subject or both carry a place. A pair that fails is not worth a model call."""
    a, b = _domains([type_a]), _domains([type_b])
    if not a or not b or "other" in a | b:
        return True                  # an unknown type is not judged here
    if (a | b) & {"news", "macro"}:
        return True
    return _share_names(a, b) or bool(a <= PLACED_DOMAINS and b <= PLACED_DOMAINS)


def describe(rule: Mapping[str, Any]) -> str:
    """One compact line of what a rule already matches, for the prompt."""
    evidence = "; ".join("+".join(sorted(clause_event_types(c))) + " [" + ",".join(k for k in _JOINS + ORDER_KEYS if c.get(k)) + "]"
                         for c in rule.get("correlations") or [])
    labels = (rule.get("conditions") or {}).get("tags_all")
    return "+".join(sorted(trigger_event_types(rule))) + (" {" + ",".join(map(str, labels)) + "}" if labels else "") + " -> " + (evidence or "alone")


def _number(value: Any) -> Optional[float]:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out else None


def _unit(value: Any, above_zero: bool = False) -> bool:
    v = _number(value)
    return v is not None and (v > 0 if above_zero else v >= 0) and v <= 1


def shape(rule: Mapping[str, Any]) -> Tuple[Any, ...]:
    """What a rule matches, ignoring its name, thresholds and windows. Required labels count: they change what is matched."""
    clauses = frozenset(
        (frozenset(clause_event_types(c)), frozenset(k for k in _JOINS + ORDER_KEYS if c.get(k)), frozenset(c.get("tags") or []))
        for c in rule.get("correlations") or [])
    return frozenset(trigger_event_types(rule)), clauses, frozenset((rule.get("conditions") or {}).get("tags_all") or [])


Label = Annotated[str, Field(min_length=1)]


class TriggerConditions(BaseModel):
    """Every condition the evaluator reads on a trigger. Strict: it skips a key it does not know, so the rule fires without its filter, and a
    number written as text ("5%") raises on every event the rule looks at."""
    model_config = ConfigDict(extra="forbid", strict=True)

    min_anomaly: float = Field(gt=0, le=1)
    region: Optional[List[Label]] = None
    tags_all: Optional[List[Label]] = None
    tags_none: Optional[List[Label]] = None
    min_abs_move_pct: Optional[float] = Field(default=None, gt=0)
    max_abs_move_pct: Optional[float] = Field(default=None, gt=0)
    move_down: Optional[bool] = None


def condition_problem(rule: Mapping[str, Any], places: FrozenSet[str]) -> Optional[str]:
    """Why the engine could not apply a rule's trigger conditions or place names as written, or None. `places` are the names events carry;
    with none known, place names are not judged."""
    try:
        cond = TriggerConditions.model_validate(dict(rule.get("conditions") or {}))
    except ValidationError as exc:
        first = exc.errors()[0]
        name = ".".join(str(part) for part in first["loc"])
        if first["type"] == "extra_forbidden":
            return f"conditions.{name} does not exist; the only conditions are {', '.join(TriggerConditions.model_fields)}"
        return f"conditions.{name}: {first['msg'].lower()}"
    if cond.max_abs_move_pct is not None and cond.max_abs_move_pct <= (cond.min_abs_move_pct or 0.0):
        return "conditions.max_abs_move_pct must be above min_abs_move_pct"
    named = list(cond.region or []) + [c["region"] for c in rule.get("correlations") or [] if isinstance(c.get("region"), str)]
    for place in named:
        if places and place not in places:
            near = next((p for p in sorted(places) if p.lower() == place.strip().lower().replace("_", " ")), None)
            return f"no event carries the region {place!r}" + (f"; write it {near!r}" if near else "; use true for wherever the trigger is")
    return None


def problem(rule: Mapping[str, Any], live: Iterable[Mapping[str, Any]] = (), unproduced: FrozenSet[str] = frozenset()) -> Optional[str]:
    """Why this model-written rule should not be deployed, or None."""
    if str(rule.get("alert_tier") or "").strip().upper() not in AlertTier.__members__:
        return f"alert_tier {rule.get('alert_tier')!r} is not a tier"
    if not _unit((rule.get("conditions") or {}).get("min_anomaly"), above_zero=True):
        return "conditions.min_anomaly must be above 0 and at most 1"
    triggers = set(trigger_event_types(rule))
    if not triggers or triggers <= set(unproduced) | POSITION_TELEMETRY_TYPES:
        return "nothing produces a trigger this rule can use"
    required = (rule.get("conditions") or {}).get("tags_all")
    if required is not None and not (isinstance(required, list) and required and all(isinstance(t, str) and t for t in required)):
        return "conditions.tags_all must be a list of labels"
    clauses: List[Mapping[str, Any]] = list(rule.get("correlations") or [])
    if not clauses or len(clauses) > MAX_CLAUSES:
        return f"a rule has between 1 and {MAX_CLAUSES} clauses"
    for c in clauses:
        types = set(clause_event_types(c))
        label = "clause " + repr(sorted(types))
        hours = _number(c.get("hours"))
        if hours is None or not 0 < hours <= MAX_HOURS:
            return f"{label}: hours must be above 0 and at most {MAX_HOURS}"
        if not _unit(c.get("min_anomaly")):
            return f"{label}: min_anomaly must be between 0 and 1"
        if c.get("within_minutes") is not None and not (_number(c.get("within_minutes")) or 0) > 0:
            return f"{label}: within_minutes must be above 0"
        usable = types - set(unproduced) - POSITION_TELEMETRY_TYPES
        if not usable:
            return f"{label}: nothing produces evidence this clause can use"
        if c.get("follows_trigger"):
            return f"{label}: follows_trigger asks for evidence from after the trigger, which is not there when the rule is evaluated"
        joins = [k for k in _JOINS if c.get(k)]
        if not joins:
            return f"{label}: names nothing the two sides share; timing alone is not a link"
        trigger_domains, evidence_domains = _domains(triggers), _domains(usable)
        if "same_entity" in joins and not _share_names(trigger_domains, evidence_domains):
            return f"{label}: same_entity cannot match, as the trigger and this evidence never name the same subject"
        if "peer_of" in joins and not (trigger_domains == {"tradfi"} and evidence_domains == {"tradfi"}):
            return f"{label}: peer_of cannot match, as only stock moves name their peers"
        for key in PLACE_JOINS:
            if key in joins and not (trigger_domains & PLACED_DOMAINS and evidence_domains & PLACED_DOMAINS):
                return f"{label}: {key} cannot match, as one side carries no place"
    mine = shape(rule)
    for other in live:
        if shape(other) == mine:
            return f"matches the same events with the same joins as the live rule {other.get('rule_name')!r}"
    return None


__all__ = ["BUILD_JOINS", "MAX_CLAUSES", "MAX_HOURS", "PLACED_DOMAINS", "TICKER_DOMAINS", "TriggerConditions", "can_share", "condition_problem", "describe", "problem", "shape"]
