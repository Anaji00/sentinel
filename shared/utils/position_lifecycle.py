"""Why a position was reduced or closed, for the close-type record and its distribution. Pure; no I/O.

The trader has rules for rebalances, 8-K and divergence vetoes, side flips and a halt. Its stop-loss, take-profit and half-life rules are
record-only (owner, 29 Nov 2026): shadow_exits says what they would close, nothing is sold on them, and the close-type distribution shows them as
zero until one is turned on. The limits are untested starting values, not findings."""
from __future__ import annotations

from enum import Enum
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple


class ExitReason(str, Enum):
    REBALANCE = "REBALANCE"
    VETO_8K = "VETO_8K"
    VETO_DIVERGENCE = "VETO_DIVERGENCE"
    STOP_LOSS = "STOP_LOSS"
    TAKE_PROFIT = "TAKE_PROFIT"
    HALF_LIFE_DECAY = "HALF_LIFE_DECAY"
    THESIS_FLIP = "THESIS_FLIP"
    MANUAL_KILL = "MANUAL_KILL"


NO_RULE_YET = frozenset({ExitReason.STOP_LOSS, ExitReason.TAKE_PROFIT, ExitReason.HALF_LIFE_DECAY})
EXIT_PLAN_REASONS = ("close", "trim", "flip-close")
SHADOW_STOP_LOSS = 0.15          # against the position's average entry price
SHADOW_TAKE_PROFIT = 0.30
SHADOW_FADE_PERCENTILE = 0.5     # the signal has faded when the model's latest rank is on the other half from the position's side


def veto_kind(why: Optional[str]) -> Optional[ExitReason]:
    """The veto behind a name's cut, read from the reason text the trader gives it."""
    if not why:
        return None
    text = why.lower()
    if "diverg" in text:
        return ExitReason.VETO_DIVERGENCE
    if "8-k" in text or "8k" in text or "filing" in text:
        return ExitReason.VETO_8K
    return None


def exit_reason(plan_reason: str, veto_why: Optional[str] = None, killed: bool = False) -> Optional[ExitReason]:
    """The close type of a planned order, or None for an order that opens or adds."""
    if plan_reason not in EXIT_PLAN_REASONS:
        return None
    if killed:
        return ExitReason.MANUAL_KILL
    veto = veto_kind(veto_why)
    if veto is not None:
        return veto
    return ExitReason.THESIS_FLIP if plan_reason == "flip-close" else ExitReason.REBALANCE


def shadow_exits(holdings: Sequence[Tuple[str, float, float, float]], percentiles: Optional[Mapping[str, float]]) -> Dict[str, Any]:
    """What the three record-only rules would close. Holdings are (symbol, signed quantity, average entry price, current price); percentiles are
    the model's latest ranks in 0..1, None when they could not be read. A holding may meet more than one rule. What a rule could not judge is
    counted, never read as "no exit"."""
    rows: List[Dict[str, Any]] = []
    counts = {r.value: 0 for r in (ExitReason.STOP_LOSS, ExitReason.TAKE_PROFIT, ExitReason.HALF_LIFE_DECAY)}
    held = no_price = no_rank = 0
    for symbol, qty, entry, price in holdings:
        if not qty:
            continue
        held += 1
        side = 1.0 if qty > 0 else -1.0
        move = side * (price / entry - 1.0) if entry > 0 and price > 0 else None
        rank = None if percentiles is None else percentiles.get(symbol)
        no_price += move is None
        no_rank += rank is None
        hit = []
        if move is not None and move <= -SHADOW_STOP_LOSS:
            hit.append(ExitReason.STOP_LOSS)
        if move is not None and move >= SHADOW_TAKE_PROFIT:
            hit.append(ExitReason.TAKE_PROFIT)
        if rank is not None and side * (rank - SHADOW_FADE_PERCENTILE) < 0:
            hit.append(ExitReason.HALF_LIFE_DECAY)
        for rule in hit:
            counts[rule.value] += 1
            rows.append({"symbol": symbol, "rule": rule.value, "qty": qty, "entry": entry, "price": price, "move": move, "percentile": rank})
    return {"held": held, "without_price": no_price, "without_rank": no_rank, "counts": counts, "rows": rows}


def distribution(reasons: Iterable[Optional[str]]) -> Dict[str, int]:
    """Counts for every close type (zeros included), plus `unrecorded` for exits stored before the type was."""
    counts: Dict[str, int] = {r.value: 0 for r in ExitReason}
    counts["unrecorded"] = 0
    for r in reasons:
        counts[r if r in counts else "unrecorded"] += 1
    return counts


__all__ = ["ExitReason", "EXIT_PLAN_REASONS", "NO_RULE_YET", "distribution", "exit_reason", "shadow_exits", "veto_kind"]
