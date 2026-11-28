"""One row for every candidate that reaches the agents' model gate: who asked, about what, and whether it was admitted (27 Nov 2026).

The retool plan's decision ledger (reports/Agent retool plan - 27 Nov.md, section 3 and T4) and the audit's "log every accept and reject": without the refused
candidates there is no way to ask whether the gate picks better ones than chance. Logging only: nothing here changes which candidate is admitted.
`random_control` marks a decision made while an admission was being drawn at random (RANDOM_ADMIT_SHARE, off by default).
An admitted row's reason says how it got in: above_bar (ranked), random, or a safety rule (unscored, short_history, holdback, idle_slot). Pure; services/agents/gate_log.py writes the rows.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional, Tuple

COLUMNS = ("at", "agent", "ticker", "source_event_id", "source_type", "score", "admitted", "route", "reason", "random_control")


def subject_of(message: Any) -> Tuple[Optional[str], Optional[str], Optional[str]]:
    """(ticker, source event id, source type) as far as the message says. A correlation names its trigger event and its rule."""
    if not isinstance(message, dict):
        return None, None, None
    trigger = message.get("trigger") if isinstance(message.get("trigger"), dict) else {}
    entity = message.get("primary_entity") if isinstance(message.get("primary_entity"), dict) else {}
    ticker = (message.get("ticker") or message.get("primary_entity_id") or entity.get("id") or trigger.get("primary_entity_id") or "")
    is_correlation = bool(message.get("correlation_id") and message.get("rule_id"))
    event_id = message.get("trigger_event_id") if is_correlation else message.get("event_id")
    kind = message.get("rule_id") if is_correlation else message.get("type") or message.get("system")
    return (str(ticker).upper()[:32] or None, str(event_id)[:80] if event_id else None, str(kind)[:80] if kind else None)


def row(agent: str, message: Any, score: Optional[float], admitted: bool, route: str, reason: str,
        at: Optional[datetime] = None, random_control: bool = False) -> tuple:
    """The values for one gate decision, in COLUMNS order."""
    ticker, event_id, kind = subject_of(message)
    return (at or datetime.now(timezone.utc), str(agent), ticker, event_id, kind,
            None if score is None else float(score), bool(admitted), str(route), str(reason)[:40], bool(random_control))


__all__ = ["COLUMNS", "row", "subject_of"]
