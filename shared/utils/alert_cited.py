"""Which of an alert's events are worth quoting, and what the rest amounted to. Pure; no I/O.

Built 5 December 2026: an alert quoted its first three supporting events. Of 95 rule alerts in 48 hours, 31% quoted nothing but price ticks and
half of all quoted lines were moves under 0.5% or on under $0.05M, while a filing or an insider sale gathered by the same alert sat unquoted.
That text is what the dashboard, Telegram, the case file and the scenario writer read.
"""
from __future__ import annotations

import re
from typing import Any, List, Mapping, Optional, Sequence

LIMIT = 4
SMALL_MOVE_PCT = 0.5
_TICK = re.compile(r"\b(?:rose|fell) ([0-9]+(?:\.[0-9]+)?)% in ")
_NOUN = {"market_anomaly": ("price move", "price moves"), "equity_block": ("block trade", "block trades"), "headline": ("headline", "headlines"),
         "insider_trade": ("insider trade", "insider trades"), "filing": ("filing", "filings"), "options_flow": ("options trade", "options trades"),
         "vessel_dark": ("vessel gone dark", "vessels gone dark"), "vessel_sts": ("ship-to-ship contact", "ship-to-ship contacts"),
         "vessel_position": ("position report", "position reports"), "crypto_liquidation": ("liquidation burst", "liquidation bursts"),
         "crypto_trade": ("large crypto trade", "large crypto trades"), "prediction_market_trade": ("prediction-market trade", "prediction-market trades"),
         "social_signal": ("social post", "social posts")}


def noun(kind: str) -> str:
    """One event of this kind, as a person would name it."""
    return _NOUN.get(kind, (kind.replace("_", " "), ""))[0]


def _line(event: Mapping[str, Any]) -> str:
    text = str(event.get("headline") or event.get("summary") or "").strip()
    return " ".join(text.split()) or f"{_kind(event)}: {event.get('entity_name') or event.get('entity_id') or 'unknown'}"


def _move(event: Mapping[str, Any]) -> Optional[float]:
    """The size of a price tick in percent, from the stored figure or the line itself; None when the event is not a price tick."""
    found = _TICK.search(_line(event))
    if not found:
        return None
    stored = event.get("move_pct")
    return abs(float(stored)) if isinstance(stored, (int, float)) else float(found.group(1))


def _score(event: Mapping[str, Any]) -> float:
    value = event.get("anomaly_score", event.get("score"))
    return float(value) if isinstance(value, (int, float)) else 0.0


def _kind(event: Mapping[str, Any]) -> str:
    return str(event.get("type") or event.get("event_type") or "event")


def _subject(event: Mapping[str, Any]) -> str:
    return str(event.get("entity_id") or event.get("entity_name") or "").upper()


def ranked(events: Sequence[Mapping[str, Any]], limit: int = LIMIT) -> List[Mapping[str, Any]]:
    """The events to quote, best first: each kind of thing once before any kind twice, one price tick a subject (its largest), no line twice,
    and a tick under half a percent only when nothing else is left to quote."""
    best_tick: dict = {}
    others: List[Mapping[str, Any]] = []
    for e in events:
        move = _move(e)
        if move is None:
            others.append(e)
        elif _subject(e) not in best_tick or move > _move(best_tick[_subject(e)]):
            best_tick[_subject(e)] = e
    ticks = sorted(best_tick.values(), key=lambda e: -_move(e))
    large = [t for t in ticks if _move(t) >= SMALL_MOVE_PCT]
    pool = sorted(others, key=lambda e: -_score(e))
    first: List[Mapping[str, Any]] = []
    again: List[Mapping[str, Any]] = []
    kinds: set = set()
    for e in pool:
        (again if _kind(e) in kinds else first).append(e)
        kinds.add(_kind(e))
    out: List[Mapping[str, Any]] = []
    seen: set = set()
    for e in [*first, *large[:2], *again, *large[2:]]:
        if _line(e) not in seen and len(out) < limit:
            seen.add(_line(e))
            out.append(e)
    if not out:
        out = ticks[:1]
    return out


def lines(events: Sequence[Mapping[str, Any]], limit: int = LIMIT) -> List[str]:
    return [_line(e) for e in ranked(events, limit)]


def tally(events: Sequence[Mapping[str, Any]]) -> str:
    """"38 price moves, 6 block trades, 1 insider trade": what all of them were, most numerous first."""
    counts: dict = {}
    for e in events:
        kind = _kind(e)
        counts[kind] = counts.get(kind, 0) + 1
    parts = []
    for kind, n in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])):
        one, many = _NOUN.get(kind, (kind.replace("_", " "), kind.replace("_", " ") + " events"))
        parts.append(f"{n} {one if n == 1 else many}")
    return ", ".join(parts)


__all__ = ["LIMIT", "SMALL_MOVE_PCT", "lines", "noun", "ranked", "tally"]
