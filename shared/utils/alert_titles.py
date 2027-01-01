"""What a headline alert and a ship alert say. Pure; no I/O. Behind ALERT_TITLES_SAY_WHAT_MOVED=1.

"Headline Market Impact Convergence: Virginia [matched: financial, news]" named the headline's subject and not the stock that had moved, and read as
if the headline had moved it. In the CNN alert of 31 December 2026 all ten market readings were 15 to 22 hours older than the story. Ship alerts
gave a number where the ship's kind, flag, speed and place were known, and did not say how far away the other ships were.

Only words: nothing here decides whether an alert is raised, its level, its score or the stock it is filed under. A figure that is missing is
left out, never guessed. The first word of a headline alert is the ticker, which is how the dashboard folds alerts on one stock
(frontend/src/lib/divergence.ts).
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, List, Mapping, Optional, Sequence, Tuple

from shared.utils import alert_cited, alert_facts
from shared.utils.maritime_behaviour import haversine_nm
from shared.utils.regions import vessel_type_label
from shared.utils.sanctions import mmsi_to_country, sanctions_strength

NEWS_RULES = frozenset({"rule_news_financial_impact", "syn_c55d469697"})
SHIP_RULES = frozenset({"rule_maritime_chokepoint_evasion", "syn_9ad9c726d6"})
NEWS_KINDS = frozenset({"headline", "narrative_cluster", "social_signal"})
SHIP_KINDS = frozenset({"vessel_dark", "vessel_sts", "vessel_spoof"})
GROUP_TAG = "alert_group:"          # alerts with the same one are shown as one item on the dashboard
MAX_STOCKS = 3
HEADLINE_CHARS = 160
STOPPED_KNOTS = 0.5
SLOW_KNOTS = 3.0
_MOVE = re.compile(r"\b([A-Z][A-Z0-9.=\-]{0,11}) (rose|fell) ([0-9]+(?:\.[0-9]+)?)% in ((\d+) (minute|hour|day)s?)\b")
_UNIT_MINUTES = {"minute": 1, "hour": 60, "day": 1440}
_CONTACT = re.compile(r"alongside MMSI (\d+) for ([0-9.]+)h at ([0-9.]+) nm")
_LISTED = {"identified": "its number is on a sanctions list", "listed": "its name is on a sanctions list", "similar": "its name resembles one on a sanctions list"}


@dataclass(frozen=True)
class Move:
    """One price move as its own line states it. `minutes` is from the trigger to the end of the move, negative when it came first."""
    ticker: str
    pct: float
    span: str
    span_minutes: int
    minutes: Optional[float]


def _get(event: Any, name: str) -> Any:
    return event.get(name) if isinstance(event, Mapping) else getattr(event, name, None)


def _kind(event: Any) -> str:
    value = _get(event, "type")
    return str(getattr(value, "value", value) or "")


def _flat(text: Any) -> str:
    return " ".join(str(text or "").split())


def move_of(event: Any, trigger_at: Optional[float] = None) -> Optional[Move]:
    """The move a price line states, with its own span. The stored figure is not used: for a stock it can be the whole day's."""
    found = _MOVE.search(_flat(_get(event, "headline")))
    if not found or _kind(event) not in ("market_anomaly", "price_anomaly"):
        return None
    at = alert_facts.epoch_of(event)
    size = float(found.group(3)) * (1 if found.group(2) == "rose" else -1)
    return Move(found.group(1), size, found.group(4), int(found.group(5)) * _UNIT_MINUTES[found.group(6)],
                None if at is None or trigger_at is None else (at - trigger_at) / 60.0)


def _amount(pct: float) -> str:
    return f"{abs(pct):.2f}" if abs(pct) < 0.1 else f"{abs(pct):.1f}"


def _length(minutes: float) -> Tuple[int, str]:
    if minutes < 90:
        return max(1, round(minutes)), "minute"
    return (round(minutes / 60), "hour") if minutes < 48 * 60 else (round(minutes / 1440), "day")


def _spell(n: int, unit: str) -> str:
    return f"{n} {unit}{'' if n == 1 else 's'}"


def when(minutes: Sequence[Optional[float]], what: str) -> str:
    """"15 to 22 hours before this story", from the minutes of each piece; negative is before."""
    known = [m for m in minutes if m is not None]
    if not known or len(known) < len(minutes):
        return f"around the time of {what}"
    if min(known) < 0 < max(known):
        return f"some before and some after {what}"
    near, far = sorted((min(map(abs, known)), max(map(abs, known))))
    if far < 1:
        return f"in the same minute as {what}"
    side = "before" if min(known) < 0 else "after"
    a, b = _length(near), _length(far)
    if a == b:
        return f"{_spell(*b)} {side} {what}"
    return f"{a[0]} to {_spell(*b)} {side} {what}" if a[1] == b[1] else f"{_spell(*a)} to {_spell(*b)} {side} {what}"


def _stocks(moves: Sequence[Move]) -> str:
    words = [f"{m.ticker} {'rose' if m.pct > 0 else 'fell'} {_amount(m.pct)}% in {m.span}" for m in moves[:MAX_STOCKS]]
    more = len(moves) - len(words)
    if more > 0:
        words.append(f"{more} more")
    return words[0] if len(words) == 1 else ", ".join(words[:-1]) + " and " + words[-1]


def news_line(trigger: Any, evidence: Sequence[Mapping[str, Any]]) -> Optional[str]:
    """"UAL fell 2.1% in 15 minutes, 18 hours before this story: ...". None when neither a move nor a trade can be named."""
    at = alert_facts.epoch_of(trigger)
    story = _flat(_get(trigger, "headline"))[:HEADLINE_CHARS]
    if not story:
        return None
    largest: dict = {}
    for move in filter(None, (move_of(e, at) for e in evidence)):
        if move.ticker not in largest or abs(move.pct) > abs(largest[move.ticker].pct):
            largest[move.ticker] = move
    moves = sorted(largest.values(), key=lambda m: -abs(m.pct))
    if moves:
        return f"{_stocks(moves)}, {when([m.minutes for m in moves[:MAX_STOCKS]], 'this story')}: {story}"
    named: dict = {}
    for e in evidence:
        named.setdefault(str(_get(e, "entity_id") or _get(e, "entity_name") or ""), []).append(e)
    named.pop("", None)
    if not named:
        return None
    subject, trades = max(named.items(), key=lambda kv: len(kv[1]))
    times = [alert_facts.epoch_of(e) for e in trades]
    gaps = [None if t is None or at is None else (t - at) / 60.0 for t in times]
    others = f" (and trades in {len(named) - 1} more)" if len(named) > 1 else ""
    return f"{subject}: {alert_cited.tally(trades)}{others}, {when(gaps, 'this story')}: {story}"


def order_note(trigger: Any, evidence: Sequence[Mapping[str, Any]]) -> str:
    """Said only where every piece is known to be older than the story."""
    at = alert_facts.epoch_of(trigger)
    times = [alert_facts.epoch_of(e) for e in evidence]
    if at is None or not times or any(t is None or t >= at for t in times):
        return ""
    return "The trading came first, so it is not a reaction to this report."


def _number(event: Any) -> str:
    entity = _get(event, "primary_entity")
    return str(_get(event, "entity_id") or getattr(entity, "id", None) or "")


def _speed(knots: Any) -> str:
    if not isinstance(knots, (int, float)):
        return ""
    if knots <= STOPPED_KNOTS:
        return "last seen stopped"
    return f"last seen {'drifting' if knots <= SLOW_KNOTS else 'sailing'} at {knots:.1f} knots"


def _ship(event: Any) -> str:
    """"Tanker 'GOYA' (flag PA, its name is on a sanctions list)"."""
    entity, vessel, number = _get(event, "primary_entity"), _get(event, "vessel_data"), _number(event)
    name = _flat(getattr(entity, "name", None))
    flag = mmsi_to_country(number)
    about = [f"flag {flag}"] if flag else []
    listed = _LISTED.get(sanctions_strength(getattr(entity, "flags", None)))
    if listed:
        about.append(listed)
    label = vessel_type_label(_get(vessel, "vessel_type") if vessel is not None else None)
    called = f"'{name}'" if name and name != number and not name.startswith("MMSI:") else f"without a name, number {number}"
    return f"{label} {called}" + (f" ({', '.join(about)})" if about else "")


def _position(event: Any) -> Optional[Tuple[float, float]]:
    lat, lon = _get(event, "latitude"), _get(event, "longitude")
    return None if lat is None or lon is None else (float(lat), float(lon))


def _with_it(trigger: Any, evidence: Sequence[Mapping[str, Any]]) -> str:
    """What else the alert rests on, and how far away it was."""
    if not evidence:
        return ""
    here = _position(trigger)
    places = [_position(e) for e in evidence]
    if here is None or None in places:
        return f". Alongside it: {alert_cited.tally(evidence)}"
    away = sorted(haversine_nm(*here, *p) for p in places if p is not None)
    near, far = f"{away[0]:,.0f}", f"{away[-1]:,.0f}"
    return f". Alongside it: {alert_cited.tally(evidence)}, {near if near == far else f'{near} to {far}'} nautical miles away"


def ship_line(trigger: Any, evidence: Sequence[Mapping[str, Any]], withheld: int = 0) -> Optional[str]:
    """One line for the waters an alert is about. `withheld` is how many firings the last alert's window held back there."""
    kind, vessel = _kind(trigger), _get(trigger, "vessel_data")
    region = _flat(_get(trigger, "region"))
    waters = region if region and region.lower() not in ("unknown waters", "unknown", "none") else "Open water"
    if kind == "vessel_dark":
        gap = _get(vessel, "gap_hours") if vessel is not None else None
        what = [f"silent for {gap:.0f} hours" if isinstance(gap, (int, float)) else "gone silent", _speed(_get(vessel, "speed_knots") if vessel is not None else None)]
        line = f"{waters}: {_ship(trigger)} {', '.join(w for w in what if w)}"
    elif kind == "vessel_sts":
        found = _CONTACT.search(_flat(_get(trigger, "headline")))
        if not found:
            return None
        partner = mmsi_to_country(found.group(1))
        line = (f"{waters}: {_ship(trigger)} beside ship {found.group(1)}{f' (flag {partner})' if partner else ''} for {float(found.group(2)):.0f} hours, "
                "a possible transfer")
    elif kind == "vessel_spoof":
        line = f"{waters}: {_ship(trigger)} reported a position it could not have reached"
    else:
        return None
    return line + _with_it(trigger, evidence) + (f". {withheld} more held back there since the last alert" if withheld > 0 else "")


def line_for(rule_id: Any, trigger: Any, evidence: Sequence[Mapping[str, Any]], withheld: int = 0) -> Optional[str]:
    """The alert's title, or None where the usual one stays."""
    if rule_id in NEWS_RULES and _kind(trigger) in NEWS_KINDS:
        return news_line(trigger, evidence)
    return ship_line(trigger, evidence, withheld) if rule_id in SHIP_RULES and _kind(trigger) in SHIP_KINDS else None


def description(line: str, trigger: Any, evidence: Sequence[Mapping[str, Any]], quoted: Sequence[str]) -> str:
    """The title, what it does not show, then the evidence. "Related: " is where shared/utils/alert_read.py splits the lines."""
    note = order_note(trigger, evidence) if _kind(trigger) in NEWS_KINDS else ""
    counted = f"Evidence: {alert_cited.tally(evidence)}." if _kind(trigger) in NEWS_KINDS and evidence else ""
    end = "" if line.endswith((".", "!", "?")) else "."
    return " ".join(part for part in (f"{line}{end}", note, counted, f"Related: {'; '.join(quoted)}" if quoted else "") if part)


def group_tags(trigger: Any) -> List[str]:
    """One item a place on the dashboard. Headline alerts are folded by the ticker their text begins with."""
    region = _flat(_get(trigger, "region"))
    return [f"{GROUP_TAG}{region.lower()}"] if _kind(trigger) in SHIP_KINDS and region else []


__all__ = ["GROUP_TAG", "Move", "NEWS_RULES", "SHIP_RULES", "description", "group_tags", "line_for", "move_of", "news_line", "order_note", "ship_line", "when"]
