"""How unusual a day is for one subject, and which subjects have several independent things unusual at once (13 December 2026). Pure.

A count is judged against the subject's own past counts with a negative-binomial tail (Gamma-Poisson), not a z score: most
subject and kind series are mostly zero, where a median-and-spread score divides by nothing. A day on which a kind produced no
event anywhere is not history for it (the collector was not running), and weekends are compared with weekends.
"""
from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from shared.utils.subject_links import PREFIX

ALL = "*"                          # the row that says a kind ran that day
BASELINE_DAYS = 28
MIN_HISTORY = {False: 10, True: 6}  # weekdays, weekends
MIN_COUNT = 2
MIN_SURPRISE = 2.0                  # -log10 of the tail probability: about 1 day in 100
MIN_GROUPS = 2

# Kinds that read the same underlying thing count once. Fixed before any result was looked at.
GROUPS: Mapping[str, str] = {
    "headline": "news", "social_signal": "news",
    "regulatory_event": "regulator",
    "filing": "filings", "insider_trade": "insiders", "insider_cluster": "insiders",
    "earnings_surprise": "earnings", "earnings_reaction": "earnings",
    "options_flow": "options",
    "equity_block": "tape", "market_anomaly": "tape", "crypto_trade": "tape", "price": "tape",
    "crypto_liquidation": "derivatives", "crypto_perp_funding": "derivatives",
    "vessel_sts": "shipping", "vessel_dark": "shipping", "vessel_spoof": "shipping",
    "flight_anomaly": "aviation",
    "prediction_market_trade": "odds",
    "supply_chain_metric": "supply",
}
# A story and the price and volume it moved are one thing happening, not two witnesses.
ECHO = frozenset({"news", "tape"})
# The listed board as JSON, written by services/agents/subject_board.py; read by the stock agent and the scenario sources.
BOARD_KEY = "sentinel:subjects:board"
_STORY_KINDS = frozenset({"headline", "social_signal", "regulatory_event", "filing"})
_ENTITY_KINDS = frozenset({"vessel_sts", "vessel_dark", "vessel_spoof", "flight_anomaly", "prediction_market_trade"})
EVIDENCE_PER_READING = 3
# Kinds that are one figure a day, not a count of events: the main board's price, and the wider board's (shared/utils/level_readings.py).
ONE_FIGURE = frozenset({"price", "short_interest", "borrow_fee", "reg_sho", "implied_vol", "page_views"})


@dataclass
class Cell:
    keys: Set[str] = field(default_factory=set)
    strong: Set[str] = field(default_factory=set)
    top: float = 0.0
    events: List[Tuple[float, str, str]] = field(default_factory=list)      # (score, event id, headline)


def distinct_key(kind: str, event_id: str, entity: Optional[str], headline: Optional[str]) -> str:
    """What counts once: a story by its words, a ship, aircraft or market by itself, anything else by the event."""
    if kind in _STORY_KINDS and headline:
        return re.sub(r"\W+", " ", headline.lower()).strip()[:90]
    if kind in _ENTITY_KINDS and entity:
        return entity
    return event_id


def add(cells: Dict[Tuple[str, str], Cell], kind: str, subjects: Iterable[str], event_id: str, entity: Optional[str],
        headline: Optional[str], score: Optional[float]) -> None:
    if kind not in GROUPS:
        return
    key, value = distinct_key(kind, event_id, entity, headline), float(score or 0.0)
    everything = cells.setdefault((ALL, kind), Cell())
    everything.keys.add(event_id)
    for subject in subjects:
        cell = cells.setdefault((subject.removeprefix(PREFIX), kind), Cell())
        cell.keys.add(key)
        cell.top = max(cell.top, value)
        if value >= 0.6:
            cell.strong.add(key)
        cell.events.append((value, event_id, str(headline or "")[:160]))
        if len(cell.events) > 4 * EVIDENCE_PER_READING:
            cell.events = sorted(cell.events, reverse=True)[:EVIDENCE_PER_READING]


def tail_probability(count: int, history: Sequence[int]) -> float:
    """P(a day has `count` or more), from the past days' counts. The half count added keeps a silent past from calling one
    event impossible."""
    n = len(history)
    mean = (sum(history) + 0.5) / (n + 1)
    var = max(mean, sum((x - sum(history) / n) ** 2 for x in history) / (n - 1)) if n > 1 else mean
    if count <= 0:
        return 1.0
    below = 0.0
    if var > mean * 1.0001:                          # negative binomial
        r = mean * mean / (var - mean)
        p = r / (r + mean)
        log_pmf = r * math.log(p)
        for i in range(count):
            below += math.exp(log_pmf)
            log_pmf += math.log((i + r) / (i + 1)) + math.log(1 - p)
    else:                                            # Poisson
        log_pmf = -mean
        for i in range(count):
            below += math.exp(log_pmf)
            log_pmf += math.log(mean / (i + 1))
    return max(1e-12, 1.0 - below)


def history_days(day: date, ran: Set[date]) -> List[date]:
    """The past days a count on `day` is compared with: the kind ran, and weekend goes with weekend."""
    weekend = day.weekday() >= 5
    days = [day - timedelta(days=i) for i in range(1, BASELINE_DAYS + 1)]
    return [d for d in days if d in ran and (d.weekday() >= 5) == weekend]


@dataclass(frozen=True)
class Reading:
    subject: str
    kind: str
    events: int
    strong: int
    top_score: float
    expected: Optional[float]
    surprise: Optional[float]        # None: too little history to say
    history: int

    @property
    def unusual(self) -> bool:
        # A price move is one figure a day, not a count of events.
        return (self.surprise is not None and self.surprise >= MIN_SURPRISE
                and (self.events >= MIN_COUNT or self.kind in ONE_FIGURE))


def reading(subject: str, kind: str, cell: Cell, day: date, ran: Set[date], counts: Mapping[date, int]) -> Reading:
    days = history_days(day, ran)
    enough = len(days) >= MIN_HISTORY[day.weekday() >= 5]
    history = [counts.get(d, 0) for d in days]
    return Reading(
        subject, kind, len(cell.keys), len(cell.strong), round(cell.top, 3),
        round(sum(history) / len(history), 2) if history else None,
        round(-math.log10(tail_probability(len(cell.keys), history)), 2) if enough else None, len(days))


@dataclass(frozen=True)
class Entry:
    subject: str
    groups: Tuple[str, ...]
    score: float
    readings: Tuple[Reading, ...]


def board(readings: Iterable[Reading], limit: int = 30, groups_of: Mapping[str, str] = GROUPS) -> List[Entry]:
    """Subjects with at least two independent kinds unusual, most surprising first. The wider board passes its own groups."""
    by_subject: Dict[str, List[Reading]] = {}
    for r in readings:
        if r.subject != ALL and r.unusual:
            by_subject.setdefault(r.subject, []).append(r)
    out = []
    for subject, found in by_subject.items():
        groups = {groups_of[r.kind] for r in found}
        if len(groups) < MIN_GROUPS or groups <= ECHO:
            continue
        best: Dict[str, float] = {}
        for r in found:
            best[groups_of[r.kind]] = max(best.get(groups_of[r.kind], 0.0), min(r.surprise or 0.0, 6.0))
        out.append(Entry(subject, tuple(sorted(groups)), round(sum(best.values()), 2),
                         tuple(sorted(found, key=lambda r: -(r.surprise or 0.0)))))
    return sorted(out, key=lambda e: (-len(e.groups), -e.score, e.subject))[:limit]


def as_dict(entry: Entry, cells: Mapping[Tuple[str, str], Cell]) -> Dict[str, Any]:
    """An entry with the events behind each reading, for storage, the API and the investigator."""
    lines = []
    for r in entry.readings:
        cell = cells.get((entry.subject, r.kind))
        events = sorted(cell.events, reverse=True)[:EVIDENCE_PER_READING] if cell else []
        lines.append({"kind": r.kind, "count": r.events, "usual": r.expected, "surprise": r.surprise,
                      "events": [{"id": i, "headline": h} for _, i, h in events]})
    return {"subject": entry.subject, "groups": list(entry.groups), "score": entry.score, "readings": lines}


__all__ = ["ALL", "BASELINE_DAYS", "BOARD_KEY", "Cell", "ECHO", "Entry", "GROUPS", "MIN_GROUPS", "MIN_SURPRISE", "ONE_FIGURE", "Reading", "add", "as_dict",
           "board", "distinct_key", "history_days", "reading", "tail_probability"]
