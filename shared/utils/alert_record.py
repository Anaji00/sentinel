"""What this kind of alert has done before, in two sentences that go wherever the alert goes: whether the stocks then moved more than a random
stock on the same day, and whether the rule matches more often than chance (24 Dec 2026). A kind of alert that cannot be judged says why.
Text only: no tier, gate or size reads it.

Pure: the grader's stored table and the daily placebo counts in, sentences out."""
from __future__ import annotations

import re
from typing import Any, Dict, Iterable, List, Mapping, Optional

from shared.utils import rule_placebo
from shared.utils.correlation_switches import series_of
from shared.utils.producer_grades import rule_family

SESSIONS = 5                                 # the horizon shown, as on the dashboard
COUNTS_SINCE = "2026-12-24"                  # the counts of this day mix two versions of the engine; later days are one series
_STOCK = re.compile(r"^[A-Z]{1,5}(\.[A-Z])?$")      # the grader's own test for an alert about a stock (services/agents/grades_v2_job.py)

Line = Dict[str, Any]


def _line(text: str, judged: bool = False, days: Optional[int] = None) -> Line:
    return {"text": text, "judged": judged, "days": days}


def _days(n: int) -> str:
    return f"{n} day" + ("" if n == 1 else "s")


def size_line(grades: Optional[Mapping[str, Any]], rule_name: str, entity_id: Any, readable: bool = True) -> Line:
    """The size record of the alert's family against a random stock on the same day."""
    if not _STOCK.match(str(entity_id or "")):
        return _line("Size of move: no record, because this alert is not filed under a stock.")
    if not readable:
        return _line("Size of move: the record could not be read just now.")
    if not grades:
        return _line("Size of move: no record, because the daily grading has not run.")
    family = rule_family(rule_name)
    row = next((r for r in grades.get("rows") or [] if r.get("family") == family and r.get("k") == SESSIONS), None)
    verdict = str((row or {}).get("verdict") or "").lower()
    if row is None or verdict.startswith("too few"):
        return _line("Size of move: too few days to judge this kind of alert yet.", days=(row or {}).get("dates"))
    said = ("moved more than" if verdict.startswith("moves more") else "moved less than" if verdict.startswith("moves less")
            else "moved no differently from")
    days = int(row.get("dates") or 0)
    return _line(f"Size of move: over the next {SESSIONS} sessions, stocks with this kind of alert {said} a random stock on the same day "
                 f"({_days(days)}). This says nothing about direction.", True, days)


def one_series(rows: Iterable[Mapping[str, Any]]) -> List[Mapping[str, Any]]:
    """Each rule's daily counts made under the settings of its newest day: counts under other settings are a different series."""
    kept = list(rows)
    newest: Dict[str, Mapping[str, Any]] = {}
    for r in kept:
        rid = str(r["rule_id"])
        if rid not in newest or r["day"] > newest[rid]["day"]:
            newest[rid] = r
    return [r for r in kept if series_of(r["settings"]) == series_of(newest[str(r["rule_id"])]["settings"])]


def chance_table(rows: Iterable[Mapping[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Placebo counts by rule id."""
    return {str(t["rule_id"]): t for t in rule_placebo.summary(one_series(rows))}


def chance_line(table: Optional[Mapping[str, Mapping[str, Any]]], rule_id: Any) -> Line:
    """Whether the rule matches the events of its own time more often than those of earlier weeks. `table` is None when it could not be read."""
    if table is None:
        return _line("Chance check: the counts could not be read just now.")
    if not table:
        return _line("Chance check: no day has been counted yet.")
    t = table.get(str(rule_id or ""))
    if t is None:
        return _line("Chance check: not run for this kind of alert.")
    days, seen = int(t["days"]), f"{_days(int(t['days']))}, {int(t['triggers'])} cases"
    if t["verdict"] == "too few":
        return _line(f"Chance check: too few to judge yet ({seen}).", days=days)
    if t["verdict"] == "more than chance":
        said = (f"{t['times_chance']:g} times as often as evidence from earlier weeks" if t.get("times_chance")
                else "and never evidence from earlier weeks")
        return _line(f"Chance check: this rule matched evidence of its own time {said} ({seen}).", True, days)
    return _line(f"Chance check: this rule matched evidence from earlier weeks about as often, so a match may be coincidence ({seen}).", True, days)


def record(grades: Optional[Mapping[str, Any]], table: Optional[Mapping[str, Mapping[str, Any]]], rule_name: Any, rule_id: Any,
           entity_id: Any, grades_readable: bool = True) -> Dict[str, Line]:
    return {"size": size_line(grades, str(rule_name or ""), entity_id, grades_readable), "chance": chance_line(table, rule_id)}


def as_lines(rec: Optional[Mapping[str, Line]]) -> List[str]:
    return [str(rec[k]["text"]) for k in ("size", "chance") if rec.get(k)] if rec else []


__all__ = ["COUNTS_SINCE", "SESSIONS", "as_lines", "chance_line", "chance_table", "one_series", "record", "size_line"]
