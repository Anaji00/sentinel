"""Which stored grades were priced on daily bars that a repair changed. Pure; no I/O. It lists; nothing here or in its caller re-grades.

A grade is a number worked out once from daily bars and kept. When a repair rewrites or adds a bar inside the window a grade read, the stored number may no longer
match the bars. A new bar counts as much as a changed one: "the last close on or before" a date can then be a different bar.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, List, Mapping, Optional, Set, Tuple

PRICE_FIELDS = ("open", "high", "low", "close")
SAME = 1e-6              # relative difference under which two prices are the same bar
STALE_PAD_DAYS = 5       # a grade may read a close this many days before the date it asks for (excess_return.MAX_STALE_DAYS)
EXIT_PAD_DAYS = 4        # an aligned agent window can end on the next session, past a weekend or holiday
BETA_PAD_DAYS = 212      # the 126 sessions before a call, in calendar days (excess_grading's own span)

Bars = Mapping[Tuple[str, date], Mapping[str, Any]]


def as_day(value: Any) -> Optional[date]:
    """A date from a date, a datetime or the ISO text the database pool returns for timestamps."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _differs(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return (a is None) != (b is None)
    return not math.isclose(float(a), float(b), rel_tol=SAME)


def changed_bars(before: Bars, after: Bars) -> Dict[str, Set[date]]:
    """{ticker: days} whose bar is new, gone, or has a different open, high, low or close. Volume alone does not count."""
    out: Dict[str, Set[date]] = {}
    for key in set(before) | set(after):
        a, b = before.get(key), after.get(key)
        if a is None or b is None or any(_differs(a.get(f), b.get(f)) for f in PRICE_FIELDS):
            out.setdefault(key[0], set()).add(key[1])
    return out


@dataclass(frozen=True)
class Graded:
    """One stored grade: the table and key that name it, the symbols whose bars it read, and the days (inclusive) it read them over.
    `symbols` empty means a whole cross-section: any changed bar in the window touches it."""
    table: str
    key: str
    what: str
    symbols: Tuple[str, ...]
    start: date
    end: date


def touched(rows: Iterable[Graded], changed: Mapping[str, Set[date]]) -> List[Tuple[Graded, List[str]]]:
    """The grades that read at least one changed bar, each with those bars as "TICKER YYYY-MM-DD" (for a cross-section, a count)."""
    out: List[Tuple[Graded, List[str]]] = []
    for row in rows:
        if row.symbols:
            hits = sorted(f"{s} {d}" for s in set(row.symbols) for d in changed.get(s, ()) if row.start <= d <= row.end)
        else:
            n = sum(1 for days in changed.values() for d in days if row.start <= d <= row.end)
            hits = [f"{n} changed bars in the window"] if n else []
        if hits:
            out.append((row, hits))
    return out


def recommendation_grades(rows: Iterable[Mapping[str, Any]]) -> List[Graded]:
    """recommendation_log: the stock leg (stock and SPY to the exit day) and, separately, the option leg."""
    out: List[Graded] = []
    for r in rows:
        day, sym = as_day(r["day"]), str(r["ticker"]).upper()
        key = f"{day} {r['horizon']} {sym} {r['direction']}"
        if r.get("graded_at") and r.get("exit_day"):
            out.append(Graded("recommendation_log", key, "stock grade", (sym, "SPY"), day - timedelta(days=STALE_PAD_DAYS), as_day(r["exit_day"])))
        if r.get("option_graded_at"):
            out.append(Graded("recommendation_log", key, "option grade", (sym,), day, as_day(r["option_graded_at"])))
    return out


def prediction_grades(rows: Iterable[Mapping[str, Any]]) -> List[Graded]:
    """agent_predictions: the excess return over the call's window, and the beta taken from the sessions before it."""
    out: List[Graded] = []
    for r in rows:
        at = r["occurred_at"]
        at = at if isinstance(at, datetime) else datetime.fromisoformat(str(at).replace("Z", "+00:00"))
        made, sym = at.date(), str(r["ticker"]).upper()
        ends = (at + timedelta(hours=int(r.get("horizon_hours") or 0))).date()
        etf = str(r.get("sector_etf") or "").upper()
        key = f"id {r['id']} {sym} {made}"
        out.append(Graded("agent_predictions", key, "excess grade", tuple(s for s in (sym, "SPY", etf) if s),
                          made - timedelta(days=STALE_PAD_DAYS), ends + timedelta(days=EXIT_PAD_DAYS)))
        if r.get("excess_beta") is not None:
            out.append(Graded("agent_predictions", key, "beta", (sym, "SPY"), made - timedelta(days=BETA_PAD_DAYS), made - timedelta(days=1)))
    return out


def paper_grades(rows: Iterable[Mapping[str, Any]], last_day: date) -> List[Graded]:
    """paper_trades that have been filled: entry (and, once closed, exit and result) came from daily bars."""
    out: List[Graded] = []
    for r in rows:
        if not r.get("entry_day"):
            continue
        sym = str(r["ticker"]).upper()
        closed = r.get("exit_day") is not None
        out.append(Graded("paper_trades", f"{as_day(r['idea_day'])} {r['horizon']} {sym}", "closed trade" if closed else "open trade's fill",
                          (sym, "SPY"), as_day(r["entry_day"]), as_day(r["exit_day"]) if closed else max(last_day, as_day(r["entry_day"]))))
    return out


def ic_grades(rows: Iterable[Mapping[str, Any]]) -> List[Graded]:
    """factor_ic: a rank correlation over the whole ranked universe between its date and its end day."""
    return [Graded("factor_ic", f"{as_day(r['as_of'])} {r['horizon']}", "model IC", (), as_day(r["as_of"]), as_day(r["end_day"]))
            for r in rows if r.get("end_day")]


__all__ = ["Graded", "as_day", "changed_bars", "ic_grades", "paper_grades", "prediction_grades", "recommendation_grades", "touched"]
