"""What happened after a theme-watch alert: its subject against the S&P 500 over the next 1 and 5 sessions, beside how every other stock held did
over the same sessions.

Built 5 December 2026 (owner: "build on this"). It reports, it does not grade: one alert says nothing, and the producer grader still judges each
family on many. Measured from the close of the session the alert was about, so an intraday alert's own afternoon is not counted. Pure; no I/O.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence

from shared.utils import themes as th

HORIZONS = (1, 5)
RULES = ("THEME_MOVE", "THEME_ROTATION", "STOCK_CATALYST", "GROUP_MOVE", "MODEL_LINK")
SHOWN = 12


def _ret(series: Mapping[date, float], a: date, b: date) -> Optional[float]:
    x, y = series.get(a), series.get(b)
    return y / x - 1.0 if x and y and x > 0 else None


def subject(rule_id: str, primary: Optional[str], metrics: Mapping[str, Any]) -> List[str]:
    """The stocks the alert was about: a group's members, otherwise the one it is filed under."""
    if rule_id in ("GROUP_MOVE", "MODEL_LINK"):
        return list(metrics.get("members") or {})
    return [primary] if primary else []


def direction(metrics: Mapping[str, Any]) -> Optional[float]:
    for key in ("relative", "mean_relative"):
        v = metrics.get(key)
        if isinstance(v, (int, float)) and v:
            return 1.0 if v > 0 else -1.0
    return None


def after(rule_id: str, primary: Optional[str], metrics: Mapping[str, Any], closes: th.Closes, horizon: int) -> Optional[Dict[str, Any]]:
    """{horizon, to, relative, continued, beyond}, or None while the sessions or prices are not all there. `beyond` is the share of all priced
    stocks that went at least as far the alert's way over the same sessions: near 0.5 is what any stock did."""
    sign, names = direction(metrics), subject(rule_id, primary, metrics)
    days = th.sessions_of(closes)
    try:
        start = days.index(date.fromisoformat(str(metrics.get("session"))))
    except ValueError:
        return None
    if sign is None or not names or start + horizon >= len(days):
        return None
    a, b = days[start], days[start + horizon]
    bench = _ret(closes.get(th.BENCH, {}), a, b)
    own = [r for r in (_ret(closes.get(t, {}), a, b) for t in names) if r is not None]
    if bench is None or len(own) < (len(names) + 1) // 2:
        return None
    rel = sum(own) / len(own) - bench
    others = [r - bench for t, s in closes.items() if t != th.BENCH and t not in names for r in [_ret(s, a, b)] if r is not None]
    beyond = round(sum(1 for r in others if sign * r >= sign * rel) / len(others), 3) if others else None
    return {"horizon": horizon, "to": b.isoformat(), "relative": round(rel, 5), "continued": sign * rel > 0, "beyond": beyond}


def line(title: str, got: Mapping[str, Any]) -> str:
    sessions = "session" if got["horizon"] == 1 else "sessions"
    beside = f"; {got['beyond']:.0%} of other stocks went at least as far that way" if got.get("beyond") is not None else ""
    return (f"{got['horizon']} {sessions} after \"{title[:90]}\": {got['relative']:+.1%} against the S&P 500, "
            f"{'continued' if got['continued'] else 'reversed'}{beside}.")


def digest(lines: Sequence[str]) -> str:
    more = f"\nAnd {len(lines) - SHOWN} more, kept on each alert." if len(lines) > SHOWN else ""
    return ("What happened after earlier theme alerts, measured from that session's close. Single cases: they show nothing about the next one.\n"
            + "\n".join(lines[:SHOWN]) + more)


__all__ = ["HORIZONS", "RULES", "after", "digest", "direction", "line", "subject"]
