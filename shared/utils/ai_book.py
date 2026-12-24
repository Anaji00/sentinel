"""
shared/utils/ai_book.py

The AI book: the AI agents' own stock calls as a paper portfolio, tracked and never traded. The rules were written before any of its returns were
computed (reports/AI book rules - 1 Dec.md); change them only with a new written version, since the forward record is judged by them.

Pure: calls, sessions and closes in; holdings, daily returns and their summary out.
"""
from __future__ import annotations

import bisect
import math
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple
from zoneinfo import ZoneInfo

RULES_VERSION = "2026-12-01"
NEW_YORK = ZoneInfo("America/New_York")
SESSION_CLOSE = time(16, 0)
LONGEST_GAP = timedelta(days=4)       # between two closes
SIDE = 0.5
MAX_NAME = 0.05
COST_PER_UNIT = 0.0010
BORROW_ANNUAL = 0.02
TRADING_DAYS = 252
JUDGE_AFTER_SESSIONS = 126
NO_MODEL_SUFFIXES = (".baseline", ".evidence")
# An agent and its side claims are one voter.
SAME_VOTER = {"stock_correlation_agent.sympathy": "stock_correlation_agent", "analyst_shadow": "analyst",
              "stock_correlation_agent.disagree": "stock_correlation_agent",
              "analyst_agent": "analyst", "analyst_shadow.shock": "analyst", "analyst_agent.shock": "analyst",
              "adversarial_wargamer_v2_hosted": "adversarial_wargamer"}
LONG_WORDS = frozenset({"long", "up", "bullish"})
SHORT_WORDS = frozenset({"short", "down", "bearish"})


@dataclass(frozen=True)
class Call:
    voter: str
    ticker: str
    sign: int               # +1 long, -1 short
    sessions: int           # how many sessions the call lives
    at: datetime


def voter(agent_name: str) -> Optional[str]:
    """The voter an agent's rows count as, or None for rows no model made."""
    name = str(agent_name or "").strip()
    if not name or name.endswith(NO_MODEL_SUFFIXES):
        return None
    return SAME_VOTER.get(name, name)


def life_sessions(horizon_hours: Optional[float]) -> int:
    """A call's life in sessions from the horizon the agent gave it; the grader's rule."""
    h = float(horizon_hours or 24)
    return max(1, round(h / 24 * 5 / 7)) if h > 24 else 1


def parse_calls(rows: Iterable[Mapping[str, Any]], stocks: Set[str]) -> List[Call]:
    """The calls the rules count, from agent_predictions rows (agent_name, ticker, direction, horizon_hours, occurred_at)."""
    out: List[Call] = []
    for r in rows:
        who, ticker, word = voter(r["agent_name"]), str(r["ticker"] or "").upper(), str(r["direction"] or "").lower()
        sign = 1 if word in LONG_WORDS else -1 if word in SHORT_WORDS else 0
        at = r["occurred_at"]
        if isinstance(at, str):
            at = datetime.fromisoformat(at.replace("Z", "+00:00"))
        if who and sign and ticker in stocks and at is not None:
            out.append(Call(who, ticker, sign, life_sessions(r["horizon_hours"]), at if at.tzinfo else at.replace(tzinfo=timezone.utc)))
    return out


def close_of(day: date) -> datetime:
    return datetime.combine(day, SESSION_CLOSE, tzinfo=NEW_YORK)


def holdings(calls: Sequence[Call], sessions: Sequence[date]) -> List[Dict[str, int]]:
    """For each session in order, {ticker: net votes} formed at its close from the calls made by then and still alive. A call joins at the first
    close at or after it and lasts its sessions; a call after the last close is not used."""
    closes = [close_of(d) for d in sessions]
    live: List[Dict[Tuple[str, str], int]] = [defaultdict(int) for _ in sessions]
    for c in calls:
        first = bisect.bisect_left(closes, c.at)
        # Made long before the first session listed: it belongs to a session before the window. Four days covers a call after the previous
        # close over a long weekend.
        if first == 0 and c.at <= closes[0] - LONGEST_GAP:
            continue
        for i in range(first, min(first + c.sessions, len(sessions))):
            live[i][(c.voter, c.ticker)] += c.sign
    out: List[Dict[str, int]] = []
    for day in live:
        votes: Dict[str, int] = defaultdict(int)
        for (_, ticker), net in day.items():
            votes[ticker] += (net > 0) - (net < 0)
        out.append({t: v for t, v in sorted(votes.items()) if v})
    return out


def weights(votes: Mapping[str, int], side: float = SIDE, max_name: float = MAX_NAME) -> Dict[str, float]:
    """Equal weight within each side, `side` of the book a side, at most `max_name` a stock. A thin side stays under its size."""
    out: Dict[str, float] = {}
    for sign in (1, -1):
        names = [t for t, v in votes.items() if v * sign > 0]
        if names:
            each = min(side / len(names), max_name)
            out.update({t: sign * each for t in names})
    return out


def step(held: Mapping[str, float], target: Mapping[str, float], closes_now: Mapping[str, float], closes_next: Mapping[str, float]) -> Tuple[Dict[str, float], Dict[str, float]]:
    """One session: trade from `held` to `target` at today's close, then earn to the next close. Returns (the weights as they drifted,
    {gross, cost, borrow, net, traded, unpriced})."""
    traded = sum(abs(target.get(t, 0.0) - held.get(t, 0.0)) for t in set(held) | set(target))
    moves: Dict[str, float] = {}
    unpriced = 0
    for t in target:
        a, b = closes_now.get(t), closes_next.get(t)
        if a and b and a > 0 and b > 0:
            moves[t] = b / a - 1.0
        else:
            moves[t] = 0.0
            unpriced += 1
    gross = sum(w * moves[t] for t, w in target.items())
    cost = COST_PER_UNIT * traded
    borrow = BORROW_ANNUAL / TRADING_DAYS * -sum(w for w in target.values() if w < 0)
    net = gross - cost - borrow
    drifted = {t: w * (1.0 + moves[t]) / (1.0 + net) for t, w in target.items()}
    return drifted, {"gross": gross, "cost": cost, "borrow": borrow, "net": net, "traded": traded, "unpriced": float(unpriced)}


def series(sessions: Sequence[date], books: Sequence[Mapping[str, float]], closes: Mapping[date, Mapping[str, float]]) -> List[Dict[str, Any]]:
    """The daily record of a book given each session's target weights: one row per session that has a next close, dated by the session earned."""
    held: Dict[str, float] = {}
    out: List[Dict[str, Any]] = []
    for i in range(len(sessions) - 1):
        now, nxt = closes.get(sessions[i], {}), closes.get(sessions[i + 1], {})
        held, got = step(held, books[i], now, nxt)
        spy = (nxt["SPY"] / now["SPY"] - 1.0) if now.get("SPY") and nxt.get("SPY") else None
        out.append({"day": sessions[i + 1].isoformat(), "formed": sessions[i].isoformat(), "spy": spy,
                    "longs": sum(w > 0 for w in books[i].values()), "shorts": sum(w < 0 for w in books[i].values()), **got})
    return out


def summarise(rows: Sequence[Mapping[str, Any]], key: str = "net") -> Dict[str, Any]:
    """Totals, and against SPY where it is known: beta, the daily return left over after it, and that figure's t. Few sessions give no t."""
    values = [float(r[key]) for r in rows]
    n = len(values)
    out: Dict[str, Any] = {"sessions": n, "total": math.prod(1.0 + v for v in values) - 1.0 if n else 0.0, "sharpe": None, "beta": None,
                           "alpha_daily": None, "alpha_t": None, "spy_total": None}
    if n >= 2:
        mean = sum(values) / n
        sd = math.sqrt(sum((v - mean) ** 2 for v in values) / (n - 1))
        out["sharpe"] = mean / sd * math.sqrt(TRADING_DAYS) if sd > 0 else None
    pairs = [(float(r["spy"]), float(r[key])) for r in rows if r.get("spy") is not None]
    if pairs:
        out["spy_total"] = math.prod(1.0 + x for x, _ in pairs) - 1.0
    m = len(pairs)
    if m >= 10:
        mx, my = sum(x for x, _ in pairs) / m, sum(y for _, y in pairs) / m
        sxx = sum((x - mx) ** 2 for x, _ in pairs)
        if sxx > 0:
            beta = sum((x - mx) * (y - my) for x, y in pairs) / sxx
            alpha = my - beta * mx
            resid = sum((y - alpha - beta * x) ** 2 for x, y in pairs) / (m - 2)
            se = math.sqrt(resid * (1.0 / m + mx * mx / sxx))
            out.update(beta=beta, alpha_daily=alpha, alpha_t=alpha / se if se > 0 else None)
    return out


__all__ = ["BORROW_ANNUAL", "COST_PER_UNIT", "Call", "JUDGE_AFTER_SESSIONS", "MAX_NAME", "RULES_VERSION", "SIDE", "close_of", "holdings",
           "life_sessions", "parse_calls", "series", "step", "summarise", "voter", "weights"]
