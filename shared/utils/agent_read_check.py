"""The second measure for the late-December agent read, registered 24 December 2026 before that read was run
(reports/Agent read second check pre-registration - 24 Dec.md). Pure; no I/O.

The registered grade starts a call made during a session at the previous close, so it includes the move before the call. Here the same calls enter at the
first close at or after the call and exit one session later. It can only withhold a pass from the registered read, never give one.

Changing a rule here changes a registered test: write a new registration instead.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime
from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from shared.utils.agent_clusters import signed_excess
from shared.utils.excess_return import after_call_window, beta_excess
from shared.utils.preregistered_reads import AGENT_FIRST_LOOK, AGENT_FIRST_LOOK_UNTIL, AGENT_SESSIONS, agent_read

PASS = "beats the market"
CONFIRMED, BLOCKED = "beats the market on both measures", "not a pass: the second measure does not agree"
NOT_YET, HELD = "not judged yet", "ready, held until every first-look agent is"
WAITING, UNPRICED = "not judged yet: the second measure's closes are not all in", "not a pass: a session has no call the second measure can price"


class ReadCall(NamedTuple):
    agent: str
    ticker: str
    at: datetime                    # timezone-aware
    direction: str
    session: date                   # the registered read's entry session; the cluster in both measures
    excess_beta: Optional[float]    # the registered, unsigned grade
    beta: Optional[float]


def after_call_excess(call: ReadCall, window: Tuple[date, date], closes: Mapping[str, Mapping[date, float]]) -> Optional[float]:
    """The stock's unsigned beta-adjusted return over the window; None when a close or the stored beta is missing. No older close stands in for a missing one."""
    got: List[float] = []
    for ticker in (call.ticker, "SPY"):
        a, b = (closes.get(ticker, {}).get(d) for d in window)
        if not a or not b or a <= 0 or b <= 0:
            return None
        got.append(b / a - 1.0)
    return beta_excess(got[0], got[1], call.beta)


def checked_read(calls: Sequence[ReadCall], sessions: Sequence[date], closes: Mapping[str, Mapping[date, float]], today: date) -> List[Dict[str, Any]]:
    """One row per agent: the registered read unchanged, the second measure over the same calls and sessions, and the verdict that counts. As in the
    registered read, only counts are returned before its date or below its sessions."""
    by: Dict[str, List[ReadCall]] = defaultdict(list)
    for c in calls:
        if signed_excess(c.direction, c.excess_beta) is not None:
            by[c.agent].append(c)
    out: List[Dict[str, Any]] = []
    for agent in sorted(by):
        registered = agent_read([(agent, c.session, c.direction, c.excess_beta) for c in by[agent]], today)[0]
        if registered["verdict"] == NOT_YET:
            out.append({"agent": agent, "registered": registered, "second": None, "verdict": registered["verdict"]})
            continue
        kept = set(sorted({c.session for c in by[agent]})[:AGENT_SESSIONS])
        sample = [c for c in by[agent] if c.session in kept]
        windows = [after_call_window(c.at, sessions) for c in sample]
        if any(w is None for w in windows):
            out.append({"agent": agent, "registered": registered, "second": None, "verdict": WAITING})
            continue
        priced = [(agent, c.session, c.direction, after_call_excess(c, w, closes)) for c, w in zip(sample, windows) if w is not None]
        unpriced = sum(1 for row in priced if row[3] is None)
        rows = agent_read(priced, today)
        second = {**rows[0], "calls_unpriced": unpriced} if rows else {"sessions": 0, "calls": 0, "calls_unpriced": unpriced, "verdict": "not judged yet"}
        verdict = registered["verdict"]
        if verdict == PASS:
            verdict = CONFIRMED if second["verdict"] == PASS else UNPRICED if second["verdict"] == "not judged yet" else BLOCKED
        out.append({"agent": agent, "registered": registered, "second": second, "verdict": verdict})
    return out



def one_look(rows: Sequence[Mapping[str, Any]], today: date) -> List[Dict[str, Any]]:
    """`checked_read`'s rows, with every figure and verdict taken out that must not be seen yet (reports/Agent read timing pre-registration - 25 Dec.md):
    the first-look agents show nothing until all of them can be judged on both measures, and no agent shows one measure before the other."""
    judged = {r["agent"] for r in rows if r["verdict"] not in (NOT_YET, WAITING)}
    together = today >= AGENT_FIRST_LOOK_UNTIL or judged.issuperset(AGENT_FIRST_LOOK)
    out: List[Dict[str, Any]] = []
    for r in rows:
        if r["agent"] in judged and (together or r["agent"] not in AGENT_FIRST_LOOK):
            out.append(dict(r))
            continue
        out.append({"agent": r["agent"], **{k: r["registered"][k] for k in ("sessions", "needed", "calls")},
                    "verdict": HELD if r["agent"] in judged else r["verdict"]})
    return out


__all__ = ["BLOCKED", "CONFIRMED", "HELD", "NOT_YET", "ReadCall", "UNPRICED", "WAITING", "after_call_excess", "after_call_window", "checked_read", "one_look"]
