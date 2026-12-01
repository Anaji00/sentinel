"""
shared/utils/yardstick.py

What the practice account should be judged against since it went to 100% buys and 40% shorts (owner, 1 Dec 2026). The book now moves with the
market, so a gain in a rising market is mostly the market. Two benchmarks carry that risk: SPY times the book's net dollar size (about 0.6), and
SPY times the beta the replay fitted for 100/40 (0.72, reports/Decision - 100-40 sizing - 1 Dec.md). Only what is left over either is the picks.

A benchmark here is that share of SPY's move each session with the rest in cash earning nothing. Dividends, borrow and fees are not adjusted.

Pure: the trader's daily (day, equity, SPY close) records in; totals out.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Sequence, Tuple

SINCE = date(2026, 12, 1)            # the first session at 100/40
REPLAY_BETA = 0.72
# A handful of sessions cannot separate skill from luck; below this the page says so.
READABLE_SESSIONS = 63

# The last record before `since` is the starting point, and every record from `since` on is a session.
EQUITY_SQL = """
    SELECT day, equity, spy_close FROM auto_trade_equity
    WHERE portfolio = $1 AND day >= COALESCE((SELECT max(day) FROM auto_trade_equity WHERE portfolio = $1 AND day < $2::date), $2::date)
    ORDER BY day
"""


def _day(value: Any) -> date:
    return value if isinstance(value, date) else date.fromisoformat(str(value)[:10])


def compare(rows: Sequence[Tuple[Any, Any, Any]], since: date, net: float, replay_beta: float = REPLAY_BETA) -> Dict[str, Any]:
    """Totals from the record before `since` to the newest. A session without both an account value and a SPY close is skipped and counted;
    the next good session is measured from the last good one, so no move is lost."""
    good: List[Tuple[date, float, float]] = []
    skipped = 0
    for day, equity, spy in rows:
        if equity and spy and float(equity) > 0 and float(spy) > 0:
            good.append((_day(day), float(equity), float(spy)))
        else:
            skipped += 1
    out: Dict[str, Any] = {"since": since.isoformat(), "net_size": round(float(net), 4), "replay_beta": replay_beta, "sessions": 0,
                           "skipped": skipped, "readable_after": READABLE_SESSIONS, "account": None, "spy": None, "matched": None,
                           "replay_matched": None, "over_matched": None, "over_replay_matched": None, "last_day": None, "series": []}
    if len(good) < 2 or good[0][0] >= since:
        return out                      # no starting point from before the change, or nothing after it
    account = market = matched = fitted = 1.0
    series: List[Dict[str, Any]] = []
    for (_, e0, s0), (day, e1, s1) in zip(good, good[1:]):
        if day < since:
            continue
        move = s1 / s0 - 1.0
        account *= e1 / e0
        market *= 1.0 + move
        matched *= 1.0 + net * move
        fitted *= 1.0 + replay_beta * move
        series.append({"day": day.isoformat(), "account": account - 1.0, "matched": matched - 1.0, "replay_matched": fitted - 1.0})
    if series:
        out.update(sessions=len(series), account=account - 1.0, spy=market - 1.0, matched=matched - 1.0, replay_matched=fitted - 1.0,
                   over_matched=account - matched, over_replay_matched=account - fitted, last_day=series[-1]["day"], series=series)
    return out


__all__ = ["EQUITY_SQL", "READABLE_SESSIONS", "REPLAY_BETA", "SINCE", "compare"]
