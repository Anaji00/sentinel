"""Large stock and option trades told as what they are: joined, sized against a normal day, and marked when only part of a larger order. Pure.

A block is any print of $200,000, so most are a few thousandths of a day's trading, and its side is a guess from the trade before it. Over 90 days to
November 2026 about 92% of the blocks scored 0.8 or more were under 0.3% of a normal day. Built 1 January 2027; each use is behind a switch
(shared/utils/switches.py). Nothing here changes a score, a side tag or a rule's name.
"""
from __future__ import annotations

import math
import re
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from shared.utils.block_prints import NY

BLOCK, OPTION, MOVE = "equity_block", "options_flow", "market_anomaly"
LINE_TAG = "stock_line"                 # set on a stock's trades whose headline adds up its day: the feed keeps the newest
NO_SIDE_TAG = "side_is_a_guess"         # set on a block under STOCK_TRADE_WORDS: the pages show no buyer or seller for it
JOIN_GAP = timedelta(minutes=5)
SAME_CENT = 0.006

# The trades of one stock's day, kept in a Redis hash: event id -> "kind|epoch|usd". By event id, so a message read twice counts once.
DAY_KEY = "sentinel:stock_trades:{ticker}:{day}"
DAY_TTL_SEC = 2 * 86400

# OPRA trade conditions of an option trade done as one leg of several, or together with stock. Letters are case-sensitive.
LEG_CONDITIONS = frozenset("fghijklmnopqrstu")
LEG_GAP_SEC = 2.0

TRADE_RULES = frozenset({"rule_financial_block_volume_spike", "rule_options_darkpool_surge", "syn_10f6547723", "syn_5d0c0bc325", "syn_bb5dd47b3e"})
PRICE_CLUSTER = "Market Anomaly Cluster"
_STOCK = re.compile(r"^[A-Z]{1,5}(?:[.\-][A-Z])?$")


def on_stock_trades(rule_id: Any, rule_name: Any, subject: Any) -> bool:
    """Whether an alert is one of those raised by a stock's block trades, option trades or price moves alone."""
    return bool(_STOCK.match(str(subject or ""))) and (str(rule_id) in TRADE_RULES or str(rule_name or "").startswith(PRICE_CLUSTER))


def ny_day(at: datetime) -> date:
    return at.astimezone(NY).date()


def day_key(ticker: str, at: datetime) -> str:
    return DAY_KEY.format(ticker=ticker.upper(), day=ny_day(at).isoformat())


def entry(kind: str, at: datetime, usd: float) -> str:
    return f"{kind}|{at.timestamp():.3f}|{usd:.2f}"


def read_entries(stored: Mapping[Any, Any]) -> List[Tuple[str, float, float]]:
    """(kind, epoch, dollars) of a day's trades in time order; an entry that cannot be read is left out."""
    out = []
    for value in stored.values():
        parts = (value.decode() if isinstance(value, bytes) else str(value)).split("|")
        try:
            out.append((parts[0], float(parts[1]), float(parts[2])))
        except (IndexError, ValueError):
            continue
    return sorted(out, key=lambda e: e[1])


def money(usd: float) -> str:
    return f"${usd / 1e9:.2f}B" if usd >= 1e9 else f"${usd / 1e6:.1f}M" if usd >= 1e6 else f"${usd / 1e3:.0f}K"


def share_words(usd: float, normal_day: Optional[float]) -> Optional[str]:
    """"0.3% of a normal day's trading", or None when a normal day is not known."""
    if not normal_day or not math.isfinite(normal_day) or normal_day <= 0:
        return None
    pct = 100.0 * usd / normal_day
    shown = "under 0.01" if pct < 0.01 else f"{pct:.2f}" if pct < 0.1 else f"{pct:.1f}" if pct < 10 else f"{pct:.0f}"
    return f"{shown}% of a normal day's trading"


def joined_words(entries: Sequence[Tuple[str, float, float]], at: datetime, usd: float, normal_day: Optional[float]) -> Optional[str]:
    """This block with the stock's blocks that led up to it, each within five minutes of the next."""
    run, last = [], at.timestamp()
    for kind, when, value in reversed(entries):
        if kind != BLOCK or when > at.timestamp() + 0.001:
            continue
        if last - when > JOIN_GAP.total_seconds():
            break
        run.append(value)
        last = when
    if len(run) < 2:
        return share_words(usd, normal_day)
    share = share_words(sum(run), normal_day)
    return f"{len(run)} block trades minutes apart: {money(sum(run))} together" + (f", {share}" if share else "")


def day_words(entries: Sequence[Tuple[str, float, float]], at: datetime) -> Optional[str]:
    """"12 block trades ($210.0M) and 5 option trades ($3.4M) so far that day"; None when this is the day's only one."""
    past = [e for e in entries if e[1] <= at.timestamp() + 0.001]
    if len(past) < 2:
        return None
    parts = []
    for kind, one in ((BLOCK, "block trade"), (OPTION, "option trade")):
        values = [usd for k, _, usd in past if k == kind]
        if values:
            parts.append(f"{len(values)} {one}{'' if len(values) == 1 else 's'} ({money(sum(values))})")
    return f"{' and '.join(parts)} so far that day" if parts else None


def leg_condition(condition: Any) -> bool:
    """Whether the exchange reported an option trade as part of a multi-leg or stock-and-option order."""
    codes = condition if isinstance(condition, (list, tuple)) else [condition]
    return any(str(c).strip() in LEG_CONDITIONS for c in codes if c)


def matched_legs(trades: Iterable[Tuple[str, Optional[datetime], float]]) -> Set[str]:
    """Of one stock's (contract, time, number of contracts): those that match another contract's in number within two seconds."""
    by_size: Dict[float, List[Tuple[datetime, str]]] = {}
    for contract, at, size in trades:
        if at is not None and size > 0:
            by_size.setdefault(size, []).append((at, contract))
    out: Set[str] = set()
    for group in by_size.values():
        group.sort()
        for (t1, a), (t2, b) in zip(group, group[1:]):
            if a != b and (t2 - t1).total_seconds() <= LEG_GAP_SEC:
                out |= {a, b}
    return out


def larger_order_words(mark: Any) -> str:
    return {"exchange": ", one part of a larger order", "matched": ", likely one part of a larger order"}.get(str(mark or ""), "")


def at_close(price: Optional[float], close: Optional[float]) -> Optional[bool]:
    """Whether a print is at the official closing price, which says nothing about a buyer or a seller. None when the close is not known."""
    if not price or not close or not math.isfinite(close):
        return None
    return abs(price - close) < SAME_CENT
