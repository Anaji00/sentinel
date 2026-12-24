"""What a scenario writer is told about each stock (23 December 2026): dated facts from the nightly stock card
(services/agents/numbers_job.py), 13F ownership included.

It replaces the conviction section removed the same day, which read field names nothing wrote and so called every stock
"neutral". There is no score or verdict here: a figure that is missing is left out, and a stock with no recent card is absent.
Pure: rows in, text out.
"""
from __future__ import annotations

import json
import math
from datetime import date
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.ownership import previous_period

MAX_STOCKS = 3
CARD_MAX_AGE_DAYS = 7
HEADING = ("\n    === STOCK FACTS ===\n    (Stored records on the dates shown, for background. Not a signal: none is shown to predict the next move.)")
_JOIN = "; "

Stock = Dict[str, Any]


def _num(block: Any, key: str) -> Optional[float]:
    value = block.get(key) if isinstance(block, Mapping) else None
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return float(value)


def _money(value: float) -> str:
    for size, unit in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if value >= size:
            return f"${value / size:.1f}{unit}"
    return f"${value:.0f}"


def _split_since(splits: Optional[Sequence[str]], start: Optional[str]) -> bool:
    """True when a share count dated `start` may not compare with today's: a split since then, or split dates that could not be read."""
    return splits is None or not start or any(str(d) > start for d in splits)


def _price(card: Mapping[str, Any]) -> str:
    p = card.get("price")
    close = _num(p, "close")
    if close is None:
        return ""
    out = [f"close {close:g} on {p.get('day')}"]
    if p.get("trend") in ("up", "down", "mixed"):
        out.append(f"trend {p['trend']}")
    if (v := _num(p, "ret_1m")) is not None:
        out.append(f"1 month {v:+.1f}%")
    if (v := _num(p, "rel_spy_3m")) is not None:
        out.append(f"3 months {v:+.1f}% against SPY")
    return ", ".join(out)


def _range(card: Mapping[str, Any]) -> str:
    v = _num(card.get("price"), "atr_pct")
    return f"usual daily range {v:.1f}%" if v is not None else ""


def _institutions(card: Mapping[str, Any], splits: Optional[Sequence[str]]) -> str:
    """13F share counts are as filed, so around a split only the number of holders is comparable."""
    o = card.get("ownership")
    holders = _num(o, "institution_holders")
    if holders is None:
        return ""
    period = str(o.get("institutions_as_of") or "")[:10]
    text = f"13F at {period}: {holders:,.0f} institutions"
    if (v := _num(o, "institution_holders_change")) is not None:
        text += f" ({v:+,.0f} on the quarter)"
    if (v := _num(o, "institution_pct_shares")) is not None and not _split_since(splits, period):
        text += f" holding {v:.1f}% of shares"
    if (v := _num(o, "institution_shares_change_pct")) is not None and not _split_since(splits, previous_period(period)):
        text += f", shares held {v:+.1f}%"
    return text


def _earnings(card: Mapping[str, Any], today: date) -> str:
    out = []
    est = card.get("estimates")
    if isinstance(est, Mapping) and str(est.get("report_date") or "")[:10] >= today.isoformat():
        change = _num(est, "change_30d")
        out.append(f"next report {str(est['report_date'])[:10]}" + (f", EPS estimate {change:+.1f}% in 30 days" if change is not None else ""))
    rec = card.get("earnings_record")
    beats, quarters = _num(rec, "beats"), _num(rec, "quarters")
    if beats is not None and quarters:
        out.append(f"beat estimates in {beats:.0f} of {quarters:.0f} quarters")
    return ", ".join(out)


def _insiders(card: Mapping[str, Any]) -> str:
    i = card.get("insiders")
    buy, sell = _num(i, "insider_buy_value_1y"), _num(i, "insider_sell_value_1y")
    if buy is None or sell is None or not i.get("insider_through"):
        return ""
    return f"insiders in the year, filed to {str(i['insider_through'])[:10]}: bought {_money(buy)}, sold {_money(sell)}"


def _short(card: Mapping[str, Any], splits: Optional[Sequence[str]]) -> str:
    p = card.get("positioning")
    out = []
    as_of = str(p.get("short_interest_as_of") or "")[:10] if isinstance(p, Mapping) else ""
    if (v := _num(p, "short_pct_shares")) is not None and not _split_since(splits, as_of):
        out.append(f"{v:.1f}% of shares")
    if (v := _num(p, "days_to_cover")) is not None:
        out.append(f"{v:.1f} days to cover")
    text = f"short interest at {as_of}: {', '.join(out)}" if out else ""
    if (v := _num(p, "borrow_fee_pct")) is not None:
        text += (", " if text else "") + f"borrow fee {v:.1f}% a year"
    return text


def _options(card: Mapping[str, Any]) -> str:
    o = card.get("options")
    iv, rank = _num(o, "implied_vol_pct"), _num(o, "implied_vol_percentile_1y")
    if iv is None:
        return ""
    return f"implied volatility {iv:.0f}% on {o.get('options_as_of')}" + (f", above {rank:.0f}% of its year" if rank is not None else "")


def stocks(rows: Sequence[Mapping[str, Any]], order: Sequence[str], today: date,
           splits: Optional[Mapping[str, Sequence[str]]]) -> List[Stock]:
    """[{ticker, facts}] in the caller's order. `splits` maps a ticker to its split dates; None means they could not be read, and
    then no share count is compared across dates."""
    by = {str(r["ticker"]).upper(): r for r in rows}
    out: List[Stock] = []
    for ticker in order:
        row = by.get(ticker)
        day = row.get("day") if row else None
        if row is None or not isinstance(day, date) or not 0 <= (today - day).days <= CARD_MAX_AGE_DAYS:
            continue
        card = json.loads(row["card"]) if isinstance(row["card"], str) else row["card"]
        own = None if splits is None else list(splits.get(ticker, ()))
        # In the order they are kept when room is short.
        makers: Tuple[Callable[[], str], ...] = (
            lambda: _price(card), lambda: _range(card), lambda: _institutions(card, own), lambda: _earnings(card, today),
            lambda: _insiders(card), lambda: _short(card, own), lambda: _options(card))
        facts = [f for f in (make() for make in makers) if f]
        if facts:
            out.append({"ticker": ticker, "facts": facts})
    return out


def block(found: Sequence[Stock], room: int) -> str:
    """The section in at most `room` characters, or "" when no stock fits. Only whole facts are dropped, so no figure is cut in half."""
    left = room - len(HEADING)
    lines: List[str] = []
    for n, stock in enumerate(found):
        share = left // (len(found) - n)
        line = f"\n    • {stock['ticker']}: "
        kept: List[str] = []
        for fact in stock["facts"]:
            if len(line) + len(_JOIN.join([*kept, fact])) <= share:
                kept.append(fact)
        if kept:
            line += _JOIN.join(kept)
            lines.append(line)
            left -= len(line)
    return HEADING + "".join(lines) if lines else ""


__all__ = ["CARD_MAX_AGE_DAYS", "HEADING", "MAX_STOCKS", "block", "stocks"]
