"""Cash dividends on their ex-date, so the day a dividend comes off the price is not read as a fall. Pure.

On 15 Dec 2026 the Turkey fund's -5.1% "unusual day" was entirely its $1.63 dividend (the dividend-adjusted move was +0.4%), and
4.5 of the Korea fund's 14.1 points were its own. The snapshot's previous close is the unadjusted one, so on an ex-date the
dividend is taken off it before the move is measured (Alpaca corporate actions, free with the data key; checked 16 Dec).
"""
from __future__ import annotations

from typing import Any, Dict, Optional

URL = "https://data.alpaca.markets/v1/corporate-actions"
MAX_SYMBOLS = 100


def cash_on(body: Any, day: str) -> Dict[str, float]:
    """{symbol: cash per share} for dividends going ex on `day` (YYYY-MM-DD), summed when a symbol has more than one."""
    out: Dict[str, float] = {}
    if not isinstance(body, dict):
        return out
    rows = (body.get("corporate_actions") or {}).get("cash_dividends") or []
    for row in rows:
        if not isinstance(row, dict) or str(row.get("ex_date") or "")[:10] != day:
            continue
        symbol = str(row.get("symbol") or "").upper()
        try:
            rate = float(row.get("rate"))
        except (TypeError, ValueError):
            continue
        if symbol and rate > 0:
            out[symbol] = round(out.get(symbol, 0.0) + rate, 6)
    return out


def adjusted_move(close: float, previous: float, dividend: Optional[float]) -> Optional[float]:
    """Percent move from the previous close less any dividend going ex today; None when the prices cannot be read."""
    try:
        close, previous = float(close), float(previous)
    except (TypeError, ValueError):
        return None
    base = previous - float(dividend or 0.0)
    if close <= 0 or previous <= 0 or base <= 0:
        return None
    return (close / base - 1.0) * 100.0


__all__ = ["MAX_SYMBOLS", "URL", "adjusted_move", "cash_on"]
