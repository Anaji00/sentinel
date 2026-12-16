"""A stock's day move: how it scores, and which moves become an event of their own. Pure.

The radar sweeps every US symbol each minute and knows each one's move on the day. Until 16 December 2026 that move reached
only the movers board: radar events are raised on an unusual minute of volume, carried no move, and scored on volume alone,
so the stock-shock rules (8% or more, score 0.6) could not see a stock down 30% on steady volume. Half of the 341 moves of 10
points beyond SPY between 23 November and 11 December left no record at all (reports/Stock shock coverage pre-registration -
16 Dec.md).
"""
from __future__ import annotations

from typing import Dict, List, Mapping, Optional, Tuple

SOURCE = "alpaca_day_move"
RAW_TYPE = "day_move"
TAG = "day_move"
MIN_MOVE_PCT = 8.0                   # the stock-shock rules' own bar
MIN_EXCESS_PCT = 8.0                 # beyond SPY, so a market-wide day is not a thousand stock shocks
MIN_DOLLAR_VOLUME = 250_000.0        # on the radar's IEX feed (a few percent of all trading): a stale or thin print is not a move
FLOOR_SCORE, TOP_SCORE, TOP_MOVE_PCT = 0.6, 0.9, 30.0
SENT_KEY = "sentinel:day_move:{ticker}:{day}:{side}"
SENT_TTL_SEC = 3 * 86400


def move_score(day_pct: Optional[float]) -> Optional[float]:
    """0.6 at an 8% move, rising evenly to 0.9 at 30%; None for a smaller or missing move."""
    if day_pct is None:
        return None
    size = abs(float(day_pct))
    if size != size or size < MIN_MOVE_PCT:
        return None
    reach = min(1.0, (size - MIN_MOVE_PCT) / (TOP_MOVE_PCT - MIN_MOVE_PCT))
    return round(FLOOR_SCORE + (TOP_SCORE - FLOOR_SCORE) * reach, 4)


def lifted(score: float, day_pct: Optional[float]) -> float:
    """The higher of a volume score and the move's own score: a big move on ordinary volume is still a big move."""
    by_move = move_score(day_pct)
    return max(float(score), by_move) if by_move is not None else float(score)


def big_movers(moves: Mapping[str, Mapping[str, float]], caps: Mapping[str, float], dollar_volume: Mapping[str, float],
               spy_pct: Optional[float], min_cap: float) -> List[Tuple[str, float, float]]:
    """(ticker, day move, move beyond SPY) for each covered stock past both bars, largest first. Nothing without SPY's move."""
    if spy_pct is None:
        return []
    found = []
    for ticker, move in moves.items():
        day = move.get("day_pct")
        if day is None or (caps.get(ticker) or 0.0) < min_cap or (dollar_volume.get(ticker) or 0.0) < MIN_DOLLAR_VOLUME:
            continue
        excess = float(day) - float(spy_pct)
        if abs(float(day)) >= MIN_MOVE_PCT and abs(excess) >= MIN_EXCESS_PCT:
            found.append((ticker, round(float(day), 4), round(excess, 4)))
    return sorted(found, key=lambda r: -abs(r[2]))


def payload(ticker: str, move: Mapping[str, float], spy_pct: float, cap: float, dollar_volume: float) -> Dict[str, float]:
    """The raw event's payload. No notional or z-score: the radar agent's model is not called for these."""
    out: Dict[str, float] = {"ticker": ticker, "day_pct": float(move["day_pct"]), "spy_day_pct": float(spy_pct),
                             "market_cap_usd": float(cap), "day_dollar_volume": float(dollar_volume)}
    for key in ("gap_pct", "intraday_pct", "prev_close", "last_price"):
        if move.get(key) is not None:
            out[key] = float(move[key])
    return out


def describe(ticker: str, day_pct: float, spy_pct: float) -> Tuple[str, List[str]]:
    """Headline and tags for a day move."""
    excess = day_pct - spy_pct
    word = "up" if day_pct > 0 else "down"
    headline = f"{ticker} {word} {abs(day_pct):.1f}% on the day, {abs(excess):.1f} points {'more' if excess * day_pct > 0 else 'less'} than SPY"
    return headline, ["tradfi", TAG, ticker.lower(), f"day_move_{word}"]

# After the close. The radar's IEX feed prints nothing after 16:00 New York time (checked 16 Dec 2026), and the extended-hours
# collector follows a fixed list of about 50 names, so a company that reports after the bell and moves 15% was first seen at the
# next open. The free 15-minute-delayed consolidated feed does carry after-hours trades; a move is raised only when two sweeps in a
# row agree, because one odd-lot print after hours can sit far from the real market.
AFTER_HOURS_TAG = "after_hours"
AFTER_HOURS_SENT_KEY = "sentinel:day_move:{ticker}:{day}:ah_{side}"


def after_hours_move(regular_close: Optional[float], last_price: Optional[float]) -> Optional[float]:
    """Percent from the regular close to the latest after-hours trade; None when either is missing or not positive."""
    try:
        close, last = float(regular_close), float(last_price)
    except (TypeError, ValueError):
        return None
    if close <= 0 or last <= 0:
        return None
    return round((last / close - 1.0) * 100.0, 4)


def after_hours_movers(moves: Mapping[str, float], caps: Mapping[str, float], min_cap: float,
                       previous: Mapping[str, float]) -> List[Tuple[str, float]]:
    """(ticker, after-hours move) for covered stocks at MIN_MOVE_PCT or more that the previous sweep also saw on the same side."""
    found = []
    for ticker, pct in moves.items():
        if pct is None or abs(pct) < MIN_MOVE_PCT or (caps.get(ticker) or 0.0) < min_cap:
            continue
        before = previous.get(ticker)
        if before is None or abs(before) < MIN_MOVE_PCT or (before > 0) != (pct > 0):
            continue
        found.append((ticker, round(float(pct), 4)))
    return sorted(found, key=lambda r: -abs(r[1]))


def describe_after_hours(ticker: str, pct: float) -> Tuple[str, List[str]]:
    """Headline and tags for an after-hours move."""
    word = "up" if pct > 0 else "down"
    return (f"{ticker} {word} {abs(pct):.1f}% after hours from the regular close",
            ["tradfi", TAG, AFTER_HOURS_TAG, ticker.lower(), f"day_move_{word}"])
