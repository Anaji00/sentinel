"""What a prediction-market trade's headline says of its side, its odds and its size. Pure; no I/O.

Until 31 December 2026 a bet on one choice of a group was described by the choice alone, so "military action against Yemen by December 31 ... at
100%" stood for a trade of NO at 99.9%: the market said it would almost certainly not happen. And a bet was "big" when it was unusual for its own
market, whatever it cost: of 4,829 "Big bet" headlines in 24 hours 2,211 were under $10, and 28 were of $1,000 or more.
"""
from __future__ import annotations

from typing import Optional, Tuple

from shared.utils import market_odds

YES = frozenset({"yes", "y", "true", "1", "outcome 0"})
NO = frozenset({"no", "n", "false", "0", "outcome 1"})

BIG_BET_USD = 1_000.0           # a bet under this is neither "big" nor "busy betting"
REAL_SHIFT = 0.03               # a move in the odds that counts, as the Kalshi floor has it
SMALL_BET_SCORE = 0.15          # under the lowest bar of any rule that a bet sets off (0.20)


def _side(outcome: str) -> str:
    return str(outcome or "").strip().lower()


def bet_on(choice: Optional[str], outcome: str) -> str:
    """What the money was put on: "Newsom" for a YES on that choice, "NO on Newsom" for the other side."""
    side = _side(outcome)
    if not choice:
        return outcome
    if side in NO:
        return f"NO on {choice}"
    if side in YES or side == _side(choice) or side.startswith("unknown"):
        return choice
    return f"{outcome} on {choice}"


def taker_side(side: Optional[str]) -> Optional[str]:
    """BUY or SELL: what the trader who set the trade off did. A sale may close an earlier bet, so it is called a sale, not a bet on the other side."""
    known = str(side or "").strip().upper()
    return known if known in ("BUY", "SELL") else None


def choice_shift(choice: Optional[str], outcome: str, delta_p: float) -> float:
    """The move in the odds of the choice itself. A NO that got dearer is a choice that got less likely."""
    return -delta_p if choice and _side(outcome) in NO else delta_p


def odds(price: float) -> str:
    """A price as odds. 99.9% is not 100%, and 0.1% is not 0%."""
    if 0.995 <= price < 1.0:
        return ">99%"
    if 0.0 < price < 0.005:
        return "<1%"
    return f"{price * 100:.0f}%"


def quieted(notional_usd: float, delta_p: float, total_volume: float, score: float, z_vol: float, z_prob: float) -> Tuple[float, float, float]:
    """(score, z_vol, z_prob) of a bet under BIG_BET_USD: its size is never unusual, and it counts only where it came with a real move in the odds
    of a well-traded market. In a thin one, a few dollars move the price."""
    if notional_usd >= BIG_BET_USD:
        return score, z_vol, z_prob
    if abs(delta_p) >= REAL_SHIFT and total_volume >= market_odds.MIN_VOLUME:
        return score, 0.0, z_prob
    return min(score, SMALL_BET_SCORE), 0.0, 0.0


__all__ = ["BIG_BET_USD", "NO", "REAL_SHIFT", "SMALL_BET_SCORE", "YES", "bet_on", "choice_shift", "odds", "quieted", "taker_side"]
