"""How often OpenSky can be asked within its daily allowance. Pure; services/collector-adsb uses it.

A request costs one to four credits by the area of its box, and a day allows 400 without an account and 4,000 with one
(openskynetwork.github.io/opensky-api/rest.html, read 24 Dec 2026). Three regions cost 11 credits a sweep, so without an account a sweep every five
minutes spends the day's allowance in about three hours and sees nothing after that.
"""
from __future__ import annotations

from typing import Iterable, Mapping, Tuple

ANONYMOUS_DAILY, ACCOUNT_DAILY = 400, 4000
SPARE = 0.95                        # leaves room for a restart, which sweeps at once
DEFAULT_WAIT_SEC, MAX_WAIT_SEC = 180.0, 86_400.0


def cost(lamin: float, lamax: float, lomin: float, lomax: float) -> int:
    area = abs(lamax - lamin) * abs(lomax - lomin)
    return 1 if area <= 25 else 2 if area <= 100 else 3 if area <= 400 else 4


def sweep_interval(boxes: Iterable[Tuple[float, float, float, float]], has_account: bool, wanted_sec: float) -> float:
    """Seconds between sweeps of all the boxes: what was asked for, or longer if the allowance would run out before the day does."""
    daily = (ACCOUNT_DAILY if has_account else ANONYMOUS_DAILY) * SPARE
    return max(float(wanted_sec), 86_400 * sum(cost(*b) for b in boxes) / daily)


def wait_after_refusal(headers: Mapping[str, str]) -> float:
    """Seconds OpenSky asks for in a 429, within a day; three minutes when it does not say."""
    try:
        asked = float(headers.get("X-Rate-Limit-Retry-After-Seconds") or "")
    except ValueError:
        return DEFAULT_WAIT_SEC
    return min(max(asked, DEFAULT_WAIT_SEC), MAX_WAIT_SEC) if asked == asked else DEFAULT_WAIT_SEC


__all__ = ["cost", "sweep_interval", "wait_after_refusal"]
