"""
shared/utils/move_chance.py

How often a stock does, on its own, what a scenario said to watch for (24 Dec 2026). "Up 3% within five sessions" came true says little
about a stock that does it every other week, so each price or volume claim is replayed over the stock's own past year with the same
judge that settles it (shared/utils/scenario_claims.py).

A stock that has just been in the news moves more than its year does, and the year's rate would flatter every claim made about it. So a
price bound is also replayed in units of the stock's recent daily move: each past window is asked for a move as large, against how much
the stock was moving then, as the claim is against how much it moves now. That is the rate to compare with; the plain one is kept beside it.

It is about one stock's move. How rare a correlation rule's match is (rule_rarity) is a different record. Record only; no forecast.

Pure: a claim and stored closes in, a rate out.
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import scenario_claims as sc

VERSION = 1
KINDS = (sc.PRICE_UP, sc.PRICE_DOWN, sc.PRICE_EITHER, sc.VOLUME)      # an SEC form is left out: stored filings do not reach back a year
WINDOWS = 252
MIN_WINDOWS = 120
VOL_SESSIONS = 20
MIN_VOL_RETURNS = 15

Bars = Sequence[Tuple[date, float, Optional[float]]]


def _daily_move(closes: Mapping[date, float], days: Sequence[date]) -> Optional[float]:
    """The size of an ordinary daily move over these sessions, or None with too few closes."""
    returns = [closes[b] / closes[a] - 1.0 for a, b in zip(days, days[1:]) if a in closes and b in closes]
    if len(returns) < MIN_VOL_RETURNS:
        return None
    mean = sum(returns) / len(returns)
    size = math.sqrt(sum((r - mean) ** 2 for r in returns) / (len(returns) - 1))
    return size if size > 0 else None


def chance(claim: Mapping[str, Any], base_day: date, bars: Bars, market_days: Sequence[date]) -> Dict[str, Any]:
    """{share, plain, windows}: how often the claim would have been met from an earlier day. Every window ends before `base_day`, so the
    answer is the same whether it is asked when the claim is written or later. `share` is the rate at the stock's recent size of move
    (for volume, the plain rate); both are None with fewer than MIN_WINDOWS windows."""
    none = {"share": None, "plain": None, "windows": 0}
    if claim.get("kind") not in KINDS or claim.get("threshold") is None:
        return none
    days = [d for d in market_days if d < base_day]
    by_day = {b[0]: b for b in bars if b[0] < base_day and b[1] and b[1] > 0}
    closes = {d: b[1] for d, b in by_day.items()}
    sessions, is_price = int(claim["sessions"]), claim["kind"] != sc.VOLUME
    now = _daily_move(closes, days[-VOL_SESSIONS - 1:]) if is_price else None
    plain: List[bool] = []
    scaled: List[bool] = []
    for i in range(max(0, len(days) - sessions - WINDOWS), len(days) - sessions):
        near = days[max(0, i - VOL_SESSIONS): i + sessions + 1]
        window = [by_day[d] for d in near if d in by_day]
        got = sc.judge(claim, days[i], window, near)["status"]
        if got not in ("met", "not_met"):
            continue
        plain.append(got == "met")
        then = _daily_move(closes, near[: -sessions]) if now else None
        if then:
            bound = {**claim, "threshold": float(claim["threshold"]) * then / now}
            scaled.append(sc.judge(bound, days[i], window, near)["status"] == "met")
    if len(plain) < MIN_WINDOWS:
        return {**none, "windows": len(plain)}
    rate = sum(plain) / len(plain)
    if not is_price:
        return {"share": round(rate, 4), "plain": round(rate, 4), "windows": len(plain)}
    share = sum(scaled) / len(scaled) if len(scaled) >= MIN_WINDOWS else None
    return {"share": None if share is None else round(share, 4), "plain": round(rate, 4), "windows": len(plain)}


# The one reading (reports/Scenario move chance and evidence trail pre-registration - 24 Dec.md).
READ_CLAIMS, READ_DAYS = 200, 20


def reading(rows: Sequence[Mapping[str, Any]], draws: int = 2000, seed: int = 24) -> Dict[str, Any]:
    """Settled claims against what chance expects, for the supporting and the ruling-out ones apart. Counts only until there are enough.
    `rows`: polarity, status, move_chance, base_day. Resampled by starting day, because claims that start together share the market's week."""
    import random

    usable = [r for r in rows if r["status"] in ("met", "not_met") and r.get("move_chance") is not None]
    days = sorted({r["base_day"] for r in usable})
    out: Dict[str, Any] = {"settled_with_a_chance": len(usable), "starting_days": len(days), "needed": {"claims": READ_CLAIMS, "days": READ_DAYS}}
    if len(usable) < READ_CLAIMS or len(days) < READ_DAYS:
        return out
    pick = random.Random(seed)
    for polarity in ("confirm", "deny"):
        by_day: Dict[Any, List[float]] = {}
        for r in usable:
            if r["polarity"] == polarity:
                by_day.setdefault(r["base_day"], []).append((r["status"] == "met") - float(r["move_chance"]))
        gaps = [g for g in by_day.values()]
        if not gaps:
            out[polarity] = {"claims": 0}
            continue
        n = sum(map(len, gaps))
        means = []
        for _ in range(draws):
            drawn = pick.choices(gaps, k=len(gaps))
            means.append(sum(map(sum, drawn)) / sum(map(len, drawn)))
        means.sort()
        side = [r for r in usable if r["polarity"] == polarity]
        out[polarity] = {"claims": n, "met": round(sum(r["status"] == "met" for r in side) / n, 3),
                         "expected_by_chance": round(sum(float(r["move_chance"]) for r in side) / n, 3),
                         "gap": round(sum(map(sum, gaps)) / n, 3), "gap_90": [round(means[int(draws * 0.05)], 3), round(means[int(draws * 0.95) - 1], 3)]}
    return out


__all__ = ["KINDS", "VERSION", "chance", "reading"]
