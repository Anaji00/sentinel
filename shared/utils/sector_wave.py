"""Several big movers in one sector on one day, as one event. Pure.

On 16 Dec 2026 about 17 information-technology names rose 9 to 12% beyond SPY on the day Jabil beat and raised; each got its own
day-move event and nothing said they were one move. A wave is MIN_MEMBERS or more of the day's big movers (shared/utils/day_moves)
in one SIC sector moving the same way. Sectors come from shared/utils/sectors (SIC-based, coarse: Alphabet and Meta sit in
Information Technology). "Other" is never a sector for this.
"""
from __future__ import annotations

import re
from typing import Dict, Iterable, List, Mapping, Sequence, Tuple

SOURCE = "sector_wave"
RAW_TYPE = "sector_wave"
TAG = "sector_wave"
MIN_MEMBERS = 5
MAX_LISTED = 25
SECTORS_KEY = "sentinel:sector:by_ticker"          # hash ticker -> sector name, written by the numbers job
SENT_KEY = "sentinel:sector_wave:{sector}:{day}:{side}"
SENT_TTL_SEC = 3 * 86400
FLOOR_SCORE = 0.6
TOP_SCORE = 0.9


def slug(sector: str) -> str:
    """'Information Technology' as 'information_technology'."""
    return re.sub(r"[^a-z0-9]+", "_", str(sector or "").lower()).strip("_")


def waves(movers: Iterable[Tuple[str, float]], sectors: Mapping[str, str],
          min_members: int = MIN_MEMBERS) -> List[Tuple[str, str, List[Tuple[str, float]]]]:
    """(sector, 'up' or 'down', members sorted by size of move) for each sector and side with at least min_members movers.

    `movers` is (ticker, move beyond SPY in points). A ticker with no known sector, or in "Other", is left out rather than guessed.
    """
    groups: Dict[Tuple[str, str], List[Tuple[str, float]]] = {}
    for ticker, excess in movers:
        sector = sectors.get(str(ticker).upper())
        if not sector or sector == "Other":
            continue
        side = "up" if excess > 0 else "down"
        groups.setdefault((sector, side), []).append((str(ticker).upper(), float(excess)))
    out = []
    for (sector, side), members in groups.items():
        if len(members) >= min_members:
            out.append((sector, side, sorted(members, key=lambda m: -abs(m[1]))))
    return sorted(out, key=lambda w: -len(w[2]))


def score(n_members: int) -> float:
    """0.6 at the minimum size, rising to 0.9 at four times it."""
    span = max(1, MIN_MEMBERS * 3)
    return round(FLOOR_SCORE + (TOP_SCORE - FLOOR_SCORE) * min(1.0, (n_members - MIN_MEMBERS) / span), 4)


def payload(sector: str, side: str, members: Sequence[Tuple[str, float]], spy_day_pct: float) -> Dict[str, object]:
    """What the radar sends. No notional, volume or z-score: the radar agent reads this topic and would take those for a trade."""
    listed = list(members)[:MAX_LISTED]
    return {"sector": sector, "side": side, "n_members": len(members), "spy_day_pct": round(float(spy_day_pct), 2),
            "members": [{"ticker": t, "excess_pct": round(e, 2)} for t, e in listed],
            "median_excess_pct": round(sorted(e for _, e in members)[len(members) // 2], 2)}


def describe(sector: str, side: str, members: Sequence[Tuple[str, float]]) -> Tuple[str, List[str]]:
    """Headline and tags. Every member's ticker is a tag, lower case, so the rules' subject join can meet a member's own news."""
    names = ", ".join(t for t, _ in list(members)[:6])
    more = f" and {len(members) - 6} more" if len(members) > 6 else ""
    verb = "up" if side == "up" else "down"
    headline = f"{sector}: {len(members)} stocks {verb} 8 points or more beyond SPY ({names}{more})"
    tags = ["tradfi", TAG, f"sector:{slug(sector)}", f"{TAG}_{side}"] + [t.lower() for t, _ in list(members)[:MAX_LISTED]]
    return headline, tags


__all__ = ["MAX_LISTED", "MIN_MEMBERS", "RAW_TYPE", "SECTORS_KEY", "SENT_KEY", "SENT_TTL_SEC", "SOURCE", "TAG", "describe",
           "payload", "score", "slug", "waves"]
