"""
shared/utils/brief_messages.py

Which news briefs go to Telegram, and whether two messages tell one story. Pure; no I/O. Behind BRIEFS_BEST_FIRST=1.

Counted on 27 December to 1 January: 204 to 230 briefs a day, 9 to 13 of them severity 4 or 5, and about 70 messages a day, because the model
gives most stories its default 3. The two shares were set on eight days of stored headlines and that week's breaking news (README of the patch).
"""
from __future__ import annotations

from typing import Any, Iterable, List, Mapping, Sequence

from shared.utils import story_memory

MIN_SEVERITY = 4
A_DAY = 15                     # messages in any 24 hours
KEPT_FOR_TOP = 3               # of those, held back for severity 5
TOLD_SEC = 24 * 3600
MIN_SHARED = 4
SAME_BRIEF = 0.5               # share of the shorter headline's words: a brief is dropped on a likely repeat
SAME_BREAKING = 0.6            # share of both headlines' words together: breaking news is dropped only on a near copy. By the share above, "lawmakers warn
                               # Trump against a strike on Cuba" would have hidden "Trump says US launched strike against Cuba".


def same_story(a: str, b: str, copy: bool = False) -> bool:
    """Whether two headlines tell one story, by the words they share. With `copy`, only when they say it in nearly the same words."""
    if a.strip() and a.strip().lower() == b.strip().lower():
        return True
    mine, theirs = story_memory.words(a), story_memory.words(b)
    both = len(mine & theirs)
    if both < MIN_SHARED:
        return False
    return both >= SAME_BREAKING * len(mine | theirs) if copy else both >= SAME_BRIEF * min(len(mine), len(theirs))


def told_before(titles: Iterable[str], told: Iterable[Mapping[str, Any]], copy: bool = False) -> bool:
    mine = [t for t in titles if t]
    return any(same_story(t, str(o), copy) for e in told for o in e.get("titles") or () for t in mine)


def has_room(severity: int, told: Iterable[Mapping[str, Any]]) -> bool:
    """Whether the last 24 hours leave room for one more brief of this severity."""
    sent = sum(e.get("kind") == "brief" for e in told)
    return sent < (A_DAY if severity >= 5 else A_DAY - KEPT_FOR_TOP)


def brief_titles(message: Mapping[str, Any]) -> List[str]:
    """The feed's own headline, when the brief carries it, and the model's."""
    brief = message.get("brief") if isinstance(message.get("brief"), Mapping) else {}
    return [str(t) for t in (message.get("story_headline"), brief.get("headline")) if t]


def breaking_titles(headline: str, supporting: Sequence[str]) -> List[str]:
    return [t for t in (str(headline or "").removeprefix("Breaking: "), *map(str, supporting or ())) if t]


__all__ = ["A_DAY", "KEPT_FOR_TOP", "MIN_SEVERITY", "SAME_BREAKING", "SAME_BRIEF", "TOLD_SEC", "breaking_titles", "brief_titles", "has_room", "same_story",
           "told_before"]
