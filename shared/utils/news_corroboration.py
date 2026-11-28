"""
Which other feeds carry a similar headline.

Two headlines are alike when most of their meaningful words are the same. This counts
how widely a story is carried, which is not the same as it being confirmed: many feeds
repeat one wire report.
"""
from __future__ import annotations

import re
from typing import Any, FrozenSet, List, Mapping, Sequence

SIMILARITY = 0.5
MIN_WORDS = 4

_STOP = frozenset(
    "a an and are as at be been but by for from had has have he her his in into is it its new of on or says said she "
    "that the their they this to was were will with after over amid more than about who what how why not no up out".split()
)
_WORD = re.compile(r"[a-z0-9]+")


def words(headline: str) -> FrozenSet[str]:
    return frozenset(w for w in _WORD.findall(str(headline or "").lower()) if len(w) > 1 and w not in _STOP)


def alike(a: FrozenSet[str], b: FrozenSet[str]) -> bool:
    if len(a) < MIN_WORDS or len(b) < MIN_WORDS:
        return False
    return len(a & b) / len(a | b) >= SIMILARITY


def also_reported_by(rows: Sequence[Mapping[str, Any]]) -> List[List[str]]:
    """For each row, the other sources among `rows` carrying a similar headline, sorted."""
    bags = [words(r.get("headline") or "") for r in rows]
    sources = [str(r.get("source") or "") for r in rows]
    found: List[set] = [set() for _ in rows]
    for i in range(len(rows)):
        for j in range(i + 1, len(rows)):
            if sources[i] and sources[j] and sources[i] != sources[j] and alike(bags[i], bags[j]):
                found[i].add(sources[j])
                found[j].add(sources[i])
    return [sorted(s) for s in found]


__all__ = ["MIN_WORDS", "SIMILARITY", "also_reported_by", "alike", "words"]
