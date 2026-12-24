"""
shared/utils/story_memory.py

What the platform already knew when a headline arrived: is it a new story, a repeat of one from the last days, or an old story with
something new in it? Pure; no I/O.

The novelty score compares a headline with the last 500 only, which is hours of news, and gives one number: a story that comes back after
three days reads as new, and "Boeing strike ends" reads as a repeat of "Boeing strike begins". This keeps days, and compares what is said.
A record beside the score (NormalizedEvent.story.memory); no score, alert or trade reads it.
"""
from __future__ import annotations

import math
import re
from collections import Counter, OrderedDict, defaultdict
from dataclasses import dataclass
from functools import lru_cache
from typing import Dict, FrozenSet, List, Optional, Sequence, Tuple

from shared.models.events import HeadlineFact, HeadlineMemory, HeadlineNumber
from shared.utils import headline_facts

DAYS = 10
MAX_HEADLINES = 20_000
# Share of the words' weight two headlines have in common (cosine) from which they are about one story, while the story is running. Set on one
# sample of public headlines and checked on another (reports/Story memory - 24 Dec.md).
SAME_STORY = 0.52
RUNNING_SEC = 24 * 3600.0
# Once a story has been quiet for longer, words alone do not carry it: "Three soldiers die in Iraq" is another day's news. The two must then
# state the same thing about the same subject, and a thing that does not happen every week.
SAME_FACT = 0.45
_RECURRING = frozenset({"price_move", "attack", "economic_data", "output", "price_target", "earnings", "dividend"})
_DAILY = frozenset({"price_move", "attack"})
_DAILY_RUNS_SEC = 12 * 3600.0         # a market's move is one story for a session, and tomorrow's bombing is another bombing
MIN_WORDS = 3
_SAME_NUMBER = 0.05
_COMMON = 400                  # a word in more headlines than this finds no candidates by itself; it still counts in the comparison

NEW, UPDATE, REPEAT = "new", "update", "repeat"

_WORD = re.compile(r"[a-z0-9][a-z0-9.&'-]*")
_STOP = frozenset("""a an the and or but of in on at to for from by with as is are was were be been it its this that these those he she they his her
their you your we our i not no after before over under up down out off into about amid says said say report reports reported update updates new
may might could will would should can has have had than then more most what who how why when where which while also just now today day week year
reuters ap afp quot update1 update2 update3 update4 update5 bloomberg exclusive breaking live video photos opinion analysis""".split())


def words(title: str) -> FrozenSet[str]:
    out = set()
    for w in _WORD.findall(str(title or "").lower().replace("\u2019", "'")):
        w = w.strip(".'-").removesuffix("'s")
        if len(w) < 2 or w in _STOP:
            continue
        # One spelling for "raises", "raised" and "raise": enough to compare headlines, not a dictionary.
        for end in ("ies", "ing", "ed", "es", "s"):
            if w.endswith(end) and len(w) - len(end) >= 3 and not w.endswith("ss"):
                w = w[: -len(end)] + ("y" if end == "ies" else "")
                break
        out.add(w.rstrip("e") if len(w) > 4 else w)
    return frozenset(out)


@lru_cache(maxsize=8192)
def _stated(title: str) -> Tuple[Tuple[HeadlineFact, ...], Tuple[HeadlineNumber, ...]]:
    return tuple(headline_facts.read(title)[0]), tuple(headline_facts.numbers_in(title))


def _claim(fact: HeadlineFact) -> Tuple[str, Optional[str], str]:
    """What the fact asserts. "To buy" and "buys" are one announcement in two headlines; "may buy" and "denies" are not."""
    return fact.what, fact.direction, "stated" if fact.status in ("happened", "planned") else fact.status


@dataclass
class _Seen:
    title: str
    words: FrozenSet[str]
    at: float
    thread_id: str
    stored: bool = False
    result: Optional[HeadlineMemory] = None


class StoryMemory:
    """One process, one thread at a time: the caller does not wait between `look` and the next headline."""

    def __init__(self, days: float = DAYS, max_headlines: int = MAX_HEADLINES):
        self._keep_sec, self._max = days * 86400.0, max_headlines
        self._seen: "OrderedDict[str, _Seen]" = OrderedDict()
        self._with: Dict[str, set] = defaultdict(set)           # word -> ids of the headlines that use it
        self._reports: Counter = Counter()                      # thread -> headlines of it still remembered
        self._latest: Dict[str, float] = {}                     # thread -> its latest report

    def __len__(self) -> int:
        return len(self._seen)

    def add(self, event_id: str, title: str, at: float, thread_id: Optional[str] = None, stored: bool = True) -> None:
        """Remembers a headline without comparing it: the stored ones, read back after a restart."""
        if event_id in self._seen:
            return
        item = _Seen(title, words(title), at, thread_id or event_id, stored)
        self._seen[event_id] = item
        self._reports[item.thread_id] += 1
        self._latest[item.thread_id] = max(at, self._latest.get(item.thread_id, at))
        for w in item.words:
            self._with[w].add(event_id)
        while len(self._seen) > self._max or at - next(iter(self._seen.values())).at > self._keep_sec:
            self._drop(next(iter(self._seen)))

    def mark_stored(self, event_id: str) -> None:
        if event_id in self._seen:
            self._seen[event_id].stored = True

    def look(self, event_id: str, title: str, at: float, facts: Sequence[HeadlineFact] = (),
             numbers: Sequence[HeadlineNumber] = ()) -> Optional[HeadlineMemory]:
        """What was already known, and remembers the headline. None when it is too short to compare. A second read gives the first answer."""
        known = self._seen.get(event_id)
        if known is not None:
            return known.result
        mine = words(title)
        if len(mine) < MIN_WORDS:
            return None
        matches = self._matches(title, mine, at, facts, numbers)
        thread = matches[0][1].thread_id if matches else event_id
        self.add(event_id, title, at, thread, stored=False)
        item = self._seen.get(event_id)
        result = self._describe(title, mine, at, facts, numbers, matches) if matches else HeadlineMemory(kind=NEW, thread_id=event_id)
        if item is not None:
            item.result = result
        return result

    def _weight(self, word: str) -> float:
        return math.log(1.0 + (len(self._seen) + 1.0) / (1.0 + len(self._with.get(word, ()))))

    def _matches(self, title: str, mine: FrozenSet[str], at: float, facts: Sequence[HeadlineFact],
                 numbers: Sequence[HeadlineNumber]) -> List[Tuple[float, _Seen, str]]:
        """(similarity, headline, its id) for the earlier headlines of the same story, the closest first."""
        weights = {w: self._weight(w) ** 2 for w in mine}
        length = math.sqrt(sum(weights.values()))
        shared: Dict[str, float] = defaultdict(float)
        for w in mine:
            ids = self._with.get(w, ())
            if len(ids) <= _COMMON:
                for i in ids:
                    shared[i] += 1
        found = []
        for i in shared:
            other = self._seen[i]
            if other.at > at + 3600 or at - other.at > self._keep_sec or len(other.words) < MIN_WORDS:
                continue
            common = mine & other.words
            if len(common) < 2:
                continue
            overlap = sum(weights[w] for w in common)
            similar = overlap / (length * math.sqrt(sum(self._weight(w) ** 2 for w in other.words)))
            if similar >= min(SAME_STORY, SAME_FACT):
                found.append((similar, other, i))
        found.sort(key=lambda f: -f[0])
        out = []
        for similar, other, i in found[:12]:
            their_facts, their_numbers = _stated(other.title)
            relation = headline_facts.compare(facts, their_facts, numbers, their_numbers)
            if relation == headline_facts.OTHER:                       # the same words about somebody else, or a price's next move
                continue
            quiet = at - self._latest[other.thread_id]
            daily = facts and facts[0].what in _DAILY
            if similar >= SAME_STORY and quiet <= (_DAILY_RUNS_SEC if daily else RUNNING_SEC):
                out.append((similar, other, i))
            elif any(f.what not in _RECURRING for f in headline_facts.shared(facts, their_facts)):
                out.append((similar, other, i))
        return out

    def _describe(self, title: str, mine: FrozenSet[str], at: float, facts: Sequence[HeadlineFact], numbers: Sequence[HeadlineNumber],
                  matches: List[Tuple[float, _Seen, str]]) -> HeadlineMemory:
        thread = matches[0][1].thread_id
        earlier = [m for m in matches if m[1].thread_id == thread]
        told = [_stated(m[1].title) for m in earlier]
        said = {_claim(f) for their_facts, _ in told for f in their_facts}
        figures = [n for _, their_numbers in told for n in their_numbers]
        used = frozenset().union(*(m[1].words for m in earlier))

        # A fact is new only where the earlier headlines' own facts were read: about two thirds of headlines state none that the rules know.
        added = [" ".join(filter(None, (f.what, f.direction, f.status if f.status != "happened" else None)))
                 for f in facts if said and _claim(f) not in said]
        added += [n.text for n in numbers if not any(n.unit == o.unit and math.isclose(n.value, o.value, rel_tol=_SAME_NUMBER) for o in figures)]
        total = sum(self._weight(w) for w in mine)
        fresh = sum(self._weight(w) for w in mine - used) / total if total else 0.0
        stored = next((m for m in earlier if m[1].stored), None)
        return HeadlineMemory(kind=UPDATE if added else REPEAT, thread_id=thread, earlier_id=stored[2] if stored else None,
                              hours_since=round(max(0.0, at - max(m[1].at for m in earlier)) / 3600.0, 1),
                              reports=self._reports[thread], added=added[:4], new_words=round(fresh, 2))

    def _drop(self, event_id: str) -> None:
        item = self._seen.pop(event_id)
        self._reports[item.thread_id] -= 1
        if self._reports[item.thread_id] <= 0:
            del self._reports[item.thread_id], self._latest[item.thread_id]
        for w in item.words:
            ids = self._with[w]
            ids.discard(event_id)
            if not ids:
                del self._with[w]


__all__ = ["DAYS", "MAX_HEADLINES", "NEW", "REPEAT", "SAME_STORY", "StoryMemory", "UPDATE", "words"]
