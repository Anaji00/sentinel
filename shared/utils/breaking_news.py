"""Breaking news: one alert a story, raised by the story itself. Pure; no I/O. Behind BREAKING_NEWS=1.

A story is breaking when enough independent outlets carry closely similar headlines within three hours: two when it names a large listed company or a
sensitive strait, three when it touches a market we follow, four otherwise. Copies inside one owner's feeds count once. Opinion, explainers, lists
and price recaps count for nothing. With BREAKING_NEWS_EARLY=1 a clear company or strait event is also shown from its first outlet, at the lowest
level and marked as one source, and rises when others confirm it.

The stored corroboration is not used: it joins on one claim's wording, so the strike on Cuba of 28 December 2026 was eight claims, and its second
outlet came a median of 127 minutes after publication. Headlines under the score floor never reach the database and cannot be counted here either.

Limits set on the headlines of 28 December 2026 to 1 January 2027 (scripts/breaking_news_replay.py counts them again).
"""
from __future__ import annotations

import math
import re
from collections import Counter, deque
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from functools import cached_property
from typing import AbstractSet, Any, Deque, Dict, FrozenSet, List, Mapping, Optional, Sequence, Tuple

from shared.utils import move_recap, story_memory

RULE_ID = "BREAKING_NEWS"
RULE_NAME = "Breaking News"

WINDOW_SEC = 3 * 3600.0          # outlets this close together tell one piece of news; a headline that arrives later than this is not news
SIMILAR = 0.35                   # share of the words' weight two headlines have in common (cosine)
SAME_STORY = 0.30                # against the headlines that raised an alert: lower, as the story is known
MIN_SHARED = 2
MIN_WORDS = 3
HOLD_SEC = 12 * 3600.0           # a story goes on while nothing new is heard of it for less than this
CONFIRM_SEC = 6 * 3600.0         # an early line rises on outlets this soon after its first report (corroboration.py keeps a claim as long)
NAMED_HOLD_SEC = 24 * 3600.0     # and this long for a further turn of it
TURN_SHARED, TURN_SHARE = 4, 0.5  # a further turn shares this many words, and this share of the shorter headline's
BIG_STORY = 5                    # outlets from which a shared name alone marks a further turn
CORPUS_SEC = 5 * 86400.0         # how common a word is, is judged on this many days
NEED_COMPANY, NEED_MARKET, NEED_WORLD = 2, 3, 4
MAX_COMPANIES = 3

# Our own summaries, chat channels and a government register are no outlets.
NOT_OUTLETS = frozenset({"development_watch", "telegram", "exchange_flows", "federal_register"})
_ONE_OWNER = frozenset({"cnbc", "bbc", "yahoo", "fda", "nyt", "guardian", "scmp", "wsj", "ft"})
# Exchanges are named on every listing notice, and a paper on its own headlines.
_NOT_SUBJECTS = frozenset({"NDAQ", "ICE", "CME", "CBOE", "NYT"})
_STRAIT_TAGS = frozenset({"subject:zone:gulf_hormuz", "subject:zone:red_sea", "subject:zone:taiwan"})
_STRAIT = re.compile(r"\b(?:hormuz|red sea|bab[ -]el|suez canal|taiwan strait)\b", re.I)
_HIT = re.compile(r"\b(?:struck|strikes?|attack(?:s|ed)?|hit|seiz(?:e|es|ed|ure)|missiles?|drones?|mines?|explo(?:des?|ded|sion)|clos(?:e|es|ed|ure)|"
                  r"block(?:s|ed|ade)?|boarded|hijack(?:s|ed)?|sinks?|sank|ablaze|on fire)\b", re.I)
_SHIPPING = re.compile(r"\b(?:tankers?|ships?|vessels?|carriers?|boats?|shipping|crew|port|strait|canal)\b", re.I)

_SOFT = re.compile(
    r"\?|^(?:what|why|how|who|when|where|here['\u2019]s|opinion|analysis|review|recap|explainer|live|tracking|remembering|thinking about|inside|the year in|"
    r"watch|\d+ (?:stocks|things|ways|charts|blue))\b|"
    r"\b(?:to watch|need to know|in focus|stock movers|biggest (?:stock )?m|etf declares|declares \$|outlook for|year in review|review of|round-?up|"
    r"market talk|newsletter|podcast|photos|what to know|what['\u2019]s next|other news|war live|weekly trades|predictions for|top picks|moving markets)\b|\blive:|^(?:am|pm) markets\b|^wall street\b", re.I)
_MARKET_RECAP = re.compile(
    r"^(?:update:\s*)?(?:(?:us|u\.s\.|asian|european|global|world|wall street|stock|dow|nasdaq|s&p(?: 500)?|ftse(?: 100)?)[\s,]+)*(?:stocks?|stock futures|futures|equities|"
    r"shares|wall street|nasdaq|dow|s&p 500|ftse 100|markets?)\s+(?:\w+\s+)?"
    r"(?:back on top|slips?|steady|stead(?:y|ies)|falls?|rises?|drops?|gains?|edges?|closes?|ends?|opens?|slides?|climbs?|jumps?|mixed|higher|lower|beats?|back)\b", re.I)
_TWO_STOCKS = re.compile(r"\b(?:jumps?|gains?|falls?|slides?|surges?|drops?|rises?|sinks?);\s", re.I)

# Things a company does or suffers that are news by themselves (shared/utils/headline_facts.py).
_EVENTS = frozenset({"cyber", "deal", "legal", "regulator_decision", "bankruptcy", "guidance"})
_COMMON_NAMES = frozenset("""us u.s. u.s trump donald trump the united states united states america china ai eu un reuters washington americans russia ukraine
israel iran""".split()) | {"donald trump", "the united states", "united states"}


@dataclass(frozen=True)
class Headline:
    id: str
    title: str
    source: str
    at: float                                  # published
    seen: float                                # stored
    subject: str = ""
    subject_type: str = ""
    named: Tuple[str, ...] = ()
    tags: FrozenSet[str] = frozenset()
    facts: Tuple[Tuple[str, str], ...] = ()    # (what, status)
    known: str = ""                            # story memory: new, update, repeat

    @cached_property
    def words(self) -> FrozenSet[str]:
        return story_memory.words(self.title)


@dataclass
class Story:
    """One alert. `seeds` raised it; every later headline is compared with those, never with each other, or one story swallows the next."""
    id: str
    first: Headline
    at: float                                  # when it was first shown
    last: float
    seeds: List[Headline]
    outlets: Dict[str, Headline]               # outlet: its first headline
    need: int
    companies: List[str]
    names: FrozenSet[str]
    early: bool = False                        # shown on one outlet and not confirmed yet
    confirmed_at: Optional[float] = None
    turns: List[str] = field(default_factory=list)
    move_lines: Dict[str, str] = field(default_factory=dict)

    @property
    def title(self) -> str:
        return lead(self.seeds)

    def state(self) -> Dict[str, Any]:
        """What a restart needs, as JSON."""
        def told(h: Headline) -> Dict[str, Any]:
            return {k: sorted(v) if isinstance(v, frozenset) else v for k, v in asdict(h).items()}
        return {"id": self.id, "first": told(self.first), "at": self.at, "last": self.last, "seeds": [told(h) for h in self.seeds],
                "outlets": [told(h) for h in self.outlets.values()], "need": self.need, "companies": self.companies, "names": sorted(self.names),
                "early": self.early, "confirmed_at": self.confirmed_at, "turns": self.turns, "move_lines": self.move_lines}

    @classmethod
    def restore(cls, state: Mapping[str, Any]) -> "Story":
        def told(d: Mapping[str, Any]) -> Headline:
            return Headline(**{**d, "named": tuple(d["named"]), "tags": frozenset(d["tags"]), "facts": tuple((a, b) for a, b in d["facts"])})
        return cls(**{**state, "first": told(state["first"]), "seeds": [told(h) for h in state["seeds"]], "names": frozenset(state["names"]),
                      "outlets": {outlet(h["source"]): told(h) for h in state["outlets"]}})


NEW, CONFIRMED, JOINED = "new", "confirmed", "joined"


def outlet(source: str) -> str:
    """One owner's feeds are one outlet: cnbc_world and cnbc_markets."""
    own = str(source or "").lower()
    return own.split("_")[0] if own.split("_")[0] in _ONE_OWNER else own


def is_news(h: Headline) -> bool:
    """Whether a headline can count towards a story at all."""
    return (h.source not in NOT_OUTLETS and h.seen - h.at <= WINDOW_SEC and len(h.words) >= MIN_WORDS and not _SOFT.search(h.title)
            and move_recap.TAG not in h.tags and not _MARKET_RECAP.search(h.title) and not _TWO_STOCKS.search(h.title))


def companies(h: Headline, listed: AbstractSet[str]) -> List[str]:
    """Large listed companies the story is filed under or names. `listed` holds the heavily traded ones: the feed's tags also take NASA, a court case's
    "Lindsay" and the UAE for tickers, and the exposure tags put NVDA on a story about Cuba."""
    subjects = {t[len("subject:stock:"):] for t in h.tags if t.startswith("subject:stock:")}
    return sorted(t for t in subjects if t in listed and t not in _NOT_SUBJECTS
                  and ((t == h.subject and h.subject_type == "company") or t in h.named))


def in_strait(h: Headline) -> bool:
    return bool(h.tags & _STRAIT_TAGS) or bool(_STRAIT.search(h.title))


def touches_market(h: Headline) -> bool:
    return any(t.startswith("exposes:") for t in h.tags)


def needed(heads: Sequence[Headline], listed: AbstractSet[str]) -> int:
    if any(companies(h, listed) or in_strait(h) for h in heads):
        return NEED_COMPANY
    return NEED_MARKET if any(touches_market(h) for h in heads) else NEED_WORLD


def clear_event(h: Headline, listed: AbstractSet[str]) -> bool:
    """Whether one outlet's headline is a clear event: a listed company that did or suffered something new, or a ship or strait that was hit."""
    if h.known not in ("", story_memory.NEW):
        return False
    if companies(h, listed) and any(what in _EVENTS and status == "happened" for what, status in h.facts):
        return True
    return in_strait(h) and bool(_HIT.search(h.title)) and bool(_SHIPPING.search(h.title))


def _names(h: Headline) -> FrozenSet[str]:
    low = h.title.lower()
    return frozenset(n for n in (str(x).lower().strip(" '\u2019") for x in h.named) if len(n) > 1 and n in low and n not in _COMMON_NAMES)


def lead(heads: Sequence[Headline]) -> str:
    """The headline closest to the others, so an aside is not the title; the earliest of equals."""
    order = sorted(heads, key=lambda h: h.at)
    return max(order, key=lambda h: sum(len(h.words & o.words) / len(h.words | o.words) for o in order if o.id != h.id and h.words | o.words)).title


class Newsroom:
    """Reads stored headlines in the order they were stored, and says what each changes. One caller at a time."""

    def __init__(self, early: bool = False) -> None:
        self.early = early
        self.listed: AbstractSet[str] = frozenset()
        self.stories: List[Story] = []
        self._known: Dict[str, FrozenSet[str]] = {}
        self._corpus: Deque[Tuple[float, str, FrozenSet[str]]] = deque()
        self._count: Counter = Counter()
        self._recent: Deque[Headline] = deque()

    def learn(self, h: Headline) -> bool:
        """Remembers a headline's words; False when it was read before."""
        if h.id in self._known:
            return False
        mine = h.words
        self._known[h.id] = mine
        self._corpus.append((h.seen, h.id, mine))
        self._count.update(mine)
        while self._corpus and h.seen - self._corpus[0][0] > CORPUS_SEC:
            _, old, theirs = self._corpus.popleft()
            self._known.pop(old, None)
            self._count.subtract(theirs)
        return True

    def read(self, h: Headline, judge: bool = True) -> Optional[Tuple[str, Story]]:
        """(what changed, the story), or None. Without `judge` the headline is only remembered: one from before a restart."""
        if not self.learn(h) or not is_news(h):
            return None
        while self._recent and h.seen - self._recent[0].seen > WINDOW_SEC:
            self._recent.popleft()
        if not judge:
            self._recent.append(h)
            return None
        near = [o for o in self._recent if abs(h.at - o.at) <= WINDOW_SEC and self._alike(h, o) >= SIMILAR]
        self._recent.append(h)
        self.stories = [s for s in self.stories if h.seen - s.last <= NAMED_HOLD_SEC]
        seeds = [h, *near]
        outlets: Dict[str, Headline] = {}
        for s in sorted(seeds, key=lambda s: s.at):
            outlets.setdefault(outlet(s.source), s)
        need = needed(seeds, self.listed)
        enough = len(outlets) >= need
        told = self._told(h)
        if told is not None:
            return self._join(told, h, enough)
        if not enough and not (self.early and clear_event(h, self.listed)):
            return None
        turn = self._turn_of(seeds, h.seen)
        if turn is not None:
            if h.title not in turn.turns:                # read again after a restart
                turn.turns.append(h.title)
            return self._join(turn, h, enough)
        first = min(seeds, key=lambda s: s.at)
        story = Story(id=first.id, first=first, at=h.seen, last=h.seen, seeds=seeds, outlets=outlets, need=need,
                      companies=sorted({c for s in seeds for c in companies(s, self.listed)}), names=frozenset().union(*map(_names, seeds)),
                      early=not enough, confirmed_at=h.seen if enough else None)
        self.stories.append(story)
        return NEW, story

    def _weight(self, word: str) -> float:
        return math.log(1.0 + (len(self._corpus) + 1.0) / (1.0 + max(0, self._count[word]))) ** 2

    def _alike(self, a: Headline, b: Headline) -> float:
        mine, theirs = a.words, b.words
        both = mine & theirs
        if len(both) < MIN_SHARED:
            return 0.0
        return sum(map(self._weight, both)) / math.sqrt(sum(map(self._weight, mine)) * sum(map(self._weight, theirs)))

    def _told(self, h: Headline) -> Optional[Story]:
        return next((s for s in reversed(self.stories) if h.seen - s.last <= HOLD_SEC and any(self._alike(h, o) >= SAME_STORY for o in s.seeds)), None)

    def _turn_of(self, seeds: Sequence[Headline], now: float) -> Optional[Story]:
        """The earlier story these headlines carry on with. "Trump weighing new strikes on Iran" came as an oil price first, then twice more."""
        names = frozenset().union(*map(_names, seeds))
        for s in reversed(self.stories):
            if now - s.at > NAMED_HOLD_SEC:
                continue
            if len(s.outlets) >= BIG_STORY and names & s.names:
                return s
            for a in seeds:
                for b in s.seeds:
                    both = len(a.words & b.words)
                    if both >= TURN_SHARED and both >= TURN_SHARE * min(len(a.words), len(b.words)):
                        return s
        return None

    def _join(self, s: Story, h: Headline, burst: bool) -> Optional[Tuple[str, Story]]:
        """`burst`: enough outlets told it again just now, which confirms an early line however old it is."""
        s.last = h.seen
        own = outlet(h.source)
        if own in s.outlets:
            return None
        s.outlets[own] = h
        if s.early and (burst or (len(s.outlets) >= s.need and h.at - s.first.at <= CONFIRM_SEC)):
            s.early, s.confirmed_at = False, h.seen
            s.seeds = [*s.seeds, h]
            return CONFIRMED, s
        return JOINED, s


def minutes(sec: float) -> str:
    m = max(0, round(sec / 60.0))
    if m < 90:
        return f"{m} minute{'' if m == 1 else 's'}"
    return f"{round(m / 60.0)} hours"


def headline_line(s: Story) -> str:
    """The alert's title."""
    return (f"One source so far: {s.title}" if s.early else f"Breaking: {s.title}")[:200]


def description(s: Story) -> str:
    """What the reader sees: who carries it, since when, which companies it names, then what those stocks did after it."""
    told = sorted(s.outlets.values(), key=lambda h: h.at)
    first = datetime.fromtimestamp(s.first.at, tz=timezone.utc)
    lines = [headline_line(s), f"First report {first:%d %b %H:%M} UTC, {s.first.source}."]
    if s.early:
        lines.append(f"One source so far. It counts as confirmed when {s.need} outlets carry it.")
    else:
        lines.append(f"{len(told)} independent outlets: {', '.join(h.source for h in told[:8])}{' and others' if len(told) > 8 else ''}. "
                     f"Enough of them {minutes((s.confirmed_at or s.at) - s.first.at)} after the first report.")
    if s.companies:
        lines.append(f"Names {', '.join(s.companies[:MAX_COMPANIES])}.")
    lines += [s.move_lines[t] for t in s.companies if t in s.move_lines]
    lines += [f"Later: {t}" for t in s.turns[-3:]]
    return "\n".join(lines)


__all__ = ["CONFIRMED", "Headline", "JOINED", "NEW", "Newsroom", "RULE_ID", "RULE_NAME", "Story", "clear_event", "companies", "description", "headline_line",
           "is_news", "lead", "minutes", "needed", "outlet"]
