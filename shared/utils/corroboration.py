"""
shared/utils/corroboration.py

Independent corroboration of a claim across sources.

The platform already tracks whether a source has *historically* been right
(SourceScorecard, scored by Brier against confirmed scenarios). It has never
asked the other half of the question, which is the one an analyst asks first:
is anybody else reporting this, right now, and did they find it independently?

Those are different signals and both matter. A single-sourced claim from a
reliable outlet is a lead. The same claim carried by four unrelated outlets
within an hour is a fact. And four outlets running byte-identical wire copy are
not four sources at all -- they are one source repeated, which is the failure
mode that makes naive "mention counting" actively misleading.

Deliberately deterministic. Token-set comparison over a bounded sliding window,
no model call: this runs on every news and OSINT event, and the one lesson this
codebase has paid for repeatedly is that per-event LLM work does not survive
contact with a real stream.
"""

import math
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from shared.models.events import HeadlineFact, HeadlineNumber
from shared.utils import headline_facts

# Words that carry no distinguishing signal. Kept short on purpose: an
# aggressive stoplist starts merging genuinely different claims.
_STOPWORDS = frozenset({
    "a", "an", "the", "and", "or", "but", "if", "of", "to", "in", "on", "at",
    "for", "with", "as", "by", "from", "is", "are", "was", "were", "be", "been",
    "it", "its", "this", "that", "these", "those", "will", "has", "have", "had",
    "said", "says", "after", "over", "amid", "into", "than", "then",
})

_TOKEN_RE = re.compile(r"[a-z0-9']+")

# How long a claim stays open for corroboration. Long enough for slower outlets
# to pick a story up, short enough that a later unrelated story reusing the same
# words is not counted as confirmation.
DEFAULT_WINDOW_SEC = 6 * 3600

# Token overlap above which two reports are the same claim.
SAME_CLAIM_THRESHOLD = 0.45

# Content words two headlines must share before they are compared without their summaries.
MIN_TITLE_WORDS = 3

# Overlap above which two reports are treated as one account rather than two.
#
# This is a BACKSTOP, not the primary test, because token overlap provably
# cannot separate the two cases. Measured on this module's own fixtures:
#
#   independent rewording of one story, which MUST corroborate ... 0.600
#   near-verbatim wire copy, which MUST NOT corroborate .......... 0.636
#
# Thirty-six thousandths apart. Any threshold that catches the second destroys
# the first, which is exactly what happened when this was lowered to 0.55: the
# syndication test started passing and three corroboration tests began failing,
# because a genuinely independent second source was being discarded. The
# original 0.85 had the opposite failure and never fired at all.
#
# Two newsrooms reporting one event independently produce the same word overlap
# as two outlets running one wire story, because they are describing the same
# facts with the same vocabulary. The signal that distinguishes them is not in
# the words -- it is who they say they got it from. `cited_source` below is the
# primary test; this threshold only catches copy so close that attribution is
# beside the point.
SYNDICATION_THRESHOLD = 0.80

# Bound on tracked claims, so a busy stream cannot grow this without limit.
MAX_TRACKED_CLAIMS = 5_000


# Attribution phrasings. A report saying where it got the story is telling us
# it is not an independent account of the event, whatever its wording overlap.
_ATTRIBUTION_RE = re.compile(
    r"(?:according to|as reported by|cites?|citing|via|sources?\s+told|"
    r"first reported by|per)\s+([A-Z][\w&.\-]*(?:\s+[A-Z][\w&.\-]*){0,2})",
    re.IGNORECASE,
)

# Wire datelines and credit lines: "(Reuters)", "- Bloomberg", "[AP]".
_DATELINE_RE = re.compile(r"[\(\[\-—]\s*(Reuters|Bloomberg|AP|Associated Press|AFP|Dow Jones|PA Media|Kyodo|Xinhua|TASS)\b", re.IGNORECASE)


def cited_source(text: str) -> Optional[str]:
    """Which outlet this report says the story came from, if it says.

    Provenance is the signal that actually separates syndication from
    independent reporting, and it is the one the tracker was missing. Five
    outlets rewriting one Reuters story are one source; what distinguishes them
    from five newsrooms working the same event is that the first five say
    "Reuters" somewhere and the second five do not.
    """
    if not text:
        return None
    m = _DATELINE_RE.search(text)
    if m:
        return m.group(1).strip().lower()
    m = _ATTRIBUTION_RE.search(text)
    if m:
        return m.group(1).strip().lower()
    return None


def tokenize(text: str) -> frozenset:
    """Content tokens of a claim, lowercased and stripped of filler."""
    if not text:
        return frozenset()
    return frozenset(
        t for t in _TOKEN_RE.findall(text.lower())
        if len(t) > 2 and t not in _STOPWORDS
    )


def similarity(a: frozenset, b: frozenset) -> float:
    """Jaccard overlap. 1.0 is identical wording, 0.0 shares no content word."""
    if not a or not b:
        return 0.0
    intersection = len(a & b)
    if not intersection:
        return 0.0
    return intersection / len(a | b)


@dataclass
class Report:
    """One outlet's account of a claim."""
    source: str
    tokens: frozenset
    at: float
    reliability: float = 0.5
    # The original text, kept so provenance can be read from it. Tokenising
    # discards word order, case and stopwords, which is exactly the information
    # an attribution phrase like "according to Reuters" is carried in.
    text: str = ""
    # The message it arrived in, so a second read of one message is not a second report.
    story_id: Optional[str] = None
    # What its headline says happened, and with what numbers (shared/utils/headline_facts.py).
    facts: Sequence[HeadlineFact] = ()
    numbers: Sequence[HeadlineNumber] = ()
    title: frozenset = frozenset()


@dataclass
class Claim:
    """A claim and every report of it seen inside the window."""
    tokens: frozenset
    first_seen: float
    reports: List[Report] = field(default_factory=list)
    # Stories of this claim that were stored: {story id: (occurred_at, independent sources and disputing outlets its row states)}.
    stored: Dict[str, Tuple[datetime, int, int]] = field(default_factory=dict)
    # Claims that report the opposite ("raises rates", "cuts rates").
    opposed: List["Claim"] = field(default_factory=list, repr=False)
    # The event id of its first report: the id every report of it shares.
    story_id: Optional[str] = None
    # When this platform first knew of a second independent source: what an alert could have known at its own time.
    confirmed_at: Optional[float] = None

    def disputed_by(self) -> List[str]:
        return sorted({r.source for claim in self.opposed for r in claim.reports})

    def numbers_disagree(self, report: Report, kept: Sequence[Report]) -> bool:
        return any(headline_facts.compare(report.facts, k.facts, report.numbers, k.numbers) == headline_facts.DIFFERS for k in kept)

    def independent_sources(self) -> List[Report]:
        """Reports that are genuinely separate accounts.

        Two rules, both necessary. A source is counted once however many times
        it repeats itself, and a report whose wording is near-identical to one
        already counted is treated as syndication of it rather than as
        independent confirmation.
        """
        kept: List[Report] = []
        seen_sources = set()
        for report in sorted(self.reports, key=lambda r: r.at):
            source_key = report.source.strip().lower()
            if source_key in seen_sources:
                continue

            # Provenance first: a report that names where it got the story is
            # not an independent account of the event, however it is worded.
            # This is the test that actually separates syndication from
            # independent reporting -- see SYNDICATION_THRESHOLD for why word
            # overlap cannot.
            cited = cited_source(report.text) if report.text else None
            if cited and any(
                cited == k.source.strip().lower()
                or cited in k.source.strip().lower()
                or k.source.strip().lower() in cited
                for k in kept
            ):
                continue

            if self.numbers_disagree(report, kept):
                # The same event with another number confirms the event and not the claim.
                continue

            if any(similarity(report.tokens, k.tokens) >= SYNDICATION_THRESHOLD or similarity(report.title, k.title) >= SYNDICATION_THRESHOLD for k in kept):
                # Copy so close that attribution is beside the point.
                continue

            seen_sources.add(source_key)
            kept.append(report)
        return kept


@dataclass
class CorroborationAssessment:
    """What is known about a claim's support at the moment it was observed."""
    independent_sources: int
    total_reports: int
    corroboration_score: float
    is_single_sourced: bool
    is_syndicated: bool
    minutes_to_corroboration: Optional[float]
    contributing_sources: List[str]
    disputed_by: List[str] = field(default_factory=list)
    story_id: Optional[str] = None
    confirmed_at: Optional[float] = None

    def to_dict(self) -> Dict:
        return {
            "independent_sources": self.independent_sources,
            "total_reports": self.total_reports,
            "corroboration_score": round(self.corroboration_score, 4),
            "is_single_sourced": self.is_single_sourced,
            "is_syndicated": self.is_syndicated,
            "minutes_to_corroboration": (
                round(self.minutes_to_corroboration, 2)
                if self.minutes_to_corroboration is not None else None
            ),
            "contributing_sources": self.contributing_sources[:8],
            **({"disputed_by": self.disputed_by[:8]} if self.disputed_by else {}),
            **({"confirmed_at": datetime.fromtimestamp(self.confirmed_at, timezone.utc).isoformat()} if self.confirmed_at is not None else {}),
        }


class CorroborationTracker:
    """Answers "who else is reporting this" for a stream of claims."""

    def __init__(
        self,
        window_sec: int = DEFAULT_WINDOW_SEC,
        max_claims: int = MAX_TRACKED_CLAIMS,
    ):
        self.window_sec = window_sec
        self.max_claims = max_claims
        self._claims: List[Claim] = []
        self._claim_of: Dict[str, Claim] = {}          # story id -> its claim, for as long as the claim is held

    def observe(
        self,
        text: str,
        source: str,
        reliability: float = 0.5,
        now: Optional[float] = None,
        published_at: Optional[float] = None,
        story_id: Optional[str] = None,
        title: str = "",
        facts: Sequence[HeadlineFact] = (),
        numbers: Sequence[HeadlineNumber] = (),
    ) -> CorroborationAssessment:
        """Records a report and returns what is now known about its claim.

        `published_at` is when the story was filed; `now` is when this platform
        saw it. The window is measured on the former.

        This tracked arrival time only, and the two are not close: measured over
        twelve hours, headline events reached this platform a mean of 10,400
        seconds after their stated publication -- two hours fifty -- with a
        maximum of 41,413 seconds, eleven and a half hours. Every other event
        type arrives inside two minutes. So two outlets filing the same story an
        hour apart could reach a six-hour arrival window more than eleven hours
        apart, and one of them fell outside it.

        That is the most likely reason corroboration almost never fired: of
        1,780 assessments in 48 hours, 1,778 were single-sourced with a score of
        exactly 0.000 -- two corroborated, across roughly thirty feeds. Keying
        the window on publication makes "within six hours" mean what it says
        about the world rather than about polling cadence.

        `story_id` is the message's own id: read again after a rewind, it returns what is now known and adds no report.

        `title`, `facts` and `numbers` are the headline alone and what it states. Shared words cannot tell "Fed raises rates" from "Fed cuts
        rates": until 24 Dec 2026 the two counted as two sources for one claim. An opposite report now opens a claim of its own, and each names
        the other's outlets in `disputed_by`.
        """
        now = now if now is not None else time.time()
        # Publication time when the producer knows it, arrival time when it does
        # not. Never a future one: a feed with a bad date must not hold a claim
        # open past the window.
        stamp = now if published_at is None else min(float(published_at), now)
        self._expire(now, stamp)

        if story_id is not None and story_id in self._claim_of:
            return self._assess(self._claim_of[story_id], now)

        tokens = tokenize(text)
        if not tokens:
            return CorroborationAssessment(0, 0, 0.0, True, False, None, [])

        try:
            rel_val = float(reliability)
            if not math.isfinite(rel_val):
                rel_val = 0.5
        except (TypeError, ValueError):
            rel_val = 0.5
        report = Report(source=source or "unknown", tokens=tokens, at=stamp,
                        reliability=max(0.0, min(1.0, rel_val)),
                        text=str(text or ""), story_id=story_id, facts=tuple(facts), numbers=tuple(numbers), title=tokenize(title))

        claim, opposed = self._match(report)
        if claim is None:
            claim = Claim(tokens=tokens, first_seen=stamp, story_id=story_id)
            self._claims.append(claim)
            if len(self._claims) > self.max_claims:
                # Oldest first: a claim that has not been mentioned in the whole
                # window is not going to be corroborated now.
                self._claims.sort(key=lambda c: c.first_seen)
                del self._claims[: len(self._claims) - self.max_claims]
                self._forget_dropped()

        for other in opposed:
            if all(other is not c for c in claim.opposed):
                claim.opposed.append(other)
                other.opposed.append(claim)
        claim.reports.append(report)
        if story_id is not None:
            self._claim_of[story_id] = claim
        # The claim's own tokens accumulate, so later phrasings of the same story
        # still match it rather than opening a second claim.
        claim.tokens = claim.tokens | tokens
        if claim.confirmed_at is None and len(claim.independent_sources()) > 1:
            claim.confirmed_at = now
        return self._assess(claim, now)

    def restore(self, rows: Iterable[Mapping[str, Any]], now: Optional[float] = None) -> int:
        """Reads stored stories of the window back after a restart, oldest first, so a later copy keeps the id of the first report and still
        counts as a second source. Each row: event_id, source, reliability, headline, summary, occurred_at, story_id, confirmed_at."""
        read = 0
        for row in rows:
            event_id, title = str(row["event_id"]), str(row.get("headline") or "")
            facts, _ = headline_facts.read(title)
            known = self.observe(f"{title} {row.get('summary') or ''}".strip(), source=str(row.get("source") or "unknown"),
                                 reliability=row.get("reliability") or 0.5, now=now, published_at=row["occurred_at"].timestamp(), story_id=event_id,
                                 title=title, facts=facts, numbers=headline_facts.numbers_in(title))
            claim = self._claim_of.get(event_id)
            if claim is None:
                continue
            read += 1
            if len(claim.reports) == 1 and row.get("story_id"):
                claim.story_id = str(row["story_id"])
            if row.get("confirmed_at") and claim.confirmed_at is not None:
                claim.confirmed_at = min(claim.confirmed_at, datetime.fromisoformat(str(row["confirmed_at"])).timestamp())
            self.mark_stored(event_id, row["occurred_at"], known.independent_sources, len(known.disputed_by))
        return read

    def mark_stored(self, story_id: str, occurred_at: datetime, independent_sources: int, disputing: int = 0) -> None:
        """This story becomes a row, stating that many sources and disputing outlets. Only a stored story can be brought up to date."""
        claim = self._claim_of.get(story_id)
        if claim is not None:
            claim.stored[story_id] = (occurred_at, independent_sources, disputing)

    def outdated_rows(self, story_id: str) -> List[Tuple[str, datetime, Dict]]:
        """(story id, occurred_at, assessment) of the stored stories this report gave a new independent source, or a new outlet reporting the
        opposite. Each is returned once per new outlet, so a story repeated all day by feeds already counted rewrites nothing."""
        own = self._claim_of.get(story_id)
        out: List[Tuple[str, datetime, Dict]] = []
        for claim in [own, *own.opposed] if own is not None else []:
            if not claim.stored:
                continue
            assessment = self._assess(claim, 0.0)
            now_known, disputing = assessment.independent_sources, len(assessment.disputed_by)
            for sid, (at, stated, disputed) in list(claim.stored.items()):
                if stated < now_known or disputed < disputing:
                    out.append((sid, at, assessment.to_dict()))
                    claim.stored[sid] = (at, now_known, disputing)
        return out

    def _forget_dropped(self) -> None:
        held = {id(c) for c in self._claims}
        self._claim_of = {sid: c for sid, c in self._claim_of.items() if id(c) in held}
        for claim in self._claims:
            if claim.opposed:
                claim.opposed = [c for c in claim.opposed if id(c) in held]

    def _match(self, report: Report) -> Tuple[Optional[Claim], List[Claim]]:
        """The open claim this report is about, if any, and the open claims it says the opposite of."""
        best, best_score = None, 0.0
        opposed: List[Claim] = []
        for claim in self._claims:
            score = max(similarity(report.tokens, claim.tokens), self._title_score(report, claim))
            if score < SAME_CLAIM_THRESHOLD:
                continue
            relation = headline_facts.compare(report.facts, claim.reports[0].facts) if report.facts else headline_facts.AGREES
            if relation == headline_facts.OPPOSITE:
                opposed.append(claim)
            elif relation != headline_facts.OTHER and score > best_score:
                best, best_score = claim, score
        return best, opposed

    @staticmethod
    def _title_score(report: Report, claim: Claim) -> float:
        """Two outlets word a headline alike and the summary under it differently, so headlines are compared on their own too."""
        first = claim.reports[0].title if claim.reports else frozenset()
        return similarity(report.title, first) if len(report.title & first) >= MIN_TITLE_WORDS else 0.0

    def _expire(self, now: float, stamp: Optional[float] = None) -> None:
        """Drops claims older than the window, measured on publication time.

        `now` still bounds how long a claim may be *held*, so a feed publishing
        far-future datelines cannot keep one open forever; `stamp` is what the
        window is measured against.
        """
        reference = now if stamp is None else max(stamp, now - self.window_sec)
        cutoff = min(now, reference) - self.window_sec
        if self._claims and any(c.first_seen < cutoff for c in self._claims):
            self._claims = [c for c in self._claims if c.first_seen >= cutoff]
            self._forget_dropped()

    def _assess(self, claim: Claim, now: float) -> CorroborationAssessment:
        independent = claim.independent_sources()
        count = len(independent)

        # Diminishing returns, weighted by who is doing the corroborating. The
        # second independent source is the one that changes an analyst's mind;
        # the fifth adds far less. Reliability weights it so confirmation by
        # outlets with a poor record counts for less than confirmation by ones
        # with a good record.
        weight = sum(r.reliability for r in independent) or 0.0
        score = 1.0 - math.exp(-weight) if count > 1 else 0.0

        minutes = None
        if count > 1:
            minutes = (independent[1].at - independent[0].at) / 60.0

        return CorroborationAssessment(
            independent_sources=count,
            total_reports=len(claim.reports),
            corroboration_score=score,
            is_single_sourced=count <= 1,
            # More reports than independent accounts means the extras were the
            # same outlet again, or the same copy under another masthead.
            is_syndicated=len(claim.reports) > count,
            minutes_to_corroboration=minutes,
            contributing_sources=[r.source for r in independent],
            disputed_by=claim.disputed_by(),
            story_id=claim.story_id,
            confirmed_at=claim.confirmed_at if count > 1 else None,
        )

    @property
    def tracked_claims(self) -> int:
        return len(self._claims)
