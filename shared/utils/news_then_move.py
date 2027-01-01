"""A headline alert raised by the move that follows the story. Pure; no I/O. Behind HEADLINE_THEN_MOVE=1.

"Headline Market Impact Convergence" is raised when a headline arrives and looks back 24 hours, so what it calls the headline's impact came before
it. Here the move raises the alert and the story must be older than the whole bar. The old rule and its model-written copy are silent while this
is on, and a story raises one alert. The new rule has its own id, so its record starts empty and it inherits no grade.

Limits checked on 1 January 2027 against the 858 headline alerts of 25 December to 1 January. In 849 of them every piece of evidence was older than the
headline. A story told while the market was shut is not carried to the next open: the first bars often pass 1.5%, and of 13 such stories hardly
any explained the move (a fund's dividend, a three-day-old court ruling). The stock-shock rules join overnight news to the day's move.
"""
from __future__ import annotations

import hashlib
import re
from typing import Any, Mapping, Optional

from shared.utils import alert_facts, named_subjects
from shared.utils.alert_titles import HEADLINE_CHARS, Move, move_of, when
from shared.utils.equities import instrument_identity

RULE_ID = "rule_news_then_move"
REPLACES = frozenset({"rule_news_financial_impact", "syn_c55d469697"})
MIN_MOVE_PCT = 1.5              # the size NEWS_NEEDS_A_MOVE and the freight rule use
MAX_MINUTES = 60.0              # from the story to the end of the move
STORY_TTL_SEC = 86400           # outlasts the hour in which a story can raise an alert
STORY_KEY = "sentinel:correlation:story_alerted:{story}"


def big_enough(event: Any) -> Optional[Move]:
    """The move the event's own line states, when it is large enough. A volume spike or a whole day's move has no start, so neither qualifies."""
    move = move_of(event)
    return move if move is not None and abs(move.pct) >= MIN_MOVE_PCT else None


def about(story: Mapping[str, Any], ticker: Optional[str]) -> bool:
    """Whether the story is filed under this stock or names it. Its exposure and subject tags do not count: the headline map puts NVDA on "Britain
    cannot support US strike on Cuba" and MSTR on every crypto story. Of 36 stories followed within the hour by a tagged stock's move, 3 were its own."""
    own = instrument_identity(str(ticker or "").upper())
    return bool(own) and (instrument_identity(str(story.get("entity_id") or "").upper()) == own or named_subjects.names(story.get("named_entities"), str(ticker)))


def follows(story: Mapping[str, Any], moved_at: Optional[float], move: Move) -> bool:
    """Whether the whole move came after the story and soon enough."""
    told = alert_facts.epoch_of(story)
    if told is None or moved_at is None or moved_at - move.span_minutes * 60.0 < told:
        return False
    return moved_at - told <= MAX_MINUTES * 60.0


def story_key(story: Mapping[str, Any]) -> str:
    """One key for every feed's copy: the story id enrichment gave it, or its words."""
    own = str(story.get("story_id") or "").strip()
    words = " ".join(re.findall(r"[a-z0-9]+", str(story.get("headline") or "").lower()))
    return STORY_KEY.format(story=own or hashlib.sha256(words.encode()).hexdigest()[:20])


def line(move: Move, story: Mapping[str, Any], moved_at: float, market_pct: Optional[float]) -> str:
    """"UAL fell 2.1% in 15 minutes, 40 minutes after this story, S&P 500 flat: ..."."""
    told = alert_facts.epoch_of(story)
    after = when([None if told is None else (moved_at - told) / 60.0], "this story")
    market = "" if market_pct is None else ", S&P 500 flat" if abs(market_pct) < 0.1 else f", S&P 500 {market_pct:+.1f}%"
    text = " ".join(str(story.get("headline") or "").split())[:HEADLINE_CHARS]
    return f"{move.ticker} {'rose' if move.pct > 0 else 'fell'} {abs(move.pct):.1f}% in {move.span}, {after}{market}: {text}"


__all__ = ["MAX_MINUTES", "MIN_MOVE_PCT", "REPLACES", "RULE_ID", "STORY_TTL_SEC", "about", "big_enough", "follows", "line", "story_key"]
