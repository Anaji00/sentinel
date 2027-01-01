"""Breaking-news alerts from the stored headlines (shared/utils/breaking_news.py), and what the named stocks did after each story.

  trigger    every INTERVAL_SEC, day and night; only with BREAKING_NEWS=1
  reads      stored headlines of the last three hours (five days once, at the start, to learn which words are common), tradfi_bars for the moves
  publishes  one alert a story. Confirmed: stored, then sent like any other. One source (BREAKING_NEWS_EARLY=1): stored at the lowest level and shown
             on the site only, sent to nobody, and raised in place when enough outlets confirm it
  model      none
  subject    the story, never a stock: the trader, the price grader and the case files read alerts by ticker, so none of them meets these
"""
from __future__ import annotations

import asyncio
import html
import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, AbstractSet, Awaitable, Callable, Dict, List, Mapping, Optional, Tuple

from services.correlation.theme_watch import load_universe
from shared.models import AlertTier, CorrelationCluster
from shared.utils import breaking_news as bn
from shared.utils import code_version, story_moves, switches
from shared.utils.quiet_failures import dropped, noted, swallowed

logger = logging.getLogger("correlation.breaking_watch")
CODE = code_version.of_file(__file__)

INTERVAL_SEC = 60
OVERLAP = timedelta(minutes=5)               # a row is committed a little after the time it carries
MISSED = timedelta(hours=1)                  # after a restart, stories broken this recently are still told
TRIES = 3
KEEP = timedelta(days=5)                     # a story told before a long weekend still waits for its stock's next session
WAIT_FOR_BARS = timedelta(hours=2)
MARKET = "SPY"

# Publication time bounds the partitions; the time of storing finds the new rows.
_NEWS_SQL = """
    SELECT event_id::text AS id, headline, source, occurred_at, created_at, primary_entity_id, primary_entity_type, named_entities, tags,
           source_details->'story' AS story
    FROM events WHERE type = 'headline' AND headline IS NOT NULL AND occurred_at > $1 AND created_at > $2 ORDER BY created_at
"""
_STORIES_SQL = """
    SELECT metrics_summary->'breaking' AS story FROM correlations
    WHERE rule_id = $1 AND detected_at > $2 AND metrics_summary ? 'breaking' ORDER BY detected_at
"""
_UPDATE_SQL = """
    UPDATE correlations SET alert_tier = $2, summary_headline = $3, description = $4, supporting_event_ids = $5::uuid[], supporting_headlines = $6,
        tags = $7, confidence_score = $8, metrics_summary = coalesce(metrics_summary, '{}'::jsonb) || $9::jsonb, detected_at = $10
    WHERE correlation_id = $1::uuid
"""
_THERE_SQL = "SELECT 1 FROM correlations WHERE correlation_id = $1::uuid"
# The last price before a moment. A bar carries the time it began, so the minute in which the story broke is left out.
_PRICE_SQL = """
    SELECT t AS ticker, b.time, b.close FROM unnest($1::text[]) AS t
    CROSS JOIN LATERAL (SELECT time, close FROM tradfi_bars WHERE ticker = t AND time <= $2 AND time > $3 AND close > 0 ORDER BY time DESC LIMIT 1) b
"""

Save = Callable[[CorrelationCluster], Awaitable[bool]]
Send = Callable[[CorrelationCluster], Awaitable[None]]


@dataclass
class _Told:
    """What has been done about a story so far."""
    story: bn.Story
    stored: bool = False
    tried: bool = False                      # a save failed, or did not answer in time and may have been made
    sent: bool = False                       # as a confirmed alert
    changed: bool = True
    tries: int = 0
    moves_done: bool = False


def _utc(x: Any) -> datetime:
    at = x if isinstance(x, datetime) else datetime.fromisoformat(str(x).replace("Z", "+00:00"))
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def _json(x: Any) -> Dict[str, Any]:
    found = json.loads(x) if isinstance(x, str) else x
    return dict(found) if isinstance(found, Mapping) else {}


def headline(row: Mapping[str, Any]) -> bn.Headline:
    story = _json(row.get("story"))
    return bn.Headline(
        id=str(row["id"]), title=" ".join(html.unescape(str(row["headline"])).split()), source=str(row.get("source") or ""),
        at=_utc(row["occurred_at"]).timestamp(), seen=_utc(row["created_at"]).timestamp(), subject=str(row.get("primary_entity_id") or ""),
        subject_type=str(row.get("primary_entity_type") or ""), named=tuple(str(n) for n in row.get("named_entities") or ()),
        tags=frozenset(str(t) for t in row.get("tags") or ()),
        facts=tuple((str(f.get("what")), str(f.get("status") or "happened")) for f in story.get("facts") or () if isinstance(f, Mapping)),
        known=str(_json(story.get("memory")).get("kind") or ""))


def correlation_id(s: bn.Story) -> str:
    """One id for a story, so a second try cannot store it twice."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"breaking-news:{s.id}"))


def cluster(s: bn.Story) -> CorrelationCluster:
    """The alert as it stands. Its time is when it became what it is, so one that rises is new in every list. It cites what had been read by then;
    later outlets are in the count and the text, or the evidence would be younger than the alert."""
    told = sorted(s.outlets.values(), key=lambda h: h.at)
    raised = s.at if s.early else s.confirmed_at or s.at
    cited = [h for h in told if h.seen <= raised]
    subject = f"story:{s.id[:8]}"
    return CorrelationCluster(
        correlation_id=correlation_id(s), code_version=CODE, rule_id=bn.RULE_ID, rule_name=bn.RULE_NAME,
        alert_tier=AlertTier.WATCH if s.early else AlertTier.ALERT, primary_domain="news",
        confidence_score=round(min(1.0, len(told) / 10.0), 2),                       # how widely it is carried, not a chance of anything
        summary_headline=bn.headline_line(s), supporting_headlines=[h.title for h in cited[:5]],
        detected_at=datetime.fromtimestamp(raised, tz=timezone.utc), trigger_event_id=s.first.id,
        supporting_event_ids=[h.id for h in cited if h.id != s.first.id], primary_entity_id=subject, primary_entity_name="Breaking news",
        entity_ids=[subject], entity_names=["Breaking news"], description=bn.description(s),
        tags=["breaking_news", "one_source" if s.early else "confirmed", *(f"names:{t}" for t in s.companies[:bn.MAX_COMPANIES])],
        metrics_summary={"distinct_sources": len(told), "breaking": s.state()})


class BreakingWatch:
    """`save` stores a new alert and says whether the row is there; `send` tells everybody about a stored one; `show` tells the site only."""

    def __init__(self, db: Any, save: Save, send: Send, show: Send) -> None:
        self.db, self.save, self.send, self.show = db, save, send, show
        self.room = bn.Newsroom(early=switches.set_on(switches.BREAKING_NEWS_EARLY))
        self._told: Dict[str, _Told] = {}
        self._read_to: Optional[datetime] = None
        self._listed_on: Optional[Any] = None

    async def run(self) -> None:
        while True:
            try:
                out = await self.run_once(datetime.now(timezone.utc))
                if any(out.values()):
                    logger.info("Breaking news: %s", out)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                swallowed("correlation.breaking_watch.pass", e, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def run_once(self, now: datetime) -> Dict[str, int]:
        await self._learn_listed(now)
        if self._read_to is None:
            await self._restore(now)
        else:
            rows = await self.db.query(_NEWS_SQL, now - timedelta(seconds=bn.WINDOW_SEC) - OVERLAP, self._read_to - OVERLAP) or []
            await asyncio.to_thread(self._read, rows, None)
            self._read_to = max([self._read_to, *(_utc(r["created_at"]) for r in rows)])
        await self._add_moves(now)
        out = {"shown": 0, "sent": 0, "updated": 0, "failed": 0}
        for t in list(self._told.values()):
            if t.changed:
                try:
                    out[await self._tell(t)] += 1
                    t.tries = 0
                except Exception as e:                   # one story's fault: the others are still told, and it is tried again next pass
                    swallowed("correlation.breaking_watch.tell", e, logger, detail=t.story.id)
                    out["failed"] += 1
                    t.tries += 1
                    if t.tries >= TRIES:
                        t.changed, t.tries = False, 0
                        dropped("correlation.breaking_watch.parked", "a story failed its tries and waits for its next change", logger, detail=t.story.id)
        oldest = (now - KEEP).timestamp()
        self._told = {k: t for k, t in self._told.items() if t.story.last > oldest}
        return out

    async def _learn_listed(self, now: datetime) -> None:
        if self._listed_on == now.date():
            return
        try:
            listed: AbstractSet[str] = frozenset(await load_universe(self.db))
        except Exception as e:
            swallowed("correlation.breaking_watch.listed", e, logger)
            return
        if not listed:
            dropped("correlation.breaking_watch.no_listed", "no list of large companies could be read; the last one stands", logger)
            return
        self.room.listed, self._listed_on = listed, now.date()

    async def _restore(self, now: datetime) -> None:
        """The stories already told, and the words of the last days. Both are read before either is used: a pass that fails here starts over."""
        stories = await self.db.query(_STORIES_SQL, bn.RULE_ID, now - KEEP) or []
        rows = await self.db.query(_NEWS_SQL, now - timedelta(seconds=bn.CORPUS_SEC), now - timedelta(seconds=bn.CORPUS_SEC)) or []
        for r in stories:
            try:
                story = bn.Story.restore(_json(r["story"]))
            except Exception as e:
                swallowed("correlation.breaking_watch.restore", e, logger)
                continue
            self.room.stories.append(story)
            self._told[story.id] = _Told(story, stored=True, sent=not story.early, changed=False, moves_done=bool(story.move_lines))
        await asyncio.to_thread(self._read, rows, now - MISSED)
        self._read_to = max([now - OVERLAP, *(_utc(r["created_at"]) for r in rows)])

    def _read(self, rows: List[Mapping[str, Any]], judge_from: Optional[datetime]) -> None:
        for r in rows:
            try:
                h = headline(r)
                change = self.room.read(h, judge=judge_from is None or h.seen >= judge_from.timestamp())
            except Exception as e:
                swallowed("correlation.breaking_watch.read", e, logger, detail=str(r.get("id")))
                continue
            if change is not None:
                self._told.setdefault(change[1].id, _Told(change[1])).changed = True

    async def _tell(self, t: _Told) -> str:
        """Stores the story's alert or brings its row up to date, then sends it if it is confirmed and was not sent."""
        c, new = cluster(t.story), not t.stored
        if new and not (t.tried and await self.db.query(_THERE_SQL, c.correlation_id)):
            t.tried = True
            if not await self.save(c):
                raise RuntimeError("the alert was not stored")
            t.stored = True
        else:
            await self.db.execute(_UPDATE_SQL, c.correlation_id, 1 if t.story.early else 2, c.summary_headline, c.description, c.supporting_event_ids,
                                  c.supporting_headlines, c.tags, c.confidence_score, c.metrics_summary, c.detected_at)
            t.stored = True
        done = "updated"
        if not t.story.early and not t.sent:
            await self.send(c)
            t.sent, done = True, "sent"
        elif new:
            await self.show(c)
            done = "shown"
        t.changed = False
        return done

    async def _prices(self, tickers: List[str], at: datetime, back: timedelta) -> Dict[str, Tuple[datetime, float]]:
        rows = await self.db.query(_PRICE_SQL, tickers, at - timedelta(minutes=1), at - back) or []
        return {r["ticker"]: (_utc(r["time"]), float(r["close"])) for r in rows}

    async def _add_moves(self, now: datetime) -> None:
        """What each named stock did after the story, once, when the hour or the next opening is over."""
        for t in self._told.values():
            named = t.story.companies[:bn.MAX_COMPANIES]
            if t.moves_done or not named:
                continue
            first = datetime.fromtimestamp(t.story.first.at, tz=timezone.utc)
            at, _ = story_moves.look_at(first)
            if now < at + OVERLAP:                       # the last bars are stored a little late
                continue
            try:
                before = await self._prices([*named, MARKET], first, story_moves.OLDEST_START)
                after = await self._prices([*named, MARKET], at, story_moves.STALE)
            except Exception as e:
                swallowed("correlation.breaking_watch.moves", e, logger, detail=t.story.id)
                continue
            found = {x: story_moves.move(before.get(x), after.get(x), first) for x in [*named, MARKET]}
            lines = {x: story_moves.line(x, pct, found[MARKET], first) for x in named for pct in [found[x]] if pct is not None}
            if lines:
                t.story.move_lines = lines
                t.changed = True
            elif now < at + WAIT_FOR_BARS:
                continue
            else:
                noted("correlation.breaking_watch.no_price", "no usable price before and after the story; its alert says nothing of a move", logger,
                      detail=",".join(named))
            t.moves_done = True


__all__ = ["BreakingWatch", "cluster", "correlation_id", "headline"]
