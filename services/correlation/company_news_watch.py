"""Alerts on a company's own news beside what its stock did (shared/utils/company_news.py), in place of the two headline rules that set a headline
beside any move of the 24 hours before it.

  trigger    every INTERVAL_SEC; only with HEADLINE_RULES_REPAIRED=1
  reads      stored headlines (five days once, at the start: a story told before a long weekend waits for its stock's next session), the SEC names,
             daily_bars for what is usual, tradfi_bars for the moves
  publishes  one alert a stock and trading session, filed under the stock. One whose stock had moved before the news says so, and what the stock did
             next is added to its text. News that a breaking-news alert has sent already is stored at the lowest level and shown on the site only, so
             that nobody is told it twice
  model      none
"""
from __future__ import annotations

import asyncio
import logging
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, AbstractSet, Awaitable, Callable, Dict, List, Mapping, Optional, Set, Tuple

from services.correlation.breaking_watch import _NEWS_SQL, _PRICE_SQL, _THERE_SQL, _json, _utc, headline
from services.correlation.theme_watch import load_universe
from shared.models import AlertTier, CorrelationCluster
from shared.utils import breaking_news as bn
from shared.utils import code_version, story_moves
from shared.utils import company_news as cn
from shared.utils.company_table import CompanyTable, build
from shared.utils.entity_resolution import load_aliases
from shared.utils.quiet_failures import dropped, noted, swallowed

logger = logging.getLogger("correlation.company_news_watch")
CODE = code_version.of_file(__file__)

INTERVAL_SEC = 60
OVERLAP = timedelta(minutes=5)               # rows and bars are stored a little after the time they carry
KEEP = timedelta(days=5)
MISSED = timedelta(hours=1)                  # a look that fell due longer ago than this, while the service was down, is let go
WAIT_FOR_BARS = timedelta(minutes=30)
TRIES = 3
MAX_OTHERS = 3
MARKET = "SPY"

_TOLD_SQL = """
    SELECT primary_entity_id AS ticker, correlation_id::text AS id, metrics_summary->'company_news' AS told FROM correlations
    WHERE rule_id = ANY($1::text[]) AND detected_at > $2 AND metrics_summary ? 'company_news'
"""
_SWING_SQL = """
    SELECT count(ret) AS n, stddev_samp(ret) * 100 AS swing FROM (
        SELECT close / nullif(lag(close) OVER (ORDER BY day), 0) - 1 AS ret FROM daily_bars WHERE ticker = $1 AND day >= $2::date - 90 AND day < $2::date) d
    WHERE abs(ret) < 0.6
"""
# Breaking news that reached people, about this company or from these articles.
_BREAKING_SQL = f"""
    SELECT trigger_event_id::text AS trigger, supporting_event_ids::text[] AS ids, supporting_headlines AS titles FROM correlations
    WHERE rule_id = '{bn.RULE_ID}' AND alert_tier >= 2 AND detected_at > $1
      AND ($2 = ANY(tags) OR array_append(supporting_event_ids, trigger_event_id)::text[] && $3::text[])
"""
_LATER_SQL = """
    UPDATE correlations SET description = $2, metrics_summary = jsonb_set(metrics_summary, '{company_news,after}', to_jsonb($3::float8))
    WHERE correlation_id = $1::uuid
"""

Save = Callable[[CorrelationCluster], Awaitable[bool]]
Send = Callable[[CorrelationCluster], Awaitable[None]]
Key = Tuple[date, str]
Pair = Tuple[Optional[float], Optional[float]]                 # the stock's move and the market's, in percent


@dataclass
class _Open:
    """A report that can still raise an alert."""
    report: cn.Report
    looks: List[cn.Look]
    same_session: bool
    before: Pair = (None, None)
    before_done: bool = False
    tries: int = 0

    @property
    def key(self) -> Key:
        return self.report.session, self.report.ticker


@dataclass
class _Later:
    """An alert on a move before the news, which still gets what the stock did next."""
    correlation_id: str
    report: cn.Report
    text: str
    look: cn.Look
    tries: int = 0


def correlation_id(key: Key) -> str:
    """One id for a stock and session, so a second try cannot store it twice."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"company-news:{key[0].isoformat()}:{key[1]}"))


def _pct(start: Optional[Tuple[datetime, float]], end: Optional[Tuple[datetime, float]]) -> Optional[float]:
    if start is None or end is None or start[1] <= 0:
        return None
    pct = (end[1] / start[1] - 1.0) * 100.0
    return pct if abs(pct) <= story_moves.UNLIKELY_PCT else None


class CompanyNewsWatch:
    """`publish` stores an alert, sends it and says whether the row is there; `send` tells everybody about a stored one; `save` and `show` store one
    and tell the site only."""

    def __init__(self, db: Any, raw_redis: Any, publish: Save, send: Send, save: Save, show: Send) -> None:
        self.db, self.raw, self.publish, self.send, self.save, self.show = db, raw_redis, publish, send, save, show
        self.listed: AbstractSet[str] = frozenset()
        self.table: Optional[CompanyTable] = None
        self._learnt_on: Optional[date] = None
        self._read_to: Optional[datetime] = None
        self._seen: Dict[str, float] = {}
        self._open: List[_Open] = []
        self._later: List[_Later] = []
        self._told: Set[Key] = set()
        self._tried: Set[Key] = set()
        self._swings: Dict[Key, Optional[float]] = {}

    async def run(self) -> None:
        while True:
            try:
                out = await self.run_once(datetime.now(timezone.utc))
                if any(out.values()):
                    logger.info("Company news: %s", out)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                swallowed("correlation.company_news_watch.pass", e, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def run_once(self, now: datetime) -> Dict[str, int]:
        out = {"after": 0, "before": 0, "told_as_breaking": 0, "failed": 0}
        await self._learn(now)
        if self.table is None or not self.listed:
            return out                                     # nothing is read, so the headlines are still there for the next pass
        await self._read(now)
        for o in sorted(self._open, key=lambda o: (cn.rank(o.report), o.report.told)):
            try:
                kind = await self._judge(o, now)
                o.tries = 0
            except Exception as e:                         # one report's fault: the others are still judged, and it is tried again next pass
                swallowed("correlation.company_news_watch.judge", e, logger, detail=o.report.headline.id)
                out["failed"] += 1
                o.tries += 1
                if o.tries >= TRIES:
                    o.looks, o.before_done = [], True
                    dropped("correlation.company_news_watch.parked", "a report failed its tries and is let go", logger, detail=o.report.headline.id)
                continue
            if kind is not None:
                out[kind] += 1
        self._open = [o for o in self._open if o.key not in self._told and (o.looks or not o.before_done)]
        await self._add_later(now)
        oldest = (now - KEEP).date()
        self._told = {k for k in self._told if k[0] >= oldest}
        self._tried &= {o.key for o in self._open}
        self._swings = {k: v for k, v in self._swings.items() if k[0] >= oldest}
        self._seen = {k: at for k, at in self._seen.items() if at > (now - 4 * OVERLAP).timestamp()}
        return out

    async def _learn(self, now: datetime) -> None:
        """The large companies and their names, once a day. The last ones stand while a read fails."""
        if self._learnt_on == now.date():
            return
        try:
            listed, aliases = frozenset(await load_universe(self.db)), await load_aliases(self.raw)
        except Exception as e:
            swallowed("correlation.company_news_watch.learn", e, logger)
            return
        if not listed or not aliases:
            dropped("correlation.company_news_watch.no_names", "no list of large companies or of their names could be read; the last one stands", logger)
            return
        self.table, self.listed, self._learnt_on = await asyncio.to_thread(build, aliases, listed), listed, now.date()

    async def _read(self, now: datetime) -> None:
        """New headlines. At the start, the alerts already told and the headlines of the last days; all are read before any is used."""
        first = self._read_to is None
        told = await self.db.query(_TOLD_SQL, list(cn.RULES), now - KEEP) or [] if first else []
        since = now - KEEP if self._read_to is None else self._read_to - OVERLAP
        rows = await self.db.query(_NEWS_SQL, min(since, now) - timedelta(seconds=bn.WINDOW_SEC), since) or []
        unfinished: Dict[str, Tuple[str, str]] = {}        # headline: (ticker, alert) whose later move is still missing
        for r in told:
            was = _json(r["told"])
            self._told.add((date.fromisoformat(str(was["session"])), str(r["ticker"])))
            if was.get("kind") == "before" and was.get("after") is None:
                unfinished[str(was["headline"])] = (str(r["ticker"]), str(r["id"]))
        new = [r for r in rows if str(r["id"]) not in self._seen]
        for report in await asyncio.to_thread(self._reports, new):
            looks = cn.looks(report.told)
            same_session = looks[-1].when == cn.SESSION
            if unfinished.get(report.headline.id, ("", ""))[0] == report.ticker:
                text = await self.db.query("SELECT description FROM correlations WHERE correlation_id = $1::uuid", unfinished[report.headline.id][1])
                if text:
                    self._later.append(_Later(unfinished[report.headline.id][1], report, str(text[0]["description"]), looks[-1]))
            if cn.recap(report.headline):
                looks = []
            o = _Open(report, looks, same_session, before_done=now - datetime.fromtimestamp(report.headline.seen, tz=timezone.utc) > MISSED)
            if o.key not in self._told and (o.looks or not o.before_done):
                self._open.append(o)
        self._seen.update({str(r["id"]): _utc(r["created_at"]).timestamp() for r in new})
        self._read_to = max([self._read_to or now - OVERLAP, *(_utc(r["created_at"]) for r in rows)])

    def _reports(self, rows: List[Mapping[str, Any]]) -> List[cn.Report]:
        out: List[cn.Report] = []
        for r in rows:
            try:
                out += cn.reports(headline(r), self.table, self.listed) if self.table else []
            except Exception as e:
                swallowed("correlation.company_news_watch.read", e, logger, detail=str(r.get("id")))
        return out

    async def _judge(self, o: _Open, now: datetime) -> Optional[str]:
        """Looks at the report when a look is due, and raises its alert when the move is large. What it raised, or None."""
        r = o.report
        if o.key in self._told or now < r.told + OVERLAP:
            return None
        if not o.before_done or (o.looks and now >= o.looks[0].at + OVERLAP and o.before == (None, None)):
            start = await self._prices(r.ticker, cn.last_close(r.told), cn.CLOSE_STALE)
            end = await self._prices(r.ticker, r.told, story_moves.START_STALE if o.same_session else story_moves.OLDEST_START)
            o.before = _pct(start.get(r.ticker), end.get(r.ticker)), _pct(start.get(MARKET), end.get(MARKET))
        if not o.before_done:
            if cn.enough(*o.before, await self._swing(o.key), cn.DAYS_MOVE):
                return await self._raise(o, "before", o.before, None, now)
            o.before_done = True
        while o.looks and now >= o.looks[0].at + OVERLAP:
            look = o.looks[0]
            if now > look.at + MISSED:
                o.looks.pop(0)
                continue
            moved = await self._move(r, look)
            if None in moved and look.when != cn.OUTSIDE:    # nobody may trade at three in the morning
                if now < look.at + WAIT_FOR_BARS:
                    return None
                noted("correlation.company_news_watch.no_price", "no usable price before and after the news", logger, detail=r.ticker)
            elif cn.enough(*moved, await self._swing(o.key), cn.HOUR_MOVE if look.when == cn.SESSION else cn.DAYS_MOVE):
                return await self._raise(o, "after", moved, look, now)
            o.looks.pop(0)
        return None

    async def _prices(self, ticker: str, at: datetime, back: timedelta) -> Dict[str, Tuple[datetime, float]]:
        rows = await self.db.query(_PRICE_SQL, [ticker, MARKET], at - timedelta(minutes=1), at - back - timedelta(minutes=1)) or []
        return {r["ticker"]: (_utc(r["time"]), float(r["close"])) for r in rows}

    async def _move(self, r: cn.Report, look: cn.Look) -> Pair:
        """From the last price before the news to the price at the look."""
        start = await self._prices(r.ticker, r.told, story_moves.START_STALE if look.when == cn.SESSION else story_moves.OLDEST_START)
        end = await self._prices(r.ticker, look.at, story_moves.START_STALE if look.when == cn.OUTSIDE else min(story_moves.STALE, look.at - r.told))
        return _pct(start.get(r.ticker), end.get(r.ticker)), _pct(start.get(MARKET), end.get(MARKET))

    async def _swing(self, key: Key) -> Optional[float]:
        """The stock's usual daily move in percent, or None when too few closes are stored."""
        if key not in self._swings:
            rows = await self.db.query(_SWING_SQL, key[1], key[0]) or []
            known = rows and int(rows[0]["n"] or 0) >= cn.MIN_DAYS and rows[0]["swing"]
            if not known:
                noted("correlation.company_news_watch.no_swing", "too few daily closes to say what is a large move", logger, detail=key[1])
            self._swings[key] = float(rows[0]["swing"]) if known else None
        return self._swings[key]

    async def _raise(self, o: _Open, kind: str, moved: Pair, look: Optional[cn.Look], now: datetime) -> str:
        r, key, (pct, market) = o.report, o.key, moved
        others = [x.report for x in self._open if x.key == key and x.report.headline.id != r.headline.id]
        articles = [r.headline.id, *dict.fromkeys(x.headline.id for x in others)]
        since = now - timedelta(seconds=bn.NAMED_HOLD_SEC) - (now - r.told)
        known = await self.db.query(_BREAKING_SQL, since, f"names:{r.ticker}", articles) or []
        told = any(cn.same_story(r.headline, [b["trigger"], *(b["ids"] or ())], b["titles"] or ()) for b in known)
        swing = await self._swing(key)
        assert pct is not None and swing is not None       # enough() said so
        line = cn.after_line(r, pct, market, look) if look is not None else cn.before_line(r, pct, market)
        rest = list(dict.fromkeys(x.headline.title for x in others if not cn.same_story(x.headline, (), [r.headline.title])))[:MAX_OTHERS]
        text = cn.description(r, line, o.before[0], swing, rest)
        c = CorrelationCluster(
            correlation_id=correlation_id(key), code_version=CODE, rule_id=cn.AFTER_RULE if kind == "after" else cn.BEFORE_RULE,
            rule_name=cn.AFTER_NAME if kind == "after" else cn.BEFORE_NAME, alert_tier=AlertTier.WATCH if told else AlertTier.ALERT,
            primary_domain="news", confidence_score=round(min(1.0, abs(pct - (market or 0.0)) / (4.0 * swing)), 2),      # the move in usual days, no chance
            summary_headline=line[:300], supporting_headlines=[r.headline.title, *rest], detected_at=now, trigger_event_id=r.headline.id,
            supporting_event_ids=articles[1:], primary_entity_id=r.ticker, primary_entity_name=r.ticker, entity_ids=[r.ticker], entity_names=[r.ticker],
            description=text, tags=["company_news", f"moved_{kind}_news", *r.events, *(["told_as_breaking"] if told else [])],
            metrics_summary={"company_news": {"kind": kind, "session": key[0].isoformat(), "headline": r.headline.id, "told": r.told.isoformat(),
                                              "read": (look.at if look is not None else r.told).isoformat(), "move": round(pct, 3), "market": None if market is None else round(market, 3),
                                              "before": o.before[0], "usual_day": round(swing, 3), "after": round(pct, 3) if kind == "after" else None}})
        there = key in self._tried and bool(await self.db.query(_THERE_SQL, c.correlation_id))
        self._tried.add(key)
        if told:
            if not there and not await self.save(c):
                raise RuntimeError("the alert was not stored")
            await self.show(c)
        elif there:                                        # an earlier try stored it and failed after that
            await self.send(c)
        elif not await self.publish(c):
            raise RuntimeError("the alert was not stored")
        self._told.add(key)
        if kind == "before":
            self._later.append(_Later(c.correlation_id, r, c.description, cn.looks(r.told)[-1]))
        return "told_as_breaking" if told else kind

    async def _add_later(self, now: datetime) -> None:
        """What a stock that had moved before its news did next, once."""
        keep: List[_Later] = []
        for a in self._later:
            if now < a.look.at + OVERLAP:
                keep.append(a)
                continue
            try:
                pct, market = await self._move(a.report, a.look)
                if pct is not None:
                    await self.db.execute(_LATER_SQL, a.correlation_id, f"{a.text}\n{story_moves.line(a.report.ticker, pct, market, a.report.told)}", pct)
                elif now < a.look.at + WAIT_FOR_BARS:
                    keep.append(a)
                else:
                    noted("correlation.company_news_watch.no_later", "no usable price after the news; its alert says nothing of it", logger, detail=a.report.ticker)
            except Exception as e:
                swallowed("correlation.company_news_watch.later", e, logger, detail=a.correlation_id)
                a.tries += 1
                if a.tries < TRIES:
                    keep.append(a)
                else:
                    dropped("correlation.company_news_watch.later_parked", "an alert keeps its text without the later move", logger, detail=a.correlation_id)
        self._later = keep


__all__ = ["CompanyNewsWatch", "correlation_id"]
