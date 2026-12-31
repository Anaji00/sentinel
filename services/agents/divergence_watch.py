"""
services/agents/divergence_watch.py

Raises an alert when a liquid stock moves against its peers on its own news (shared/utils/divergence.py;
reports/Divergence alert.md for the case it was built from and the tests it passed).

Scheduled, not reactive, like the signal engine: every SCAN_SEC through the pre-market, regular and after-hours sessions. In the regular session
the gap is measured in regular-session daily volatility. A thin pre-market or after-hours print is not comparable with that, so outside regular hours
each stock is measured against its own history of the same session (the move from the last regular close to that session's last print, over past
days; shared/utils/off_hours.py). An off-hours finding is a FLAG ONLY: it is stored for the dashboard and graded like any alert, but it is not
published to the bus (so no agent or model acts on it), the auto-trader neither vetoes nor resizes on it, and it neither opens nor closes a
situation. The overnight session (21:00-04:00 New York, on the SIPs from 6 December 2026) is not scanned: no free overnight feed has been shown to
reach this system. News after the close is not lost: one scan is timed for OPEN_SCAN_AT, just after the open, where the
move from the previous close holds the whole after-hours and overnight gap in regular-session prices, and the auto-trader plans its day after that
scan has finished. It reads each liquid stock's, and each held book name's, last price against its previous close, compares that with the same-moment move of its measured
sympathy peers and of its four-digit-SIC industry group, and publishes one correlation for each stock that
qualifies. No model is called. The daily history behind each stock's gap is rebuilt once a New York day.

Published as ALERT, or ELEVATED when news names the stock alone and the gap is 4 sigma or more. Never
INTELLIGENCE: that tier starts a seven-billion-parameter scenario on the CPU for what is a price measurement.
A stock alerts once a day, and again only if its gap grows by ELEVATED_STEP sigma, at most MAX_PER_DAY times.
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np

from services.correlation.event_store import EventStore
from shared.kafka import SentinelProducer, Topics
from shared.models.events import AlertTier, CorrelationCluster
from shared.utils import code_version
from shared.utils import divergence as dv
from shared.utils import off_hours as oh
from services.agents import regime_annotation
from services.agents import peer_residual_scan
from shared.utils import intel_brief, situation, switches
from shared.utils.market_session import Session, current_session
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.signal_store import AUTO_TRADE_BOOK_KEY, DIVERGENCE_OPEN_SCAN_KEY

logger = logging.getLogger("agent.divergence_watch")
CODE = code_version.of_file(__file__)          # stamped on every alert built here

SCAN_SEC = 600
UNIVERSE = 1000                 # the reference core: peers and industry groups are drawn from these, so widening the watch changes no one's yardstick
WATCHED = 1500                  # stocks watched: the core, then the next most traded (the minute-bar universe is 1,500), then any held book name
HISTORY_SESSIONS = 62
MAX_PER_DAY = 3
ELEVATED_STEP = 1.5
FIRED_KEY = "sentinel:divergence:fired:{day}:{ticker}"
FIRED_TTL = 20 * 3600
STATE_KEY = "sentinel:situation:{ticker}"
ACTIVE_KEY = "sentinel:situation:active"
STATE_TTL = 10 * 86400
TOP_PEERS = 8
MIN_GROUP = 6
STALE_DAYS = 5          # newest daily bar older than this (a long weekend is 4): do not scan

try:
    from zoneinfo import ZoneInfo
    _NY = ZoneInfo("America/New_York")
except Exception:  # pragma: no cover - tzdata missing
    _NY = timezone(timedelta(hours=-5))

_LIQUID_SQL = """
    SELECT ticker FROM daily_bars WHERE day >= CURRENT_DATE - 30 AND close > 0
    GROUP BY ticker HAVING avg(close * volume) > 2e7 ORDER BY avg(close * volume) DESC LIMIT $1
"""
_HISTORY_SQL = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0 ORDER BY ticker, day"
_LAST_SQL = """
    SELECT DISTINCT ON (ticker) ticker, close FROM tradfi_bars
    WHERE ticker = ANY($1::text[]) AND time > now() - interval '45 minutes' AND time >= $2::timestamptz AND close > 0 ORDER BY ticker, time DESC
"""
# The last print of each name inside one window: a session on one past day, or today's.
_WINDOW_LAST_SQL = """
    SELECT DISTINCT ON (ticker) ticker, close FROM tradfi_bars
    WHERE ticker = ANY($1::text[]) AND time >= $2::timestamptz AND time < $3::timestamptz AND close > 0 ORDER BY ticker, time DESC
"""
_PEERS_SQL = "SELECT ticker, peer, corr FROM sympathy_peers"
_SIC_SQL = "SELECT ticker, sic FROM company_profile WHERE sic IS NOT NULL"
_NEWS_SQL = """
    SELECT symbols[1] AS ticker, count(*) AS n, (array_agg(headline ORDER BY created_at DESC))[1] AS headline,
           (array_agg(headline ORDER BY created_at DESC))[1:20] AS headlines
    FROM stock_news WHERE cardinality(symbols) = 1 AND created_at > $1 GROUP BY 1
"""


def previous_close_cutoff(now: datetime) -> datetime:
    """16:00 New York on the weekday before now's session. News after it, weekend news included, belongs to this session."""
    d = now.astimezone(_NY).date() - timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return datetime(d.year, d.month, d.day, 16, 0, tzinfo=_NY).astimezone(timezone.utc)


def in_scan_window(now: datetime) -> bool:
    """Pre-market through after-hours on a trading day (04:00-20:00 New York), when a print can be a live one."""
    return current_session(now) in SCANNED_SESSIONS


OFF_HOURS = (Session.PRE_MARKET, Session.AFTER_HOURS)
SCANNED_SESSIONS = (Session.PRE_MARKET, Session.REGULAR, Session.AFTER_HOURS)
OFF_HOURS_RULE_ID = "DIVERGENCE_OFF_HOURS"     # kept out of every veto and alert-weight query
HISTORY_PAUSE_SEC = 0.2         # between the per-day history reads, so building a baseline does not crowd the database
OPEN_SCAN_AT = time(9, 35)      # New York: five minutes of regular trading, and five before the auto-trader's first run
OPEN_SCAN_TTL_SEC = 20 * 3600


def seconds_until_next_scan(now: datetime) -> float:
    """SCAN_SEC, shortened when the open scan's time falls inside it, so that scan starts on time whenever the service was started."""
    local = now.astimezone(_NY)
    target = datetime.combine(local.date(), OPEN_SCAN_AT, tzinfo=_NY)
    gap = (target - local).total_seconds()
    return gap + 1.0 if 0 <= gap < SCAN_SEC else float(SCAN_SEC)


def session_open(now: datetime) -> datetime:
    """09:30 New York on `now`'s date. A bar before it is a pre-market print, even when the 45-minute window still reaches it after the open."""
    return datetime.combine(now.astimezone(_NY).date(), time(9, 30), tzinfo=_NY).astimezone(timezone.utc)


def group_members(sic: Dict[str, int], universe: List[str]) -> Dict[str, List[str]]:
    """Each stock's industry group: the other universe stocks sharing its four-digit SIC code, if there are enough."""
    by_sic: Dict[int, List[str]] = {}
    for t in universe:
        if t in sic:
            by_sic.setdefault(sic[t], []).append(t)
    return {t: [x for x in by_sic[sic[t]] if x != t] for t in universe
            if t in sic and len(by_sic[sic[t]]) - 1 >= MIN_GROUP}


class DivergenceWatch:
    def __init__(self, db_client: Any, redis_client: Any) -> None:
        self.db, self.redis = db_client, redis_client
        self._day: Optional[date] = None
        self._last_bar: date = date.min
        self._tickers: List[str] = []
        self._prev: Dict[str, float] = {}
        self._rets: Optional[np.ndarray] = None
        self._col: Dict[str, int] = {}
        self._book: frozenset = frozenset()
        self._days: List[date] = []
        self._closes: Optional[np.ndarray] = None
        self._off: Dict[Session, np.ndarray] = {}
        self._refs: Dict[str, Dict[str, List[str]]] = {}
        self._producer: Optional[SentinelProducer] = None

    async def run(self) -> None:
        self._producer = SentinelProducer(service_name="divergence-watch")
        await self._producer.start()
        await asyncio.sleep(90)
        try:
            while True:
                try:
                    now = datetime.now(timezone.utc)
                    if in_scan_window(now):
                        summary = await self.scan(now)
                        logger.info("Divergence scan: %s", summary)
                        await self._mark_open_scan(now, summary)
                except Exception as exc:
                    swallowed("agents.divergence_watch.scan", exc, logger)
                await asyncio.sleep(seconds_until_next_scan(datetime.now(timezone.utc)))
        finally:
            await self._producer.close()

    async def _mark_open_scan(self, started: datetime, summary: Dict[str, int]) -> None:
        """Records that a scan begun at or after OPEN_SCAN_AT priced stocks and finished, its alerts already stored. A scan that priced nothing
        (stale bars, no prints yet) is not a judgement and is not recorded."""
        local = started.astimezone(_NY)
        if local.time() < OPEN_SCAN_AT or not summary.get("priced") or not summary.get("regular"):
            return
        raw = getattr(self.redis, "raw", self.redis)
        try:
            await raw.set(DIVERGENCE_OPEN_SCAN_KEY.format(day=local.date().isoformat()),
                          json.dumps({"started": started.isoformat(), "priced": summary.get("priced"), "fired": summary.get("fired")}),
                          nx=True, ex=OPEN_SCAN_TTL_SEC)
        except Exception as exc:
            swallowed("agents.divergence_watch.open_scan_mark", exc, logger)

    async def _book_names(self) -> frozenset:
        """The traded book's names, or the last read ones when the store cannot be read (counted)."""
        raw = getattr(self.redis, "raw", self.redis)
        if raw is None or not hasattr(raw, "get"):
            return self._book
        try:
            blob = await raw.get(AUTO_TRADE_BOOK_KEY)
            book = json.loads(blob) if blob else {}
            return frozenset(str(t).upper() for leg in ("long", "short") for t in book.get(leg) or [])
        except Exception as exc:
            swallowed("agents.divergence_watch.book", exc, logger)
            return self._book

    async def _build(self, today: date) -> None:
        """Daily history, peers and industry groups for the liquid universe and every held book name; once per New York day, and again when the
        book changes. A book name below the liquidity floor is watched but is nobody's peer or group member, so other stocks are judged as before."""
        ranked = [str(r["ticker"]) for r in await self.db.query(_LIQUID_SQL, WATCHED) or []]
        liquid, wider = ranked[:UNIVERSE], ranked[UNIVERSE:]
        self._book = await self._book_names()
        extra = wider + sorted(self._book - set(ranked))
        tickers = liquid + extra
        since = today - timedelta(days=HISTORY_SESSIONS * 7 // 5 + 6)
        rows = await self.db.query(_HISTORY_SQL, tickers, since) or []
        days = sorted({r["day"] for r in rows if r["day"] < today})
        di = {d: i for i, d in enumerate(days)}
        col = {t: i for i, t in enumerate(tickers)}
        close = np.full((len(days), len(tickers)), np.nan)
        for r in rows:
            if r["day"] in di and r["ticker"] in col:
                close[di[r["day"]], col[r["ticker"]]] = float(r["close"])
        with np.errstate(all="ignore"):
            rets = close[1:] / close[:-1] - 1.0
        self._rets, self._col, self._tickers = rets[-(HISTORY_SESSIONS - 2):], col, tickers
        self._days, self._closes, self._off = days, close, {}
        self._prev = {t: float(close[-1, col[t]]) for t in tickers if len(days) and np.isfinite(close[-1, col[t]])}
        extras = set(extra)
        peers: Dict[str, List[str]] = {}
        for r in sorted(await self.db.query(_PEERS_SQL) or [], key=lambda x: -float(x["corr"])):
            if r["ticker"] in col and r["peer"] in col and r["peer"] not in extras and len(peers.setdefault(r["ticker"], [])) < TOP_PEERS:
                peers[r["ticker"]].append(str(r["peer"]))
        sic = {str(r["ticker"]): int(r["sic"]) for r in await self.db.query(_SIC_SQL) or []}
        groups = group_members(sic, liquid)
        for t in extra:
            members = [x for x in liquid if t in sic and sic.get(x) == sic[t]]
            if len(members) >= MIN_GROUP:
                groups[t] = members
        self._refs = {t: {k: v for k, v in (("sympathy", peers.get(t, [])), ("industry", groups.get(t, []))) if len(v) >= dv.MIN_MEMBERS}
                      for t in tickers}
        self._last_bar = days[-1] if days else date.min
        self._day = today

    def _ref_history(self, members: List[str], own: str, rets: Optional[np.ndarray] = None) -> Tuple[np.ndarray, np.ndarray]:
        """(past reference means, past gaps) over the stored sessions, or over `rets` (an off-hours history)."""
        rets = self._rets if rets is None else rets
        assert rets is not None
        idx = [self._col[m] for m in members if m in self._col]
        block = rets[:, idx]
        with np.errstate(all="ignore"):
            cnt = np.isfinite(block).sum(axis=1)
            mean = np.where(cnt >= dv.MIN_MEMBERS, np.nanmean(np.where(np.isfinite(block), block, np.nan), axis=1), np.nan)
        return mean, rets[:, self._col[own]] - mean

    async def _off_history(self, session: Session) -> np.ndarray:
        """Each past day's move from its last regular close to the last print of `session`, one row a day; built once a day per session. A
        pre-market day is measured from the previous day's close, an after-hours day from its own."""
        if session in self._off:
            return self._off[session]
        assert self._closes is not None
        rows: List[np.ndarray] = []
        start = 1 if session == Session.PRE_MARKET else 0
        for i in range(max(start, len(self._days) - HISTORY_SESSIONS), len(self._days)):
            since, until = oh.window(self._days[i], session)
            last = {str(r["ticker"]): float(r["close"]) for r in await self.db.query(_WINDOW_LAST_SQL, self._tickers, since, until) or []}
            base = self._closes[i - 1] if session == Session.PRE_MARKET else self._closes[i]
            rows.append(oh.moves(self._tickers, last, base))
            await asyncio.sleep(HISTORY_PAUSE_SEC)
        self._off[session] = np.vstack(rows) if rows else np.empty((0, len(self._tickers)))
        return self._off[session]

    async def _off_scan(self, session: Session, now: datetime) -> Dict[str, int]:
        """Flags only: stocks that moved against their peers by far more than is usual for this thin session."""
        history = await self._off_history(session)
        today = now.astimezone(_NY).date()
        if session == Session.PRE_MARKET:
            base = dict(self._prev)
        else:                       # today's daily bar is not final until later: the last regular-session print is the base
            opened, closed = oh.window(today, Session.REGULAR)
            base = {str(r["ticker"]): float(r["close"]) for r in await self.db.query(_WINDOW_LAST_SQL, self._tickers, opened, closed) or []}
        since = max(oh.window(today, session)[0], now - timedelta(minutes=45))
        last = {str(r["ticker"]): float(r["close"]) for r in await self.db.query(_WINDOW_LAST_SQL, self._tickers, since, now) or []}
        ret = {t: last[t] / base[t] - 1.0 for t in last if base.get(t, 0) > 0}
        news = {str(r["ticker"]): r for r in await self.db.query(_NEWS_SQL, previous_close_cutoff(now)) or []}
        found = await asyncio.to_thread(self._detect_all, ret, frozenset(news), history)
        fired = held = 0
        for d in found:
            if await self._publish(d, now, news.get(d.ticker), ret, session):
                fired += 1
            else:
                held += 1
        return {"universe": len(self._tickers), "priced": len(ret), "fired": fired, "repeats_held_back": held, "flag_only": 1,
                "history_days": int(history.shape[0])}

    async def scan(self, now: datetime) -> Dict[str, int]:
        session = current_session(now)
        if session not in SCANNED_SESSIONS:
            return {"universe": 0, "fired": 0, "outside_session": 1}
        today = now.astimezone(_NY).date()
        if self._day != today or await self._book_names() != self._book:
            await self._build(today)
        if self._rets is None or not self._tickers:
            return {"universe": 0, "fired": 0}
        # Daily bars that stopped loading would make every "move" a multi-day one. Say so and do not scan.
        if (today - self._last_bar).days > STALE_DAYS:
            dropped("agents.divergence_watch.stale_bars", f"last daily bar is {self._last_bar}", logger)
            return {"universe": len(self._tickers), "priced": 0, "fired": 0, "stale": 1}
        if session in OFF_HOURS:
            return await self._off_scan(session, now)
        last = {str(r["ticker"]): float(r["close"]) for r in await self.db.query(_LAST_SQL, self._tickers, session_open(now)) or []}
        news = {str(r["ticker"]): r for r in await self.db.query(_NEWS_SQL, previous_close_cutoff(now)) or []}
        ret = {t: last[t] / self._prev[t] - 1.0 for t in last if t in self._prev and self._prev[t] > 0}
        found = await asyncio.to_thread(self._detect_all, ret, frozenset(news))       # numpy over ~1,000 stocks: off the loop
        p1 = await self._peer_residual(ret, frozenset(news), now)
        found = peer_residual_scan.merge(found, p1)
        fired = skipped = 0
        for d in found:
            if await self._publish(d, now, news.get(d.ticker), ret):
                fired += 1
            else:
                skipped += 1
        closed = await self._close_quiet({d.ticker for d in found}, ret, now)
        return {"universe": len(self._tickers), "priced": len(ret), "fired": fired, "repeats_held_back": skipped, "situations_closed": closed,
                "regular": 1}

    async def _peer_residual(self, ret: Dict[str, float], news: frozenset, now: datetime) -> List[dv.PeerDivergence]:
        """The registered multi-horizon rule P1 for the session so far and five sessions (services/agents/peer_residual_scan.py).
        A failure is counted and the D2 detection goes on without it."""
        out: List[dv.PeerDivergence] = []
        try:
            now_ny = now.astimezone(_NY)
            if peer_residual_scan.in_session(now_ny):
                cands = await asyncio.to_thread(peer_residual_scan.stage_one, self, ret, news)
                out += await peer_residual_scan.session_hits(self.db, cands, now_ny)
            out += await asyncio.to_thread(peer_residual_scan.five_day, self, ret, news)
        except Exception as exc:
            swallowed("agents.divergence_watch.peer_residual", exc, logger)
        return out

    def _current_gap(self, ticker: str, ret: Dict[str, float]) -> Tuple[Optional[float], bool]:
        """(the gap z against the reference with the largest one, whether the stock moved with that reference) right now."""
        r = ret.get(ticker)
        best: Optional[float] = None
        same = False
        if r is None:
            return None, False
        for members in self._refs.get(ticker, {}).values():
            ref_now = dv.mean_return([ret.get(m) for m in members])
            if ref_now is None:
                continue
            _, gaps = self._ref_history(members, ticker)
            z = dv.gap_z(r - ref_now, [float(g) for g in gaps if np.isfinite(g)])
            if z is not None and (best is None or abs(z) > abs(best)):
                best, same = z, (r > 0) == (ref_now > 0)
        return best, same

    async def _close_quiet(self, flagged: set, ret: Dict[str, float], now: datetime) -> int:
        """Resolve open situations whose stock is no longer flagged and whose gap has closed."""
        raw = getattr(self.redis, "raw", self.redis)
        session = now.astimezone(_NY).date()
        closed = 0
        try:
            for t_raw in await raw.smembers(ACTIVE_KEY) or []:
                t = t_raw.decode() if isinstance(t_raw, bytes) else str(t_raw)
                if t in flagged:
                    continue
                blob = await raw.get(STATE_KEY.format(ticker=t))
                state = json.loads(blob) if blob else None
                last = date.fromisoformat(state["last_session"]) if state else session
                z, same = await asyncio.to_thread(self._current_gap, t, ret)
                new = situation.on_quiet(state, z, same, session.isoformat(), (session - last).days)
                if new is not None:
                    await raw.set(STATE_KEY.format(ticker=t), json.dumps(new), ex=STATE_TTL)
                    await raw.srem(ACTIVE_KEY, t)
                    closed += 1
                elif state is None:
                    await raw.srem(ACTIVE_KEY, t)
        except Exception as exc:
            swallowed("agents.divergence_watch.close_quiet", exc, logger)
        return closed

    async def _situation(self, d: dv.Divergence, session: str) -> Optional[Dict[str, Any]]:
        """Advance and store the stock's situation; None if the store failed (counted), and the alert goes without a stage."""
        raw = getattr(self.redis, "raw", self.redis)
        try:
            blob = await raw.get(STATE_KEY.format(ticker=d.ticker))
            state = situation.on_detection(json.loads(blob) if blob else None, d.z, d.news, session)
            await raw.set(STATE_KEY.format(ticker=d.ticker), json.dumps(state), ex=STATE_TTL)
            await raw.sadd(ACTIVE_KEY, d.ticker)
            return state
        except Exception as exc:
            swallowed("agents.divergence_watch.situation", exc, logger)
            return None

    def _detect_all(self, ret: Dict[str, float], with_news: frozenset, history: Optional[np.ndarray] = None) -> List[dv.Divergence]:
        out: List[dv.Divergence] = []
        for t, r in ret.items():
            refs: Dict[str, dv.Reference] = {}
            for name, members in self._refs.get(t, {}).items():
                now_ret = dv.mean_return([ret.get(m) for m in members])
                if now_ret is None:
                    continue
                _, gaps = self._ref_history(members, t, history)
                refs[name] = (now_ret, [float(g) for g in gaps if np.isfinite(g)], tuple(m for m in members if m in ret))
            d = dv.detect(t, r, refs, news=t in with_news)
            if d is not None:
                out.append(d)
        return out

    async def _publish(self, d: dv.Divergence, now: datetime, article: Optional[Dict[str, Any]], ret: Optional[Dict[str, float]] = None,
                       off_session: Optional[Session] = None) -> bool:
        key = FIRED_KEY.format(day=now.astimezone(_NY).date().isoformat(), ticker=d.ticker)
        if off_session is not None:
            key += f":{off_session.value}"      # an early flag never uses up the regular session's alert
        raw = getattr(self.redis, "raw", self.redis)
        prev = await raw.hgetall(key)
        count = int(prev.get(b"n", prev.get("n", 0)) or 0) if prev else 0
        last_z = float(prev.get(b"z", prev.get("z", 0)) or 0) if prev else 0.0
        if count >= (1 if off_session is not None else MAX_PER_DAY) or (count and abs(d.z) < abs(last_z) + ELEVATED_STEP):
            return False
        # Counted before it is sent, so a failed send cannot become a stream of retries.
        await raw.hset(key, mapping={"n": count + 1, "z": f"{d.z:.3f}"})
        await raw.expire(key, FIRED_TTL)
        headline_text = str((article or {}).get("headline") or "")[:200]
        state = None if off_session is not None else await self._situation(d, now.astimezone(_NY).date().isoformat())
        peer_rets = [(m, ret[m]) for m in d.members if ret and m in ret]
        if getattr(d, "horizon", "") == "5d" and switches.set_on(switches.PEER_MOVES_SAME_SPAN):
            peer_rets = list(getattr(d, "member_rets", ()))         # `ret` holds today's moves, beside a sentence about five sessions
        brief = intel_brief.build(d, article, state, peer_rets)
        # A rule-based regime label from filings, surprises, insiders and short interest; it annotates the alert and changes no order.
        # No article row: no news, so nothing to read. A row without its headlines: unread, and the label abstains rather than claim none.
        headlines = [] if article is None else (list(article["headlines"]) if article.get("headlines") is not None else None)
        regime = None if off_session is not None else await regime_annotation.annotate(self.db, d.ticker, datetime.now(timezone.utc), d.z,
                                                                                       int((article or {}).get("n") or 0), headlines)
        label = off_session.value.replace("_", "-") if off_session is not None else ""
        cluster = CorrelationCluster(
            code_version=CODE,
            rule_id=OFF_HOURS_RULE_ID if off_session is not None else ("DIVERGENCE_NEWS" if d.news else "DIVERGENCE_UNEXPLAINED"),
            rule_name=("Early Flag: Stock Against Its Peers Outside Regular Hours" if off_session is not None
                       else "Stock Moving Against Its Peers on News" if d.news else "Stock Moving Against Its Peers, No News"),
            alert_tier=AlertTier.ELEVATED if d.tier == "ELEVATED" and off_session is None else AlertTier.ALERT,
            primary_domain="financial",
            confidence_score=float(min(0.99, 0.5 + abs(d.z) / 20.0)),
            summary_headline=f"{label} flag: {d.headline()}" if off_session is not None else d.headline(),
            supporting_headlines=[headline_text] if headline_text else [],
            metrics_summary={"return": round(d.ret, 5), "reference_return": round(d.ref_ret, 5), "gap": round(d.gap, 5),
                             "z": round(d.z, 2), "reference": d.reference, "news_articles": int((article or {}).get("n") or 0),
                             "members": list(d.members[:8]), "situation": state, "brief": brief, "regime": regime,
                             **({"session": off_session.value, "flag_only": True} if off_session is not None else {}),
                             **({"horizon": d.horizon, "breadth": round(d.breadth, 2), "beta": round(d.beta, 2),
                                 "relative_volume": round(d.rvol, 2) if d.rvol else None}
                                if isinstance(d, dv.PeerDivergence) else {})},
            trigger_event_id=str(uuid.uuid4()),
            supporting_event_ids=[],
            primary_entity_id=d.ticker,
            primary_entity_name=d.ticker,
            entity_ids=[d.ticker] + list(d.members[:5]),
            entity_names=[d.ticker] + list(d.members[:5]),
            description=(f"Early flag from the {label} session, measured against this stock's usual {label} moves. It changes no position; "
                         "the scan after the open decides.\n\n" if off_session is not None else "")
            + d.description() + "\n\n" + intel_brief.render(brief),
            tags=["divergence", f"ticker:{d.ticker}", f"reference:{d.reference}", "news" if d.news else "no_news"]
                 + ([f"horizon:{d.horizon}"] if isinstance(d, dv.PeerDivergence) else [])
                 + ([f"situation:{state['stage'].lower()}"] if state else [])
                 + ([f"regime:{regime['label'].lower()}"] if regime else [])
                 + (["off_hours", f"session:{off_session.value}"] if off_session is not None else []),
        )
        try:
            if not await EventStore(self.redis, self.db).save_correlation(cluster):
                dropped("agents.divergence_watch.publish", "the flag was not stored, so it was not published", logger, detail=d.ticker)
                return False
            if off_session is None:                 # a flag is stored and shown, never sent to the agents
                assert self._producer is not None
                await self._producer.send(Topics.CORRELATIONS, cluster.model_dump(), key=d.ticker)
        except Exception as exc:
            dropped("agents.divergence_watch.publish", f"{type(exc).__name__}: {exc}", logger, detail=d.ticker)
            return False
        return True


__all__ = ["DivergenceWatch", "group_members", "in_scan_window", "previous_close_cutoff"]
