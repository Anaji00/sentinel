"""Theme watch: which baskets moved far outside their habit, what the news says they moved on, and what followed such moves before.

Built 5 December 2026. The rules around it join events that share an entity, so a day on which semiconductors fell 6% on a report about OpenAI's
revenue produced nothing that named either. This starts from the move instead and then looks for the cause (shared/utils/themes.py, theme_story.py).

  trigger    every INTERVAL_SEC on trading days from the open until the evening, on stored daily bars with today's latest traded price
  publishes  one alert per theme, direction and session (THEME_MOVE), and one rotation alert per session (THEME_ROTATION); ALERT when news is tied
             to it, WATCH when none is; stored before it is published
  model      one hosted write-up per published ALERT, THEME_LLM_DAILY_CAP a day, only with spare quota; never local, never retried after an
             overload; without it the alert goes out with the measured text alone
  odds       counted from stored history, never written by a model
  consumers  the alert manager (Telegram), the dashboard's correlation feed, the producer grader (graded on the theme's proxy instrument)
"""
from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import uuid
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Awaitable, Callable, Collection, Dict, List, Mapping, Optional, Sequence, Set, Tuple
from zoneinfo import ZoneInfo

import aiohttp

from shared.models import AlertTier, CorrelationCluster
from shared.utils.altdata_series import NPM_PACKAGES
from shared.utils.altdata_view import downloads
from shared.utils.entity_resolution import load_aliases
from shared.utils import alert_background as ab
from shared.utils import alert_context as ac
from shared.utils import code_version
from shared.utils import coming_events as ce
from shared.utils import discovery as dc
from shared.utils import hosted_llm
from shared.utils import switches
from shared.utils import market_odds as mo
from shared.utils import theme_followup as tf
from shared.utils import theme_links as tl
from shared.utils import stock_catalyst as sc
from shared.utils import theme_story as ts
from shared.utils import themes as th
from shared.utils.market_session import _is_market_holiday, us_session_day
from shared.utils.ownership import SPLIT_DATES_KEY
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("correlation.theme_watch")
CODE = code_version.of_file(__file__)          # stamped on every alert built here

NY = ZoneInfo("America/New_York")
INTERVAL_SEC = 900
OPENS, STOPS = time(9, 45), time(20, 30)          # New York: after the opening prints, until the evening's news is in
NEWS_HOURS = 36
STOCK_NEWS_HOURS = 96                              # a stock's timeline reaches back to when each kind of news first appeared
HISTORY_FROM = date(2016, 1, 1)
SENT_KEY = "sentinel:themes:sent:{session}:{what}"
SAY_TRIES = 3                                     # a finding that raises this often is left alone for the session
CALLS_KEY = "sentinel:themes:model_calls:{day}"
MODEL_ENV, CAP_ENV = "THEME_MODEL", "THEME_LLM_DAILY_CAP"
DEFAULT_MODEL = "groq/openai/gpt-oss-120b"
DEFAULT_CAP = 24                                  # raised from 8 (owner, 5 Dec 2026: "use llm calls if it helps"); spare quota is still required
LINK_EVERY_SEC = 7200                            # the model-as-linker pass: at most this often, and only when the movers changed
LINK_KEY = "sentinel:themes:links:{session}"
RIPPLE_KEY = "sentinel:ripple:alerts"            # the news-first alerts (shared/utils/ripple.py, the agent suite's job); newest first
RIPPLE_READ, RIPPLE_CITED = 300, 3
RIPPLE_KINDS = ("THEME_MOVE", "GROUP_MOVE", "STOCK_CATALYST")
UNIVERSE_DOLLARS = 2e8                           # a day's traded value that makes a stock worth discovering links among
UNIVERSE_MAX = 800
QUOTA_LEFT_FOR_OTHERS = 0.25

_DAILY_SQL = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0"
# Companies only (a filing profile), by what traded on the newest stored session: funds would group with themselves.
_UNIVERSE_SQL = """
    SELECT b.ticker FROM daily_bars b JOIN company_profile c ON c.ticker = b.ticker
    WHERE b.day = (SELECT max(day) FROM daily_bars WHERE ticker = 'SPY') AND b.close * b.volume > $1 AND b.ticker ~ '^[A-Z]{1,5}$'
    ORDER BY b.close * b.volume DESC LIMIT $2
"""
UNIVERSE_FROM_DAYS = 560                         # enough sessions for a year's usual size; the themes keep their ten years
_LATEST_SQL = """
    SELECT t AS ticker, b.close FROM unnest($1::text[]) AS t
    CROSS JOIN LATERAL (SELECT close FROM tradfi_bars WHERE ticker = t AND time >= $2 AND close > 0 ORDER BY time DESC LIMIT 1) b
"""
_NEWS_SQL = """
    SELECT event_id::text AS id, headline, source, occurred_at, named_entities FROM events
    WHERE occurred_at > $1 AND occurred_at <= $2 AND type IN ('headline', 'social_signal') AND headline IS NOT NULL
    ORDER BY occurred_at DESC LIMIT 12000
"""

# The newest trade of each market with enough traded in it to mean something, over the last MARKET_HOURS.
_MARKETS_SQL = """
    SELECT DISTINCT ON (prediction_market_data->>'market_id') source, prediction_market_data::text AS data FROM events
    WHERE type = 'prediction_market_trade' AND occurred_at > $1 AND occurred_at <= $2
      AND (prediction_market_data->>'total_volume')::float >= $3
    ORDER BY prediction_market_data->>'market_id', occurred_at DESC LIMIT 1500
"""
MARKET_HOURS = 6
_FEATURE_SQL = """
    SELECT DISTINCT ON (ticker) ticker, value, day FROM stock_features_daily
    WHERE feature = $1 AND ticker = ANY($2::text[]) AND day >= $3::date ORDER BY ticker, day DESC
"""
_STRAITS_SQL = """
    SELECT DISTINCT ON (primary_entity_id) primary_entity_id AS id, headline, occurred_at FROM events
    WHERE type = 'alt_data_reading' AND primary_entity_id = ANY($1::text[]) AND occurred_at > $2
    ORDER BY primary_entity_id, occurred_at DESC
"""
_NPM_SQL = "SELECT series, obs_date, value FROM alt_series WHERE feed = 'npm' AND series = ANY($1::text[]) AND obs_date >= $2::date"
NPM_HISTORY_DAYS = 430                             # four weeks now against the same four a year earlier
_PUBLISHED_SQL = """
    SELECT max(published_at) AS at FROM census_retail_releases
    WHERE release_period = (SELECT max(release_period) FROM census_retail_releases)
"""
_EARNINGS_SQL = """
    SELECT DISTINCT ON (ticker) ticker, report_date, hour FROM earnings_estimates
    WHERE snap_day = (SELECT max(snap_day) FROM earnings_estimates) AND ticker = ANY($1::text[]) AND report_date >= $2::date
    ORDER BY ticker, report_date
"""
_FOLLOW_SQL = """
    SELECT correlation_id::text AS id, rule_id, primary_entity_id, summary_headline, metrics_summary::text AS metrics FROM correlations
    WHERE rule_id = ANY($1::text[]) AND detected_at > $2 AND alert_tier >= 2 ORDER BY detected_at
"""
_FOLLOWED_SQL = """
    UPDATE correlations
    SET metrics_summary = jsonb_set(
        coalesce(metrics_summary, '{}'::jsonb),
        '{followup}',
        coalesce(metrics_summary->'followup', '{}'::jsonb) || $2::jsonb
    )
    WHERE correlation_id = $1::uuid
"""
# The stocks alerts have been about lately: the ones an alert written in another service is likely to be about next.
_SUBJECTS_SQL = """
    SELECT upper(primary_entity_id) AS t FROM correlations WHERE detected_at > $1 AND alert_tier >= 2 AND primary_entity_id ~ '^[A-Z]{1,5}$'
    GROUP BY 1 ORDER BY count(*) DESC LIMIT 200
"""
SUBJECT_DAYS = 3
FOLLOW_DAYS = 20
FOLLOW_KEY = "sentinel:themes:followup:{session}"

Publish = Callable[[CorrelationCluster], Awaitable[bool]]


def tickers() -> List[str]:
    return sorted({th.BENCH} | {m for t in th.THEMES for m in t.members} | {t.proxy for t in th.THEMES} | {t for t, _ in th.ACROSS} | set(sc.PEOPLE))


def _as_date(x: Any) -> date:
    if isinstance(x, datetime):
        return x.date()
    return x if isinstance(x, date) else date.fromisoformat(str(x)[:10])


def _as_time(x: Any) -> datetime:
    at = x if isinstance(x, datetime) else datetime.fromisoformat(str(x).replace("Z", "+00:00"))
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def trading_now(now: datetime) -> bool:
    ny = now.astimezone(NY)
    return ny.weekday() < 5 and not _is_market_holiday(ny.date()) and OPENS <= ny.time() <= STOPS


def previous_session(day: date) -> date:
    """The last day US stocks traded before `day`."""
    day -= timedelta(days=1)
    while not us_session_day(day):
        day -= timedelta(days=1)
    return day


async def splitting_on(raw: Any, day: date) -> Set[str]:
    """Stocks whose shares split on `day`: their live price is on the new scale while the closes read this morning are on the old one."""
    out: Set[str] = set()
    for ticker, dates in (await raw.hgetall(SPLIT_DATES_KEY) or {}).items():
        text = dates.decode() if isinstance(dates, bytes) else str(dates)
        if f'"{day.isoformat()}"' in text:
            out.add(ticker.decode() if isinstance(ticker, bytes) else str(ticker))
    return out


async def load_universe(db: Any) -> List[str]:
    return [r["ticker"] for r in await db.query(_UNIVERSE_SQL, UNIVERSE_DOLLARS, UNIVERSE_MAX) or []]


async def load_closes(db: Any, history: Dict[str, Dict[date, float]], now: datetime, leave_out: Collection[str] = ()) -> Dict[str, Dict[date, float]]:
    """The stored daily closes, plus today's latest traded price for a session the daily table does not hold yet (not for `leave_out`)."""
    today = now.astimezone(NY).date()
    closes = {t: dict(v) for t, v in history.items()}
    if today not in closes.get(th.BENCH, {}) and today.weekday() < 5 and not _is_market_holiday(today):
        open_at = datetime.combine(today, time(9, 30), tzinfo=NY).astimezone(timezone.utc)
        latest = await db.query(_LATEST_SQL, sorted(set(tickers()) | set(history)), open_at) or []
        priced = {r["ticker"]: float(r["close"]) for r in latest}
        if th.BENCH in priced:
            for t, p in priced.items():
                if t not in leave_out:
                    closes.setdefault(t, {})[today] = p
    return closes


async def load_markets(db: Any, now: datetime) -> List[mo.Market]:
    rows = await db.query(_MARKETS_SQL, now - timedelta(hours=MARKET_HOURS), now, mo.MIN_VOLUME) or []
    return [m for r in rows for m in [mo.parse(str(r.get("source") or ""), r.get("data"))] if m is not None]


async def load_background(db: Any, kind: str, stocks: Sequence[str], theme: str, today: date) -> Dict[str, Any]:
    """Only what the alert's kind can use (shared/utils/alert_background.py)."""
    async def feature(name: str, days: int) -> Dict[str, Tuple[float, date]]:
        rows = await db.query(_FEATURE_SQL, name, list(stocks), today - timedelta(days=days)) or []
        return {r["ticker"]: (float(r["value"]), _as_date(r["day"])) for r in rows if r.get("value") is not None}

    out: Dict[str, Any] = {}
    if kind == "STOCK_CATALYST":
        out["wiki"] = await feature("alt_wiki_attention", ab.WIKI_DAYS)
        software = [t for t in stocks if t in NPM_PACKAGES]
        if software:
            rows = await db.query(_NPM_SQL, software, today - timedelta(days=NPM_HISTORY_DAYS)) or []
            seen = downloads([{**r, "obs_date": _as_date(r["obs_date"])} for r in rows], {t: NPM_PACKAGES[t] for t in software})
            out["npm"] = {x.key: (x.change, x.as_of) for x in seen if x.change is not None}
    if theme == "retail":
        out["retail"] = await feature("alt_retail_rel_yoy", ab.RETAIL_DAYS)
        rows = await db.query(_PUBLISHED_SQL) or []
        out["retail_published"] = _as_time(rows[0]["at"]).date() if rows and rows[0].get("at") else None
    if theme in ab.STRAITS:
        wanted = ab.STRAITS[theme]
        since = datetime.combine(today - timedelta(days=ab.STRAIT_DAYS), time(0), tzinfo=timezone.utc)
        rows = await db.query(_STRAITS_SQL, list(wanted), since) or []
        found = sorted((r for r in rows if r.get("occurred_at") and r.get("headline")), key=lambda r: wanted.index(r["id"]))
        out["straits"] = [(_as_time(r["occurred_at"]).date(), str(r["headline"])) for r in found]
    return out


async def load_earnings(db: Any, stocks: Sequence[str], today: date) -> Dict[str, Tuple[date, Optional[str]]]:
    rows = await db.query(_EARNINGS_SQL, list(stocks), today) or []
    return {r["ticker"]: (_as_date(r["report_date"]), r.get("hour")) for r in rows if r.get("report_date")}


async def load_history(db: Any, universe: Sequence[str] = ()) -> Dict[str, Dict[date, float]]:
    out: Dict[str, Dict[date, float]] = {}
    for r in await db.query(_DAILY_SQL, tickers(), HISTORY_FROM) or []:
        out.setdefault(r["ticker"], {})[_as_date(r["day"])] = float(r["close"])
    more = sorted(set(universe) - set(out))
    since = datetime.now(timezone.utc).date() - timedelta(days=UNIVERSE_FROM_DAYS)
    for i in range(0, len(more), 100):                  # a batch at a time: this service has run close to its memory limit
        for r in await db.query(_DAILY_SQL, more[i:i + 100], since) or []:
            out.setdefault(r["ticker"], {})[_as_date(r["day"])] = float(r["close"])
    return out


async def load_news(db: Any, now: datetime) -> List[ts.Headline]:
    rows = await db.query(_NEWS_SQL, now - timedelta(hours=STOCK_NEWS_HOURS), now) or []
    return [ts.Headline(r["id"], html.unescape(str(r["headline"])), str(r["source"] or ""), _as_time(r["occurred_at"]), tuple(r["named_entities"] or ()))
            for r in rows]


def _odds_for(theme: th.Theme, move: th.Move, closes: th.Closes) -> List[str]:
    """History for the theme's proxy and for its worst (or best) single member."""
    out: List[str] = []
    for ticker in dict.fromkeys([theme.proxy, move.leaders[0][0] if move.leaders else theme.proxy]):
        days = th.sessions_of(closes)
        series = closes.get(ticker, {})
        if len(days) < 2 or days[-1] not in series or days[-2] not in series:
            continue
        o = th.instrument_odds(ticker, closes, move.z if move.horizon == 1 else (2.0 if move.rel >= 0 else -2.0))
        if o:
            out.append(th.odds_sentence(ticker, o))
    return out


def market(closes: th.Closes, news: Sequence[ts.Headline], aliases: Mapping[str, str] = {}) -> Dict[str, Any]:
    """Today's unusual movers across everything priced, and the headlines that speak of each, by listed, registered and learned names. Pure."""
    funds = {t.proxy for t in th.THEMES} | {th.BENCH, "SLV", "IEF", "NOBL", "KRE", "USO"}
    moved = dc.movers(closes, sorted(set(closes) - funds))
    names = dc.company_names(aliases, moved)
    people = dc.learned_people(news, moved)
    said = dc.mentions(news, dc.speaks_of(names, people, moved))
    return {"moved": moved, "names": names, "people": people, "said": {t: said.get(t, []) for t in moved}}


def group_findings(closes: th.Closes, seen: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Groups of unusual movers that belong together and that no listed theme already says. Pure."""
    days = th.sessions_of(closes)
    out: List[Dict[str, Any]] = []
    for g in dc.groups(closes, seen["moved"], seen["said"]):
        if dc.listed_theme(g["members"]):
            continue
        news = dc.group_news(g["members"], seen["said"], seen["names"], g["sign"])
        lead = g["members"][0]
        out.append({"kind": "GROUP_MOVE", "what": f"group:{'down' if g['sign'] < 0 else 'up'}:{lead}", "session": days[-1], "group": g, "theme": "",
                    "title": dc.group_title(g, news), "sentences": [dc.group_sentence(g, seen["moved"])], "drivers": news["drivers"] if news else [],
                    "terms": news["terms"] if news else [], "moved": seen["moved"],
                    "odds": [th.odds_sentence(lead, o) for o in [th.instrument_odds(lead, closes, seen["moved"][lead]["z"])] if o]})
    return out


def stock_findings(closes: th.Closes, news: Sequence[ts.Headline], seen: Optional[Mapping[str, Any]] = None) -> List[Dict[str, Any]]:
    """Single stocks far outside their habit today that have news about them, with what each kind of news did when it first arrived. Pure."""
    seen = seen or market(closes, news)
    days = th.sessions_of(closes)
    out: List[Dict[str, Any]] = []
    # The most news first among the unusual: a thin name with one line should not take a place from the story of the day.
    for ticker, move in sorted(seen["moved"].items(), key=lambda kv: -abs(kv[1]["z"]) * (1 + min(len(seen["said"].get(kv[0], ())), 20) / 10)):
        entries = sc.timeline(ticker, seen["said"].get(ticker, ()), closes, matched=True)
        if not any(e["today"] for e in entries):
            continue
        theme = next((t for t in th.THEMES if ticker in t.members), None)
        out.append({"kind": "STOCK_CATALYST", "what": f"stock:{ticker}", "session": days[-1], "ticker": ticker, "stock": move,
                    "theme": theme.key if theme else "", "title": sc.title(ticker, move, entries),
                    "sentences": sc.sentences(ticker, move, entries, days[-1]), "drivers": sc.drivers(entries),
                    "timeline": entries,
                    "odds": [th.odds_sentence(ticker, o) for o in [th.instrument_odds(ticker, closes, move["z"])] if o]})
        if len(out) == sc.MAX_STOCKS:
            break
    return out


def findings(closes: th.Closes, news: Sequence[ts.Headline], aliases: Mapping[str, str] = {}) -> List[Dict[str, Any]]:
    """Everything worth saying about the latest session, most unusual first, the rotation (if any) ahead of the single themes, then single stocks. Pure."""
    seen = market(closes, news, aliases)
    stocks = group_findings(closes, seen) + stock_findings(closes, news, seen)
    if news:
        cutoff = max(h.at for h in news) - timedelta(hours=NEWS_HOURS)
        news = [h for h in news if h.at >= cutoff]
    moves, alerts = th.scan(closes)
    out: List[Dict[str, Any]] = []
    sides = th.rotation(moves)
    if sides:
        involved = [*sides["down"][:3], *sides["up"][:3]]
        stories = {m.theme: ts.story(th.BY_KEY[m.theme], news, m.rel) for m in involved}
        drivers: List[ts.Headline] = []
        for m in involved:
            s = stories[m.theme]
            for h in (s["drivers"][:2] if s else []):
                if h.id not in {d.id for d in drivers}:
                    drivers.append(h)
        lead = sides["down"][0] if abs(sides["down"][0].rel) >= abs(sides["up"][0].rel) else sides["up"][0]
        out.append({"kind": "THEME_ROTATION", "what": "rotation", "session": lead.session, "move": lead, "title": ts.rotation_title(sides),
                    "sentences": [ts.move_sentence(m) for m in involved], "drivers": drivers[:ts.DRIVERS_SHOWN + 2], "moves": involved,
                    "news": stories.get(lead.theme), "odds": _odds_for(th.BY_KEY[lead.theme], lead, closes)})
    for m in alerts:
        theme = th.BY_KEY[m.theme]
        s = ts.story(theme, news, m.rel)
        way = "down" if m.rel < 0 else "up"
        out.append({"kind": "THEME_MOVE", "what": f"{m.theme}:{way}", "session": m.session, "move": m, "title": ts.title_for(m, s),
                    "sentences": [ts.move_sentence(m)], "drivers": s["drivers"] if s else [], "moves": [m], "news": s,
                    "odds": _odds_for(theme, m, closes),
                    # Already said by the rotation alert: its own message only when the gap is very large.
                    "covered": bool(sides) and any(x.theme == m.theme for x in [*sides["down"][:3], *sides["up"][:3]])})
    return out + stocks


def scenario_history(found: Mapping[str, Any], write: ts.WriteUp, closes: th.Closes) -> List[str]:
    """For the stocks a scenario names: what followed days as unusual as today in their own history. Counted here, never taken from the model."""
    keys = [found.get("theme", "")] if "moves" not in found else [m.theme for m in found["moves"]]
    theme_members = list(dict.fromkeys([*(found["group"]["members"] if "group" in found else ()), *(t for k in keys if k for t in th.BY_KEY[k].members)]))
    named = ts.mentioned(" ".join(f"{s.if_this} {s.then}" for s in write.scenarios), theme_members)
    rel = found["stock"]["rel"] if "stock" in found else found["group"]["sign"] if "group" in found else found["move"].rel
    out: List[str] = []
    for ticker in named[:3]:
        o = th.instrument_odds(ticker, closes, 2.0 if rel >= 0 else -2.0)
        if o:
            out.append(th.odds_sentence(ticker, o))
    return out


def _written_lines(found: Mapping[str, Any], write: Optional[ts.WriteUp], extra_history: Sequence[str]) -> Tuple[List[str], List[str]]:
    """(the alert's text, the history lines in it): measured sentences, the write-up if any, the headlines, then counted history."""
    drivers: List[ts.Headline] = found["drivers"]
    lines = list(found["sentences"])
    if write:
        lines.append(f"Cause: {write.cause}")
        if write.chain:
            lines.append("Chain: " + " -> ".join(write.chain))
        lines += [f"What if: {s.if_this} Then: {s.then} Watch: {s.watch}" for s in write.scenarios]
    if drivers:
        lines.append(("Headlines cited: " if write else "News around it (cause not established): ") + " | ".join(d.title for d in drivers[:4]))
    else:
        lines.append("No tied headline in the last 36 hours: the cause is not established.")
    history = list(dict.fromkeys([*found["odds"], *extra_history]))
    return lines + history, history


def _stock_cluster(found: Mapping[str, Any], write: Optional[ts.WriteUp], extra_history: Sequence[str]) -> CorrelationCluster:
    ticker, move, drivers = found["ticker"], found["stock"], found["drivers"]
    lines, history = _written_lines(found, write, extra_history)
    return CorrelationCluster(
        code_version=CODE,
        rule_id="STOCK_CATALYST", rule_name="Stock Move With News", alert_tier=AlertTier.ALERT, primary_domain="tradfi",
        confidence_score=round(min(1.0, abs(move["z"]) / 5.0), 3),                    # how unusual the day is, not a chance of anything
        summary_headline=(write.headline if write else found["title"])[:200], supporting_headlines=[d.title for d in drivers[:5]],
        trigger_event_id=drivers[0].id if drivers else f"stock:{ticker}:{found['session']}",
        supporting_event_ids=[d.id for d in drivers[1:]],
        primary_entity_id=ticker, primary_entity_name=ticker, entity_ids=[ticker], entity_names=[ticker],
        description="\n".join(lines), tags=["stock_catalyst", f"ticker:{ticker}", "down" if move["rel"] < 0 else "up",
                                            *(f"news:{e['kind']}" for e in found["timeline"] if e["today"])],
        metrics_summary={
            "session": str(found["session"]), "return": round(move["own"], 5), "relative": round(move["rel"], 5), "z": round(move["z"], 2),
            "timeline": [{"kind": e["kind"], "headlines": e["headlines"], "today": e["today"], "first_at": e["first_at"].isoformat(),
                          "first_session": str(e["first_session"]), "move_then": round(e["move_then"][0], 5) if e["move_then"] else None}
                         for e in found["timeline"]],
            "history": history, "write_up": write.model_dump() if write else None,
        },
    )


def _group_cluster(found: Mapping[str, Any], write: Optional[ts.WriteUp], extra_history: Sequence[str]) -> CorrelationCluster:
    g, drivers, moved = found["group"], found["drivers"], found["moved"]
    members = list(g["members"])
    lines, history = _written_lines(found, write, extra_history)
    proposed = found["kind"] == "MODEL_LINK"
    return CorrelationCluster(
        code_version=CODE,
        rule_id=found["kind"], rule_name="Model-Proposed Link" if proposed else "Discovered Group Move",
        alert_tier=AlertTier.ALERT if drivers and found.get("confirmed", True) else AlertTier.WATCH, primary_domain="tradfi",
        confidence_score=round(min(1.0, sum(abs(moved[t]["z"]) for t in members) / len(members) / 5.0), 3),   # how unusual, not a chance
        summary_headline=(write.headline if write else found["title"])[:200], supporting_headlines=[d.title for d in drivers[:5]],
        trigger_event_id=drivers[0].id if drivers else str(uuid.uuid4()), supporting_event_ids=[d.id for d in drivers[1:]],
        primary_entity_id=members[0], primary_entity_name=members[0], entity_ids=members, entity_names=members,
        description="\n".join(lines),
        tags=["model_link" if proposed else "discovered_group", "down" if g["sign"] < 0 else "up", *(f"ticker:{t}" for t in members[:8])],
        metrics_summary={"session": str(found["session"]), "members": {t: round(moved[t]["rel"], 5) for t in members},
                         "mean_relative": round(g["mean_rel"], 5), "news_terms": found.get("terms", []), "history": history,
                         "write_up": write.model_dump() if write else None},
    )


def cluster(found: Mapping[str, Any], write: Optional[ts.WriteUp], extra_history: Sequence[str] = ()) -> CorrelationCluster:
    if found["kind"] == "STOCK_CATALYST":
        return _stock_cluster(found, write, extra_history)
    if found["kind"] in ("GROUP_MOVE", "MODEL_LINK"):
        return _group_cluster(found, write, extra_history)
    move: th.Move = found["move"]
    theme = th.BY_KEY[move.theme]
    drivers: List[ts.Headline] = found["drivers"]
    members = list(dict.fromkeys(t for m in found["moves"] for t, _ in m.leaders))
    lines, history = _written_lines(found, write, extra_history)
    name = "Theme Rotation" if found["kind"] == "THEME_ROTATION" else f"Theme Move: {theme.name}"
    triggers = [d.id for d in drivers]
    return CorrelationCluster(
        code_version=CODE,
        rule_id=found["kind"], rule_name=name,
        alert_tier=AlertTier.ALERT if drivers and not (found.get("covered") and abs(move.rel) < th.BIG_DAY_REL) else AlertTier.WATCH,
        primary_domain="tradfi",
        confidence_score=round(max(0.0, min(1.0, move.breadth)), 3),          # the share of the basket that moved that way
        summary_headline=(write.headline if write else found["title"])[:200],
        supporting_headlines=[d.title for d in drivers[:5]],
        trigger_event_id=triggers[0] if triggers else str(uuid.uuid4()),
        supporting_event_ids=triggers[1:],
        primary_entity_id=theme.proxy, primary_entity_name=theme.name,
        entity_ids=members, entity_names=members,
        description="\n".join(lines),
        tags=["theme", f"theme:{move.theme}", "down" if move.rel < 0 else "up", *(f"ticker:{t}" for t in members[:6])],
        metrics_summary={
            "session": str(found["session"]), "horizon_sessions": move.horizon, "relative": round(move.rel, 5), "own": round(move.own, 5),
            "bench": round(move.bench, 5), "z": round(move.z, 2), "breadth": round(move.breadth, 2),
            "moves": [{"theme": m.theme, "relative": round(m.rel, 5), "z": round(m.z, 2), "horizon": m.horizon} for m in found["moves"]],
            "news_headlines": (found["news"] or {}).get("headlines", 0), "news_terms": (found["news"] or {}).get("terms", []),
            "history": history,
            "write_up": write.model_dump() if write else None,
        },
    )


def _link_finding(link: tl.Link, cited: List[ts.Headline], moved: Mapping[str, Mapping[str, float]], closes: th.Closes, day: date) -> Dict[str, Any]:
    members = sorted(link.members, key=lambda t: -abs(moved[t]["z"]))
    mean = sum(moved[t]["rel"] for t in members) / len(members)
    write = ts.WriteUp(headline=link.headline, cause=link.cause, chain=link.chain[:5], scenarios=link.scenarios, cites=link.cites)
    each = ", ".join(f"{t} {ts.pct(moved[t]['own'])}" for t in members)
    found = {"kind": "MODEL_LINK", "what": "link:" + "-".join(sorted(members)[:5]), "session": day, "theme": "",
             "group": {"sign": 1.0 if mean >= 0 else -1.0, "members": members, "mean_rel": mean}, "moved": moved, "title": link.headline,
             "confirmed": link.confirmed,
             "sentences": [f"Linked by the model from the headlines (the moves are measured, the link is its reading): {each}."
                           + ("" if link.confirmed else " Possible link only: no basket, headline or price history ties them yet.")],
             "drivers": cited, "write": write,
             "odds": [th.odds_sentence(members[0], o) for o in [th.instrument_odds(members[0], closes, moved[members[0]]["z"])] if o]}
    return found


def ripple_cites(entries: Sequence[Any], session: str, stocks: Sequence[str], now: datetime) -> Tuple[List[Dict[str, Any]], int]:
    """(news-first alerts that came before this one about its stocks, how many entries could not be read). An entry counts when its day is this
    session, it was made before now, and its linked, second-order or named-today tickers meet ours. Its quoted headlines are not read. Pure."""
    mine = {str(t).upper() for t in stocks}
    found: Dict[str, Dict[str, Any]] = {}
    unreadable = 0
    for raw in entries:
        try:
            e = json.loads(raw.decode() if isinstance(raw, bytes) else raw)
            if str(e["day"]) != session or _as_time(e["made_at"]) > now:
                continue
            named = {str(x["ticker"]).upper() for part in ("links", "second", "tied_today") for x in e.get(part) or []}
            anchor = str(e["anchor"])
            shared = sorted(mine & (named | {anchor.upper()}))
            if shared:
                made = _as_time(e["made_at"])
                if anchor not in found or made < found[anchor]["made_at"]:                  # the earliest word on that subject
                    found[anchor] = {"anchor": anchor, "tone": int(e.get("tone") or 0), "made_at": made, "shared": shared}
        except (ValueError, KeyError, TypeError, AttributeError):
            unreadable += 1
    return sorted(found.values(), key=lambda f: (-len(f["shared"]), f["made_at"]))[:RIPPLE_CITED], unreadable


class ThemeWatch:
    def __init__(self, db: Any, redis: Any, publish: Publish):
        self.db = db
        self.raw = getattr(redis, "raw", redis)
        self.redis = redis
        self.publish = publish
        self._history: Tuple[Optional[date], Dict[str, Dict[date, float]]] = (None, {})
        self._aliases: Dict[str, str] = {}
        self._context: Optional[Dict[str, Any]] = None
        self._failed: Dict[str, int] = {}             # by sent key: how often saying a finding raised

    async def run(self) -> None:
        await asyncio.sleep(120)
        while True:
            try:
                now = datetime.now(timezone.utc)
                if trading_now(now):
                    summary = await self.run_once(now)
                    if summary["published"]:
                        logger.info("Theme watch: %s", summary)
                else:
                    await self.refresh(now)                 # nothing is said outside the day, but alerts still get their context
                await self.follow_up(now)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                swallowed("correlation.theme_watch.pass", e, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def refresh(self, now: datetime) -> Tuple[Dict[str, Dict[date, float]], List[ts.Headline]]:
        """Today's prices and news, and the snapshot alerts are annotated from."""
        day = now.astimezone(NY).date()
        careful = switches.set_on(switches.MARKET_WATCH_FIXES)
        # Bars that arrive late (the host was off after the close) are read again on each pass until the last session is there.
        if self._history[0] != day:
            self._failed = {}
        if self._history[0] != day or (careful and self._gap_before(day)):
            self._history = (day, await load_history(self.db, await load_universe(self.db)))
            self._aliases = await load_aliases(self.raw)
        closes = await load_closes(self.db, self._history[1], now, await self._splitting(day) if careful else ())
        news = await load_news(self.db, now)
        if closes.get(th.BENCH):
            seen = await asyncio.to_thread(market, closes, news, self._aliases)
            self._context = await asyncio.to_thread(ac.snapshot, closes, news, seen, self._aliases)
            await self._share_context()
        return closes, news

    def _gap_before(self, day: date) -> bool:
        """True when the closes held stop short of the session before `day`: a move "today" would span two sessions."""
        return previous_session(day) not in self._history[1].get(th.BENCH, {})

    async def _splitting(self, day: date) -> Set[str]:
        try:
            return await splitting_on(self.raw, day)
        except Exception as e:
            swallowed("correlation.theme_watch.splits", e, logger)
            return set()

    async def _share_context(self) -> None:
        """Stores each stock's context for the alerts other services write (EventStore.save_correlation joins it)."""
        try:
            rows = await self.db.query(_SUBJECTS_SQL, datetime.now(timezone.utc) - timedelta(days=SUBJECT_DAYS)) or []
            packed = await asyncio.to_thread(ac.pack, self._context, [r["t"] for r in rows if r.get("t")])
            if packed:
                if hasattr(self.raw, "rename"):
                    tmp_key = f"{ac.CONTEXT_KEY}:tmp:{uuid.uuid4().hex[:8]}"
                    await self.raw.hset(tmp_key, mapping=packed)
                    await self.raw.expire(tmp_key, ac.CONTEXT_TTL_SEC)
                    await self.raw.rename(tmp_key, ac.CONTEXT_KEY)
                else:
                    await self.raw.delete(ac.CONTEXT_KEY)
                    await self.raw.hset(ac.CONTEXT_KEY, mapping=packed)
                    await self.raw.expire(ac.CONTEXT_KEY, ac.CONTEXT_TTL_SEC)
        except Exception as e:
            swallowed("correlation.theme_watch.share_context", e, logger)

    async def beside(self, found: Mapping[str, Any], closes: th.Closes, now: datetime) -> Tuple[List[str], List[str]]:
        """(lines the write-up may read: the picture across assets and what is on the calendar; lines it may not: market prices and
        alternative-data background). Each part fails alone and is counted."""
        today = now.astimezone(NY).date()
        alert = cluster(found, None)
        theme = found["move"].theme if "move" in found else ""
        stocks = ac.tickers_of([alert.primary_entity_id, *alert.entity_ids])
        known: List[str] = []
        apart: List[str] = []
        if theme:
            picture = th.across(closes)
            known += [picture] if picture else []
        try:
            known += ce.lines(stocks, await load_earnings(self.db, stocks, today), today)
            if ce.next_decision(today) is None:
                dropped("correlation.theme_watch.calendar_ran_out", "the listed rate-decision days are all past", logger)
        except Exception as e:
            swallowed("correlation.theme_watch.calendar", e, logger)
        try:
            apart += ab.lines(found["kind"], theme, stocks, await load_background(self.db, found["kind"], stocks, theme, today), today)
        except Exception as e:
            swallowed("correlation.theme_watch.background", e, logger)
        try:
            names = dc.company_names(self._aliases, stocks[:4])
            terms = [*(th.BY_KEY[theme].keywords if theme else ()), *(n for t in stocks[:4] for n in names.get(t, ())),
                     *(ts.COMPANY_NAMES[t] for t in stocks[:4] if t in ts.COMPANY_NAMES)]
            apart += mo.lines(mo.matching(await load_markets(self.db, now), terms))
        except Exception as e:
            swallowed("correlation.theme_watch.markets", e, logger)
        return known, apart

    async def follow_up(self, now: datetime) -> int:
        """Once per stored session: what theme alerts did 1 and 5 sessions on, written onto each and said once in a digest. No model."""
        try:
            closes = self._history[1]
            days = th.sessions_of(closes)
            if not days or not await self.raw.set(FOLLOW_KEY.format(session=days[-1]), "1", nx=True, ex=7 * 86400):
                return 0
            lines: List[str] = []
            for r in await self.db.query(_FOLLOW_SQL, list(tf.RULES), now - timedelta(days=FOLLOW_DAYS)) or []:
                metrics = json.loads(r["metrics"] or "{}")
                for h in tf.HORIZONS:
                    if str(h) in (metrics.get("followup") or {}):
                        continue
                    got = await asyncio.to_thread(tf.after, r["rule_id"], r["primary_entity_id"], metrics, closes, h)
                    if got is None:
                        continue
                    await self.db.execute(_FOLLOWED_SQL, r["id"], {str(h): got})
                    lines.append(tf.line(str(r["summary_headline"] or r["rule_id"]), got))
            if not lines:
                return 0
            note = CorrelationCluster(
                code_version=CODE,
                rule_id="THEME_FOLLOWUP", rule_name="Theme Alert Follow-up", alert_tier=AlertTier.ALERT, primary_domain="tradfi",
                confidence_score=0.0, summary_headline=f"What happened after earlier theme alerts, to {days[-1]}", trigger_event_id=str(uuid.uuid4()),
                supporting_event_ids=[], entity_ids=[], entity_names=[], description=tf.digest(lines), tags=["theme_followup"],
                metrics_summary={"session": str(days[-1]), "lines": len(lines)},
            )
            if not await self.publish(note):
                dropped("correlation.theme_watch.followup_unsent", "kept on each alert, the digest was not stored", logger)
            return len(lines)
        except Exception as e:
            swallowed("correlation.theme_watch.follow_up", e, logger)
            return 0

    def annotate(self, c: CorrelationCluster) -> None:
        """Joins linked context onto an alert in place. Adds only: rule, tier, confidence and subject are untouched, so grading is unchanged. A
        theme-watch alert already carries its own. A failure is counted and the alert goes out as it was."""
        if self._context is None or c.alert_tier == AlertTier.WATCH or str(c.rule_id).startswith(ac.OWN_CONTEXT):
            return
        try:
            more = ac.context_for([c.primary_entity_id, *c.entity_ids], self._context)
            if more is None:
                return
            ac.join(c, more)
        except Exception as e:
            swallowed("correlation.theme_watch.annotate", e, logger, detail=str(c.rule_id))

    async def cite_ripples(self, c: CorrelationCluster, session: str, now: datetime) -> None:
        """Says when the news-first side saw it earlier. Adds a line and a tag; tier and confidence are untouched. No list yet is the normal state."""
        try:
            entries = await self.raw.lrange(RIPPLE_KEY, 0, RIPPLE_READ - 1) or []
        except Exception as e:
            swallowed("correlation.theme_watch.ripple_read", e, logger)
            return
        cited, unreadable = ripple_cites(entries, session, c.entity_ids, now)
        if unreadable:
            dropped("correlation.theme_watch.ripple_unreadable", "news-first entries that could not be read", logger, detail=str(unreadable))
        if not cited:
            return
        lines = [f"Seen earlier from the news: {f['anchor']} ({'bad' if f['tone'] < 0 else 'good' if f['tone'] > 0 else 'mixed'} news) at "
                 f"{f['made_at']:%H:%M} UTC, linked to {', '.join(f['shared'][:5])}." for f in cited]
        c.description = "\n".join([c.description, *lines])
        c.tags = list(dict.fromkeys([*c.tags, *(f"ripple:{f['anchor']}" for f in cited)]))
        c.metrics_summary = {**c.metrics_summary, "ripple": [{**f, "made_at": f["made_at"].isoformat()} for f in cited]}

    async def run_once(self, now: datetime) -> Dict[str, int]:
        out = {"found": 0, "published": 0, "repeats": 0, "written": 0}
        day = now.astimezone(NY).date()
        closes, news = await self.refresh(now)
        if day not in closes.get(th.BENCH, {}):
            dropped("correlation.theme_watch.no_price_today", "no S&P 500 price for today yet; nothing judged", logger)
            return out
        if switches.set_on(switches.MARKET_WATCH_FIXES) and self._gap_before(day):
            dropped("correlation.theme_watch.no_previous_session", "the last session's closes are not stored yet; nothing judged", logger)
            return out
        todo = await asyncio.to_thread(findings, closes, news, self._aliases)       # hundreds of stocks and thousands of headlines: off the loop
        todo += await self.model_links(closes, news, day)
        out["found"] = len(todo)
        for f in todo:
            key = SENT_KEY.format(session=f["session"], what=f["what"])
            if not await self.raw.set(key, "1", nx=True, ex=3 * 86400):
                out["repeats"] += 1
                continue
            try:
                said, written = await self._say(f, closes, now)
            except Exception as e:                               # one finding's fault: the rest are still said, and it is tried again next pass
                swallowed("correlation.theme_watch.say", e, logger, detail=str(f["what"]))
                self._failed[key] = self._failed.get(key, 0) + 1
                if self._failed[key] >= SAY_TRIES:
                    dropped("correlation.theme_watch.say_parked", "a finding failed its tries and is left for this session", logger, detail=str(f["what"]))
                    continue
                said, written = "unsaved", False
            out["written"] += 1 if written else 0
            if said == "sent":
                out["published"] += 1
            elif said == "unsaved":
                await self.raw.delete(key)                       # not stored, so not said: the next pass tries again
        return out

    async def _say(self, f: Mapping[str, Any], closes: th.Closes, now: datetime) -> Tuple[str, bool]:
        """("sent", "stored" when only the sending failed, or "unsaved"; whether it was written up) for one finding."""
        known, apart = await self.beside(f, closes, now)
        f = {**f, "sentences": [*f["sentences"], *known]}
        write = f.get("write")                              # a model-proposed link arrives with its words
        if write is None and cluster(f, None).alert_tier != AlertTier.WATCH:                            # a call only for what will be sent
            write = await self.write_up(f)
        alert = cluster(f, write, scenario_history(f, write, closes) if write else ())
        if apart:
            alert.description = "\n".join([alert.description, *apart])
            alert.metrics_summary = {**alert.metrics_summary, "beside": apart}
        if f["kind"] in RIPPLE_KINDS:
            await self.cite_ripples(alert, str(f["session"]), now)
        try:
            return "sent" if await self.publish(alert) else "unsaved", write is not None
        except Exception as e:                    # raised after the row was stored (a failed store returns False): saying it again would store it twice
            swallowed("correlation.theme_watch.send", e, logger, detail=str(f["what"]))
            return "stored", write is not None

    async def model_links(self, closes: th.Closes, news: Sequence[ts.Headline], day: date) -> List[Dict[str, Any]]:
        """One call asking which unusual movers share a cause. Trigger: four or more movers with news, and the set changed since the last look;
        at most one per LINK_EVERY_SEC, inside the day's cap. Consumer: the alerts it yields, each checked first (shared/utils/theme_links.py)."""
        try:
            seen = await asyncio.to_thread(market, closes, news, self._aliases)
            names, offered = tl.offer(seen["moved"], seen["said"])
            if len(names) < 4 or not offered:
                return []
            mark = ",".join(sorted(names[:12]))
            key = LINK_KEY.format(session=day)
            last = await self.raw.get(key)
            if last is not None:
                dropped("correlation.theme_watch.links_not_due", "asked within the last two hours", logger)
                return []
            model = await self._admitted()
            if model is None:
                return []
            await self.raw.set(key, mark, ex=LINK_EVERY_SEC)              # set before the call: an overload is not asked again at once
            answer = await self._ask(model, tl.prompt(seen["moved"], names, offered, seen["names"]), tl.SYSTEM, tl.LinkSet, 2600)
            if answer is None:
                dropped("correlation.theme_watch.model_no_answer", "no usable answer", logger, variant="links")
                return []
            good, refused = tl.checked(answer, names, offered, seen["said"], lambda a, b: dc.related(closes, seen["said"], a, b))
            for why in refused:
                dropped("correlation.theme_watch.model_rejected", f"model link refused: {why}", logger, variant="links")
            return [_link_finding(link, cited, seen["moved"], closes, day) for link, cited in good]
        except Exception as e:
            swallowed("correlation.theme_watch.model_links", e, logger)
            return []

    async def _admitted(self) -> Optional[str]:
        model = os.getenv(MODEL_ENV, DEFAULT_MODEL)
        if not hosted_llm.is_hosted(model):
            dropped("correlation.theme_watch.model_not_hosted", f"{model} is not a hosted model", logger)
            return None
        if not await hosted_llm.has_capacity(self.raw, model, tokens=2500, reserve=QUOTA_LEFT_FOR_OTHERS):
            dropped("correlation.theme_watch.no_spare_quota", "left for the other writers", logger)
            return None
        key = CALLS_KEY.format(day=datetime.now(timezone.utc).date().isoformat())
        used = int(await self.raw.incr(key))
        await self.raw.expire(key, 2 * 86400)
        if used > int(os.getenv(CAP_ENV, str(DEFAULT_CAP))):
            dropped("correlation.theme_watch.model_daily_cap", "today's write-ups are used up", logger)
            return None
        return model

    async def write_up(self, found: Mapping[str, Any]) -> Optional[ts.WriteUp]:
        try:
            model = await self._admitted()
            if model is None:
                return None
            answer = await self._ask(model, ts.prompt(found["sentences"], found["drivers"]))
            if answer is None:
                dropped("correlation.theme_watch.model_no_answer", "no usable answer", logger)
                return None
            write, why = ts.checked(answer, found["drivers"])
            if write is None:
                dropped("correlation.theme_watch.model_rejected", f"model write-up refused: {why}", logger)
            return write
        except Exception as e:                                    # an overload or a bad reply: the measured alert goes out without it
            swallowed("correlation.theme_watch.write_up", e, logger)
            return None

    async def _ask(self, model: str, user: str, system: str = ts.SYSTEM, schema: Any = ts.WriteUp, tokens: int = 1400) -> Any:
        from shared.utils.ollama import OllamaClient

        async with aiohttp.ClientSession() as session:
            client = OllamaClient(session, model=model, redis_client=self.redis, service_name="theme_watch")
            if client.is_circuit_open(model):                     # that path would pick a local stand-in
                raise RuntimeError(f"the circuit for {model} is open")
            return await client.infer(system, user, schema, temperature=0.5, max_retries=1, model=model, num_predict=tokens)


__all__ = ["ThemeWatch", "cluster", "findings", "group_findings", "load_aliases", "load_background", "load_closes", "load_earnings", "load_history", "load_markets", "load_news", "load_universe",
           "market", "ripple_cites", "scenario_history", "tickers", "trading_now"]
