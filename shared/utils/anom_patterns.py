"""Pure helpers for the anomaly-score patterns (shared/patterns/anom_*.py, 5 Dec 2026). No I/O.

Shared rules: a stock's move is its return minus the S&P 500's, set against the median of its own last 60 such moves (the follow-up base's
measure). Absence of news is only believed when the news feed itself was delivering: an empty feed never reads as "no cause".
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple
from zoneinfo import ZoneInfo

from shared.utils import pattern_followup as pf
from shared.utils import themes as th
from shared.utils.auto_trade import INDEX_FUNDS
from shared.utils.equities import asset_class

NY = ZoneInfo("America/New_York")
MIN_NEWS_ROWS = 200              # symbol-hours of news in a window below which the feed is treated as absent
CAUSE_KINDS = ("filing", "insider_trade", "earnings_surprise", "earnings_reaction")

# The stock news table alone misses much: on 5 Dec it held nothing on AMD after 2 Dec while a "Why AMD is down" headline sat in events. So both
# are read. A tag or primary entity that only looks like a ticker makes a cause more likely to be found, which is the safe way to be wrong.
NEWS_SQL = """
    SELECT t, min(at) AS at, count(*) AS n FROM (
        SELECT upper(s.sym) AS t, n.created_at AS at
        FROM stock_news n CROSS JOIN LATERAL unnest(n.symbols) AS s(sym)
        WHERE n.created_at > $1 AND cardinality(n.symbols) <= 3
        UNION ALL
        SELECT upper(k.sym) AS t, e.occurred_at AS at
        FROM events e CROSS JOIN LATERAL (
            SELECT DISTINCT x AS sym FROM unnest(array_append(e.tags, lower(e.primary_entity_id))) AS x WHERE x ~ '^[a-z]{1,5}$') AS k
        WHERE e.occurred_at > $1 AND e.created_at > $1 AND e.type = 'headline'
    ) q GROUP BY t, date_trunc('hour', at)
"""
EVENTS_SQL = """
    SELECT upper(coalesce(nullif(financial_data->>'ticker', ''), nullif(filing_data->>'ticker', ''), primary_entity_id)) AS t,
           type AS kind, occurred_at AS at, event_id::text AS id, financial_data->>'earnings_report_date' AS report_date
    FROM events
    WHERE occurred_at > $1 AND created_at > $1
      AND type IN ('filing', 'insider_trade', 'earnings_report', 'earnings_surprise', 'earnings_reaction')
"""


MIN_PRICE = 5.0                  # the close before the session: under it a "move" is mostly the tick


def is_company(ticker: str) -> bool:
    """A company's share: not an index, fund, future or coin."""
    return asset_class(ticker) == "equity" and ticker not in INDEX_FUNDS


# Liquidity and volume read here rather than from the runner's closes, which also hold every stock any alert is waiting on.
LIQUID_SQL = """
    WITH last AS (SELECT max(day) AS d FROM daily_bars WHERE ticker = 'SPY' AND day >= ($1::timestamptz)::date)
    SELECT upper(b.ticker) AS t, l.d AS day,
           max(b.close * b.volume) FILTER (WHERE b.day = l.d) AS usd,
           max(b.volume) FILTER (WHERE b.day = l.d) AS volume,
           avg(b.volume) FILTER (WHERE b.day < l.d) AS usual,
           count(*) FILTER (WHERE b.day < l.d) AS sessions
    FROM daily_bars b CROSS JOIN last l
    WHERE b.day >= ($1::timestamptz)::date AND b.day <= l.d
    GROUP BY 1, 2
    HAVING max(b.close * b.volume) FILTER (WHERE b.day = l.d) > 50000000
"""
MIN_DOLLAR_VOLUME = 5e7
MIN_PRIOR_SESSIONS = 15


def volume_ratios(rows: Iterable[Mapping[str, Any]], session: date) -> Dict[str, float]:
    """ticker -> that session's volume over its mean of the sessions before, for names that traded over $50M in it. Rows of another
    session, or with too few sessions behind them, are left out."""
    out: Dict[str, float] = {}
    for r in rows:
        if str(r.get("day"))[:10] != session.isoformat() or int(r.get("sessions") or 0) < MIN_PRIOR_SESSIONS:
            continue
        usd, vol, usual = float(r.get("usd") or 0.0), float(r.get("volume") or 0.0), float(r.get("usual") or 0.0)
        if usd > MIN_DOLLAR_VOLUME and usual > 0:
            out[str(r["t"])] = vol / usual
    return out


def week_is_done(session: date, now: datetime) -> bool:
    """Whether `session` is the last of its week: a Friday, or the calendar has since moved into a later week (a Friday holiday)."""
    return session.weekday() == 4 or now.astimezone(NY).date().isocalendar()[:2] > session.isocalendar()[:2]


def is_company_share(ticker: str, kinds: Mapping[str, str]) -> bool:
    """A company's shares on the broker's asset list. An unknown or missing kind is not a stock. The name rule behind the list misses
    some closed-end funds (BST reads "stock")."""
    return is_company(ticker) and kinds.get(ticker) == "stock"


def share_larger(closes: th.Closes, day: date, sessions: int, min_names: int = 100) -> Optional[Tuple[float, int]]:
    """(share, names): how many of the stored stocks moved more than their own usual over the same sessions. The base an alert's own
    result has to beat; single days have run from 42% to 78%, so half is not it."""
    hits = [got["larger"] for s in closes if s != th.BENCH for got in [pf.size_after(s, day, sessions, closes)] if got is not None]
    return (sum(hits) / len(hits), len(hits)) if len(hits) >= min_names else None


def when(x: Any) -> datetime:
    at = x if isinstance(x, datetime) else datetime.fromisoformat(str(x).replace("Z", "+00:00"))
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def session_close(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, 16, 0, tzinfo=NY)


def by_ticker(rows: Iterable[Mapping[str, Any]]) -> Dict[str, List[Tuple[datetime, str, str]]]:
    """ticker -> [(time, kind, id)]; a news row has no kind column and is 'news'."""
    out: Dict[str, List[Tuple[datetime, str, str]]] = {}
    for r in rows:
        if r.get("t"):
            out.setdefault(str(r["t"]), []).append((when(r["at"]), str(r.get("kind") or "news"), str(r.get("id") or "")))
    return out


def report_due(events: Sequence[Mapping[str, Any]], day: date, within: int = 4) -> Set[str]:
    """Tickers with a stored report date on `day` or in the `within` calendar days after (covers a weekend)."""
    due: Set[str] = set()
    for r in events:
        if r.get("kind") != "earnings_report" or not r.get("report_date"):
            continue
        try:
            rd = date.fromisoformat(str(r["report_date"])[:10])
        except ValueError:
            continue
        if day <= rd <= day + timedelta(days=within):
            due.add(str(r["t"]))
    return due


def between(items: Sequence[Tuple[datetime, str, str]], lo: datetime, hi: datetime) -> List[Tuple[datetime, str, str]]:
    return [i for i in items if lo < i[0] <= hi]


def relative_move(stock: str, closes: th.Closes, day: Optional[date] = None) -> Optional[Dict[str, float]]:
    """{relative, usual, ratio} of the session ending on `day` (default the last stored one), or None without enough history."""
    days = th.sessions_of(closes)
    if len(days) < 2:
        return None
    end = len(days) - 1 if day is None else pf.start_index(days, day)
    if end is None or end < 1:
        return None
    got = pf.size_after(stock, days[end - 1], 1, closes)
    return None if got is None else {"relative": got["relative"], "usual": got["usual"], "ratio": got["ratio"]}


def news_is_arriving(news: Sequence[Mapping[str, Any]], lo: datetime, hi: datetime) -> bool:
    return sum(1 for r in news if lo < when(r["at"]) <= hi) >= MIN_NEWS_ROWS


# ---- feeds ---------------------------------------------------------------------------------------------------------------------------

FEED_MIN_USUAL = 150             # events a day before a feed's count is judged
HOST_GAP_SHARE = 0.5             # the whole platform under half its usual: the host was off or collectors were down, not one feed


def feed_changes(rows: Sequence[Mapping[str, Any]], day: date) -> List[Dict[str, Any]]:
    """rows = (type, source, day, n, high) per UTC day. Feeds whose count, or share scored 0.8 or more, on `day` is at least double or
    at most half its median over earlier days of the same kind (weekday or weekend). Empty when the whole platform was thin that day."""
    table: Dict[Tuple[str, str], Dict[date, Tuple[int, int]]] = {}
    totals: Dict[date, int] = {}
    for r in rows:
        d = r["day"] if isinstance(r["day"], date) and not isinstance(r["day"], datetime) else when(r["day"]).date()
        table.setdefault((str(r["type"]), str(r["source"])), {})[d] = (int(r["n"]), int(r["high"]))
        totals[d] = totals.get(d, 0) + int(r["n"])
    same = [d for d in totals if d < day and (d.weekday() >= 5) == (day.weekday() >= 5)]
    if len(same) < 3 or totals.get(day, 0) < HOST_GAP_SHARE * median(totals[d] for d in same):
        return []
    out: List[Dict[str, Any]] = []
    for (typ, src), days in table.items():
        n, high = days.get(day, (0, 0))
        usual = median(days.get(d, (0, 0))[0] for d in same)
        if usual < FEED_MIN_USUAL:
            continue
        shares = [days[d][1] / days[d][0] for d in same if days.get(d, (0, 0))[0] > 0]
        usual_share = median(shares) if shares else 0.0
        share = high / n if n else 0.0
        what = []
        if n >= 2 * usual:
            what.append(("count_up", f"{n:,} events against a usual {usual:,.0f}"))
        elif n <= usual / 2:
            what.append(("count_down", f"{n:,} events against a usual {usual:,.0f}"))
        if n >= FEED_MIN_USUAL and abs(share - usual_share) >= 0.05 and (share >= 2 * usual_share or share <= usual_share / 2):
            what.append(("high_up" if share > usual_share else "high_down", f"{share:.0%} scored 0.8 or more against a usual {usual_share:.0%}"))
        if what:
            out.append({"type": typ, "source": src, "n": n, "usual": float(usual), "share": round(share, 4), "usual_share": round(usual_share, 4),
                        "kinds": [k for k, _ in what], "words": [w for _, w in what]})
    return sorted(out, key=lambda e: -e["usual"])


# ---- stated big-move chances ---------------------------------------------------------------------------------------------------------

BIG_MOVE = 2.0                   # the producer calibration's definition: next session at least twice the usual absolute move
USUAL_SESSIONS = 20


def big_next_session(stock: str, day: date, closes: th.Closes) -> Optional[bool]:
    """Whether the session after the last one on or before `day` moved at least BIG_MOVE times the mean absolute move of the 20 sessions
    before. None until that session has closed or with too little history."""
    days = th.sessions_of(closes)
    series = closes.get(stock)
    i = pf.start_index(days, day)
    if series is None or i is None or i + 1 >= len(days) or i < USUAL_SESSIONS + 1:
        return None
    def move(j: int) -> Optional[float]:
        a, b = series.get(days[j - 1]), series.get(days[j])
        return abs(b / a - 1.0) if a and b else None
    past = [m for j in range(i - USUAL_SESSIONS, i) for m in [move(j)] if m is not None]
    nxt = move(i + 1)
    if nxt is None or len(past) < USUAL_SESSIONS // 2:
        return None
    usual = sum(past) / len(past)
    return nxt >= BIG_MOVE * usual if usual > 0 else None


def chance_gaps(rows: Sequence[Mapping[str, Any]], closes: th.Closes, min_n: int = 200) -> List[Dict[str, Any]]:
    """rows = (type, source, t, day, p). Per producer: mean stated chance against the share of stock-days that did move big, with the
    same share for every stored stock on the same days beside it."""
    by: Dict[Tuple[str, str], List[Tuple[date, float, bool]]] = {}
    for r in rows:
        d = r["day"] if isinstance(r["day"], date) and not isinstance(r["day"], datetime) else date.fromisoformat(str(r["day"])[:10])
        hit = big_next_session(str(r["t"]), d, closes)
        if hit is not None and r["p"] is not None:
            by.setdefault((str(r["type"]), str(r["source"])), []).append((d, float(r["p"]), hit))
    control: Dict[date, Optional[float]] = {}
    out: List[Dict[str, Any]] = []
    for (typ, src), items in by.items():
        if len(items) < min_n:
            continue
        for d in {i[0] for i in items} - set(control):
            hits = [h for s in closes if s != th.BENCH for h in [big_next_session(s, d, closes)] if h is not None]
            control[d] = sum(hits) / len(hits) if hits else None
        ctl = [control[i[0]] for i in items if control[i[0]] is not None]
        out.append({"type": typ, "source": src, "n": len(items), "days": len({i[0] for i in items}),
                    "stated": round(sum(i[1] for i in items) / len(items), 4), "happened": round(sum(i[2] for i in items) / len(items), 4),
                    "any_stock": round(sum(ctl) / len(ctl), 4) if ctl else None})
    return out
