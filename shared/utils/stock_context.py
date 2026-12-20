"""
shared/utils/stock_context.py

The wider stock card's market-side blocks (17 December 2026, reports/Wider stock card - 17 Dec.md), from data Sentinel already
stores: who is short and what it costs to borrow, who owns it, what insiders did, the earnings record, the options market, and
how much attention it gets. Each block says what date its data is from, because the sources update at different speeds (short
interest twice a month, 13F a quarter, the rest daily).

Description, not a signal: nothing here is scored or traded. Pure: rows in, a block out; numbers_job does the reading. A block
with no data is None, never zeros.
"""
from __future__ import annotations

from datetime import date
from statistics import mean, median
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

Row = Mapping[str, Any]
Block = Optional[Dict[str, Any]]

BORROW_CAP = 10_000_000                  # the borrow feed reports "10 million or more" as 10,000,001
SHORT_VOLUME_RECENT, SHORT_VOLUME_BASE = 5, 60
FTD_DAYS = 30
EARNINGS_KEPT = 8
IV_HISTORY_MIN = 120                     # sessions of implied volatility before a one-year percentile is shown
IV_FRESH_DAYS = 5
PUT_CALL_DAYS = 20
ATTENTION_RECENT, ATTENTION_BASE = 7, 90
RETAIL_BASE = 30
RETAIL_SOURCES = ("adanos_reddit", "adanos_x", "apewisdom_all")


def _f(x: Any) -> Optional[float]:
    try:
        return None if x is None else float(x)
    except (TypeError, ValueError):
        return None


def _round(x: Any, nd: int = 2) -> Optional[float]:
    v = _f(x)
    return None if v is None else round(v, nd)


def _iso(d: Any) -> Optional[str]:
    return d.isoformat() if isinstance(d, date) else (str(d) if d else None)


def _pct(x: Optional[float], nd: int = 1) -> Optional[float]:
    return None if x is None else round(100.0 * x, nd)


def _upto(rows: Sequence[Row], key: str, today: date) -> List[Row]:
    """Rows dated on or before the card's day, oldest first."""
    return sorted((r for r in rows if isinstance(r.get(key), date) and r[key] <= today), key=lambda r: r[key])


def positioning(short_interest: Sequence[Row], borrow: Sequence[Row], short_volume: Sequence[Row], ftd: Sequence[Row],
                regsho_days: Sequence[date], shares: Optional[float], today: date) -> Block:
    """Short interest against shares, days to cover and its change; the cost and supply of borrow; the share of reported volume
    sold short, recently against its usual; fails to deliver over the last month; days on the Reg SHO threshold list."""
    si = _upto(short_interest, "settlement_date", today)
    br = _upto(borrow, "day", today)
    sv = _upto(short_volume, "day", today)
    fails = [r for r in _upto(ftd, "settle_day", today) if (today - r["settle_day"]).days <= FTD_DAYS]
    listed = sorted(d for d in regsho_days if d <= today and (today - d).days <= 30)
    if not (si or br or sv or fails or listed):
        return None
    out: Dict[str, Any] = {}
    if si:
        last = si[-1]
        qty = _f(last.get("short_qty"))
        out.update({
            "short_interest_as_of": _iso(last["settlement_date"]),
            "short_shares": qty,
            "short_pct_shares": _pct(qty / shares) if qty is not None and shares else None,
            "days_to_cover": _round(last.get("days_to_cover")),
            "short_change_pct": _f(last.get("change_pct")),
        })
        old = [r for r in si if (last["settlement_date"] - r["settlement_date"]).days >= 80]
        if old and qty is not None and _f(old[-1].get("short_qty")):
            out["short_change_3m_pct"] = _pct(qty / float(old[-1]["short_qty"]) - 1.0)
    if br:
        last = br[-1]
        avail = _f(last.get("available"))
        out.update({
            "borrow_as_of": _iso(last["day"]),
            "borrow_fee_pct": _round(last.get("fee_rate")),
            "borrow_available": None if avail is None else (None if avail > BORROW_CAP else avail),
            "borrow_plenty": None if avail is None else avail > BORROW_CAP,
            "borrow_fee_max_30d": _round(max((_f(r.get("fee_rate")) or 0.0) for r in br[-21:])),
        })
    ratios = [float(r["short_volume"]) / float(r["total_volume"]) for r in sv
              if _f(r.get("short_volume")) is not None and (_f(r.get("total_volume")) or 0) > 0]
    if len(ratios) >= SHORT_VOLUME_RECENT:
        out["short_volume_share_5d"] = _pct(mean(ratios[-SHORT_VOLUME_RECENT:]))
        out["short_volume_share_60d"] = _pct(mean(ratios[-SHORT_VOLUME_BASE:]))
    if fails:
        qty = sum(_f(r.get("quantity")) or 0.0 for r in fails)
        out.update({
            "fails_30d_shares": qty,
            "fails_30d_value": round(sum((_f(r.get("quantity")) or 0.0) * (_f(r.get("price")) or 0.0) for r in fails)),
            "fails_30d_pct_shares": _pct(qty / shares, 3) if shares else None,
            "fails_as_of": _iso(fails[-1]["settle_day"]),
        })
    out["regsho_days_30d"] = len(listed)
    out["regsho_listed"] = bool(listed) and (today - listed[-1]).days <= 4
    return out


def ownership(thirteen_f: Sequence[Row], funds: Sequence[Row], shares: Optional[float], today: date) -> Block:
    """Institutions from 13F filings made public by the card's day, quarter on quarter; mutual and exchange-traded funds from
    their latest monthly N-PORT holdings. Percentages above 100 happen (shares lent out are reported by both sides) and are kept."""
    f13 = sorted((r for r in thirteen_f if isinstance(r.get("public_day"), date) and r["public_day"] <= today),
                 key=lambda r: r["period"])
    nport = sorted((r for r in funds if isinstance(r.get("first_public"), date) and r["first_public"] <= today),
                   key=lambda r: r["report_month"])
    if not f13 and not nport:
        return None
    out: Dict[str, Any] = {}
    if f13:
        last = f13[-1]
        held = _f(last.get("shares"))
        out.update({
            "institutions_as_of": _iso(last["period"]),
            "institution_holders": _f(last.get("holders")),
            "institution_shares": held,
            "institution_pct_shares": _pct(held / shares) if held is not None and shares else None,
        })
        if len(f13) >= 2:
            prev = f13[-2]
            ph, ps = _f(prev.get("holders")), _f(prev.get("shares"))
            out["institution_holders_change"] = (out["institution_holders"] - ph) if out["institution_holders"] is not None and ph is not None else None
            out["institution_shares_change_pct"] = _pct(held / ps - 1.0) if held is not None and ps else None
    if nport:
        last = nport[-1]
        held = _f(last.get("shares"))
        out.update({
            "funds_as_of": _iso(last["report_month"]),
            "fund_positions": _f(last.get("positions")),
            "fund_pct_shares": _pct(held / shares) if held is not None and shares else None,
        })
    return out


def insiders(trades: Optional[Row], form144: Optional[Row], failed: Iterable[str] = ()) -> Block:
    """Open-market buying and selling by officers, directors and large holders over the last year (Form 4, as filed), and
    planned sales notified on Form 144 over the last 90 days. `failed` names the reads ("insider", "form144") that could not be
    made: their fields are None, not zero, since a failed read is not "no trades" (code review, 17 Dec 2026)."""
    lost = set(failed)
    t, p = ({} if "insider" in lost else trades or {}), ({} if "form144" in lost else form144 or {})
    if not any(_f(t.get(k)) for k in ("buy_value", "sell_value")) and not _f(p.get("notices")):
        return None
    buy, sell = _f(t.get("buy_value")) or 0.0, _f(t.get("sell_value")) or 0.0
    form4 = "insider" not in lost
    plans = "form144" not in lost
    return {
        "insider_through": _iso(t.get("through")),
        "insider_buy_value_1y": round(buy) if form4 else None,
        "insider_sell_value_1y": round(sell) if form4 else None,
        "insider_buyers_1y": int(_f(t.get("buyers")) or 0) if form4 else None,
        "insider_sellers_1y": int(_f(t.get("sellers")) or 0) if form4 else None,
        "insider_net_value_1y": round(buy - sell) if form4 else None,
        "planned_sale_notices_90d": int(_f(p.get("notices")) or 0) if plans else None,
        "planned_sale_value_90d": round(_f(p.get("value")) or 0.0) if plans else None,
        "planned_sellers_90d": int(_f(p.get("sellers")) or 0) if plans else None,
    }


def earnings_record(surprises: Sequence[Row], today: date) -> Block:
    """The last EARNINGS_KEPT reported quarters: how many beat the estimate, the median surprise, and the run of beats (positive)
    or misses (negative) up to the latest. Only quarters first seen by the card's day."""
    seen = [r for r in surprises if _f(r.get("eps_actual")) is not None and _f(r.get("eps_estimate")) is not None
            and (not isinstance(r.get("first_seen"), date) or r["first_seen"] <= today)]
    rows = sorted(seen, key=lambda r: r["period"])[-EARNINGS_KEPT:]
    if not rows:
        return None
    beat = [float(r["eps_actual"]) > float(r["eps_estimate"]) for r in rows]
    surprise = sorted(s for s in (_f(r.get("surprise_pct")) for r in rows) if s is not None)
    streak = 0
    for b in reversed(beat):
        if streak == 0 or (streak > 0) == b:
            streak += 1 if b else -1
        else:
            break
    return {
        "quarters": len(rows),
        "beats": sum(beat),
        "median_surprise_pct": round(surprise[len(surprise) // 2], 1) if surprise else None,
        "last_surprise_pct": _round(rows[-1].get("surprise_pct"), 1),
        "last_period": _iso(rows[-1]["period"]),
        "streak": streak,
    }


def options(iv: Sequence[Row], realized_vol_pct: Optional[float], today: date) -> Block:
    """At-the-money implied volatility now and where it sits in its own past year, against the stock's realised volatility;
    the put/call volume ratio now and over 20 sessions; the skew. None when the latest reading is over IV_FRESH_DAYS old."""
    rows = [r for r in _upto(iv, "day", today) if (today - r["day"]).days <= 370]
    if not rows or (today - rows[-1]["day"]).days > IV_FRESH_DAYS:
        return None
    last = rows[-1]
    atm = _f(last.get("atm_iv"))
    hist = sorted(x for x in (_f(r.get("atm_iv")) for r in rows) if x is not None)
    pct_rank = round(100.0 * sum(1 for x in hist if x <= atm) / len(hist)) if atm is not None and len(hist) >= IV_HISTORY_MIN else None
    recent = rows[-PUT_CALL_DAYS:]
    calls = sum(_f(r.get("call_volume")) or 0.0 for r in recent)
    puts = sum(_f(r.get("put_volume")) or 0.0 for r in recent)
    return {
        "options_as_of": _iso(last["day"]),
        "implied_vol_pct": _pct(atm),
        "implied_vol_percentile_1y": pct_rank,
        "implied_minus_realized": round(100.0 * atm - realized_vol_pct, 1) if atm is not None and realized_vol_pct is not None else None,
        "put_call_ratio": _round(last.get("put_call_ratio")),
        "put_call_ratio_20d": round(puts / calls, 2) if calls > 0 else None,
        "skew": _round(last.get("iv_skew"), 3),
    }


def _ratio(recent: Sequence[float], base: Sequence[float]) -> Optional[float]:
    """The recent days' mean against the median day of the base: one huge day (a CEO's return, a crash) would otherwise make
    every later week read as quiet."""
    if not recent or not base:
        return None
    b = median(base)
    return round(mean(recent) / b, 2) if b > 0 else None


def attention(wiki: Sequence[Row], retail: Sequence[Row], news: Optional[Row], today: date) -> Block:
    """How much people read, post and write about it: Wikipedia page views, posts on Reddit, X and the forums the retail
    trackers count, and news stories, each over the last week against its usual (1.0 is usual)."""
    w = [r for r in _upto(wiki, "day", today) if (today - r["day"]).days <= ATTENTION_BASE]
    views = [_f(r.get("views")) or 0.0 for r in w]
    recent_views = [_f(r.get("views")) or 0.0 for r in w if (today - r["day"]).days < ATTENTION_RECENT]
    by_day: Dict[date, float] = {}
    sentiment: Dict[str, Dict[str, Any]] = {}
    for r in _upto(retail, "day", today):
        if r.get("source") not in RETAIL_SOURCES or (today - r["day"]).days > RETAIL_BASE:
            continue
        by_day[r["day"]] = by_day.get(r["day"], 0.0) + (_f(r.get("mentions")) or 0.0)
        if r.get("bullish_pct") is not None or r.get("bearish_pct") is not None:
            sentiment[str(r["source"])] = r
    n = news or {}
    stories_7d, stories_90d = _f(n.get("n7")), _f(n.get("n90"))
    if not views and not by_day and not stories_90d:
        return None
    posts = [v for _d, v in sorted(by_day.items())]
    recent_posts = [v for d, v in by_day.items() if (today - d).days < ATTENTION_RECENT]
    bull = [_f(r.get("bullish_pct")) for r in sentiment.values() if _f(r.get("bullish_pct")) is not None]
    bear = [_f(r.get("bearish_pct")) for r in sentiment.values() if _f(r.get("bearish_pct")) is not None]
    return {
        "page_views_7d": round(sum(recent_views)) if recent_views else None,
        "page_views_vs_usual": _ratio(recent_views, views),
        "posts_7d": round(sum(recent_posts)) if recent_posts else None,
        "posts_vs_usual": _ratio(recent_posts, posts),
        "posts_bullish_pct": round(mean(bull)) if bull else None,
        "posts_bearish_pct": round(mean(bear)) if bear else None,
        "news_7d": int(stories_7d) if stories_7d is not None else None,
        "news_vs_usual": round(stories_7d / (stories_90d * ATTENTION_RECENT / ATTENTION_BASE), 2)
        if stories_7d is not None and stories_90d else None,
    }


# The context key numbers_job sets to the names of the reads that failed for a stock's chunk.
FAILED = "_failed"


def blocks(ctx: Mapping[str, Any], shares: Optional[float], realized_vol_pct: Optional[float], today: date) -> Dict[str, Block]:
    """Every market-side block for one stock from its context rows (keys as numbers_job reads them; any may be missing)."""
    return {
        "positioning": positioning(ctx.get("short_interest", ()), ctx.get("borrow", ()), ctx.get("short_volume", ()),
                                   ctx.get("ftd", ()), ctx.get("regsho", ()), shares, today),
        "ownership": ownership(ctx.get("thirteen_f", ()), ctx.get("funds", ()), shares, today),
        "insiders": insiders(ctx.get("insider"), ctx.get("form144"), ctx.get(FAILED, ())),
        "earnings_record": earnings_record(ctx.get("surprises", ()), today),
        "options": options(ctx.get("iv", ()), realized_vol_pct, today),
        "attention": attention(ctx.get("wiki", ()), ctx.get("retail", ()), ctx.get("news"), today),
    }


__all__ = ["FAILED", "attention", "blocks", "earnings_record", "insiders", "options", "ownership", "positioning"]
