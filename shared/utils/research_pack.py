"""
shared/utils/research_pack.py

The research pack of a scenario (30 Nov 2026): what the stored data says about its stocks, or about the events behind it, set
beside the model's account of them. Every figure is calculated here from rows handed in; no model is called. A part with no data is
listed under `not_measured` and never filled with a plausible value.

Nothing in it is a forecast or advice. A "usual range" is how far a stock has tended to move, from its own last 60 sessions; the peer
check says whether two stocks have moved together once the wider market is taken out, not why.

Pure: rows in, a dictionary out.
"""
from __future__ import annotations

import math
from datetime import date, datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

VERSION = 1
MARKET = "SPY"
MAX_TICKERS = 6
VOL_SESSIONS = 60               # the window behind "how much it usually moves" and the peer check
MIN_SESSIONS = 40               # fewer paired returns than this and a figure is not measured
UNUSUAL_Z = 2.0                 # a move this many times the usual size for its length is called unusual
LINK_CLEAR, LINK_WEAK = 0.4, 0.2        # descriptive labels for the market-adjusted correlation; not a test of significance
STALE_BAR_DAYS = 5              # a last close older than this is said to be old
EARNINGS_NEAR_DAYS = 10

# (day, close, volume), oldest first
Series = Sequence[Tuple[date, float, Optional[float]]]


def _returns_by_day(series: Series, calendar: Sequence[date]) -> Dict[date, float]:
    """Daily returns keyed by day, only where the stock has a close on that session and on the market's session before it."""
    closes = {d: c for d, c, _ in series if c and c > 0 and math.isfinite(c)}
    return {day: closes[day] / closes[prev] - 1.0 for prev, day in zip(calendar, calendar[1:]) if prev in closes and day in closes}


def _std(values: Sequence[float]) -> float:
    n = len(values)
    mean = sum(values) / n
    return math.sqrt(sum((v - mean) ** 2 for v in values) / (n - 1))


def _corr(a: Sequence[float], b: Sequence[float]) -> Optional[float]:
    sa, sb = _std(a), _std(b)
    if sa <= 0 or sb <= 0:
        return None
    ma, mb = sum(a) / len(a), sum(b) / len(b)
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (len(a) - 1) / sa / sb


def _span_return(series: Series, calendar: Sequence[date], sessions: int) -> Optional[float]:
    """Close to close over the market's last `sessions` sessions, or None if the stock has no close on either end."""
    if len(calendar) <= sessions:
        return None
    closes = {d: c for d, c, _ in series if c and c > 0}
    start, end = closes.get(calendar[-1 - sessions]), closes.get(calendar[-1])
    return end / start - 1.0 if start and end else None


def _r(x: Optional[float], places: int = 4) -> Optional[float]:
    return None if x is None or not math.isfinite(x) else round(x, places)


def price_block(series: Series, market: Series, today: date) -> Optional[Dict[str, Any]]:
    """How the stock has moved, how far it usually moves, and what would count as unusual from here. None without enough history."""
    calendar = [d for d, _, _ in market]
    rets = _returns_by_day(series, calendar)
    recent = [rets[d] for d in calendar[-VOL_SESSIONS:] if d in rets]
    if len(recent) < MIN_SESSIONS or not series:
        return None
    last_day, last, volume = series[-1]
    vol = _std(recent)
    if not (vol > 0 and last > 0):
        return None
    moves: Dict[str, Optional[float]] = {}
    against_market: Dict[str, Optional[float]] = {}
    for sessions in (1, 5, 21):
        own, mkt = _span_return(series, calendar, sessions), _span_return(market, calendar, sessions)
        moves[f"{sessions}d"] = _r(own)
        against_market[f"{sessions}d"] = _r(own - mkt) if own is not None and mkt is not None else None
    size_5d = moves["5d"] / (vol * math.sqrt(5)) if moves["5d"] is not None else None
    band_5d = UNUSUAL_Z * vol * math.sqrt(5)
    year = [c for _, c, _ in series[-252:] if c and c > 0]
    volumes = [v for _, _, v in series[-21:-1] if v and v > 0]
    return {
        "last_close": _r(last, 4), "as_of": last_day.isoformat(), "stale": bool((today - last_day).days > STALE_BAR_DAYS),
        "moves": moves, "against_market": against_market,
        "usual_daily_move": _r(vol), "annualised_volatility": _r(vol * math.sqrt(252)), "sessions_measured": len(recent),
        "five_day_move_in_usual_sizes": _r(size_5d, 2), "five_day_move_unusual": None if size_5d is None else bool(abs(size_5d) >= UNUSUAL_Z),
        "usual_range_5d": {"move": _r(band_5d), "below": _r(last * (1 - band_5d), 2), "above": _r(last * (1 + band_5d), 2)},
        "position_in_52w_range": _r((last - min(year)) / (max(year) - min(year)), 2) if len(year) >= 120 and max(year) > min(year) else None,
        "volume_vs_20d": _r(volume / (sum(volumes) / len(volumes)), 2) if volume and len(volumes) >= 10 else None,
    }


def link_check(primary: Series, peer: Series, market: Series) -> Dict[str, Any]:
    """Whether two stocks have moved together over the last 60 sessions once the market's own move is taken out of both."""
    calendar = [d for d, _, _ in market]
    a, b, m = _returns_by_day(primary, calendar), _returns_by_day(peer, calendar), _returns_by_day(market, calendar)
    days = [d for d in calendar[-VOL_SESSIONS:] if d in a and d in b and d in m]
    if len(days) < MIN_SESSIONS:
        return {"verdict": "not measured", "sessions": len(days), "correlation": None, "beyond_market": None}
    raw = _corr([a[d] for d in days], [b[d] for d in days])
    beyond = _corr([a[d] - m[d] for d in days], [b[d] - m[d] for d in days])
    if beyond is None:
        verdict = "not measured"
    elif beyond >= LINK_CLEAR:
        verdict = "move together beyond the market"
    elif beyond >= LINK_WEAK:
        verdict = "weak link beyond the market"
    elif beyond <= -LINK_WEAK:
        verdict = "tend to move opposite ways beyond the market"
    else:
        verdict = "no visible link beyond the market"
    return {"verdict": verdict, "sessions": len(days), "correlation": _r(raw, 2), "beyond_market": _r(beyond, 2)}


def _pct(x: float, signed: bool = True) -> str:
    return f"{x * 100:+.1f}%" if signed else f"{x * 100:.1f}%"


def findings(primary: Optional[str], stocks: Sequence[Mapping[str, Any]], links: Sequence[Mapping[str, Any]],
             track: Sequence[Mapping[str, Any]], today: date) -> List[str]:
    """The pack's figures as short statements, most useful for judging the scenario first. Each is a restatement of a field."""
    out: List[str] = []
    measured = [k for k in links if k.get("verdict") != "not measured"]
    if measured:
        together = [k["ticker"] for k in measured if k["verdict"] == "move together beyond the market"]
        none = [k["ticker"] for k in measured if k["verdict"] == "no visible link beyond the market"]
        if together:
            out.append(f"Over the last {VOL_SESSIONS} sessions, {', '.join(together)} moved with {primary} beyond what the market explains.")
        if none:
            out.append(f"No visible link beyond the market between {primary} and {', '.join(none)}: be wary of explanations that rest on one.")
    for s in stocks:
        p = s.get("price")
        if not p:
            continue
        move = p["moves"].get("5d")
        if p.get("five_day_move_unusual") and move is not None:
            out.append(f"{s['ticker']} moved {_pct(move)} over 5 sessions, {abs(p['five_day_move_in_usual_sizes']):.1f} times its usual size.")
        elif move is not None and s["ticker"] == primary:
            out.append(f"{s['ticker']} moved {_pct(move)} over 5 sessions, within its usual range.")
        if p.get("stale"):
            out.append(f"{s['ticker']}'s last stored close is from {p['as_of']}: its price figures are old.")
    for s in stocks:
        e = (s.get("context") or {}).get("next_earnings")
        if e and 0 <= (date.fromisoformat(e["date"]) - today).days <= EARNINGS_NEAR_DAYS:
            out.append(f"{s['ticker']} reports earnings on {e['date']}: moves around then may need no other explanation.")
        filings = (s.get("context") or {}).get("filings_8k") or {}
        if filings.get("adverse"):
            out.append(f"{s['ticker']} filed an 8-K in the last 5 days with an adverse item ({', '.join(filings['adverse'])}).")
    for t in track:
        if t.get("n") and t.get("verdict"):
            ratio = f", moves {t['mean_ratio']:.2f} times the usual size on average" if t.get("mean_ratio") is not None else ""
            out.append(f"Past alerts of this kind ({t['family']}, {t['n']} graded): {str(t['verdict']).replace('_', ' ')}{ratio}. This is about "
                       "the size of later moves, not their direction.")
    return out


def event_block(events: Sequence[Mapping[str, Any]]) -> Optional[Dict[str, Any]]:
    """What the events behind the cluster were: how many of which kind, where, over what span, and the strongest few."""
    if not events:
        return None
    by_type: Dict[str, int] = {}
    regions: Dict[str, int] = {}
    for e in events:
        by_type[str(e.get("type"))] = by_type.get(str(e.get("type")), 0) + 1
        if e.get("region"):
            regions[str(e["region"])] = regions.get(str(e["region"]), 0) + 1
    times = sorted(str(e["occurred_at"]) for e in events if e.get("occurred_at"))
    seen: set = set()
    strongest = []
    for e in sorted(events, key=lambda e: -(e.get("anomaly_score") or 0.0)):
        headline = str(e.get("headline") or "").strip()
        if headline and headline not in seen:
            seen.add(headline)
            strongest.append({"event_id": str(e.get("event_id")), "headline": headline[:200], "type": str(e.get("type")),
                              "at": str(e.get("occurred_at")), "anomaly_score": _r(e.get("anomaly_score"), 2)})
        if len(strongest) == 6:
            break
    return {"count": len(events), "by_type": dict(sorted(by_type.items(), key=lambda kv: -kv[1])),
            "by_region": dict(sorted(regions.items(), key=lambda kv: -kv[1])), "first": times[0] if times else None,
            "last": times[-1] if times else None, "strongest": strongest}


def build(*, now: datetime, provenance: Mapping[str, Any], tickers: Sequence[str], exposed: Sequence[str],
          bars: Mapping[str, Series], contexts: Mapping[str, Mapping[str, Any]], track: Sequence[Mapping[str, Any]],
          events: Sequence[Mapping[str, Any]], unread: Sequence[str] = ()) -> Dict[str, Any]:
    """The pack. `tickers` are the scenario's own stocks, the subject first; `exposed` are instruments the events' tags point at.
    `unread` names sources that could not be read, which is different from a source with nothing in it."""
    today = now.date()
    market = bars.get(MARKET) or []
    stocks: List[Dict[str, Any]] = []
    not_measured: List[str] = [f"{name}: could not be read" for name in unread]
    own = list(tickers)[:MAX_TICKERS]
    others = [t for t in exposed if t not in own][:MAX_TICKERS]
    for ticker, role in [(t, "subject" if i == 0 else "linked") for i, t in enumerate(own)] + [(t, "exposed") for t in others]:
        price = price_block(bars.get(ticker) or [], market, today) if market else None
        if price is None:
            not_measured.append(f"{ticker}: price behaviour (fewer than {MIN_SESSIONS} daily returns stored)")
        stocks.append({"ticker": ticker, "role": role, "price": price, "context": dict(contexts.get(ticker) or {})})
    primary = own[0] if own else None
    links = [{"ticker": t, **link_check(bars.get(primary) or [], bars.get(t) or [], market),
              "five_day_gap": None} for t in own[1:]] if primary and market else []
    by_ticker = {s["ticker"]: s for s in stocks}
    for k in links:
        a, b = (by_ticker[primary]["price"] or {}).get("moves", {}).get("5d"), (by_ticker[k["ticker"]]["price"] or {}).get("moves", {}).get("5d")
        k["five_day_gap"] = _r(b - a) if a is not None and b is not None else None
    block = event_block(events)
    if block is None:
        not_measured.append("the events behind the scenario")
    if not stocks:
        not_measured.append("stocks: the scenario names none and its events point at none")
    if not track:
        not_measured.append("track record: this kind of alert has not been graded")
    lines = findings(primary, stocks, links, track, today)
    if block:
        kinds = ", ".join(f"{n} {t.replace('_', ' ')}" for t, n in list(block["by_type"].items())[:4])
        places = ", ".join(list(block["by_region"])[:3])
        lines.append(f"Built from {block['count']} stored event(s): {kinds}" + (f"; mostly around {places}." if places else "."))
    return {"version": VERSION, "built_at": now.isoformat(), "subject": primary, "findings": lines, "stocks": stocks,
            "peer_check": links, "track_record": list(track), "events": block, "provenance": dict(provenance),
            "not_measured": not_measured,
            "limits": ("Calculated from stored data when the scenario was written; the AI did not see this pack. A usual range describes "
                       "past movement and is not a forecast. Two stocks moving together does not show why.")}


__all__ = ["MARKET", "MAX_TICKERS", "VERSION", "build", "event_block", "findings", "link_check", "price_block"]
