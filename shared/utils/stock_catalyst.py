"""One stock far outside its habit, the kinds of news tied to it, and what the stock did on the session each kind first reached the market.

Built 5 December 2026 for the case the owner named: Nvidia's chief executive testified to the Senate, the stock fell 8%, and nothing joined the two.
The timeline is part of the finding, because order decides what a headline can explain: the hearing's session was nearly flat and the fall came a
session later, beside a report of a delayed filing and one about a large customer's revenue. Pure; no I/O.
"""
from __future__ import annotations

import re
from collections import Counter
from datetime import date, datetime, time
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from shared.utils import theme_story as ts
from shared.utils import themes as th

NY = ZoneInfo("America/New_York")
CLOSE = time(16, 0)
STOCK_Z, STOCK_REL = 2.0, 0.04       # a day this unusual for the stock, and a gap this large against the S&P 500
MAX_STOCKS = 6                       # most unusual first: a broad rout is the theme alert's story

# Who speaks for a company in a headline that does not name it.
PEOPLE: Dict[str, Tuple[str, ...]] = {
    "NVDA": ("jensen huang", "huang"), "TSLA": ("elon musk",), "META": ("zuckerberg",), "AAPL": ("tim cook",), "MSFT": ("nadella",),
    "AMZN": ("jassy",), "ORCL": ("ellison",), "GOOGL": ("pichai",), "AMD": ("lisa su",), "AVGO": ("hock tan",), "JPM": ("dimon",),
    "COIN": ("brian armstrong",), "MSTR": ("saylor",),
}
KINDS: Tuple[Tuple[str, str, re.Pattern], ...] = tuple((k, label, re.compile(p, re.I)) for k, label, p in (
    ("legal", "legal or government", r"\b(testif\w*|testimony|hearing|trial|subpoena\w*|indict\w*|probe\w*|investigat\w*|lawsuit|sued|sues|antitrust|"
                                     r"senate|congress|court|charged|fine[ds]?|raid\w*|smuggl\w*|sanction\w*|export (control|ban|restriction)\w*)\b"),
    ("filing", "filing or accounting", r"\b(filing (is )?(reportedly )?delay\w*|delay\w* .{0,20}filing|10-q|10-k|restat\w*|auditor|accounting|"
                                       r"paperwork|non-?reliance|material weakness)\b"),
    ("results", "results or guidance", r"\b(earnings|revenue|guidance|outlook|forecast|miss(es|ed)?|beats?|margin|sales)\b"),
    ("leadership", "leadership", r"\b(resign\w*|steps? down|ouster|ousted|fired|appoint\w*|successor|affair|scandal)\b"),
    ("partner", "customer, supplier or deal", r"\b(partner\w*|deal|contract|order\w*|supplier|customer|investment|stake|acqui\w*)\b"),
    ("rating", "analyst view", r"\b(upgrade\w*|downgrade\w*|price target|initiat\w* coverage|rating)\b"),
))


def about(ticker: str, headline: ts.Headline) -> bool:
    """True when the headline names the stock: its symbol, its company name, or the person who speaks for it. The title must say so: a feed's own tag
    alone put index round-ups on every stock they listed."""
    low = headline.title.lower()
    name = ts.COMPANY_NAMES.get(ticker)
    return bool(re.search(rf"(?<![A-Za-z]){re.escape(ticker)}(?![A-Za-z])", headline.title)
                or (name and re.search(rf"(?<![a-z]){re.escape(name)}", low))
                or any(re.search(rf"(?<![a-z]){re.escape(p)}(?![a-z])", low) for p in PEOPLE.get(ticker, ())))


def session_for(at: datetime, sessions: Sequence[date]) -> Optional[date]:
    """The session a headline could first move: its own New York date before the close, else the next session."""
    ny = at.astimezone(NY)
    for day in sessions:
        if day > ny.date() or (day == ny.date() and ny.time() < CLOSE):
            return day
    return None


def day_moves(ticker: str, closes: th.Closes) -> Dict[date, Tuple[float, float]]:
    """{session: (the stock's return, its gap to the S&P 500)}."""
    days = th.sessions_of(closes)
    s, b = closes.get(ticker, {}), closes.get(th.BENCH, {})
    out: Dict[date, Tuple[float, float]] = {}
    for a, d in zip(days, days[1:]):
        if s.get(a) and s.get(d) and b.get(a) and b.get(d):
            own = s[d] / s[a] - 1.0
            out[d] = (own, own - (b[d] / b[a] - 1.0))
    return out


def unusual(ticker: str, closes: th.Closes) -> Optional[Dict[str, float]]:
    """Today's gap to the S&P 500 in the stock's own usual size, when it clears the bar."""
    moves = day_moves(ticker, closes)
    days = th.sessions_of(closes)
    if not days or days[-1] not in moves:
        return None
    past = [rel for d, (_, rel) in moves.items() if d != days[-1]][-th.USUAL_SESSIONS:]
    usual = th._usual(past)
    own, rel = moves[days[-1]]
    if usual is None or abs(rel) < STOCK_REL or abs(rel) / usual < STOCK_Z:
        return None
    return {"own": own, "rel": rel, "z": rel / usual}


def timeline(ticker: str, headlines: Iterable[ts.Headline], closes: th.Closes, matched: bool = False) -> List[Dict[str, Any]]:
    """One entry per kind of news about the stock: when it first appeared, the session that could first react, what the stock did then, and the
    clearest headline. Ordered by first appearance."""
    sessions = th.sessions_of(closes)
    moves = day_moves(ticker, closes)
    # `matched`: the caller already chose the headlines that speak of this stock, with learned names and people (shared/utils/discovery.py).
    mine = sorted((h for h in headlines if not ts._NOISE.search(h.title) and (matched or about(ticker, h))), key=lambda h: h.at)
    out: List[Dict[str, Any]] = []
    for key, label, pattern in KINDS:
        hits = [h for h in mine if pattern.search(h.title)]
        if not hits:
            continue
        first = hits[0]
        day = session_for(first.at, sessions)
        latest = [h for h in hits if session_for(h.at, sessions) in (sessions[-1], None)]
        # The earlier session that carried most of this news (a hearing, say) and what the stock did on it: the test of whether the news moved it.
        earlier = Counter(d for d in (session_for(h.at, sessions) for h in hits) if d is not None and d != sessions[-1])
        peak = max(earlier, key=lambda d: (earlier[d], d)) if earlier else None
        out.append({"kind": key, "label": label, "headlines": len(hits), "today": len(latest), "first_at": first.at, "first_session": day,
                    "move_then": moves.get(day) if day else None, "first": first, "latest": latest[-1] if latest else hits[-1],
                    "peak_session": peak, "peak_headlines": earlier[peak] if peak else 0, "move_peak": moves.get(peak) if peak else None})
    return sorted(out, key=lambda e: e["first_at"])


def sentences(ticker: str, move: Mapping[str, float], entries: Sequence[Mapping[str, Any]], today: date) -> List[str]:
    out = [f"{ticker} {ts.pct(move['own'])} today, {ts.pct(move['rel'])} against the S&P 500: {abs(move['z']):.1f} times its usual gap."]
    for e in sorted(entries, key=lambda e: -e["today"])[:4]:
        then = e["move_then"]
        reacted = f"the stock {ts.pct(then[0])} ({ts.pct(then[1])} against the market) that session" if then else "no session since"
        age = "first seen today" if e["first_session"] in (today, None) else f"first seen for the {e['first_session']} session, {reacted}"
        if e.get("move_peak") and e["peak_headlines"] > max(2, e["headlines"] // 5) and e["peak_session"] != e["first_session"]:
            age += (f"; heaviest earlier session {e['peak_session']} ({e['peak_headlines']} headlines), the stock {ts.pct(e['move_peak'][0])} "
                    f"({ts.pct(e['move_peak'][1])} against the market)")
        out.append(f"{e['label'].capitalize()} news ({e['headlines']} headlines, {e['today']} for today): {age}. e.g. {e['latest'].title[:130]}")
    return out


def drivers(entries: Sequence[Mapping[str, Any]], limit: int = ts.DRIVERS_SHOWN) -> List[ts.Headline]:
    """The headlines to show and to offer a model: the busiest kinds today first, one each, then their first mentions."""
    ranked = sorted(entries, key=lambda e: (-e["today"], -e["headlines"]))
    out: List[ts.Headline] = []
    for h in [e["latest"] for e in ranked] + [e["first"] for e in ranked]:
        if h.id not in {d.id for d in out}:
            out.append(h)
    return out[:limit]


def title(ticker: str, move: Mapping[str, float], entries: Sequence[Mapping[str, Any]]) -> str:
    way = "down" if move["rel"] < 0 else "up"
    todays = [e["label"] for e in sorted(entries, key=lambda e: -e["today"]) if e["today"]][:3]
    tail = f" with {', '.join(todays)} news" if todays else ", no news about it today"
    return f"{ticker} {way} {abs(move['own']) * 100:.1f}%{tail}"


__all__ = ["KINDS", "MAX_STOCKS", "PEOPLE", "STOCK_REL", "STOCK_Z", "about", "day_moves", "drivers", "sentences", "session_for", "timeline", "title",
           "unusual"]
