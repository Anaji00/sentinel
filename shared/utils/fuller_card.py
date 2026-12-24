"""A fuller evidence card for the stock agent, asked as a shadow answer beside the live one (24 December 2026, "reports/Agent recommendations
pre-registration - 24 Dec.md", part 1). Pure; the reads and the model call are in services/agents/fuller_answer.py.

The live card has prices, options, shorts, insiders, peers and three undated headlines. This one adds what other layers know about the stock: its recent
alerts, guidance read from filings, what an 8-K says, and why the subject board lists it. Every added item carries its time and how far the stock has
moved against SPY since, so the model can tell news from old news.

Half the design is the control: on REPEAT_SHARE of the asks the same card is asked again, because a model also changes its mind on an identical question.
"""
from __future__ import annotations

import math
import re
import zlib
from collections import defaultdict
from datetime import date, datetime, timezone
from statistics import mean
from typing import Any, Dict, Iterable, List, Mapping, NamedTuple, Optional, Sequence, Tuple

from shared.utils.excess_return import after_call_window
from shared.utils.grades_v2 import tstat
from shared.utils.market_session import _HALF_DAY_CLOSE, _is_half_day, eastern_now
from shared.utils.untrusted_text import sanitize_untrusted

FULLER, REPEAT = "fuller", "repeat"
REPEAT_SHARE = 3                       # one ask in this many repeats the live card
MAX_ALERTS, MAX_FILINGS, MAX_HEADLINES = 3, 2, 3
QUOTE_CHARS, HEADLINE_CHARS = 280, 140
ADDED_KINDS = ("alert", "guidance", "filing", "board")
_CONTEXT = "context: no measured next-session signal"
_OUTSIDE = "quoted text, unverified"
_SPACE = re.compile(r"\s+")
_NO_NEWS_ITEMS = frozenset({"9.01"})    # the exhibit list says nothing

MIN_ANSWERS = 60                       # answers per arm before the share that differ is compared
MIN_DATES = 126                        # entry sessions with a different answer before returns are judged, once
PASS_T = 2.0


def arm_for(ticker: str, day: date) -> str:
    """Which card a stock is asked with that day: fixed by the stock and the date, so nothing about the answer can choose it."""
    return REPEAT if zlib.crc32(f"{ticker.upper()}|{day.isoformat()}".encode("utf-8")) % REPEAT_SHARE == 0 else FULLER


def _quote(text: Any, limit: int = QUOTE_CHARS) -> str:
    flat = _SPACE.sub(" ", str(text or "")).strip().replace('"', "'")
    return sanitize_untrusted(flat[:limit], max_chars=limit + 80)


def _aware(at: datetime) -> datetime:
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def moved_since(at: datetime, stock: Mapping[date, float], spy: Mapping[date, float]) -> Optional[float]:
    """The stock's return less SPY's from the last close before `at` to the newest close; None when no session has closed since, or a close is missing."""
    ny = eastern_now(_aware(at))
    days = sorted(d for d in stock if d in spy)
    closed = [d for d in days if d < ny.date() or (d == ny.date() and _is_half_day(d) and ny.time() >= _HALF_DAY_CLOSE)
              or (d == ny.date() and ny.hour >= 16)]
    if not closed or closed[-1] == days[-1]:
        return None
    a, b = closed[-1], days[-1]
    return stock[b] / stock[a] - 1.0 - (spy[b] / spy[a] - 1.0)


def _when(at: datetime, moved: Optional[float]) -> str:
    since = "no session has closed since" if moved is None else f"the stock has moved {moved * 100:+.1f}% against SPY since the close before it"
    return f"{eastern_now(_aware(at)):%Y-%m-%d %H:%M} New York; {since}"


def alert_line(alert: Mapping[str, Any], moved: Optional[float]) -> str:
    """The rule, when it fired, and what its own record says about it. The rule's tier is left out: it is the platform's opinion, not evidence."""
    ev = alert.get("evidence") if isinstance(alert.get("evidence"), Mapping) else {}
    parts = [f'Alert "{_quote(alert.get("rule_name"), 80)}", {_when(alert["at"], moved)}']
    seen, sources = ev.get("distinct_events"), ev.get("independent_sources")
    if isinstance(seen, int) and isinstance(sources, int):
        parts.append(f"{seen} separate observations from {sources} sources")
    rare = ev.get("rule_rarity") if isinstance(ev.get("rule_rarity"), Mapping) else {}
    if isinstance(rare.get("weeks_checked"), int) and rare["weeks_checked"] > 0 and isinstance(rare.get("weeks_matched"), int):
        parts.append(f"the same rule would have matched in {rare['weeks_matched']} of the {rare['weeks_checked']} weeks before")
    return "; ".join(parts)


def filing_passage(filing: Mapping[str, Any]) -> Optional[str]:
    """What an 8-K says, from its first item with substance, else the opening of its press release."""
    texts = filing.get("item_text") if isinstance(filing.get("item_text"), Mapping) else {}
    for item, text in sorted(texts.items()):
        if str(item) not in _NO_NEWS_ITEMS and str(text or "").strip():
            return f'Item {_quote(item, 8)}: "{_quote(text)}"'
    release = str(filing.get("release_text") or "").strip()
    return f'Press release: "{_quote(release)}"' if release else None


def extend(card: Sequence[Mapping[str, str]], stock: Mapping[date, float], spy: Mapping[date, float], alerts: Iterable[Mapping[str, Any]] = (),
           guidance: Optional[Mapping[str, Any]] = None, filings: Iterable[Mapping[str, Any]] = (), board: Optional[Mapping[str, Any]] = None,
           headlines: Iterable[Mapping[str, Any]] = ()) -> List[Dict[str, str]]:
    """The live card's items, its headlines now dated, then the added items; all numbered again. Every `at` is a datetime."""
    items: List[Dict[str, str]] = [dict(e) for e in card if e.get("kind") != "news"]

    def add(kind: str, tag: str, text: str) -> None:
        items.append({"kind": kind, "tag": tag, "text": text})

    for a in list(alerts)[:MAX_ALERTS]:
        add("alert", _CONTEXT, alert_line(a, moved_since(a["at"], stock, spy)))
    if guidance:
        said = _quote(guidance.get("summary"))
        add("guidance", _OUTSIDE, f"Guidance {_quote(guidance.get('direction'), 20)}, read {_when(guidance['at'], moved_since(guidance['at'], stock, spy))}"
                                  + (f'; the release says: "{said}"' if said else ""))
    for f in list(filings)[:MAX_FILINGS]:
        said = filing_passage(f)
        if said:
            add("filing", _OUTSIDE, f"8-K filed {_when(f['at'], moved_since(f['at'], stock, spy))}. {said}")
    readings = [r for r in (board or {}).get("readings") or [] if isinstance(r, Mapping) and r.get("kind")][:4]
    if readings:
        shown = ", ".join(f"{str(r['kind']).replace('_', ' ')} {r['count']} against a usual {float(r['usual']):.1f}" if r.get("usual") is not None
                          else str(r["kind"]).replace("_", " ") for r in readings)
        add("board", _CONTEXT, f"Unusual activity over the last 24 hours, by count, with no direction: {shown}")
    for h in list(headlines)[:MAX_HEADLINES]:
        text = _quote(h.get("headline"), HEADLINE_CHARS)
        if text:
            add("news", "news, unverified", f'Headline, {_when(h["at"], moved_since(h["at"], stock, spy))}: "{text}"')
    return [{**e, "id": f"E{k + 1}"} for k, e in enumerate(items)]


def added(card: Sequence[Mapping[str, str]]) -> List[str]:
    """The kinds on a card that the live card never has."""
    return [k for k in ADDED_KINDS if any(e.get("kind") == k for e in card)]


class ShadowAnswer(NamedTuple):
    at: datetime
    ticker: str
    arm: str
    live: str                          # up, down or neutral
    shadow: str
    cited_added: bool
    same_model: bool


_SIDE = {"up": 1, "down": -1}


def _share(hits: Sequence[bool]) -> Optional[float]:
    return round(sum(hits) / len(hits), 3) if hits else None


def report(answers: Iterable[ShadowAnswer], closes: Mapping[str, Mapping[date, float]], sessions: Sequence[date]) -> Dict[str, Any]:
    """How often each arm's answer differs from the live one, and what the fuller card's different answers earned against the live ones.

    Only answers from the same model as the live one count: another model is another reader. A result is (shadow side less live side) times the stock's
    one-session return less SPY's, from the first close after the call, averaged by entry session."""
    rows = [a for a in answers if a.same_model]
    out: Dict[str, Any] = {}
    for arm in (FULLER, REPEAT):
        mine = [a for a in rows if a.arm == arm]
        out[arm] = {"answers": len(mine), "differ": _share([a.shadow != a.live for a in mine]),
                    "opposite": _share([_SIDE.get(a.shadow, 0) * _SIDE.get(a.live, 0) == -1 for a in mine])}
    fuller = [a for a in rows if a.arm == FULLER]
    out[FULLER]["cited_added"] = _share([a.cited_added for a in fuller])
    n, m, p, q = out[FULLER]["answers"], out[REPEAT]["answers"], out[FULLER]["differ"], out[REPEAT]["differ"]
    if min(n, m) >= MIN_ANSWERS:
        both = (p * n + q * m) / (n + m)
        se = math.sqrt(both * (1 - both) * (1 / n + 1 / m))
        out["changes_the_answer"] = bool(se > 0 and (p - q) / se >= PASS_T)
    else:
        out["changes_the_answer"] = None
    spy = closes.get("SPY", {})
    by: Dict[date, List[float]] = defaultdict(list)
    for a in fuller:
        window = after_call_window(_aware(a.at), sessions) if a.shadow != a.live else None
        own = closes.get(a.ticker, {})
        if window and all(d in own and d in spy for d in window):
            entry, exit_ = window
            excess = own[exit_] / own[entry] - spy[exit_] / spy[entry]
            by[entry].append((_SIDE.get(a.shadow, 0) - _SIDE.get(a.live, 0)) * excess)
    daily = [mean(by[d]) for d in sorted(by)[:MIN_DATES]]
    out["returns"] = {"entry_sessions": len(daily), "needed": MIN_DATES, "verdict": "not judged yet"}
    if len(daily) >= MIN_DATES:
        t = tstat(daily)
        out["returns"].update(mean_bps=round(1e4 * mean(daily), 1), t=None if t is None else round(t, 2),
                              verdict="better than the live card" if t is not None and t >= PASS_T else "no better than the live card")
    return out


def closes_of(rows: Iterable[Tuple[date, float]]) -> Dict[date, float]:
    return {d: float(c) for d, c in rows if c and float(c) > 0}


__all__ = ["ADDED_KINDS", "FULLER", "MIN_ANSWERS", "MIN_DATES", "PASS_T", "REPEAT", "ShadowAnswer", "added", "alert_line", "arm_for", "closes_of", "extend",
           "filing_passage", "moved_since", "report"]
