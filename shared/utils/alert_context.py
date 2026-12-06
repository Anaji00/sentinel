"""What else is true about an alert's stocks, joined on at the moment it is raised: their moves, the baskets they sit in, who is moving with them, the
headlines that speak of them, and what followed such days before.

Built 5 December 2026 (owner: keep the alerts and make them smarter, with more areas and links found dynamically). It adds to an alert and never
changes its rule, tier, confidence or subject, so nothing graded moves. Pure; no I/O.
"""
from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import discovery as dc
from shared.utils import stock_catalyst as sc
from shared.utils import theme_story as ts
from shared.utils import themes as th

TICKERS_READ = 3                    # the subject and the first few it names
NEWS_SHOWN = 3
PEERS_SHOWN = 5
BASKET_Z = 1.0
HEADER = "Linked context (measured, added when the alert was raised):"
CONTEXT_KEY = "sentinel:context:stocks"        # hash: ticker -> its context as of theme watch's last pass, for writers in other services
CONTEXT_TTL_SEC = 3 * 3600
OWN_CONTEXT = ("THEME_", "STOCK_CATALYST", "GROUP_MOVE", "MODEL_LINK")          # theme-watch alerts already carry their own
HEADLINES_KEPT = 8


def snapshot(closes: th.Closes, news: Sequence[ts.Headline], seen: Mapping[str, Any], aliases: Mapping[str, str]) -> Dict[str, Any]:
    """What one pass of theme watch knows, kept for the alerts raised until the next."""
    moves, _ = th.scan(closes)
    days = th.sessions_of(closes)
    return {"session": days[-1] if days else None, "closes": closes, "news": list(news), "moved": seen["moved"], "names": seen["names"],
            "people": seen["people"], "said": dict(seen["said"]), "baskets": {m.theme: m for m in moves if m.horizon == 1}, "aliases": aliases}


def _headlines(ticker: str, ctx: Dict[str, Any]) -> List[ts.Headline]:
    said = ctx["said"]
    if ticker not in said:                                              # not an unusual mover: matched on demand, once per snapshot
        names = ctx["names"] if ticker in ctx["names"] else dc.company_names(ctx["aliases"], [ticker])
        said[ticker] = dc.mentions(ctx["news"], dc.speaks_of(names, ctx["people"], [ticker])).get(ticker, [])
    return sorted(said[ticker], key=lambda h: h.at, reverse=True)


def _one(ticker: str, ctx: Dict[str, Any]) -> Tuple[List[str], List[str], Dict[str, Any], List[ts.Headline]]:
    lines: List[str] = []
    tags: List[str] = []
    facts: Dict[str, Any] = {}
    closes = ctx["closes"]
    moves = sc.day_moves(ticker, closes)
    session = ctx["session"]
    if session not in moves:
        return lines, tags, facts, []
    own, rel = moves[session]
    big = ctx["moved"].get(ticker)
    size = f", {abs(big['z']):.1f} times its usual gap" if big else ""
    lines.append(f"{ticker} {ts.pct(own)} on {session} ({ts.pct(rel)} against the S&P 500{size}).")
    facts.update(own=round(own, 5), relative=round(rel, 5), unusual=bool(big))
    for theme in th.THEMES:
        m = ctx["baskets"].get(theme.key)
        if ticker in theme.members and m is not None and abs(m.z) >= BASKET_Z:
            lines.append(ts.move_sentence(m).replace(" today ", f" on {session} "))
            tags.append(f"theme:{theme.key}")
            facts.setdefault("baskets", []).append(theme.key)
    if big:
        peers = [t for t, m in sorted(ctx["moved"].items(), key=lambda kv: -abs(kv[1]["z"]))
                 if t != ticker and m["rel"] * big["rel"] > 0 and dc.moved_together(closes, ticker, t)][:PEERS_SHOWN]
        if peers:
            lines.append("Moving unusually with it, and used to: " + ", ".join(f"{t} {ts.pct(ctx['moved'][t]['own'])}" for t in peers) + ".")
            facts["with"] = peers
    found = _headlines(ticker, ctx)
    entries = sc.timeline(ticker, found, closes, matched=True)
    todays = [e for e in entries if e["today"]]
    if todays:
        lines.append(f"News about {ticker} for that session: " + ", ".join(f"{e['label']} ({e['today']})" for e in
                                                                         sorted(todays, key=lambda e: -e["today"])[:4]) + ".")
        facts["news_kinds"] = [e["kind"] for e in todays]
        tags += [f"news:{e['kind']}" for e in todays]
    shown = sc.drivers(entries, NEWS_SHOWN) if entries else found[:NEWS_SHOWN]
    if shown:
        lines.append("Headlines naming it: " + " | ".join(h.title for h in shown))
    else:
        lines.append(f"No headline names {ticker} in the news held.")
    if big:
        o = th.instrument_odds(ticker, closes, big["z"])
        if o:
            lines.append(th.odds_sentence(ticker, o))
    return lines, tags, facts, shown


def tickers_of(entity_ids: Sequence[Optional[str]]) -> List[str]:
    """The entities written like a listed symbol, once each, in order."""
    return [t for t in dict.fromkeys(str(e).upper() for e in entity_ids if e) if re.fullmatch(r"[A-Z]{1,5}", t) and t != th.BENCH]


def context_for(entity_ids: Sequence[Optional[str]], ctx: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """{lines, tags, facts, headlines} for an alert's stocks, or None when none of them is priced."""
    tickers = [t for t in tickers_of(entity_ids) if t in ctx["closes"]]
    lines: List[str] = []
    tags: List[str] = []
    facts: Dict[str, Any] = {}
    heads: List[str] = []
    for ticker in tickers[:TICKERS_READ]:
        mine, more, known, shown = _one(ticker, ctx)
        if not mine:
            continue
        lines += mine
        tags += more
        facts[ticker] = known
        heads += [h.title for h in shown]
    if not lines:
        return None
    return {"lines": [HEADER, *lines], "tags": list(dict.fromkeys(tags)), "facts": facts, "headlines": list(dict.fromkeys(heads))}


def pack(ctx: Dict[str, Any], also: Sequence[str] = ()) -> Dict[str, str]:
    """{ticker: its context as JSON}, so an alert written elsewhere can carry it without the prices: today's unusual movers, the basket
    members and `also` (stocks recent alerts were about). Every held symbol took 25 to 40 seconds a pass. CPU-bound."""
    wanted = [*ctx["moved"], *(m for t in th.THEMES for m in t.members), *also]
    every = [t for t in tickers_of(wanted) if t in ctx["closes"]]
    unmatched = [t for t in every if t not in ctx["said"]]
    if unmatched:                                                       # one pass over the news for all of them
        names = dc.company_names(ctx["aliases"], unmatched)
        ctx["said"].update(dc.mentions(ctx["news"], dc.speaks_of({**names, **ctx["names"]}, ctx["people"], unmatched)))
    out: Dict[str, str] = {}
    for t in every:
        got = context_for([t], ctx)
        if got:
            out[t] = json.dumps({**got, "lines": got["lines"][1:]})
    return out


def from_packed(tickers: Sequence[str], blobs: Sequence[Any]) -> Optional[Dict[str, Any]]:
    """`blobs` beside `tickers` as read from the store; the first TICKERS_READ that have one."""
    lines: List[str] = []
    tags: List[str] = []
    facts: Dict[str, Any] = {}
    heads: List[str] = []
    for _, blob in [(t, b) for t, b in zip(tickers, blobs) if b][:TICKERS_READ]:
        got = json.loads(blob)
        lines += got["lines"]
        tags += got["tags"]
        facts.update(got["facts"])
        heads += got["headlines"]
    if not lines:
        return None
    return {"lines": [HEADER, *lines], "tags": list(dict.fromkeys(tags)), "facts": facts, "headlines": list(dict.fromkeys(heads))}


def join(cluster: Any, more: Mapping[str, Any]) -> None:
    """Adds context to an alert in place: text, headlines, tags and facts. Rule, tier, confidence and subject are not touched."""
    cluster.description = "\n".join([cluster.description, *more["lines"]])
    cluster.supporting_headlines = list(dict.fromkeys([*cluster.supporting_headlines, *more["headlines"]]))[:HEADLINES_KEPT]
    cluster.tags = list(dict.fromkeys([*cluster.tags, *more["tags"]]))
    cluster.metrics_summary = {**(cluster.metrics_summary or {}), "context": more["facts"]}


def held(entity_ids: Sequence[Optional[str]], book: Any) -> Optional[Dict[str, List[str]]]:
    """{"long": [...], "short": [...]}: the alert's stocks that the stored paper book holds, or None."""
    if not isinstance(book, Mapping):
        return None
    mine = tickers_of(entity_ids)
    out = {side: [t for t in mine if t in {str(x).upper() for x in book.get(side) or []}] for side in ("long", "short")}
    return out if out["long"] or out["short"] else None


__all__ = ["CONTEXT_KEY", "CONTEXT_TTL_SEC", "HEADER", "OWN_CONTEXT", "context_for", "from_packed", "held", "join", "pack", "snapshot",
           "tickers_of"]
