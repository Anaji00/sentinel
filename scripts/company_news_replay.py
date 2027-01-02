"""Counts the repaired headline rules on exported headlines and prices, with the code that runs live. Reads files, writes to the screen, touches no database.

    PYTHONPATH=. python scripts/company_news_replay.py --moves headline_moves_export.txt headline_moves_export_2.txt \\
        --sessions session_prices_export.txt --names sec_names.json [--list]

`names` holds {registered company name: ticker}, as Redis does. Three limits are counted, and how often a stock moves as much with no headline at all.
Large companies are those of the export's own sizes, $200 million a day. Alerts already told as breaking news are counted here too.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, List, NamedTuple, Optional, Set, Tuple

from scripts.breaking_news_replay import parse
from shared.utils import company_news as cn
from shared.utils import story_moves
from shared.utils.company_table import build, companies_in

LARGE_DOLLARS = 2e8
SPLIT = "2026-12-12"                         # limits were set on the sessions before it
GAPS = frozenset({"2026-12-07"})             # its close is stored for two stocks in three
LOOKS = ("m15", "m30", "m60")
Key = Tuple[str, str]


class Alert(NamedTuple):
    at: float
    place: int
    kind: str
    report: cn.Report
    pct: float
    market: Optional[float]


def _rows(paths: List[str]) -> Iterator[Dict[str, Any]]:
    for path in paths:
        with open(path, encoding="utf-8") as lines:
            yield from (json.loads(line) for line in lines if line.startswith("{"))


def _pct(a: Optional[float], b: Optional[float]) -> Optional[float]:
    return (b / a - 1.0) * 100.0 if a and b else None


def alerts(reports: List[cn.Report], prices: Dict[Key, Dict[str, Any]], usual: Dict[str, float], limit: float) -> Dict[Key, Alert]:
    found: Dict[Key, List[Alert]] = {}
    for r in reports:
        row = prices.get((r.headline.id, r.ticker), {})
        p, spy = row.get("p") or {}, row.get("spy") or {}

        def moved(a: str, b: str) -> Tuple[Optional[float], Optional[float]]:
            return _pct(p.get(a, [None])[0], p.get(b, [None])[0]), _pct(spy.get(a), spy.get(b))

        def add(at: float, place: int, kind: str, move: Tuple[Optional[float], Optional[float]], days: float) -> bool:
            if move[0] is None or not cn.enough(*move, usual.get(r.ticker), days):
                return False
            found.setdefault((str(r.session), r.ticker), []).append(Alert(max(r.headline.seen, at + 300), place, kind, r, move[0], move[1]))
            return True

        looks = cn.looks(r.told)
        in_session = looks[-1].when == cn.SESSION
        if in_session and p.get("before", [0, 99])[1] > 5:
            continue
        if add(r.headline.at, 0, "before", moved("last_close", "before"), limit) or cn.recap(r.headline):
            continue
        for look, name in zip((x for x in looks if x.when != cn.OPENING), LOOKS):
            if name in p and p[name][1] <= 5 and add(look.at.timestamp(), 1, "after", moved("before", name), cn.HOUR_MOVE if in_session else limit):
                break
        else:
            if not in_session:
                add(looks[-1].at.timestamp(), cn.rank(r), "after", moved("before", "open15"), limit)
    return {k: min(v, key=lambda a: (a.at, a.place, a.report.told)) for k, v in found.items()}


def main() -> None:
    args = argparse.ArgumentParser()
    args.add_argument("--moves", nargs="+", required=True)
    args.add_argument("--sessions", required=True)
    args.add_argument("--names", required=True)
    args.add_argument("--list", action="store_true")
    a = args.parse_args()
    news: List[Dict[str, Any]] = []
    prices: Dict[Key, Dict[str, Any]] = {}
    sizes: Dict[str, Dict[str, Any]] = {}
    for x in _rows(a.moves):
        if x["k"] == "news" and x.get("h") and x.get("seen"):
            news.append(x)
        elif x["k"] == "price":
            prices[(x["id"], x["t"])] = x
        elif x["k"] == "size" and x.get("n", 0) >= cn.MIN_DAYS and x.get("swing"):
            sizes.setdefault(x["ticker"], x)
    listed = frozenset(t for t, s in sizes.items() if s["dollars"] >= LARGE_DOLLARS)
    usual = {t: sizes[t]["swing"] * 100.0 for t in listed}
    with open(a.names, encoding="utf-8") as f:
        table = build(json.load(f), listed)
    heads = sorted((parse(x) for x in news), key=lambda h: h.seen)
    reports = [r for h in heads for r in cn.reports(h, table, listed)]
    closes = {(x["day"], x["at"]): x["p"] for x in _rows([a.sessions])}
    days = sorted({d for d, _ in closes})
    before = dict(zip(days[1:], days))

    def jump(key: Key) -> Optional[float]:
        """From the close to a quarter of an hour into the next session, against the market, in the stock's usual days."""
        day, t = key
        if day not in before or before[day] in GAPS or t not in usual:
            return None
        first, last = closes[(before[day], "close")], closes[(day, "open15")]
        own, market = _pct(first.get(t), last.get(t)), _pct(first.get("SPY"), last.get("SPY"))
        return None if own is None or market is None or abs(own) > story_moves.UNLIKELY_PCT else abs(own - market) / usual[t]

    overnight: Set[Key] = set()
    for h in heads:
        look = cn.looks(datetime.fromtimestamp(h.at, tz=timezone.utc))[-1]
        if look.when == cn.OPENING:
            overnight |= {(str(look.at.astimezone(story_moves.NY).date()), t) for t, _ in companies_in(h.title, table) if t in listed}
    events = {(str(r.session), r.ticker) for r in reports if cn.looks(r.told)[-1].when == cn.OPENING}

    def rate(keys: Set[Key]) -> str:
        v = [j for k in keys for j in [jump(k)] if j is not None]
        return f"{100 * sum(x > 1 for x in v) / len(v):.0f}% of {len(v)} moved more than a usual day by the opening" if v else "none"

    print(len(heads), "headlines,", len(reports), "reports,", sum((r.headline.id, r.ticker) not in prices for r in reports), "without prices")
    for name, early in (("before " + SPLIT, True), ("from " + SPLIT, False)):
        every = {(d, t) for d in days[1:] if (d < SPLIT) == early for t in listed}
        print(f"\n{name}\n  no headline       {rate(every - overnight)}\n  another headline  {rate((every & overnight) - events)}\n  an event          {rate(every & events)}")
        for limit in (1.0, cn.DAYS_MOVE, 0.5):
            got = {k: v for k, v in alerts(reports, prices, usual, limit).items() if k in every}
            print(f"  limit {limit:<4} usual days: {len(got)} alerts, {len(got) / max(1, len({d for d, _ in every})):.1f} a session, "
                  f"{sum(v.kind == 'before' for v in got.values())} moved before the news; {rate(set(got) & overnight)}")
    if a.list:
        for (day, t), x in sorted(alerts(reports, prices, usual, cn.DAYS_MOVE).items()):
            print(day, datetime.fromtimestamp(x.at, tz=timezone.utc).strftime("%H:%M"), t, x.kind, f"{x.pct:+.1f} S&P {x.market or 0:+.1f} |", ",".join(x.report.events), "|", x.report.headline.title[:110])


if __name__ == "__main__":
    main()
