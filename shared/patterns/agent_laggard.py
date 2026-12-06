"""The stock that has not moved yet: when news about one name has the stocks it reaches moving far more than usual, one that trades with them and barely
moved is named, and later it is said whether it then moved more than its usual. Size only, never which way. Registered before any finding:
reports/Agent laggard pre-registration - 5 Dec.md."""
from __future__ import annotations

from collections import defaultdict
from datetime import date
from statistics import median
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import agent_patterns as ap
from shared.utils import ripple as rp
from shared.utils import themes as th

QUIET, LOUD = 0.5, 1.5          # moves in units of the stock's own median move against the market over BASE sessions
BASE = 60
MIN_OTHERS = 3
CUSTOMERS_SQL = "SELECT supplier, customer_name, customer_ticker, pct FROM customer_links WHERE filed > $1"


def excess_before(closes: th.Closes, listed: Sequence[str], day: date) -> Tuple[Dict[str, List[float]], Dict[str, float]]:
    """({stock: its BASE daily moves less the market's before `day`}, {stock: its move on `day` less the market's}) for stocks priced throughout."""
    sessions = [d for d in th.sessions_of(closes) if d <= day][-(BASE + 2):]
    bench = closes.get(th.BENCH, {})
    if len(sessions) < BASE + 2 or sessions[-1] != day:
        return {}, {}
    history, moved = {}, {}
    for t in listed:
        series = closes.get(t, {})
        if all(series.get(d) and bench.get(d) for d in sessions):
            path = [(series[b] / series[a] - 1) - (bench[b] / bench[a] - 1) for a, b in zip(sessions, sessions[1:])]
            history[t], moved[t] = path[:-1], path[-1]
    return history, moved


def size_of(ticker: str, history: Mapping[str, Sequence[float]], moved: Mapping[str, float]) -> Optional[float]:
    usual = median(abs(x) for x in history[ticker]) if ticker in history else 0.0
    return abs(moved[ticker]) / usual if usual > 0 and ticker in moved else None


def detect(inputs: Inputs) -> List[Finding]:
    sessions = th.sessions_of(inputs.closes)
    if not sessions:
        return []
    day = sessions[-1]                                           # the last closed session: a laggard is only known after a close
    heads = [h for _, _, h in ap.items(rows_of(inputs, "headlines"))]
    listed = ap.stocks_of(inputs)
    history, moved = excess_before(inputs.closes, sorted(listed), day)
    if not history:
        return []
    customers: Dict[str, List[Tuple[str, float]]] = defaultdict(list)
    for r in rows_of(inputs, "customers"):
        for key in {str(r.get("customer_ticker") or "").upper(), str(r.get("customer_name") or "").upper()} - {""}:
            customers[key].append((str(r["supplier"]).upper(), float(r.get("pct") or 0)))
    out: List[Finding] = []
    for a in rp.alerts_for(day, heads, listed, customers, returns=history):
        group = [x["ticker"] for x in a["links"]] + [x["ticker"] for x in a["second"]]
        sizes = {t: s for t in group for s in [size_of(t, history, moved)] if s is not None}
        quiet = sorted((x for x in a["second"] if sizes.get(x["ticker"], LOUD) < QUIET), key=lambda x: sizes[x["ticker"]])
        for x in quiet:
            others = [s for t, s in sizes.items() if t != x["ticker"]]
            if len(others) < MIN_OTHERS or sum(others) / len(others) <= LOUD:
                continue
            t = x["ticker"]
            out.append(Finding(
                subject=t, session=day,
                headline=f"{t} barely moved while the stocks reached by news about {a['anchor']} moved {sum(others) / len(others):.1f}x their usual",
                cause=[f"The news: {ap.quoted(a['evidence'][0])}", f"{t} has traded with {', '.join(x['through'])} (correlation {x['correlation']})"],
                numbers={"anchor": a["anchor"], "own_size": round(sizes[t], 2), "others_size": round(sum(others) / len(others), 2), "others": len(others)},
                stocks=[t], checks=[Check(1, "whether it then moved more than its own usual")]))
            break                                                # one laggard a story
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    return ap.size_verdict(check, finding, inputs, larger_holds=True)


PATTERN = Pattern(id="agent_laggard", version=1, title="Not moved yet", claim="size", daily_cap=5, detect=detect, judge=judge,
                  queries=(ap.headlines(rp.LOOKBACK_DAYS + 4), Query("customers", CUSTOMERS_SQL, 800), ap.RANKED), needs_closes=True, every_minutes=360,
                  registration="reports/Agent laggard pre-registration - 5 Dec.md")
