"""Links found rather than listed: which stocks are moving far outside their habit together today, what to call them, and who speaks for each company.

Built 5 December 2026. A list of themes only finds what someone thought of; the owner asked for findings that are dynamic. Groups here come from the
day's unusual movers across the liquid universe, joined by how they have moved together and by headlines that name both; company names come from the
SEC alias table and people from the news itself. Pure; no I/O.
"""
from __future__ import annotations

import re
from collections import Counter
from itertools import combinations
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from shared.utils import stock_catalyst as sc
from shared.utils import theme_story as ts
from shared.utils import themes as th
from shared.utils.market_entities import is_place_or_commodity
from shared.utils.ordinary_names import is_only_a_word

GROUP_MIN = 3
GROUP_SHOWN = 8
MAX_GROUPS = 3
PAIR_CORR = 0.45                    # daily gaps to the market over the lookback that count as moving together
CO_MENTIONS = 2                     # or this many headlines naming both
LINK_SHARE = 0.4                    # a stock joins a group when it is tied to this share of it, so one bridge cannot chain two stories into one
LOOKBACK = 120
PERSON_MIN, PERSON_SHARE = 5, 0.6   # a person speaks for a company when most headlines naming them name it too
# Symbols that headlines write for something else: "appoints new COO" put Cooper Companies in a DocuSign story (5 Dec 2026). The company's name
# still ties a headline to it.
ACRONYMS = frozenset("COO CEO CFO CTO IPO EPS ETF FDA SEC USA GDP CPI API CAR ALL ARE NOW ONE OUT KEY EVERY LOW BIG TECH DAY NEW".split())

_SUFFIX = re.compile(r"[,.]|\b(INC|CORP|CORPORATION|CO|COMPANY|LTD|LIMITED|PLC|LLC|SA|NV|AG|SE|HOLDINGS?|GROUP|CLASS [A-C]|COMMON STOCK|THE|DE|MD|NEW)\b")
# A closed-end fund's registered name. The alias table also holds it with FUND cut off, so "China Fund, Inc." answered to "China" (24 Dec 2026).
_FUND = re.compile(r"\bFUNDS?\b")
_SECOND = frozenset({"TECHNOLOGIES", "TECHNOLOGY", "PLATFORMS", "SYSTEMS", "NETWORKS", "SEMICONDUCTOR", "MOTORS", "AIRLINES", "ENERGY"})
_GENERIC = frozenset("""american national first general united global international advanced applied digital capital energy financial health home
 service services solutions data cloud power resources industries brands trust fund bank partners point link core next open""".split())
_PERSON = re.compile(r"^[A-Z][a-z]+(?: [A-Z]\.)? [A-Z][a-z]+(?:-[A-Z][a-z]+)?$")
_NOT_PERSON = frozenset("""york street states reserve house senate exchange times journal market markets fund index average company group holdings
 technologies futures stocks capital energy bank china korea taiwan japan europe india friday monday tuesday wednesday thursday""".split())


def company_names(aliases: Mapping[str, str], tickers: Iterable[str]) -> Dict[str, Tuple[str, ...]]:
    """{ticker: lower-case names a headline would use}, from an alias table {NAME: TICKER}: legal endings removed, and the first word alone where the
    rest is generic ("DELL TECHNOLOGIES" is Dell in a headline). A fund answers only to a name that says it is one, and a country or a
    commodity is nobody's name."""
    wanted = {t.upper() for t in tickers}
    funds = {str(t).upper() for alias, t in aliases.items() if _FUND.search(str(alias).upper())}
    out: Dict[str, Set[str]] = {}
    for alias, ticker in aliases.items():
        t = str(ticker).upper()
        if t not in wanted:
            continue
        words = _SUFFIX.sub(" ", str(alias).upper()).split()
        if not words:
            continue
        name = " ".join(words).lower()
        if is_place_or_commodity(name) or (t in funds and not _FUND.search(name.upper())):
            continue
        if len(name) >= 4 and name not in _GENERIC:
            out.setdefault(t, set()).add(name)
        if len(words) == 2 and words[1] in _SECOND and len(words[0]) >= 4 and words[0].lower() not in _GENERIC:
            out[t].add(words[0].lower()) if t in out else out.setdefault(t, {words[0].lower()})
    return {t: tuple(sorted(v, key=len)) for t, v in out.items()}


def learned_people(headlines: Sequence[ts.Headline], tickers: Iterable[str]) -> Dict[str, Tuple[str, ...]]:
    """{ticker: people the news ties to it}: a two-word name among a headline's entities that mostly appears beside that one stock."""
    wanted = {t.upper() for t in tickers}
    total: Counter = Counter()
    beside: Dict[str, Counter] = {}
    for h in headlines:
        people = {n for n in h.names if _PERSON.match(n) and not (set(n.lower().split()) & _NOT_PERSON)}
        stocks = {n.upper() for n in h.names} & wanted
        for p in people:
            total[p] += 1
            for s in stocks:
                beside.setdefault(p, Counter())[s] += 1
    out: Dict[str, List[str]] = {}
    for person, n in total.items():
        if n >= PERSON_MIN and person in beside:
            ticker, with_it = beside[person].most_common(1)[0]
            if with_it / n >= PERSON_SHARE:
                out.setdefault(ticker, []).append(person.lower())
    return {t: tuple(sorted(v)) for t, v in out.items()}


def speaks_of(names: Mapping[str, Tuple[str, ...]], people: Mapping[str, Tuple[str, ...]], tickers: Iterable[str]) -> Dict[str, "re.Pattern[str]"]:
    """One compiled test per ticker: its symbol (capitals only), its names, and its people."""
    out: Dict[str, re.Pattern] = {}
    for t in tickers:
        words = set(names.get(t, ())) | set(people.get(t, ())) | set(sc.PEOPLE.get(t, ()))
        if t in ts.COMPANY_NAMES:
            words.add(ts.COMPANY_NAMES[t])
        parts = [rf"(?<![A-Za-z]){re.escape(t)}(?![A-Za-z])"] if len(t) >= 3 and t not in ACRONYMS else []
        if words:
            parts.append(r"(?i:(?<![A-Za-z])(?:" + "|".join(re.escape(w) for w in sorted(words, key=len, reverse=True)) + r")(?![a-z]))")
        if parts:
            out[t] = re.compile("|".join(parts))
    return out


def mentions(headlines: Sequence[ts.Headline], patterns: Mapping[str, "re.Pattern[str]"]) -> Dict[str, List[ts.Headline]]:
    """{ticker: headlines whose title speaks of it}; exchange notices left out."""
    usable = [h for h in headlines if not ts._NOISE.search(h.title)]
    return {t: [h for h in usable if p.search(h.title) and not is_only_a_word(t, h.title)] for t, p in patterns.items()}


def _corr(a: Sequence[float], b: Sequence[float]) -> float:
    n = len(a)
    ma, mb = sum(a) / n, sum(b) / n
    va = sum((x - ma) ** 2 for x in a)
    vb = sum((y - mb) ** 2 for y in b)
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (va * vb) ** 0.5 if va > 0 and vb > 0 else 0.0


def movers(closes: th.Closes, universe: Iterable[str]) -> Dict[str, Dict[str, float]]:
    """{ticker: today's unusual move} across the universe."""
    return {t: m for t in universe for m in [sc.unusual(t, closes)] if m is not None}


def groups(closes: th.Closes, moved: Mapping[str, Mapping[str, float]], said: Mapping[str, Sequence[ts.Headline]]) -> List[Dict[str, Any]]:
    """Today's unusual movers in the same direction that belong together, largest first. A tie is a past of moving together or headlines naming both."""
    days = th.sessions_of(closes)
    past = days[-LOOKBACK - 1:-1]
    series = {t: sc.day_moves(t, {th.BENCH: closes[th.BENCH], t: closes.get(t, {})}) for t in moved}
    ids = {t: {h.id for h in said.get(t, ())} for t in moved}

    def tie(a: str, b: str) -> Optional[str]:
        shared = [d for d in past if d in series[a] and d in series[b]]
        if len(shared) >= 60 and _corr([series[a][d][1] for d in shared], [series[b][d][1] for d in shared]) >= PAIR_CORR:
            return "moves with"
        return "named with" if len(ids[a] & ids[b]) >= CO_MENTIONS else None

    out: List[Dict[str, Any]] = []
    for sign in (-1.0, 1.0):
        pool = sorted((t for t in moved if sign * moved[t]["rel"] > 0), key=lambda t: -abs(moved[t]["z"]))
        ties = {frozenset(p): k for p in combinations(pool, 2) for k in [tie(*p)] if k}
        while pool:
            seed = max(pool, key=lambda t: (sum(1 for u in pool if frozenset((t, u)) in ties), abs(moved[t]["z"])))
            members = [seed]
            for t in sorted(pool, key=lambda t: -sum(1 for m in members if frozenset((t, m)) in ties)):
                if t not in members and sum(1 for m in members if frozenset((t, m)) in ties) >= max(1.0, LINK_SHARE * len(members)):
                    members.append(t)
            pool = [t for t in pool if t not in members]
            if len(members) >= GROUP_MIN:
                members.sort(key=lambda t: sign * -moved[t]["rel"])
                out.append({"sign": sign, "members": members, "mean_rel": sum(moved[t]["rel"] for t in members) / len(members),
                            "ties": Counter(k for p, k in ties.items() if p <= set(members))})
    return sorted(out, key=lambda g: -(len(g["members"]) * abs(g["mean_rel"])))[:MAX_GROUPS]


def moved_together(closes: th.Closes, a: str, b: str) -> bool:
    """True when two stocks' daily gaps to the market have tended to move together over the lookback before today."""
    days = th.sessions_of(closes)[-LOOKBACK - 1:-1]
    x, y = sc.day_moves(a, closes), sc.day_moves(b, closes)
    shared = [d for d in days if d in x and d in y]
    return len(shared) >= 60 and _corr([x[d][1] for d in shared], [y[d][1] for d in shared]) >= PAIR_CORR


def related(closes: th.Closes, said: Mapping[str, Sequence[ts.Headline]], a: str, b: str) -> bool:
    """True when something already ties two stocks: a shared basket, headlines naming both, or a past of moving together."""
    if any(a in t.members and b in t.members for t in th.THEMES):
        return True
    if len({h.id for h in said.get(a, ())} & {h.id for h in said.get(b, ())}) >= CO_MENTIONS:
        return True
    return moved_together(closes, a, b)


def listed_theme(members: Sequence[str]) -> Optional[str]:
    """The listed theme that already says this group, when most of it is in one."""
    for t in th.THEMES:
        if sum(1 for m in members if m in t.members) >= 0.7 * len(members):
            return t.key
    return None


def group_news(members: Sequence[str], said: Mapping[str, Sequence[ts.Headline]], names: Mapping[str, Tuple[str, ...]], direction: float
               ) -> Optional[Dict[str, Any]]:
    """What the news about the members shares: terms (their own names left out) and the headlines that carry them, preferring ones tied to more members."""
    own = {w for t in members for n in (*names.get(t, ()), ts.COMPANY_NAMES.get(t, ""), t.lower()) for w in n.split()}
    hits: Dict[str, Tuple[ts.Headline, Set[str]]] = {}
    for t in members:
        for h in said.get(t, ()):
            hits.setdefault(h.id, (h, set()))[1].add(t)
    if len(hits) < ts.MIN_HEADLINES:
        return None
    words: Dict[str, Set[str]] = {}
    for h, who in hits.values():
        for w in set(ts._words(h.title)) - own:
            words.setdefault(w, set()).update(who)
    terms = [w for w, who in sorted(words.items(), key=lambda kv: (-len(kv[1]), kv[0])) if len(who) >= 2][:4]
    way = ts._FALL if direction < 0 else ts._RISE
    ranked = sorted(hits.values(), key=lambda hw: (len(hw[1]) + sum(1 for w in terms if w in ts._words(hw[0].title)) + (2 if way.search(hw[0].title) else 0),
                                                   hw[0].at.timestamp()), reverse=True)
    drivers: List[ts.Headline] = []
    for h, _ in ranked:
        mine = set(ts._words(h.title))
        if all(len(mine & set(ts._words(d.title))) / max(1, len(mine)) < 0.5 for d in drivers):
            drivers.append(h)
        if len(drivers) == ts.DRIVERS_SHOWN:
            break
    return {"headlines": len(hits), "terms": terms, "drivers": drivers, "named": len({t for _, who in hits.values() for t in who})}


def group_title(g: Mapping[str, Any], news: Optional[Mapping[str, Any]]) -> str:
    way = "down" if g["sign"] < 0 else "up"
    who = ", ".join(g["members"][:4]) + (f" and {len(g['members']) - 4} more" if len(g["members"]) > 4 else "")
    about = f" around {', '.join(news['terms'][:3])}" if news and news["terms"] else ""
    return f"{len(g['members'])} stocks {way} together{about}: {who}"


def group_sentence(g: Mapping[str, Any], moved: Mapping[str, Mapping[str, float]]) -> str:
    way = "down" if g["sign"] < 0 else "up"
    each = ", ".join(f"{t} {ts.pct(moved[t]['own'])}" for t in g["members"][:GROUP_SHOWN])
    how = " and ".join(f"{n} pairs that have {k.split()[0]} each other" if k == "moves with" else f"{n} named together in the news"
                       for k, n in g["ties"].items())
    return f"Found today, not from a list: {len(g['members'])} stocks unusually {way}, averaging {ts.pct(g['mean_rel'])} against the S&P 500 ({how}). {each}."


__all__ = ["GROUP_MIN", "MAX_GROUPS", "company_names", "group_news", "group_sentence", "group_title", "groups", "learned_people", "listed_theme",
           "mentions", "moved_together", "movers", "related", "speaks_of"]
