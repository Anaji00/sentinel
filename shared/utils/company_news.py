"""News of a company's own event, beside what its stock did before and after it. Pure; no I/O. Behind HEADLINE_RULES_REPAIRED=1.

Two rules set a headline beside moves of the 24 hours before it, on any stock its theme touched: in 849 of 858 alerts of a week every move was older
than the headline, and one alert in five was about a large company at all. Here

  the company   is one the headline names, by its registered or its usual name, never one its theme exposes
  the event     is one that moves stocks: results, an outlook, a deal, a drug trial or approval, a change of chief, a cyberattack, a sale of shares
  the move      is the stock's against the S&P 500, from real prices, and said to be before or after the news
  one alert     a stock and trading session; the first that qualifies

Measured on the headlines and prices of 20 November to 31 December 2026 (scripts/company_news_replay.py), as the share of stocks that moved more than
their usual day from one close to the next opening. To 11 December: 41% with such an event, 23% with any other headline, 23% with none. After it: 29%,
11% and 8%. So a headline alone says nothing, and results and outlooks say most (44 to 50%). Contracts, ratings, buybacks and court cases did no better
than no headline at all in one half or both, and are left out; cyberattacks and sales of shares are too few to judge (13) and kept.

Most of the move is there before the headline is stored (66 of 92 alerts), mainly because results move a stock within minutes. That is said, never
counted as a reaction. After the alert itself 28 of 55 stocks still moved more than a usual day by the opening, but only 25 of them went on the same way,
so it says that a stock is moving and why, never where it goes. The tone tag the second old rule asked for told nothing: 54% of those stocks had fallen before the headline, 48% of the others.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import AbstractSet, FrozenSet, Iterable, List, Mapping, NamedTuple, Optional, Tuple

from shared.utils import breaking_news as bn
from shared.utils import headline_facts, story_memory, story_moves
from shared.utils.company_table import CompanyTable, companies_in
from shared.utils.market_session import us_session_day

AFTER_RULE, AFTER_NAME = "rule_company_news_then_move", "Stock Moved After Company News"
BEFORE_RULE, BEFORE_NAME = "rule_company_news_after_move", "Stock Had Moved Before Company News"
RULES = (AFTER_RULE, BEFORE_RULE)
REPLACES = frozenset({"rule_news_financial_impact", "syn_c55d469697"})

MIN_MOVE_PCT = 1.5                           # against the S&P 500
DAYS_MOVE = 0.75                             # and this many of the stock's usual daily swings, over a night or since the last close
HOUR_MOVE = 0.5                              # within an hour
MIN_DAYS = 20                                # daily closes a usual swing needs
CHECKS = (timedelta(minutes=15), timedelta(minutes=30), timedelta(minutes=60))
CLOSE_STALE = timedelta(minutes=30)
NEAR = 4                                     # words that may stand between "sues" and the company
MAX_TITLE = 160

_EVENTS = {name: re.compile(pattern, re.I) for name, pattern in {
    "results": r"\b(?:beats?|miss(?:es)?|tops?|in-line)\b.*\b(?:estimates?|expectations|consensus|eps|revenue|top-line|results)\b|\beps of\b|"
               r"\b(?:reports?|posts?) .*\b(?:results|earnings|sales|profit|loss|quarter)\b|\bq[1-4] (?:results|beat|earnings|revenue)\b|"
               r"\bquarterly (?:results|profit|loss)\b|\brevenue growth\b|\bafter (?:\w+ ){0,2}(?:earnings|results)\b",
    "outlook": r"\b(?:(?<![\u201c\"'\u2018])guidance|guides|outlook|forecasts?|warns? (?:of|on) (?:lower|weak|profit)|(?:profit|sales|20\d\d) warning|raises? .*target|expects? .*(?:revenue|eps|sales|comp))\b",
    "deal": r"\b(?:to (?:buy|acquire|sell|exit|merge)|agrees to (?:buy|acquire|sell|merge)|acqui(?:res?|sition)|buys\b.*(?:business|brand|company|stake)|merger|takeover|"
            r"end(?:s|ed|ing)? talks|nears deal|spin[- ]?off|bid for|buyout|sale of)\b",
    "trial": r"\b(?:fda|phase [123] (?:trial|stud\w+|results?|data)|(?:early|mid|late)-stage|topline|clinical trial|approv(?:es|ed|al)\b(?!.*\b(?:buybacks?|repurchase|dividend|stock split)\b)|trial (?:data|results?|win|failure|setback))\b",
    "chief": r"\b(?:ceo|cfo|chief executive|chairman)\b.*\b(?:steps? down|resigns?|ousted|retires?|appoint\w*|reinstat\w+|successor|departs?|fired)\b|"
             r"\b(?:names?|appoints?|reinstates?|ousts?|replaces?)\b.*\b(?:ceo|cfo|chief executive)\b",
    "cyber": r"\b(?:cyber ?(?:incident|attack|breach)|cyberattack|data breach|hacked|hackers (?:stole|breached))\b",
    "shares": r"\b(?:share sales?|stock offering|share offering|secondary offering|convertible (?:notes|bonds|debt)|dilut\w+)\b",
}.items()}
WORDS: Mapping[str, str] = {"results": "results", "outlook": "an outlook", "deal": "a deal", "trial": "a trial or approval", "chief": "a change of chief",
                            "cyber": "a cyberattack", "shares": "a sale of new shares"}

# Advice, a broker's call, a market recap or a guess: about a company, but nothing it did or suffered.
_COMMENT = re.compile(
    r"stock market today|live coverage|\bstocks? (?:to buy|slides? as market|sinks? as market|dips? while|drops? despite|declines? while)|"
    r"(?:dips?|declines?|drop|fall|rises?|gains?|advances?) (?:more than|but trails|but underperforms|higher than|while market)|(?:bigger|larger|significant) (?:fall|drop|dip|decline) than|"
    r"laps the (?:stock )?market|outpaces|what (?:you|investors) (?:should|need)|what to expect|(?:key|important) (?:facts|insights)|some (?:facts|information)|explain today|closing bell|"
    r"premarket movers|biggest moves|midday stories|stocks? (?:soared|were mixed|plummet)|insider trades|cramer|burry|buffett|cathie wood|hedge funds?|valuation|overvalued|undervalued|"
    r"prediction:|a buy\b|best (?:stocks?|names)|top[- ]?(?:stocks?|ranked)|dividend stocks?|\$[\d,]+ invested|analyst calls|earnings preview|set to report|ahead of earnings|"
    r"momentum grade|quant rating|price target|stock target|(?:option income|covered call) |(?:winning|losing) streak|straight sessions?|consecutive session|52-week|best-performing|"
    r"is it time|my take|\bbull(?:s|ish)?\b|\bbear(?:s|ish)?\b|\bnasdaq\b|\bdow\b|s&p|\bfutures\b|wall street|year[- ]end|retirees|years? ago|investment outlook|growth outlook|opportunity|"
    r"(?:cut|raised|lowered|upgraded|downgraded|moved) to (?:buy|sell|hold|neutral|overweight|underweight|outperform)|(?:time|reasons?) to (?:buy|sell)|to (?:buy|sell) now|tax-loss|"
    r"upgrad\w+|downgrad\w+|(?:raises|lowers|cuts) target|transcript|top \w+ stock|as .* earnings approach|analysts?|strategists?|\b(?:could|may|might|should|would|wants?|wanted)\b", re.I)

# Company names that open or fill ordinary headlines: "British police", "Public Benefits", "Five-Year Low". They count only with a ticker beside them.
_EVERYDAY = frozenset({"BRITISH", "FIVE", "PUBLIC", "SE", "SEA", "STERLING", "TECH", "VIKING", "STRATEGY", "MOVES", "PERMIAN", "FIRST", "LIBERTY", "NATIONAL", "AMERICAN"})
_OPENS_ONLY = frozenset({"TARGET", "GAP", "BLOCK", "SQUARE", "VISA", "3M"})   # "Target to buy", never "Hackers Target" or "sells 3M shares"
# "Tesla and GM battery supplier LG Energy Solution halts production"
_SOMEBODY_ELSE = re.compile(r"\s+(?:and \w+ )?(?:\w+ )?(?:suppliers?|vendors?|rivals?|partners?|customers?|investors?|founder)\b", re.I)
_WORD = re.compile(r"[\w$&.'\u2019-]+")


SESSION, OUTSIDE, OPENING = "session", "outside", "opening"


class Look(NamedTuple):
    at: datetime
    when: str                                # in the session of the news, in late or early trading, or a quarter of an hour into the next session


@dataclass(frozen=True)
class Report:
    """One headline about one company's own event."""
    headline: bn.Headline
    ticker: str
    events: Tuple[str, ...]

    @property
    def told(self) -> datetime:
        return datetime.fromtimestamp(self.headline.at, tz=timezone.utc)

    @property
    def session(self) -> date:
        """The trading session in which the move after it is read."""
        return story_moves.look_at(self.told)[0].astimezone(story_moves.NY).date()


def _is_name(title: str, said: str) -> bool:
    bare = said.upper().strip(" .,'\u2019").removesuffix("'S").removesuffix("\u2019S")
    if bare in _OPENS_ONLY:
        return title.lstrip().upper().startswith(bare)
    return bare not in _EVERYDAY


def _tells(title: str, said: str, pattern: "re.Pattern[str]") -> bool:
    """Whether the event is this company's: it is named before the event ends, or within a few words after ("FTC sues to block Cintas")."""
    m, at = pattern.search(title), title.find(said)
    if at >= 0 and _SOMEBODY_ELSE.match(title, at + len(said)):
        return False
    return m is not None and at >= 0 and (at < m.end() or len(_WORD.findall(title[m.end():at])) <= NEAR)


def reports(h: bn.Headline, table: CompanyTable, listed: AbstractSet[str]) -> List[Report]:
    """What the headline reports of large listed companies: the first it names, or the first two of a deal."""
    if not bn.is_news(h) or _COMMENT.search(h.title):
        return []
    named = [(t, said) for t, said in companies_in(h.title, table) if t in listed and t not in bn.NOT_SUBJECTS and _is_name(h.title, said)]
    out: List[Report] = []
    for place, (ticker, said) in enumerate(named[:2]):
        events = tuple(name for name, pattern in _EVENTS.items() if (place == 0 or name == "deal") and _tells(h.title, said, pattern))
        if events:
            out.append(Report(h, ticker, events))
    return out


def rank(r: Report) -> int:
    """Which of several reports on one stock an alert is hung on: results first, in the order the events are listed."""
    return min(list(_EVENTS).index(e) for e in r.events)


def recap(h: bn.Headline) -> bool:
    """Whether the headline itself tells of a price move: what follows it is no answer to it."""
    return any(f.what == "price_move" for f in headline_facts.read(h.title)[0])


def last_close(told: datetime) -> datetime:
    """The end of the last session that had closed when the headline was published."""
    here = told.astimezone(story_moves.NY)
    day = here.date()
    while not (us_session_day(day) and story_moves.close_of(day) <= here):
        day -= timedelta(days=1)
    return story_moves.close_of(day).astimezone(timezone.utc)


def looks(told: datetime) -> List[Look]:
    """When to read the move after it: a quarter, half and whole hour later, in late and early trading as well, and then at the next opening."""
    at, same_session = story_moves.look_at(told)
    soon = [told + c for c in CHECKS if told + c <= at]
    if same_session:
        return [Look(t, SESSION) for t in soon or [at]]
    return [*(Look(t, OUTSIDE) for t in soon if t < at - story_moves.SETTLE), Look(at, OPENING)]


def enough(pct: Optional[float], market: Optional[float], swing_pct: Optional[float], days: float) -> bool:
    """Whether the stock itself moved, and by more than the market did, for this stock and for anybody. Without the market or a usual swing nothing is
    said; nor of a stock that stood still while the market moved ("up 0.3%, S&P 500 +2.7%")."""
    if pct is None or market is None or not swing_pct or abs(pct) < MIN_MOVE_PCT:
        return False
    own = (pct - market) if pct > 0 else (market - pct)
    return own >= max(MIN_MOVE_PCT, days * swing_pct)


def same_story(h: bn.Headline, ids: Iterable[str], titles: Iterable[str]) -> bool:
    """Whether another alert, which cites these articles, told this story already."""
    if h.id in {str(i) for i in ids}:
        return True
    mine = h.words
    for title in titles:
        theirs: FrozenSet[str] = story_memory.words(str(title))
        both = len(mine & theirs)
        if both >= bn.TURN_SHARED and both >= bn.TURN_SHARE * min(len(mine), len(theirs)):
            return True
    return False


def _beside(market: Optional[float]) -> str:
    return "" if market is None else ", S&P 500 flat" if abs(market) < 0.05 else f", S&P 500 {market:+.1f}%"


def _went(pct: float) -> str:
    return f"{'up' if pct > 0 else 'down'} {abs(pct):.1f}%"


def after_line(r: Report, pct: float, market: Optional[float], look: Look) -> str:
    """"DRI up 4.7% from the last price before this news to 15 minutes into the session, S&P 500 flat: Darden ..."."""
    when = ("from the last price before this news to 15 minutes into the session" if look.when == OPENING else
            f"in the {round((look.at - r.told).total_seconds() / 60)} minutes after this news{' outside trading hours' if look.when == OUTSIDE else ''}")
    return f"{r.ticker} {_went(pct)} {when}{_beside(market)}: {r.headline.title[:MAX_TITLE]}"


def before_line(r: Report, pct: float, market: Optional[float]) -> str:
    """"CRM was already down 8.9% since the last close when this news was published, S&P 500 +0.2%: Salesforce ..."."""
    return f"{r.ticker} was already {_went(pct)} since the last close when this news was published{_beside(market)}: {r.headline.title[:MAX_TITLE]}"


def description(r: Report, line: str, before: Optional[float], swing_pct: float, others: Iterable[str]) -> str:
    lines = [line, f"Published {r.told:%d %b %H:%M} UTC, {r.headline.source}. About {' and '.join(WORDS[e] for e in r.events)}."]
    if before is not None and "was already" not in line:
        lines.append(f"Before it, {r.ticker} was {'little changed' if abs(before) < story_moves.FLAT_PCT else _went(before)} since the last close.")
    lines.append(f"On a usual day {r.ticker} moves about {swing_pct:.1f}%.")
    lines += [f"Also published: {t}" for t in others]
    return "\n".join(lines)


__all__ = ["AFTER_NAME", "AFTER_RULE", "BEFORE_NAME", "BEFORE_RULE", "CLOSE_STALE", "DAYS_MOVE", "HOUR_MOVE", "Look", "MIN_DAYS", "OPENING", "OUTSIDE", "REPLACES", "RULES",
           "Report", "SESSION", "after_line", "before_line", "description", "enough", "last_close", "looks", "rank", "recap", "reports", "same_story"]
