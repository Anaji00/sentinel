"""What a headline says happened, to whom, in which direction and with what numbers (24 December 2026). Pure, no model call.

A headline was stored as text, a score and a word-count tone, so nothing downstream could tell a rate rise from a rate cut, or a deal that was
signed from one that was denied. Each rule below names one kind of event and is written to stay silent when unsure: most headlines state none
of these kinds and return no facts.

The reading is about the event, not the share price: `direction` is which way the thing itself went (rates up, guidance down). `tone` is
whether it is good or bad for the subject. Nothing here scores an event or raises an alert; shared/utils/corroboration.py uses it to tell a
second report from an opposite one, and the rest is stored beside the headline.
"""
from __future__ import annotations

import html
import re
from typing import Callable, List, NamedTuple, Optional, Sequence, Tuple

from shared.models.events import HeadlineFact, HeadlineNumber
from shared.utils.market_entities import strip_wire_tags

MAX_FACTS = 3
MAX_NUMBERS = 4
_MAX_CHARS = 300

UP, DOWN = "up", "down"

_RISE = (r"(?:rises?|rose|rising|risen|climb(?:s|ed|ing)?|gain(?:s|ed|ing)?|jump(?:s|ed|ing)?|surg(?:e|es|ed|ing)|soar(?:s|ed|ing)?|"
         r"rall(?:y|ies|ied|ying)|advanc(?:e|es|ed|ing)|spik(?:e|es|ed|ing)|rebound(?:s|ed|ing)?|bounc(?:e|es|ed)\s+back|recover(?:s|ed|ing)?|skyrocket(?:s|ed|ing)?|"
         r"swell(?:s|ed)?|widen(?:s|ed)?|increas(?:e|es|ed|ing)|grow(?:s|ing)?|grew|doubl(?:e|es|ed)|tripl(?:e|es|ed)|"
         r"accelerat(?:e|es|ed|ing)|(?:move|end|close|open|finish|trade|edge|inch|tick|go)(?:s|es|d|ed)?\s+(?:up|higher)|"
         r"(?:is|are|was|were)\s+(?:up|higher)|up|higher|(?:hits?|reach(?:es|ed)?|at)\s+(?:an?\s+|its\s+)?(?:[\w-]+\s+){0,2}highs?)")
_FALL = (r"(?:falls?|fell|falling|fallen|drop(?:s|ped|ping)?|slid(?:e|es|ing)?|sinks?|sank|sinking|tumbl(?:e|es|ed|ing)|plung(?:e|es|ed|ing)|"
         r"slump(?:s|ed|ing)?|dives?|dived|dove|diving|los(?:e|es|ing)|lost|declin(?:e|es|ed|ing)|retreat(?:s|ed|ing)?|plummet(?:s|ed|ing)?|"
         r"crash(?:es|ed|ing)?|slip(?:s|ped|ping)?|dip(?:s|ped)?|eas(?:e|es|ed|ing)|shrink(?:s|ing)?|shrank|narrow(?:s|ed)?|"
         r"decreas(?:e|es|ed|ing)|contract(?:s|ed)|weaken(?:s|ed|ing)?|slow(?:s|ed|ing)?|cool(?:s|ed|ing)?|halv(?:e|es|ed)|"
         r"(?:move|end|close|open|finish|trade|edge|inch|tick|go)(?:s|es|d|ed)?\s+(?:down|lower)|"
         r"(?:is|are|was|were)\s+(?:down|lower)|down|lower|(?:hits?|reach(?:es|ed)?|at)\s+(?:an?\s+|its\s+)?(?:[\w-]+\s+){0,2}lows?)")
_RAISE = r"(?:rais(?:e|es|ed|ing)|hik(?:e|es|ed|ing)|lift(?:s|ed|ing)?|boost(?:s|ed|ing)?|increas(?:e|es|ed|ing)|ups|upped)"
_CUT = r"(?:cut(?:s|ting)?|lower(?:s|ed|ing)?|slash(?:es|ed|ing)?|reduc(?:e|es|ed|ing)|trim(?:s|med|ming)?|eas(?:e|es|ed|ing))"
# A few words between a verb and its object ("cuts its full-year profit forecast"), never across a clause.
_GAP = r"(?:\s+(?!as\b|after\b|amid\b|but\b|while\b|despite\b|on\b|and\b)[\w$%.'&/-]+){0,5}?\s+"
_RATES = r"(?:(?:key|interest|policy|benchmark|lending|repo|bank|base|cash|overnight|discount|borrowing|federal funds|prime)\s+){1,3}(?:rates?|costs)"
_CENTRAL_BANK = (r"(?:Fed|Federal Reserve|FOMC|ECB|European Central Bank|BoE|Bank of England|BoJ|BOJ|Bank of Japan|PBOC|PBoC|RBI|RBA|RBNZ|SNB|BoC|"
                 r"Bank of Canada|Bank of Korea|Riksbank|Norges Bank|Banxico|[Cc]entral [Bb]ank)")
_EARNINGS = (r"(?:(?:net|operating|pre-?tax|gross|quarterly|annual|full-year|first|second|third|fourth|half|quarter|q[1-4]|h[12]|core|adjusted)[\s-]+)*"
             r"(?:profits?|earnings|net income|income|eps|ebitda|revenues?|sales|results|net|pat)")
_ESTIMATE = r"(?:estimates?|expectations?|forecasts?|views?|consensus|the street|street|outlook|targets?|hopes)"
_OUTLOOK = r"(?:guidance|outlook|(?:profit|earnings|sales|revenue|growth|full-year|annual|gdp)\s+(?:forecasts?|outlook|targets?|views?|estimates?)|forecasts?)"
_ECONOMY = (r"(?:inflation|cpi|ppi|consumer prices|producer prices|wholesale prices|retail sales|gdp|economic growth|economy|payrolls|unemployment(?:\s+rate)?|"
            r"jobless(?:\s+(?:claims|rate))?|housing starts|home sales|house prices|home prices|factory (?:orders|output|activity)|"
            r"industrial (?:output|production)|manufacturing(?:\s+activity)?|durable(?:[\s-]goods)?(?:\s+orders)?|consumer (?:confidence|sentiment|spending)|"
            r"trade (?:deficit|gap|surplus)|current account deficit|exports|imports|pmi|wages|job openings|business confidence|core sector growth)")
# Economic readings whose rise is bad news.
_WORSE_UP = re.compile(r"\b(?:inflation|cpi|ppi|consumer prices|producer prices|wholesale prices|unemployment|jobless|deficit|gap)\b", re.I)
_PRICED = (r"(?:shares?|stocks?|equit(?:y|ies)|futures|bonds?|treasur(?:y|ies)|yields?|dollar|euro|yen|pound|sterling|rupee|yuan|won|franc|peso|rand|lira|"
           r"rouble|ruble|crude|oil(?:\s+prices?)?|brent|wti|gold|silver|copper|platinum|palladium|aluminium|aluminum|zinc|nickel|natural gas|gas prices?|"
           r"gasoline(?:\s+prices)?|wheat|corn|soybeans?|sugar|coffee|cocoa|cotton|bitcoin|ether(?:eum)?|crypto(?:currencies)?|nikkei|ftse|dax|cac|"
           r"sensex|nifty|kospi|hang seng|dow|nasdaq|s&p(?:\s+500)?|russell 2000|tsx|wall street|wall st|markets?|prices?|index|adrs?)")
# "Oil stockpiles drop" is not oil dropping.
_NOT_PRICE = (r"stockpiles?|inventor(?:y|ies)|imports?|exports?|output|production|demand|offtake|supply|supplies|consumption|sales|volumes?|reserves|shipments?|rigs?|"
              r"traders?|investors?|analysts?|funds?|holdings?|inflows?|outflows?|volume|shorts?|bulls?|bears?|makers?|producers?|firms?|giants?|companies")
_PEOPLE_LOST = r"(?:\d[\d,]*|dozens?|scores|hundreds|thousands)"
_JOBS = r"(?:jobs?|workers|staff|employees|workforce|positions|headcount|roles)"
_CHIEF = r"(?:ceo|cfo|coo|chief executive(?: officer)?|chief financial officer|chairman|chairwoman|chair|president|boss|finance chief|md|managing director)"


class _Rule(NamedTuple):
    what: str
    direction: Optional[str]
    tone: Optional[int]
    pattern: "re.Pattern[str]"
    # Where the subject stands: "before" the match, "object" (named group `who`), or "none".
    subject: str = "before"


def _r(what: str, direction: Optional[str], tone: Optional[int], pattern: str, subject: str = "before", flags: int = re.I) -> _Rule:
    return _Rule(what, direction, tone, re.compile(pattern, flags), subject)


_NAME = r"(?P<who>[A-Z0-9][\w&.'’-]*(?:\s+(?:of\s+|&\s+)?[A-Z0-9][\w&.'’-]*){0,4})"

# In order: a rule's words are taken before a later rule can read them again.
_RULES: Tuple[_Rule, ...] = (
    # ── Central banks ──
    _r("policy_rate", None, None, rf"\b(?:{_CENTRAL_BANK})\b.{{0,40}}?\b(?i:hold(?:s|ing)?|keep(?:s|ing)?|kept|held|leave(?:s)?|left|maintain(?:s|ed)?|pause(?:s|d)?)\b"
       rf".{{0,30}}?\b(?i:rates?|repo|policy)\b", "bank", 0),
    _r("policy_rate", UP, None, rf"\b(?:{_CENTRAL_BANK})\b.{{0,40}}?\b(?i:{_RAISE}).{{0,40}}?\b(?i:rates?|repo|borrowing costs)\b", "bank", 0),
    _r("policy_rate", DOWN, None, rf"\b(?:{_CENTRAL_BANK})\b.{{0,40}}?\b(?i:{_CUT}).{{0,40}}?\b(?i:rates?|repo|borrowing costs)\b", "bank", 0),
    _r("policy_rate", UP, None, rf"\b{_RAISE}\s+(?:its\s+|the\s+)?(?:key\s+|main\s+)?{_RATES}\b"),
    _r("policy_rate", DOWN, None, rf"\b{_CUT}\s+(?:its\s+|the\s+)?(?:key\s+|main\s+)?{_RATES}\b"),
    # ── Ratings and targets: the company rated is the subject, not the broker ──
    _r("price_target", UP, 1, rf"\bprice target\b(?:\s+(?:on|for|of)\s+{_NAME})?.{{0,20}}?\b(?i:raised|lifted|hiked|increased|boosted)\b", "object"),
    _r("price_target", DOWN, -1, rf"\bprice target\b(?:\s+(?:on|for|of)\s+{_NAME})?.{{0,20}}?\b(?i:cut|lowered|slashed|reduced|trimmed)\b", "object"),
    _r("price_target", UP, 1, rf"\b(?i:{_RAISE})(?:\s+{_NAME})?\s+(?i:(?:stock\s+|share\s+)?price target)(?:\s+(?i:on|for)\s+(?P<who2>[A-Z][\w&.'’-]*(?:\s+[A-Z][\w&.'’-]*){{0,3}}))?", "object", 0),
    _r("price_target", DOWN, -1, rf"\b(?i:{_CUT})(?:\s+{_NAME})?\s+(?i:(?:stock\s+|share\s+)?price target)(?:\s+(?i:on|for)\s+(?P<who2>[A-Z][\w&.'’-]*(?:\s+[A-Z][\w&.'’-]*){{0,3}}))?", "object", 0),
    _r("rating", UP, 1, r"\b(?i:(?:is |gets? |was )?upgraded|(?:wins|gets|receives) (?:an? )?upgrade)\b(?=.{0,30}\b(?i:to|by|from|at)\b)"),
    _r("rating", DOWN, -1, r"\b(?i:(?:is |gets? |was )?downgraded(?=.{0,30}\b(?:to|by|from|at|on)\b)|(?:suffers|gets|receives|hit by) (?:an? )?(?:[\w-]+ )?downgrade)\b"),
    _r("rating", UP, 1, rf"\b(?i:upgrades?)\s+(?:(?i:shares of|rating on|stock of)\s+)?{_NAME}(?=\s+(?i:to|on|from|after|as|stock|shares|citing)\b|\s*[,:;]|\s*$)", "object", 0),
    _r("rating", DOWN, -1, rf"\b(?i:downgrades?)\s+(?:(?i:shares of|rating on|stock of)\s+)?{_NAME}(?=\s+(?i:to|on|from|after|as|stock|shares|citing)\b|\s*[,:;]|\s*$)", "object", 0),
    _r("rating", UP, 1, rf"\b(?i:raises|raised|lifts|boosts|upgrades)\s+(?i:(?:credit\s+|debt\s+)?(?:outlook|ratings?)\s+(?:on|for|of))\s+{_NAME}", "object", 0),
    _r("rating", DOWN, -1, rf"\b(?i:cuts|cut|lowers|lowered|downgrades)\s+(?i:(?:credit\s+|debt\s+)?(?:outlook|ratings?)\s+(?:on|for|of))\s+{_NAME}", "object", 0),
    _r("rating", UP, 1, rf"\b(?:Moody's|Fitch|S&P)\s+(?i:raises|lifts|upgrades)\s+{_NAME}\s+(?i:(?:[\w-]+\s+){{0,3}}(?:ratings?|outlook))\b", "object", 0),
    _r("rating", DOWN, -1, rf"\b(?:Moody's|Fitch|S&P)\s+(?i:cuts|lowers|downgrades)\s+{_NAME}\s+(?i:(?:[\w-]+\s+){{0,3}}(?:ratings?|outlook))\b", "object", 0),
    # ── Results against what was expected, then guidance, then the results themselves ──
    _r("earnings", UP, 1, rf"\b(?:beat(?:s|ing)?|top(?:s|ped)?|exceed(?:s|ed)?|surpass(?:es|ed)?|smash(?:es|ed)?)\b{_GAP}?(?:\s*{_ESTIMATE}|\s*{_EARNINGS})\b"),
    _r("earnings", UP, 1, rf"\b{_EARNINGS}\s+(?:beats?|tops?|above|exceeds?|better than)\b"),
    _r("earnings", DOWN, -1, rf"\b(?:miss(?:es|ed)?|lag(?:s|ged)?|trail(?:s|ed)?|(?:falls?|fell|come|comes|came)\s+short\s+of)\b{_GAP}?(?:\s*{_ESTIMATE}|\s*{_EARNINGS})\b"),
    _r("earnings", DOWN, -1, rf"\b{_EARNINGS}\s+(?:miss(?:es)?|disappoints?|below|short of|worse than)\b"),
    _r("guidance", UP, 1, rf"\b{_RAISE}\b{_GAP}?\s*{_OUTLOOK}\b"),
    _r("guidance", DOWN, -1, rf"\b{_CUT}\b{_GAP}?\s*{_OUTLOOK}\b"),
    _r("guidance", UP, 1, rf"\b{_OUTLOOK}\s+(?:is\s+|was\s+)?(?:raised|lifted|hiked|upgraded)\b"),
    _r("guidance", DOWN, -1, rf"\b(?:{_OUTLOOK}\s+(?:is\s+|was\s+)?(?:cut|lowered|slashed|trimmed)|(?:profit|earnings|sales|revenue)\s+warning|"
       rf"warns?\s+(?:on|of|about)\s+(?:(?:lower|weak|weaker|q[1-4]|quarterly|annual|full-year|its|third-quarter|fourth-quarter)\s+)*(?:profits?|earnings|sales|revenue))\b"),
    # ── Capital ──
    _r("dividend", UP, 1, rf"\b(?:{_RAISE}\b{_GAP}?\s*(?:dividends?|payout)|(?:declares?|announces?)\s+(?:an?\s+)?special dividend|dividend\s+(?:increase|hike|raised))\b"),
    _r("dividend", DOWN, -1, rf"\b(?:{_CUT}\b{_GAP}?\s*(?:dividends?|payout)|(?:suspends?|scraps?|halts?|omits?|axes)\s+(?:its\s+)?(?:quarterly\s+)?dividends?|dividend\s+(?:cut|suspended))\b"),
    _r("buyback", UP, 1, r"\b(?:(?:share|stock)\s+(?:buy-?backs?|repurchases?)|buy-?backs?|(?:to\s+)?(?:buy|buys|buying|repurchase|repurchases)\s+(?:back\s+)?(?:up to\s+)?(?:[$€£\w.,-]+\s+){0,4}(?:of\s+)?(?:its\s+own|own|its)\s+(?:shares|stock))\b"),
    _r("share_sale", None, -1, r"\b(?:prices?|announces?|launches|files? for|completes?|proposes?)\s+(?:an?\s+|its\s+)?(?:[$€£\w.,-]+\s+){0,4}(?:public|share|stock|secondary|equity|convertible(?:\s+notes?)?)\s+offering\b"),
    _r("ipo", None, None, r"\b(?:ipo|initial public offering|goes public|go public|going public|market debut|trading debut|debuts\s+(?:at|on)|lists\s+on)\b"),
    # ── Corporate events ──
    _r("bankruptcy", None, -1, r"\b(?:files?\s+for\s+(?:chapter\s+(?:7|11)|bankruptcy|administration|insolvency)|filed\s+for\s+(?:chapter\s+(?:7|11)|bankruptcy)|"
       r"(?:declares?|enters?|seeks?)\s+(?:bankruptcy|administration|insolvency)|goes?\s+bankrupt|(?:goes|went)\s+bust|chapter\s+11)\b"),
    _r("deal", DOWN, None, r"\b(?:(?:deal|merger|takeover|talks|bid|buyout|acquisition)\s+(?:collapses?|collapsed|falls?\s+(?:through|apart)|fell\s+(?:through|apart)|ends?|ended|terminated|"
       r"blocked|scrapped|called off|is off)|(?:scraps?|abandons?|terminates?|ends?|calls?\s+off|drops?|blocks?|withdraws?|walks?\s+away\s+from|pulls?\s+out\s+of|rejects?)\s+(?:[\w$€£.,'&-]+\s+){0,6}?"
       r"(?:deal|merger|takeover|bid|buyout|acquisition|offer))\b"),
    _r("stake", UP, None, r"\b(?:(?:buy|buys|bought|acquires?|acquired|takes?|took|builds?|built|raises?|raised|increases?|picks?\s+up|ups|hikes?|to\s+buy|to\s+acquire|discloses?|reveals?)\s+(?:an?\s+|its\s+|more\s+)?(?:[\w$€£.,%-]+\s+){0,5}(?:stake|holding)s?)\b"),
    _r("stake", DOWN, None, r"\b(?:(?:sells?|sold|to\s+sell|cuts?|reduces?|trims?|dumps?|exits?|offloads?|divests?)\s+(?:its\s+|an?\s+|his\s+|her\s+|entire\s+)*(?:[\w$€£.,%-]+\s+){0,5}(?:stake|holding)s?)\b"),
    _r("deal", UP, None, r"\b(?:(?:to\s+|will\s+|agrees\s+to\s+|set\s+to\s+|in\s+talks\s+to\s+)?(?:acquires?|acquired|takes?\s+over(?!\s+(?:as|from)\b)|merges?(?:\s+with)?|buys\s+out|snaps?\s+up)|"
       r"(?:completes?|closes|seals|announces|agrees|signs|strikes)\s+(?:an?\s+|its\s+|the\s+)?(?:[\w$€£.,'&-]+\s+){0,6}?(?:acquisition|merger|takeover|buyout)|"
       r"(?:merger|takeover|buyout|acquisition)\s+(?:of|with|talks|bid|offer|deal|agreement))\b"),
    _r("deal", UP, None, r"\b(?i:to buy|buys|will buy|agrees to buy|in talks to buy|bids for|bought)\s+(?!(?i:back|time|more|into|gold|dollars|bonds|shares|stock|stocks|oil|votes|homes?|cars?|on|in|the dip)\b)"
       r"(?:(?i:the|us|uk|rival|smaller|chipmaker|startup|firm|maker)\s+)*[A-Z$€£][\w&.'’-]*", "before", 0),
    _r("contract", UP, 1, r"\b(?:wins?|won|bags?|bagged|secures?|secured|lands?|landed|awarded|gets|signs?|inks?)\s+(?:an?\s+|its\s+|the\s+)?(?:[\w$€£.,'&/-]+\s+){0,6}?(?:contracts?|orders?|supply (?:deal|agreement))\b"),
    _r("layoffs", None, -1, rf"\b(?:lay(?:s|ing)?\s*-?offs?|laid\s+off|job\s+cuts|(?:cut(?:s|ting)?|slash(?:es|ing)?|ax(?:e|es|ing)|eliminat(?:e|es|ing)|shed(?:s|ding)?|sack(?:s|ed)?|trim(?:s|ming)?|fir(?:e|es|ing))"
       rf"\s+(?:about\s+|up to\s+|nearly\s+|over\s+|more than\s+|another\s+|some\s+|its\s+|global\s+)*(?:[\d,.%]+\s*(?:pct|percent|per cent|k)?\s+(?:of\s+)?(?:its\s+)?)?(?:more\s+|global\s+|us\s+)*{_JOBS})\b"),
    _r("strike", None, -1, r"\b(?:(?:workers|unions?|machinists|employees|staff|drivers|nurses|pilots|dockworkers|miners|members|teamsters|uaw)\b(?:\s+\w+){0,4}?\s+(?:go\s+on\s+|on\s+|vote\s+(?:to\s+|for\s+)|threaten\s+(?:to\s+)?|begin\s+|launch\s+|to\s+)?strike|"
       r"strike\s+(?:by|at)\s+(?:\w+\s+){0,3}(?:workers|union|machinists|employees|plants?|factor(?:y|ies)|ports?|mines?)|walkout|work\s+stoppage)\b"),
    _r("executive_change", None, None, rf"\b(?:{_CHIEF}\b(?:\s+[A-Z][\w.'’-]+){{0,3}}\s+(?:to\s+)?(?:resigns?|resigned|steps?\s+down|quits?|retires?|leaves?|exits?|departs?|ousted|fired|out)|"
       rf"(?:names?|appoints?|hires?|taps|picks|replaces?|ousts?|fires?)\s+(?:[\w.'’-]+\s+){{0,6}}?(?:as\s+)?(?:new\s+|its\s+|interim\s+|next\s+)*{_CHIEF}|(?:appointed|named)\s+(?:as\s+)?(?:the\s+|new\s+|its\s+|interim\s+)*{_CHIEF}|"
       rf"(?:names?|appoints?)\s+(?:[\w.'’-]+\s+){{1,4}}(?:as\s+)(?:\w+\s+)?{_CHIEF}|(?:executives?|directors?)\s+(?:resigns?|quits?|leaves?|ousted))\b"),
    _r("recall", None, -1, r"\b(?:recalls?\s+(?:about\s+|nearly\s+|over\s+|more than\s+|some\s+|up to\s+)?(?:[\d,.]+|million|thousands|vehicles|cars|products|all|its|certain)|recalling|(?:vehicle|car|product|safety|food)\s+recalls?)\b"),
    _r("regulator_decision", UP, 1, r"\b(?:(?:wins?|won|gets?|got|receives?|secures?|gains?|granted|obtains?|bags)\s+(?:[\w.'&/-]+\s+){0,4}?(?:approval|clearance|nod|green light|go-ahead|licen[cs]e)|"
       r"(?:fda|ema|eu|regulators?|ftc|fcc|sec|cma)\s+(?:approves?|clears?|authoriz(?:e|es)|okays?|greenlights?)|approved\s+by\s+(?:the\s+)?(?:fda|ema|eu|regulators?))\b"),
    _r("regulator_decision", DOWN, -1, r"\b(?:(?:fda|ema|eu|regulators?|ftc|fcc|sec|cma)\s+(?:rejects?|den(?:ies|y)|declines?\s+to\s+approve|blocks?|refuses?|bans?)|"
       r"(?:denied|fails?\s+to\s+win|refused|loses?)\s+(?:[\w.'&-]+\s+){0,3}?(?:approval|clearance|licen[cs]e))\b"),
    _r("legal", DOWN, 1, r"\b(?:(?:drops?|dismisses?|dismissed|throws?\s+out|tosses|clears?)\s+(?:[\w$.,'&-]+\s+){0,5}?(?:lawsuits?|suit|charges|case|probe|investigation)|(?:lawsuits?|charges|case|suit)\s+(?:is\s+|are\s+)?(?:dropped|dismissed|thrown out)|(?:cleared|acquitted)\s+(?:of|in))\b"),
    _r("legal", None, None, r"\b(?:settles?|settled|settlement|to\s+settle)\b(?=.{0,40}\b(?:lawsuits?|suit|charges|claims|case|probe|with|over|dispute|for)\b)"),
    # The one accused is the subject: "EU opens probe into Microsoft" is about Microsoft.
    _r("legal", UP, -1, rf"\b(?i:sues|sued|to sue|probes|probing|investigates|investigating|charges|indicts|fines|subpoenas|raids|"
       rf"(?:opens?|launch(?:es)?|widens?|begins?|files?)\s+(?:[\w.'&-]+\s+){{0,4}}?(?:probe|investigation|inquiry|lawsuit|suit|charges|complaint)\s+(?:into|against|of|over))\s+"
       rf"(?:(?i:the|ex-\w+|former|us|chipmaker|drugmaker|automaker|bank|firm)\s+)*{_NAME}", "object", 0),
    _r("legal", UP, -1, r"\b(?:lawsuits?|class action|indict(?:ed|ment)|(?:is|are|being|gets?)\s+(?:sued|probed|investigated)|charged\s+(?:with|over|in)|subpoenas?|subpoenaed|antitrust\s+(?:probe|suit|case|charges|complaint)|"
       r"(?:faces?|under|opens?|launch(?:es)?|widens?|begins?)\s+(?:[\w.'&-]+\s+){0,4}?(?:probe|investigation|inquiry|lawsuits?|charges)|fined|(?:hit|slapped)\s+with\s+(?:[\w$€£.,-]+\s+){0,4}fine)\b"),
    _r("cyber", None, -1, r"\b(?:hacked|hackers?|cyber-?\s?attacks?|ransomware|data\s+breach|breach\s+(?:exposes|affects)|ddos)\b"),
    _r("outage", None, -1, r"\b(?:outages?|blackouts?|goes\s+down\s+for|shut\s?down\s+(?:of\s+)?(?:refinery|plant|pipeline)|(?:refinery|plant|pipeline|mine)\s+(?:shuts|shut\s+down|closed|fire|explosion))\b"),
    # ── Governments and conflict ──
    _r("tariff", DOWN, None, r"\b(?:(?:cuts?|lifts?|removes?|drops?|suspends?|pauses?|scraps?|delays?|lowers?|rolls?\s+back|exempts?|eases?)\s+(?:[\w%.,'&-]+\s+){0,5}?(?:tariffs?|duties|import\s+taxes)|tariffs?\s+(?:lifted|removed|suspended|paused|cut|delayed))\b"),
    _r("tariff", UP, None, r"\b(?:(?:imposes?|raises?|slaps?|hikes?|sets?|announces?|threatens?|levies|adds?|doubles?|plans?|hits?|to\s+impose)\s+(?:[\w%.,'&-]+\s+){0,6}?(?:tariffs?|duties|import\s+taxes)|tariffs?\s+(?:take\s+effect|imposed|raised|hit|on|of|rise))\b"),
    _r("sanctions", DOWN, None, r"\b(?:(?:lifts?|eases?|removes?|waives?|ends?|suspends?|relaxes?)\s+(?:[\w%.,'&-]+\s+){0,4}?(?:sanctions?|embargo)|sanctions?\s+(?:lifted|eased|removed|waived|relief))\b"),
    _r("sanctions", UP, None, r"\b(?:(?:imposes?|slaps?|announces?|tightens?|widens?|adds?|authorizes?|expands?|approves?|threatens?|hits?|new|fresh|more)\s+(?:[\w%.,'&-]+\s+){0,5}?sanctions?|sanctions?\s+(?:on|against)|(?:US|EU|UK)\s+sanctions)\b"),
    _r("ceasefire", DOWN, None, r"\b(?:(?:ceasefire|truce)\s+(?:collapses?|breaks?\s+down|ends?|violated|fails?)|(?:rejects?|breaks?|violates?)\s+(?:[\w'-]+\s+){0,3}?(?:ceasefire|truce))\b"),
    _r("ceasefire", UP, None, r"\b(?:ceasefire|cease-fire|truce|peace\s+(?:deal|agreement|accord))\b"),
    _r("attack", None, None, rf"\b(?:(?:missile|drone|air|rocket|artillery)\s*-?(?:strikes?|attacks?|raids?)|airstrikes?|(?:strikes?|attacks?|bombs?|shells?|hits?)\s+(?:kills?|on\s+[A-Z])|suicide\s+bomb\w*|car\s+bombs?|"
       rf"(?:kills?|killed|killing)\s+(?:at\s+least\s+)?{_PEOPLE_LOST}|{_PEOPLE_LOST}\s+(?:\w+\s+)?killed|invades?|invasion|seizes?\s+(?:[\w'-]+\s+){{0,4}}?(?:tankers?|ships?|vessels?)|(?:tankers?|ships?|vessels?)\s+(?:is\s+|are\s+)?(?:seized|attacked|hit))\b"),
    # ── Supply ──
    _r("output", UP, None, rf"\b(?:{_RAISE}|ramps?\s+up|boosts?|expands?|restarts?|resumes?)\s+(?:[\w%.,'&-]+\s+){{0,4}}?(?:output|production|supply|supplies|pumping|exports|capacity)\b"),
    _r("output", DOWN, None, rf"\b(?:{_CUT}|curbs?|halts?|suspends?|curtails?|stops?)\s+(?:[\w%.,'&-]+\s+){{0,4}}?(?:output|production|supply|supplies|exports|capacity)\b"),
    # ── Readings, results and prices: a subject and a verb of movement ──
    _r("economic_data", UP, None, rf"(?P<who>\b{_ECONOMY})\b(?:\s+(?!as\b|after\b|but\b|and\b)[\w%.'-]+){{0,3}}?\s+{_RISE}\b", "economy"),
    _r("economic_data", DOWN, None, rf"(?P<who>\b{_ECONOMY})\b(?:\s+(?!as\b|after\b|but\b|and\b)[\w%.'-]+){{0,3}}?\s+{_FALL}\b", "economy"),
    _r("earnings", UP, 1, r"\b(?:swings?\s+to\s+(?:an?\s+)?(?:[\w-]+\s+){0,2}profit|returns?\s+to\s+profit|(?:operating\s+|net\s+)*loss(?:es)?\s+(?:narrows?|shrinks?|falls?|declines?)|narrows?\s+(?:down\s+)?(?:[\w-]+\s+){0,2}loss(?:es)?|(?:narrower|smaller)\s+(?:[\w-]+\s+){0,2}loss|record\s+(?:[\w$€£.,-]+\s+){0,2}?(?:profits?|earnings|revenue|sales))\b"),
    _r("earnings", DOWN, -1, r"\b(?:swings?\s+to\s+(?:an?\s+)?(?:[\w-]+\s+){0,2}loss|(?:posts?|reports?|books?)\s+(?:an?\s+)?(?:[\w$€£.,-]+\s+){0,4}?loss(?:es)?|loss(?:es)?\s+widens?|net\s+loss)\b"),
    _r("earnings", UP, 1, rf"\b{_EARNINGS}\s+(?:more\s+than\s+|nearly\s+|almost\s+)?(?:{_RISE})\b"),
    _r("earnings", DOWN, -1, rf"\b{_EARNINGS}\s+(?:more\s+than\s+|nearly\s+|almost\s+)?(?:{_FALL})\b"),
    _r("earnings", UP, 1, rf"\b(?:(?:reports?|posts?|sees)\s+)?(?:an?\s+)?(?:{_RAISE}|jump|rise|surge|growth|increase|gain|higher|strong(?:er)?)\s+(?:in\s+)?(?:its\s+)?{_EARNINGS}\b"),
    _r("earnings", DOWN, -1, r"\b(?:(?:reports?|posts?|sees)\s+)?(?:an?\s+)?(?:drop|fall|decline|slump|decrease|plunge|lower|weak(?:er)?)\s+(?:in\s+)?(?:its\s+)?" + _EARNINGS + r"\b"),
    _r("price_move", UP, 1, rf"(?P<who>(?:(?!(?i:as|{_RISE}|{_FALL})\b)[A-Z][\w&.'’/-]*\s+){{0,4}}\b(?i:{_PRICED}))(?:\s+(?!(?i:as|after|but|and|while|{_NOT_PRICE})\b)[\w%.'-]+){{0,2}}?\s+(?i:{_RISE})\b", "group", 0),
    _r("price_move", DOWN, -1, rf"(?P<who>(?:(?!(?i:as|{_RISE}|{_FALL})\b)[A-Z][\w&.'’/-]*\s+){{0,4}}\b(?i:{_PRICED}))(?:\s+(?!(?i:as|after|but|and|while|{_NOT_PRICE})\b)[\w%.'-]+){{0,2}}?\s+(?i:{_FALL})\b", "group", 0),
    # "DLF slips as court cancels allotment": a company's own name, a market verb, then the reason.
    _r("price_move", UP, 1, rf"^{_NAME}\s+(?i:surges|soars|rallies|jumps|climbs|gains|spikes)\s+(?i:as|on|after|amid|over|to)\b", "group", 0),
    _r("price_move", DOWN, -1, rf"^{_NAME}\s+(?i:slips|slides|tumbles|plunges|sinks|slumps|drops|falls)\s+(?i:as|on|after|amid|over|to)\b", "group", 0),
    # "Seagate climbs 9%": without the word "shares", only with a percentage straight after the verb.
    _r("price_move", UP, 1, rf"(?:^|[;:,]\s*){_NAME}\s+(?i:{_RISE})\s+(?i:about\s+|nearly\s+|over\s+|more than\s+|almost\s+|by\s+)?\d+(?:\.\d+)?\s*(?:%|(?i:pct|percent|per cent)\b)", "group", 0),
    _r("price_move", DOWN, -1, rf"(?:^|[;:,]\s*){_NAME}\s+(?i:{_FALL})\s+(?i:about\s+|nearly\s+|over\s+|more than\s+|almost\s+|by\s+)?\d+(?:\.\d+)?\s*(?:%|(?i:pct|percent|per cent)\b)", "group", 0),
)
KINDS: Tuple[str, ...] = tuple(dict.fromkeys(r.what for r in _RULES))

_FEED_PREFIX = re.compile(r"^\s*(?:(?:update|correct(?:ed|ion)?|refile|wrapup|exclusive|breaking|just in|report|live)(?:\s+\d+)?\s*[-:|]+\s*)+", re.I)
_FEED_SUFFIX = re.compile(r"\s*(?:\((?:reuters|ap|afp|bloomberg|update\d*|[\w. ]*\.com)\)|[|]\s*[\w .&']+|\s[-–—]\s+(?:reuters|bloomberg|ap|afp|cnbc|wsj|report|sources?))\s*$", re.I)
_CLAUSE = re.compile(r"[;:,|]\s|\s[-–—]+\s|--|\s(?:as|after|amid|while|but|and|despite|when|because|before|since|on|with|says?|said)\s", re.I)
_LEAD = re.compile(r"^(?:(?:[Tt]he|[Aa]n?|[Ww]hy|[Hh]ow|[Ii]f|[Ww]ill|[Cc]an|[Cc]ould|[Ii]s|[Aa]re|[Dd]id|[Dd]oes|[Aa]nd|[Bb]ut|here's|report|sources?)\s+|new\s+(?![A-Z]))+")
_TAIL = re.compile(r"(?:\s+(?:to|will|may|might|could|would|should|must|can|has|have|had|is|are|was|were|be|been|being|not|also|now|again|just|further|agrees?|agreed|plans?|set|"
                   r"expected|likely|poised|looks?|looking|considers?|considering|mulls?|weighs?|eyes?|wants?|seeks?|in talks|vows?|denies|denied|says?|said|reportedly|sees?|expects?|"
                   r"reports?|reported|posts?|posted|its|their|his|her|about|refuses?|aims?|proposes?|threatens?|q[1-4]|quarterly|annual|net|full-year|record|strong|"
                   r"first|second|third|fourth|quarter|global|won't|doesn't|starts?|begins?|continues?|for|fix(?:es)?|rejigs?|sees|1st|2nd|3rd|4th|sets?|confirms?|slashes|cuts?|gets?|big|small|more|less|"
                   r"okays?|approves?|announces?|announced|declares?|keeps?|profits?|earnings|sales|revenues?|results|income|\dq|[1-4](?:st|nd|rd|th)[ -]?(?:quarter|qtr)|h[12]|fy\d*|"
                   r"operating|half-year|half|first-half|planned|board|stock|shares?|up in|in|of|at|by|'s|’s))+$", re.I)
_POSSESSIVE = re.compile(r"[’']s?$")

_DENIED = re.compile(r"\b(?:den(?:y|ies|ied)|no\s+plans?|not|won't|wouldn't|doesn't|didn't|isn't|cannot|can't|rules?\s+out|ruled\s+out|never|refus(?:e|es|ed)\s+to|no\s+need|unlikely|fails?\s+to|failed\s+to)\b", re.I)
_POSSIBLE = re.compile(r"\b(?:may|might|could|would|should|consider(?:s|ing)?|mull(?:s|ing)?|weigh(?:s|ing)?|eye(?:s|ing)|explor(?:es|ing)|(?:in|holds?|begin|resume)\s+talks|talks|possible|"
                       r"potential|if|likely|expect(?:s|ed)?|seen|sees?|forecasts?|predicts?|rumou?rs?|reportedly|speculation|bets?|odds|urg(?:e|es|ed)|calls?\s+for|wants?|seeks?|"
                       r"hop(?:e|es)|fears?|threat(?:en|ens|ened|s)?|warns?|risks?|ahead\s+of|looks\s+to|bids?|offers?|poll|ask(?:s|ed)?|unless|whether)\b", re.I)
# Between the subject and its verb: "stocks may rise".
_HEDGED = re.compile(r"\b(?:may|might|could|would|should|likely|expected|seen|poised|set\s+to)\b", re.I)
_PLANNED = re.compile(r"\b(?:to|will|plans?|planning|agree(?:s|d)?|set|propos(?:e|es|ed)|aims?|vows?|vowed|pledges?|about|prepares?|poised)\b", re.I)
_QUESTION = re.compile(r"\?\s*$|^\s*(?:will|can|could|should|is|are|does|do|would|what|which|how)\b", re.I)

_SCALE = {"k": 1e3, "thousand": 1e3, "m": 1e6, "mn": 1e6, "mln": 1e6, "mil": 1e6, "million": 1e6, "b": 1e9, "bn": 1e9, "bln": 1e9, "billion": 1e9, "t": 1e12, "tn": 1e12,
          "trillion": 1e12, "lakh": 1e5, "crore": 1e7, "cr": 1e7}
_CURRENCY = {"$": "USD", "us$": "USD", "€": "EUR", "£": "GBP", "¥": "JPY", "rs": "INR", "rs.": "INR", "₹": "INR", "inr": "INR", "usd": "USD", "eur": "EUR", "gbp": "GBP"}
_SCALES = r"(?:thousand|million|mil|billion|trillion|mln|bln|mn|bn|tn|lakh crore|lakh|crore|cr|k|m|b|t)"
_NUMBER = r"\d{1,3}(?:,\d{2,3})+(?:\.\d+)?|\d+(?:\.\d+)?"
_AMOUNTS = re.compile(
    rf"(?P<cur>us\$|[$€£¥₹]|\b(?:rs\.?|inr|usd|eur|gbp))\s*(?P<money>{_NUMBER})(?:[\s-]*(?P<scale>{_SCALES})\b)?"
    rf"|(?<![\w.,$])(?P<bp>{_NUMBER})[\s-]*(?:bps?|basis[\s-]points?)\b"
    rf"|(?<![\w.,$])(?P<pct>{_NUMBER})\s*(?:%|pct\b|percent\b|per\s+cent\b)"
    rf"|\b(?P<point>quarter|half)[\s-](?:percentage[\s-])?point\b"
    rf"|(?<![\w.,$])(?P<count>{_NUMBER})\s*(?P<cscale>k|thousand|million|mln)?(?=\s+(?:\w+\s+){{0,2}}?(?:jobs?|workers|staff|employees|people|dead|killed|vehicles|cars|bpd|barrels|injured)\b)", re.I)


def _clean(title: str) -> str:
    text = html.unescape(str(title or ""))[:_MAX_CHARS].replace("’", "'").replace("\\", " ")
    text = _FEED_PREFIX.sub("", strip_wire_tags(text))
    return re.sub(r"\s+", " ", _FEED_SUFFIX.sub("", text)).strip()


def numbers_in(title: str) -> List[HeadlineNumber]:
    """The percentages, basis points, sums of money and counts of people, jobs or vehicles a headline states, in order."""
    out: List[HeadlineNumber] = []
    for m in _AMOUNTS.finditer(_clean(title)):
        g = m.groupdict()
        if g["money"]:
            value, unit = float(g["money"].replace(",", "")), _CURRENCY[g["cur"].lower()]
            for word in (g["scale"] or "").lower().split():
                value *= _SCALE[word]
        elif g["bp"]:
            value, unit = float(g["bp"].replace(",", "")), "bp"
        elif g["pct"]:
            value, unit = float(g["pct"].replace(",", "")), "pct"
        elif g["point"]:
            value, unit = (25.0 if g["point"].lower() == "quarter" else 50.0), "bp"
        else:
            value, unit = float(g["count"].replace(",", "")) * _SCALE.get((g["cscale"] or "").lower(), 1.0), "count"
        out.append(HeadlineNumber(value=value, unit=unit, text=m.group(0).strip()))
    return out[:MAX_NUMBERS]


_UNNAMED = frozenset({"shares", "share", "stock", "its shares", "its stock", "company", "firm"})
_PERIOD = re.compile(r"(?:q[1-4]|\dq|h[12]|fy\d*|(?:first|second|third|fourth|this|last|next)?[ -]?(?:quarter|half|year|month|week)|january|february|march|april|may|june|july|august|"
                     r"september|october|november|december|\d+)", re.I)


def _unnamed(who: Optional[str]) -> bool:
    return not who or who.lower() in _UNNAMED or bool(_PERIOD.fullmatch(who))


def _tidy(name: str) -> Optional[str]:
    text = _LEAD.sub("", name.strip(" '\"-,.:")).strip()
    for _ in range(3):
        text = _TAIL.sub("", text)
    text = _POSSESSIVE.sub("", text).strip(" '\"-,.:")
    words = text.split()
    if not words or not any(ch.isalpha() for ch in text):
        return None
    if len(words) > 5:
        # A long run is a clause, not a name: keep the capitalised words it opens with.
        lead = []
        for w in words:
            if not (w[0].isupper() or w[0].isdigit() or w in ("of", "&")):
                break
            lead.append(w)
        words = lead[:5]
    # "Alkem Laboratories eyes $210 million": the name ends where the sentence begins.
    verb = next((i for i, w in enumerate(words) if i and w[0].islower() and w not in ("of", "and", "the", "for")), len(words))
    if len(words) - verb > 2 and words[0][0].isupper():
        words = words[:verb]
    return " ".join(words) or None


def _clause_start(text: str, at: int) -> int:
    start = 0
    for m in _CLAUSE.finditer(text, 0, at):
        start = m.end()
    return start


def _subject(rule: _Rule, m: "re.Match[str]", text: str) -> Optional[str]:
    if rule.subject == "bank":
        found = re.search(rf"\b{_CENTRAL_BANK}\b", m.group(0))
        return found.group(0) if found else None
    groups = m.groupdict()
    if rule.subject in ("object", "group", "economy"):
        raw = groups.get("who") or groups.get("who2")
        if rule.subject == "economy" and raw:
            # "Brazil jobless", not "jobless": whose reading it is decides whether two reports agree.
            place = _tidy(text[_clause_start(text, m.start()):m.start()])
            return f"{place} {raw.strip()}" if place and len(place.split()) <= 3 and place[0].isupper() else raw.strip()
        if raw:
            return _tidy(re.sub(r"\b(?:stock|shares?|rating)$", "", raw.strip(), flags=re.I)) or raw.strip()
        if rule.subject != "object":
            return None
    return _tidy(text[_clause_start(text, m.start()):m.start()])


def _status(m: "re.Match[str]", text: str) -> str:
    around = text[_clause_start(text, m.start()):m.end()]
    before = text[_clause_start(text, m.start()):m.start()]
    if _DENIED.search(before):
        return "denied"
    if _QUESTION.search(text) or _POSSIBLE.search(before) or _HEDGED.search(m.group(0)) or re.match(r"(?:in\s+talks|threatens?)\b", m.group(0), re.I) or re.search(r"\b(?:talks|bid|offer|threatens?)$", around, re.I):
        return "possible"
    if _PLANNED.search(before) or re.match(r"(?:to|will|agrees|set\s+to)\b", m.group(0), re.I):
        return "planned"
    return "happened"


def _tone(rule: _Rule, who: Optional[str]) -> Optional[int]:
    if rule.what == "economic_data" and rule.direction:
        good = (rule.direction == UP) != bool(_WORSE_UP.search(who or ""))
        return 1 if good else -1
    return rule.tone


# "Buy on dips", "erases gains", "gains fizzle": the word of movement is there and the move is not.
_NOT_A_MOVE = re.compile(r"\b(?:on dips?|(?:par(?:es?|ed|ing)|eras(?:es?|ed|ing)|revers(?:es?|ed|ing)|tempers?|trims?|trimmed|limits?|caps?|snaps?|ends?|halts?|surrenders?|gives? up|blow out|"
                         r"hedge|tariff value)\b.*)$|\bon dips?\b", re.I)
_FADED = re.compile(r"\s*(?:fizzles?|fades?|stalls?|(?:is|are)\s+(?:erased|pared|capped|limited)|erased|pared|evaporates?|over\b|\?)", re.I)


def read(title: str, ticker_of: Optional[Callable[[str], Optional[str]]] = None) -> Tuple[List[HeadlineFact], Optional[int]]:
    """(what the headline says happened, the main thing first, and its tone for the subject). `ticker_of` names the listed company in a few
    words of text, or None."""
    text = _clean(title)
    found: List[Tuple[int, HeadlineFact, Optional[int]]] = []
    taken: List[Tuple[int, int]] = []
    for rule in _RULES:
        if len(found) >= MAX_FACTS:
            break
        for m in rule.pattern.finditer(text):
            if any(m.start() < b and a < m.end() for a, b in taken):
                continue
            if rule.what == "price_move" and (_NOT_A_MOVE.search(text[max(0, m.start() - 25):m.start()] + " " + m.group(0)) or _FADED.match(text[m.end():])):
                continue
            who = _subject(rule, m, text)
            status = _status(m, text)
            if any(f.what == rule.what and f.who == who for _, f, _ in found):
                continue
            taken.append(m.span())
            tone = None if status == "denied" else _tone(rule, who)
            found.append((m.start(), HeadlineFact(what=rule.what, who=who, ticker=ticker_of(who) if ticker_of and who else None,
                                                  direction=rule.direction, status=status), tone))
            break
    # "Unilever cuts forecast and shares tumble": whose shares is said earlier in the headline.
    named = next((fact for _, fact, _ in found if not _unnamed(fact.who)), None)
    for _, fact, _ in found:
        if named is not None and _unnamed(fact.who) and fact.what != "economic_data" and named.what not in ("economic_data", "policy_rate"):
            fact.who, fact.ticker = named.who, named.ticker
        elif fact.who and _PERIOD.fullmatch(fact.who):
            fact.who = None
    # A move in a price is the effect; what caused it is the event. The tone is the market's own verdict where the headline gives one.
    found.sort(key=lambda f: (f[1].what == "price_move", f[0]))
    moves = [tone for _, fact, tone in found if fact.what == "price_move" and tone is not None]
    tones = moves or [tone for _, _, tone in found if tone is not None]
    return [fact for _, fact, _ in found], (tones[0] if tones else None)



# ── Whether two headlines say the same thing ──
AGREES, OTHER, OPPOSITE, DIFFERS = "agrees", "other", "opposite", "differs"
_NUMBER_TOLERANCE = 0.25
_BANK_ALIASES = {"federal reserve": "fed", "fomc": "fed", "european central bank": "ecb", "bank of england": "boe", "bank of japan": "boj"}
# Different words for one market, as headlines swap them.
_MARKET_ALIASES = {"treasury": "treasuries", "greenback": "dollar", "crude": "oil", "brent": "oil", "wti": "oil", "tokyo": "nikkei", "japan": "nikkei", "japanese": "nikkei",
                   "topix": "nikkei", "london": "ftse", "fedex": "federal", "european": "europe", "eurozone": "europe", "dow": "wall", "nasdaq": "wall", "jobless": "unemployment"}
# Words of a subject that do not say which one it is.
_ANY_SUBJECT = frozenset("the a an of and us u.s uk stock stocks share shares price prices futures market markets inc corp co ltd limited plc group company "
                         "new central bank average index".split())


def _subject_words(fact: HeadlineFact) -> frozenset:
    name = (fact.who or "").lower().replace("'s", "")
    name = _BANK_ALIASES.get(name, name)
    words = {w.strip(".,'-") for w in name.split()} - _ANY_SUBJECT
    return frozenset(_MARKET_ALIASES.get(w, w) for w in words if w)


def _same_subject(a: HeadlineFact, b: HeadlineFact) -> Optional[bool]:
    """None when either headline does not say whom it is about."""
    if a.ticker and b.ticker:
        return a.ticker == b.ticker
    x, y = _subject_words(a), _subject_words(b)
    return bool(x & y) if x and y else None


def _way(fact: HeadlineFact) -> Tuple[Optional[str], bool]:
    return fact.direction, fact.status == "denied"


def compare(a: Sequence[HeadlineFact], b: Sequence[HeadlineFact], a_numbers: Sequence[HeadlineNumber] = (), b_numbers: Sequence[HeadlineNumber] = ()) -> str:
    """How two headlines that use much the same words relate: OPPOSITE ("raises" and "cuts", "agrees" and "denies"), OTHER (the same kind of
    event for somebody else, or a price's next move), DIFFERS (the same event with a clearly different number or measure), or AGREES, which is also the answer when either
    states no fact this module reads."""
    pairs = [(x, y, _same_subject(x, y)) for x in a for y in b if x.what == y.what]
    about_one = [(x, y) for x, y, same in pairs if same is not False]
    if pairs and not about_one:
        return OTHER
    if about_one and not any(_way(x) == _way(y) for x, y in about_one):
        kinds = {x.what for x, _ in about_one}
        if kinds == {"price_move"}:
            return OTHER                 # up this morning, down this afternoon: two moves, and nobody is wrong
        # "Net trails views" and "profit rises" can both be true of one report.
        return DIFFERS if kinds <= {"price_move", "earnings"} else OPPOSITE
    if pairs:
        for unit in {n.unit for n in a_numbers} & {n.unit for n in b_numbers}:
            x, y = [n.value for n in a_numbers if n.unit == unit], [n.value for n in b_numbers if n.unit == unit]
            if len(x) == len(y) == 1 and abs(x[0] - y[0]) > _NUMBER_TOLERANCE * max(abs(x[0]), abs(y[0])):
                return DIFFERS
    return AGREES


def shared(a: Sequence[HeadlineFact], b: Sequence[HeadlineFact]) -> List[HeadlineFact]:
    """The facts of `a` that `b` states of the same subject, whichever way each says it went."""
    return [x for x in a if any(x.what == y.what and _same_subject(x, y) for y in b)]


__all__ = ["AGREES", "DIFFERS", "DOWN", "KINDS", "MAX_FACTS", "OPPOSITE", "OTHER", "UP", "compare", "numbers_in", "read", "shared"]
