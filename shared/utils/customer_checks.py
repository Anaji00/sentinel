"""
shared/utils/customer_checks.py

Whether a customer name and its share, as read from a 10-K by the patterns or by a model, say what the report says.

Forty reports read twice (1 Jan 2027) gave names that were segments, products or the company itself, and shares that were written in the report
but were not that customer's: one figure for two customers together ("These customers in aggregate accounted for 25.8 %"), an earlier year's, a
share of a segment or of receivables, and the "10%" of "more than 10%".

  share_fault   why a share is not this customer's latest share of the whole company's sales, or "". The name stands without it.
  name_fault    why a name is no customer, or "".

Strict on purpose: a share the text does not plainly tie to the name is refused, since a missing share is honest and a wrong one is not.
Pure: text in, a reason out.
"""
from __future__ import annotations

import re
from datetime import date
from typing import List, NamedTuple, Optional, Sequence, Tuple

from shared.utils import customer_links as cl

SHARED, OTHER_YEAR, PART, THRESHOLD, UNTIED = ("for several customers together", "another year", "only part of sales",
                                               "a threshold, not a share", "not tied to this name")
SELF, SEGMENT, NO_CUSTOMER = "the company itself", "a segment, market or product", "not written as a customer"

MAX_GAP = 260                    # characters between a name and its figure
_NUM = re.compile(r"(\d{1,3}(?:\.\d+)?)\s*(?:%|percent\b)")
_YEAR = re.compile(r"\b(20[0-4]\d)\b")
# What may stand between two figures of one list ("22 %, 21 % and 20 %", "22 % | 21 %").
_LISTED = re.compile(r"[\s,|/]*(?:and|&)?[\s|]*(?:approximately|about)?\s*")
_MORE = re.compile(r"(?:more|greater|less|fewer) than\s*$|\b(?:over|under|above|at least|(?:in )?excess of|exceed(?:s|ed|ing)?)\s*$", re.I)
_OR_MORE = re.compile(r"\s*(?:or (?:more|greater|above)|and (?:over|above))\b", re.I)
_EACH = re.compile(r"\b(?:each|individually|respectively)\b", re.I)
# Several customers as the subject; "one of our largest customers, Walmart," is one.
_PLURAL = re.compile(r"(?<!one of )(?<!one of the )\b(?:two|three|four|five|six|seven|eight|nine|ten|\d{1,2}|our|these|those|such|largest|top|"
                     r"major|several|other|the)\s+(?:of\s+)?(?:[\w'’-]+\s+){0,3}customers\b", re.I)
_ONE_OF = re.compile(r"\bone of (?:[\w'’-]+\s+){1,5}customers\b", re.I)
_TOGETHER = re.compile(r"\b(?:together|combined|collectively)\b", re.I)
# "Ingram Micro Inc. and its affiliated entities together" is one customer.
_ITS_OWN = re.compile(r"^\s*,?\s*(?:and|with|together with)\s+(?:certain of\s+)?its\s+(?:[\w-]+\s+){0,2}(?:affiliates|entities|subsidiaries|companies)(?:\s+together)?", re.I)
# A rival ("we and The Coca-Cola Company represented ... of the category") or a business that was bought (its share of total assets).
_RIVAL_BEFORE = re.compile(r"\bwe and (?:the )?$", re.I)
_BOUGHT_AFTER = re.compile(r"[^.;%]{0,60}\b(?:accounted for|represented)\b[^.;%]{0,30}\d(?:\.\d+)?\s*% of [^.;%]{0,60}\btotal assets\b", re.I)
# A table row whose star says the customer was under, or over, 10%.
_STARRED_ROW = re.compile(r"[\s|]*(?:[*^†‡\d.%]+[\s|]*)*[*^†‡].{0,400}?(?:customers?|net sales|revenues?)\b[^.;]{0,80}?\b(?:less than|more than|10\s*% or (?:more|greater))", re.I)
# What stands between two names of one list: ", ", " and ", or a figure in money ("Walmart at $1.08 billion, Target").
_JOIN = re.compile(r"[”\"]?(?:\s*\([^()%]{0,60}\))?(?:\s+(?:at|of|with)\s+\$[\d.,]+\s*(?:million|billion)?)?\s*(?:,\s*(?:and|&|or)?|and|&|or)\s*[“\"]?")
_BASE = re.compile(r"\b(?:revenues?|sales|receivables?|purchases|production|volumes?|backlog|assets|costs?|income|profit|orders|billings)\b", re.I)
_SALES = re.compile(r"revenues?|sales|billings", re.I)
_PART_OF = re.compile(r"\b(?:segments?|divisions?|regions?|geograph\w*|international|foreign|domestic|export|business unit|reportable|wholesale|"
                      r"receivables?|subsidiar\w+|U\.?S\.?|North America\w*|Europe\w*|Asia\w*|China)(?:['’]s)?\b", re.I)
_IN_PART = re.compile(r"[^.;,%]{0,40}?\b(?:in|of|for|from|within|by)\s+(?:our|the|its|that|this)?\s*[\w&'’ -]{0,50}?\b(?:segment|division|region|business unit)\b", re.I)
_OWNER = re.compile(r"\b([A-Z][\w&.-]*(?:\s+[A-Z][\w&.-]*)*)['’]s\b")
_OURS = re.compile(r"^(?:the )?(?:company|corporation|registrant|group|partnership|trust|firm)$", re.I)
# A figure before its name: "approximately 22% of our net sales were to Walmart".
_BEFORE = re.compile(r"(?:(?!,\s+and\b|\bwhile\b|\bwhereas\b)[^.;%]){0,200}\b(?:to|from|by|with|was|were|is|are)\s+(?:(?:our|the|a|one|its|single|"
                     r"largest|major|distributors?|customers?|resellers?|wholesalers?|of|company['’]s)[,:]?\s+)*[“\"]?", re.I)

_RELATION = (r"customers?(?!\s+(?:disputes?|bases?|contracts?|demand|additions?|growth|orders?|service|support|care|experience|success|loss|losses|"
             r"programs?|acquisition|deposits?|sales incentives?)\b)")
_TEXT = r"(?:[^.;]|\.(?=\S))"      # inside one sentence; the point of "1.08" does not end it
_LEADING_IN = r"(?:(?:our|the|its|an?|one|of|and|certain|largest|major|customers?|distributors?|[“\"(]?(?-i:[A-Z])\S*)[\s,:]+)*[“\"(]?"
_CUSTOMER_BEFORE = re.compile(r"(?:(?<!\bnew )\b" + _RELATION + r"\b" + _TEXT + r"{0,220}|\b(?:(?:sales|sold|shipments|shipped|revenues?|contracts?|"
                              r"derived|attributable|earned|generated|agreements?)\b" + _TEXT + r"{0,120}\b(?:to|from|by|with)|distributors?,?)\s+"
                              + _LEADING_IN + r")$", re.I)
_CUSTOMER_AFTER = re.compile(_TEXT + r"{0,240}?\b(?:accounted|accounts|account|represent(?:ed|s|ing)?|comprised|comprises|made up|generated|contributed|"
                             r"purchased|was|were|is|are)\b" + _TEXT + r"{0,80}?(?:%|percent|\bcustomers?\b)|[\s|(:,–—-]*\d{1,2}(?:\.\d+)?\s*%", re.I)
_HEADING_AFTER = re.compile(r"[”\"]?\s*\(?\s*(?:segments?|divisions?|end[- ]?markets?|markets?|product line|categor(?:y|ies))\b"
                            r"|\s*\(\s*\d{1,3}(?:\.\d+)?\s*%\s*of\s+(?:the\s+)?segment|\s*[®™]"
                            r"|(?:,|\s+and|\s+&)\s+[A-Z][\w&]*(?:\s+(?:[A-Z][\w&]*|&))*\s+(?:Segments|Divisions)\b", re.I)
_TAIL = re.compile(r"\b(?:segments?|divisions?|end[- ]markets?|and others?)$", re.I)
_PRODUCT_BEFORE = re.compile(r"\b(?:(?:net )?(?:product )?(?:sales|revenues?) of|demand for|prescriptions (?:of|for))\s+$"
                             r"|\bsales of products? from\b[^.;%]{0,80}$", re.I)
_HEADING = re.compile(r"\b(?:major|largest|significant|principal) customers\s*[:|—–-]", re.I)      # "Major Customers: Sales to Walmart"
_CALLED = re.compile(r"\((?:collectively|together),?\s*[“\"][^)]*\)", re.I)                       # (collectively, “TD Synnex”)
_BRAND = re.compile(r"\b[A-Z]{6,}\b")                                                             # "of total VIVITROL gross sales"
_PUBLIC_BODY = re.compile(r"\b(?:government|agenc(?:y|ies)|department|ministry|administration)\b", re.I)


class _Clause(NamedTuple):
    before: str
    after: str


def _words(name: str) -> List[str]:
    """A name's words without punctuation, legal endings or an EDGAR state mark ("MATTEL INC /DE/")."""
    plain = re.sub(r"/[A-Z]{2,3}/?|[^\w&\s]", " ", name.replace("’", "").replace("'", ""), flags=re.I)
    return [w for w in plain.upper().split() if w not in cl._SUFFIX and w not in {"THE", "COMPANY", "COMPANIES", "HOLDINGS", "GROUP"}]


def _mentions(name: str, passages: Sequence[str]) -> List[_Clause]:
    at = re.compile(r"(?<!\w)" + re.escape(name) + r"(?!\w)")
    # A name is stored without the point of "Inc.", which would read as the end of a sentence here.
    dot = r"^\.(?=\s*[|,(a-z])" if name.upper().split()[-1:] and name.upper().split()[-1] in cl._SUFFIX else r"^(?!)"
    return [_Clause(p[:m.start()], re.sub(dot, "", p[m.end():])) for p in passages for m in at.finditer(p)]


def _figures(text: str) -> List[List["re.Match[str]"]]:
    """The percentages in `text`, grouped into lists ("22 %, 21 % and 20 %" is one list)."""
    out: List[List["re.Match[str]"]] = []
    for m in _NUM.finditer(text):
        if out and _LISTED.fullmatch(text[out[-1][-1].end():m.start()]):
            out[-1].append(m)
        else:
            out.append([m])
    return out


def _before_list(c: _Clause) -> str:
    """The text before the list this name stands in: "sales of Microsoft and Cisco Systems" gives "sales of" for both."""
    text = c.before
    while runs := [m for m in cl._RUN.finditer(text) if _JOIN.fullmatch(text[m.end():]) and _run_names(m.group(0))]:
        text = text[:runs[-1].start()]
    return text


def _run_names(run: str) -> List[str]:
    """The companies in one capitalised run: "Walmart, Inc., Target" is two."""
    parts: List[str] = []
    for p in (x.strip() for x in run.split(",")):
        if p and not (parts and p.upper().rstrip(".") in cl._SUFFIX):
            parts.append(p)
    return [p for p in parts if cl.clean(p)]


def _listed_with(c: _Clause) -> Tuple[int, int, int]:
    """(names listed just before this one, names listed just after it, where the list ends in c.after)."""
    left = right = end = 0
    text = c.before
    while True:
        runs = [m for m in cl._RUN.finditer(text) if _JOIN.fullmatch(text[m.end():])]
        names = _run_names(runs[-1].group(0)) if runs else []
        if not names:
            break
        left += len(names)
        text = text[:runs[-1].start()]
    while (j := _JOIN.match(c.after, end)) and (m := cl._RUN.match(c.after, j.end())) and (names := _run_names(m.group(0))):
        right += len(names)
        end = m.end()
    return left, right, end


def _same(a: float, b: float) -> bool:
    return abs(a - b) < 0.05


def _part(tail: str, company: str) -> bool:
    """The figure is a share of something smaller than the company's sales; `tail` follows the figure."""
    base = _BASE.search(tail[:160])
    if base is None or re.search(r"\.\s+[A-Z]|[;%]", tail[:base.start()]):
        return bool(_IN_PART.match(tail))
    if not _SALES.fullmatch(base.group(0)) or _PART_OF.search(tail[:base.start()]) or _BRAND.search(tail[:base.start()]) or re.match(r"\s+receivables?", tail[base.end():]):
        return True
    owner = _OWNER.search(tail[:base.start()])
    if owner and company and not _OURS.match(owner.group(1)) and _words(owner.group(1))[:1] != _words(company)[:1]:
        return True                                          # "12.9% of Mississippi Power's total operating revenues", in Southern Company's report
    return bool(_IN_PART.match(tail[base.end():]))


def _years(text: str) -> List[int]:
    return [int(y) for y in _YEAR.findall(text)]


def _after_fault(c: _Clause, pct: float, company: str) -> Tuple[str, int]:
    """(why not, year) for a figure that follows the name. The first list of figures after a name is its own; "" is a good share."""
    left, right, end = _listed_with(c)
    start = end
    for group in _figures(c.after[:MAX_GAP + 120]):
        if group[0].start() > MAX_GAP:
            break
        between = _CALLED.sub("", c.after[start:group[0].start()])
        values = [float(m.group(1)) for m in group]
        tail = c.after[group[-1].end():]
        if _MORE.search(between) or _OR_MORE.match(tail):
            if pct <= 10 and any(_same(v, pct) for v in values):
                return THRESHOLD, 0
            if values[0] <= 10:
                start = group[-1].end()
                continue                                     # "more than 10%" comes first, the share itself may follow
        if not any(_same(v, pct) for v in values):
            return UNTIED, 0
        listed = left + right + 1
        near = tail[:100].split(";")[0]
        years = _years(near)
        position = [i for i, v in enumerate(values) if _same(v, pct)]
        each = bool(re.search(r"\b(?:each|individually)\b", between, re.I))
        if _part(tail, company):
            return PART, 0
        if listed > 1 and not each:
            years = years or _years(re.split(r"[;%]", c.before)[-1][-160:] + between)
            if len(values) != listed or len(years) >= len(values) > 1 or _TOGETHER.search(_ITS_OWN.sub("", between)):
                return SHARED, 0
            return ("" if left in position else UNTIED), max(years, default=0)
        subject = _HEADING.sub(" ", re.split(r"[.;%]", c.before)[-1][-160:]) + " " + between
        if not each and (_TOGETHER.search(_ITS_OWN.sub("", between)) or (re.search(r"[a-z]", between) and _PLURAL.search(_ONE_OF.sub(" ", subject))
                                                               and not _customer_was(c, between))):
            return SHARED, 0
        if len(years) < len(values):
            years = _years(re.split(r"[;%]", c.before)[-1][-120:] + between)
            if len(values) > 1:
                years = years[-len(values):]                 # one figure may stand for "each of 2025, 2024 and 2023"
        if len(values) > 1:
            best = years.index(max(years)) if len(years) == len(values) else 0        # 10-Ks give the latest year first
            return ("" if best in position else OTHER_YEAR), max(years, default=0)
        return "", max(years, default=0)
    return UNTIED, 0


def _customer_was(c: _Clause, between: str) -> bool:
    """The plural belongs to another thought: "No other customers ...; Walmart accounted for" or "our customers. Walmart"."""
    return bool(re.search(r"\b(?:largest|only|sole|major|one|single) customer\b", re.split(r"[.;]", c.before)[-1] + between, re.I))


def _before_fault(c: _Clause, pct: float, company: str) -> Tuple[str, int]:
    """(why not, year) for a figure written before the name: "22% of our net sales were to Walmart"."""
    groups = _figures(c.before)
    if not groups or len(c.before) - groups[-1][-1].end() > MAX_GAP:
        return UNTIED, 0
    group = groups[-1]
    values = [float(m.group(1)) for m in group]
    gap = c.before[group[-1].end():]
    if not any(_same(v, pct) for v in values):
        return UNTIED, 0
    if pct <= 10 and (_MORE.search(c.before[:group[0].start()]) or _OR_MORE.match(gap)):
        return THRESHOLD, 0
    left, right, _ = _listed_with(c)
    if left:                                                 # measure the gap to the first name of the list
        first = next((m for m in cl._RUN.finditer(gap) if _run_names(m.group(0)) and _JOIN.search(gap, m.end())), None)
        gap = gap[:first.start()] if first else gap
    if not _BEFORE.fullmatch(gap):
        return UNTIED, 0
    if _part(gap, company):
        return PART, 0
    years = _years(gap)
    position = [i for i, v in enumerate(values) if _same(v, pct)]
    if left + right:
        if len(values) != left + right + 1 or len(years) >= len(values) > 1:
            return SHARED, 0
        return ("" if left in position else UNTIED), max(years, default=0)
    if _PLURAL.search(_ONE_OF.sub(" ", gap)):
        return SHARED, 0
    best = years.index(max(years)) if len(years) == len(values) else 0
    return ("" if best in position else OTHER_YEAR), max(years, default=0)


def share_fault(name: str, pct: float, passages: Sequence[str], company: str = "", filed: Optional[date] = None) -> str:
    """Why `pct` is not this customer's latest share of the company's sales, or "". One plain statement of it is enough, unless the passages
    give the same customer a figure for a later year."""
    found: List[Tuple[str, int]] = []
    newest = 0
    for c in _mentions(name, passages):
        after, before = _after_fault(c, pct, company), _before_fault(c, pct, company)
        one = after if not after[0] or before[0] in ("", UNTIED) and after[0] != UNTIED else before
        found.append(one)
        figure = next(iter(_figures(c.after[:MAX_GAP])), None)
        if figure:
            year = _after_fault(c, float(figure[0].group(1)), company)
            newest = max(newest, year[1] if not year[0] else 0)
    good = [year for fault, year in found if not fault]
    if not good:
        return next((f for f, _ in found if f != UNTIED), UNTIED)
    latest = 0 if 0 in good else max(good)
    if latest and (latest < newest or (filed is not None and latest < filed.year - 1)):
        return OTHER_YEAR
    return ""


def name_fault(name: str, passages: Sequence[str], company: str = "", report: str = "") -> str:
    """Why `name` is no customer of `company`, or "". `passages` are the sentences it was read from, `report` the whole text, where a segment
    is called one somewhere even if not in these sentences."""
    words, own = _words(name), _words(company)
    if own and words and (words == own or (len(words) > 1 and words == own[:len(words)])):
        return SELF
    mentions = _mentions(name, passages)
    seller = re.compile(r"['’]s\s+(?:[\w-]+\s+){0,4}(?:customers|operating revenues?|net sales|consolidated)\b")
    if any(seller.match(c.after) for c in mentions):
        return SELF
    if _TAIL.search(name) or any(_HEADING_AFTER.match(c.after) or _PRODUCT_BEFORE.search(_before_list(c)) for c in mentions):
        return SEGMENT
    if any(_RIVAL_BEFORE.search(c.before) or _BOUGHT_AFTER.match(c.after) for c in mentions):
        return NO_CUSTOMER
    if report and re.search(re.escape(name) + r"[”\"]?\)?\s+(?:(?:reportable|operating|business|reporting)\s+)?segments?\b", report):
        return SEGMENT
    plain = [w for w in re.findall(r"[^\W\d_][\w'’.-]*", name) if w.upper().rstrip(".") not in cl._SUFFIX]
    ended = len(plain) < len(re.findall(r"[^\W\d_][\w'’.-]*", name))
    if plain and not ended and not _PUBLIC_BODY.search(name):
        first, last = plain[0], plain[-1]
        if first.islower() or (last.islower() and not first.isupper()):
            return SEGMENT                                   # "automotive end market", "NGLs and oil"; "SK hynix" stands
    if not any(_CUSTOMER_BEFORE.search(c.before) or _CUSTOMER_AFTER.match(c.after) or _STARRED_ROW.match(c.after) for c in mentions):
        return NO_CUSTOMER
    return ""


def stated_share(name: str, passages: Sequence[str], company: str = "", filed: Optional[date] = None) -> Optional[float]:
    """The one share the passages plainly give this customer, or None when they give none or several ("Apple and Qualcomm accounted for 29.8% and
    11.1%, respectively": the patterns take the first figure for both)."""
    figures = {float(m.group(1)) for p in passages if name in p for m in _NUM.finditer(p)}
    good = [v for v in sorted(figures) if v <= 100 and not share_fault(name, v, passages, company, filed)]
    return good[0] if len(good) == 1 else None


def checked(name: str, pct: Optional[float], passages: Sequence[str], company: str = "",
            filed: Optional[date] = None, report: str = "") -> Tuple[bool, Optional[float], str]:
    """(keep the name, its share or None, why what was read was refused). A refused share gives way to the one the passages state."""
    fault = name_fault(name, passages, company, report)
    if fault:
        return False, None, fault
    if pct is None:
        return True, None, ""
    fault = share_fault(name, pct, passages, company, filed)
    return True, stated_share(name, passages, company, filed) if fault else pct, fault


__all__ = ["checked", "name_fault", "share_fault", "stated_share", "NO_CUSTOMER", "OTHER_YEAR", "PART", "SEGMENT", "SELF", "SHARED", "THRESHOLD", "UNTIED"]
