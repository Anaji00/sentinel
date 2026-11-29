"""
shared/utils/customer_links.py

Who a company sells to, from its 10-K. Regulation S-K (Item 101) requires a
registrant to name any customer over 10% of revenue, so the 10-K is a free,
dated supplier-customer map; it is what Cohen & Frazzini (2008, "Economic
Links and Predictable Returns") built theirs from, finding that a customer's
return predicts its supplier's next month's.

  passages   sentences that mention a percentage of revenue or sales and a
             customer
  candidates every capitalised name followed, in the same sentence, by a
             link verb and a percentage ("Apple, through sales to ...,
             accounted for 67%"; "Walmart Stores, Inc. and its affiliates,
             were 26%"); kept only if it resolves to a listed company, which
             is what separates a customer from "U.S." or a product line
  model      the extraction model, only on passages the pattern found nothing
             in, and only names that appear verbatim in the passage are kept
  feature    cust_mom_21: a supplier's customers' 21-session return, weighted
             by their share of its revenue, from the 10-K's filing date

Pure: text in, links out; closes in, feature rows out.
"""
from __future__ import annotations

import re
from bisect import bisect_right
from datetime import date, timedelta
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from pydantic import BaseModel, Field

MAX_PASSAGES = 8
MAX_PASSAGE_CHARS = 600
LINK_VALID_DAYS = 400            # a 10-K stands until the next one, about a year
MOM_WINDOW = 21
FEATURE = "cust_mom_21"

_SENT = re.compile(r"(?<=[.;])\s+(?=[A-Z(])")
_PCT = re.compile(r"\d{1,2}(?:\.\d+)?\s?%")
_TOPIC = re.compile(r"\b(customers?|accounted for|represented)\b", re.I)
_BASE = re.compile(r"\b(revenues?|sales|net sales)\b", re.I)
_RUN = re.compile(r"[A-Z][A-Za-z0-9&'\-]*(?:\.(?=[A-Za-z,]))?(?:(?:,\s|\s)(?:[A-Z][A-Za-z0-9&'\-]*\.?|&))*")
# The verb, then up to a few words without a number before the share
# ("accounted for consolidated net sales of approximately 16 %").
_AFTER = re.compile(r"[^.;]{0,240}?\b(?:accounted for|accounts for|account for|represented|represents|represent|"
                    r"comprised|comprises|made up|were|was)\b[^.;%\d]{0,60}?"
                    r"(?P<pct>\d{1,2}(?:\.\d+)?)\s?%")
_SUFFIX = {"INC", "INC.", "CORP", "CORP.", "CORPORATION", "CO", "CO.", "LTD", "LTD.", "LLC", "PLC", "&"}
_LEAD = re.compile(r"^(?:(?:Sales|Revenues?|Shipments) (?:to|from) |Our |The |In |During |For |Fiscal )+")
_ANON = re.compile(r"^(?:customer|customers|one|two|three|no|each|any|our|this|that|these|such|sales|revenue|"
                   r"revenues|net|total|product|products|segment|distributor|distributors|company|we|it|"
                   r"fiscal|international|domestic|largest|top|ten|five|other|all|direct|during|in|for|the|"
                   r"united|u\.?s|us|north|south|east|west|america|americas|europe|asia|china|japan|taiwan|korea|singapore|"
                   r"india|germany|canada|mexico|ireland|netherlands|switzerland|israel|hong|kingdom|uk|france|"
                   r"brazil|malaysia|vietnam|thailand|philippines|emea|apac|latin|middle|rest|world|"
                   r"government|federal|department|cost|gross|operating|research|selling|general|income|"
                   r"cleaning|consumer|services|service|software|hardware|wireless|data|cloud|retail)\b", re.I)
_ANON_TAIL = re.compile(r"\b(?:Customer|Distributor|Client|Party)\s+[A-Z0-9]\b|\bcustomers?$", re.I)
# Phrases and headings the pattern read as companies (7 Nov 2026 audit of 267 stored links, 16% wrong: "On" became On Holding
# for 12 links, "People", "Outdoor", "Senior Notes", "Northern California Region").
_GENERIC_NAMES = {"On", "People", "Outdoor", "Freedom", "Gravity", "Intelligent Edge", "Senior Notes"}
_GENERIC_TAIL = re.compile(r"\b(?:Regions?|Notes|Markets|Businesses|Segment)$")
_AND_ITS = re.compile(r"\s+and\s+(?:its|their|certain|other)\b.*$", re.I)


class Named(BaseModel):
    name: str = Field(max_length=120)
    pct: Optional[float] = Field(default=None, ge=0, le=100)


class Customers(BaseModel):
    customers: List[Named] = Field(default_factory=list, max_length=10)


EXTRACT_SYSTEM = ("From the numbered passages of one company's annual report, list each customer they NAME as a share "
                  "of its revenue "
                  "or sales, with the percentage. Skip anonymous ones (Customer A, one customer). Copy names exactly as "
                  'written. Answer in JSON only: {"customers": [{"name": "...", "pct": 21.0}]}.')


def passages(text: str) -> List[str]:
    """The sentences worth reading: a percentage, a customer, and revenue or sales."""
    out: List[str] = []
    for s in _SENT.split(text):
        if _PCT.search(s) and _TOPIC.search(s) and _BASE.search(s):
            out.append(s.strip()[:MAX_PASSAGE_CHARS])
            if len(out) >= MAX_PASSAGES:
                break
    return out


def several(name: str) -> bool:
    """A comma list of companies ("Target, Walmart, Amazon"), which would resolve to the first
    and credit it with the whole share. A trailing "Inc" or "Corp" is not a second company."""
    parts = [p.strip() for p in name.split(",")]
    return sum(1 for p in parts if p and p.upper() not in _SUFFIX and p.upper().rstrip(".") not in _SUFFIX) > 1


def clean(name: str) -> Optional[str]:
    n = _AND_ITS.sub("", _LEAD.sub("", name.strip(" ,.;"))).strip(" ,")
    if (len(n) < 2 or _ANON.match(n) or _ANON_TAIL.search(n) or n in _GENERIC_NAMES or _GENERIC_TAIL.search(n)
            or several(n)):
        return None
    return n


def candidates(passage: str) -> List[Tuple[str, float]]:
    """Each capitalised name followed in its sentence by a link verb and a
    percentage, with that percentage (the first, which 10-Ks give for the
    latest year). Names only: whether one is a company is the resolver's call."""
    out: List[Tuple[str, float]] = []
    for m in _RUN.finditer(passage):
        after = _AFTER.match(passage, m.end())
        n = clean(m.group(0)) if after else None
        if n and not any(n == x for x, _ in out):
            out.append((n, float(after.group("pct"))))
    return out


def variants(name: str) -> List[str]:
    """The name, then shorter by trailing words ("Walmart Stores, Inc" ->
    "Walmart Stores" -> "Walmart"), for the resolver to try in turn."""
    words = [w.strip(",") for w in name.split()]
    while words and words[-1].upper() in _SUFFIX:
        words.pop()
    out = [name] if name else []
    for k in range(len(words), 0, -1):
        v = " ".join(words[:k])
        if v not in out and (k > 1 or (len(v) >= 4 and not _ANON.match(v))):
            out.append(v)
    return out


def pct_in(pct: float, passage: str) -> bool:
    """The percentage is written in the passage ("21%", "21.0 %", "21 percent")."""
    for m in re.finditer(r"(\d+(?:\.\d+)?)\s*(?:%|percent)", passage):
        if abs(float(m.group(1)) - float(pct)) < 0.05:
            return True
    return False


def grounded(found: Sequence[Mapping[str, object]], passage: str) -> List[Tuple[str, Optional[float]]]:
    """The model's names that appear verbatim in the passage and are not
    anonymous; a share of revenue only when the passage states that number."""
    out = []
    for c in found:
        n = clean(str(c.get("name") or ""))
        if n and n in passage:
            pct = c.get("pct")
            ok = isinstance(pct, (int, float)) and pct_in(float(pct), passage)
            out.append((n, float(pct) if ok else None))
    return out


PROPAGATED = {"llm_news_30": "cust_news_30", "fil_change": "cust_fil_change"}


def propagated_rows(links: Mapping[str, Sequence[Tuple[date, str, float]]], values: Mapping[Tuple[str, str], float],
                    day: date) -> List[Tuple[str, date, str, float]]:
    """(supplier, day, feature, value): each PROPAGATED feature of a supplier's
    customers in its latest filing, weighted by share of revenue (equal when
    unstated), for customers that have the value. A June 2026 preprint finds
    10-K text signals carried along supply chains predict returns where a
    firm's own do not (t -2.64); a trial, as cust_mom_21 is for prices."""
    out: List[Tuple[str, date, str, float]] = []
    for supplier, ls in links.items():
        filed = [f for f, _, _ in ls if f <= day]
        if not filed:
            continue
        latest = max(filed)
        custs = [(c, w if w and w > 0 else 1.0) for f, c, w in ls if f == latest]
        for src, feat in PROPAGATED.items():
            pairs = [(values[(c, src)], w) for c, w in custs if (c, src) in values]
            if pairs:
                total = sum(w for _, w in pairs)
                out.append((supplier, day, feat, round(sum(v * w for v, w in pairs) / total, 6)))
    return out


VALUE_MAX_AGE_DAYS = 120        # a customer's reading older than this on a given day is not carried to its supplier


def propagated_history(links: Mapping[str, Sequence[Tuple[date, str, float]]],
                       series: Mapping[Tuple[str, str], Sequence[Tuple[date, float]]],
                       sessions: Sequence[date]) -> List[Tuple[str, date, str, float]]:
    """propagated_rows for each of `sessions`, each from what was dated on or before it: the links filed by then and, for each customer and
    source feature, the latest value no older than VALUE_MAX_AGE_DAYS. `series` is {(customer, feature): [(day, value)] oldest first}."""
    out: List[Tuple[str, date, str, float]] = []
    latest: Dict[Tuple[str, str], Tuple[date, float]] = {}
    cursor = {key: 0 for key in series}
    for day in sorted(sessions):
        for key, points in series.items():
            i = cursor[key]
            while i < len(points) and points[i][0] <= day:
                latest[key] = points[i]
                i += 1
            cursor[key] = i
        known = {key: value for key, (at_day, value) in latest.items() if (day - at_day).days < VALUE_MAX_AGE_DAYS}
        if known:
            out += propagated_rows(links, known, day)
    return out


def momentum_rows(supplier: str, links: Sequence[Tuple[date, str, float]],
                  closes: Mapping[str, Tuple[Sequence[date], Sequence[float]]],
                  sessions: Sequence[date]) -> List[Tuple[str, date, str, float]]:
    """cust_mom_21 on each session: the latest filing's resolved customers
    (filed, customer_ticker, pct), their 21-session returns weighted by pct.
    A session before the first filing, or more than LINK_VALID_DAYS after the
    latest, has none."""
    by_filed: Dict[date, List[Tuple[str, float]]] = {}
    for filed, cust, pct in links:
        by_filed.setdefault(filed, []).append((cust, pct if pct and pct > 0 else 10.0))
    filed_days = sorted(by_filed)
    out = []
    for d in sessions:
        i = bisect_right(filed_days, d) - 1
        if i < 0 or (d - filed_days[i]) > timedelta(days=LINK_VALID_DAYS):
            continue
        num = den = 0.0
        for cust, w in by_filed[filed_days[i]]:
            days, px = closes.get(cust, ((), ()))
            j = bisect_right(days, d) - 1
            if j - MOM_WINDOW < 0 or px[j - MOM_WINDOW] <= 0:
                continue
            num += w * (px[j] / px[j - MOM_WINDOW] - 1)
            den += w
        if den > 0:
            out.append((supplier, d, FEATURE, round(num / den, 6)))
    return out


__all__ = ["Customers", "EXTRACT_SYSTEM", "FEATURE", "candidates", "clean", "grounded", "momentum_rows", "passages", "pct_in", "PROPAGATED", "propagated_rows",
           "several", "variants"]
