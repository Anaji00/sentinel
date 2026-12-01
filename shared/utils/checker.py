"""The Checker's free layer: tests a typed fact against its source with rules, no model (reports/Agent retool plan - 27 Nov.md).

The Reader turns a filing or headline into a typed fact with a verbatim quote. A quote proves the sentence exists, not that it means what the label says: on
30 Oct 2026 a second model agreed with 55% of guidance readings, and the misses read "raised" into a plain outlook. The checks run in order and stop at the
first failure:

  quote      the quoted words are in the source (whitespace, case and invisible characters aside) and long enough to mean something
  company    the source was filed by the company the fact is about (SEC CIK)
  numbers    every number the fact states is printed in its quote, with thousand, million and billion read in code
  label      the quote's own words support the fact's kind and direction
  repeat     the same company did not already state this fact within REPEAT_DAYS

A pass means "not refuted by these rules", never "true". Pure; no I/O.
"""
from __future__ import annotations

import re
import unicodedata
from datetime import date
from typing import List, Literal, Optional, Sequence

from pydantic import BaseModel, Field

from shared.utils import filing_extract as fx
from shared.utils.llm_news import staleness

MIN_QUOTE_CHARS = 20
REPEAT_DAYS = 90
SAME_WORDS_AT = 0.9          # token overlap at which two quotes are the same statement
NUMBER_TOL = 0.001
STEPS = ("quote", "company", "numbers", "label", "repeat")

Kind = Literal["guidance", "equity_offering", "delisting", "non_reliance"]
Direction = Literal["raised", "lowered", "maintained", "initiated", "stated"]


class Fact(BaseModel):
    fact_id: str
    ticker: str
    cik: str
    kind: Kind
    direction: Optional[Direction] = None
    values: List[float] = Field(default_factory=list, description="Numbers the fact states, in base units (2.5 billion is 2500000000)")
    period: Optional[str] = None
    quote: str
    published: date


class Source(BaseModel):
    cik: str
    text: str


class Verdict(BaseModel):
    passed: bool
    failed_step: Optional[str] = None
    reason: str = ""


_SCALE = {"thousand": 1e3, "k": 1e3, "million": 1e6, "mm": 1e6, "m": 1e6, "billion": 1e9, "bn": 1e9, "b": 1e9, "trillion": 1e12}
_NUMBER = re.compile(r"(?<![A-Za-z0-9.])(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)(?:\s?(thousand|million|billion|trillion|bn|mm|k|m|b)(?![A-Za-z]|-\d))?",
                     re.I)
_MAINTAINED = re.compile(r"\b(reaffirm\w*|reiterat\w*|maintain\w*|unchanged|continues? to expect|on track)\b", re.I)
_INITIATED = re.compile(r"\b(initiat\w*|introduc\w*|provid\w*|issu\w*|announc\w*|establish\w*|expects?|anticipates?|outlook|guidance)\b", re.I)
_DELISTING = re.compile(r"\b(delist\w*|listing (rule|requirement|standard)s?|minimum bid|non-?compliance|not (currently )?in compliance|deficiency)\b", re.I)
_NON_RELIANCE = re.compile(r"\b(no longer be relied|should not be relied|non-?reliance|restate\w*|restatement)\b", re.I)
_EQUITY = re.compile(r"\b(shares?|common stock|ordinary shares|pre-funded|warrants?|convertible|at-the-market)\b", re.I)
_SOLD = re.compile(r"\b(sold|sell(s|ing)?|issu\w*|offering|private placement|unregistered|purchase agreement)\b", re.I)


def normalise(text: str) -> str:
    """Case-folded text with compatibility forms unified, invisible format characters removed and whitespace collapsed."""
    t = unicodedata.normalize("NFKC", text or "")
    t = "".join(c for c in t if unicodedata.category(c) != "Cf")
    return " ".join(t.split()).casefold()


def numbers_in(text: str) -> List[float]:
    """Each number as printed and, where a scale word follows, as scaled. "$2.5 billion" gives 2.5e9 only: the unscaled 2.5 is not what it says."""
    out: List[float] = []
    for m in _NUMBER.finditer(unicodedata.normalize("NFKC", text or "")):
        value = float(m.group(1).replace(",", ""))
        out.append(value * _SCALE[m.group(2).lower()] if m.group(2) else value)
    return out


def _close(a: float, b: float) -> bool:
    return abs(a - b) <= NUMBER_TOL * max(abs(a), abs(b), 1e-9)


def _quote_in_source(fact: Fact, source: Source) -> Optional[str]:
    quote = normalise(fact.quote).strip(" .\"'")
    if len(quote) < MIN_QUOTE_CHARS:
        return "quote too short to check"
    return None if quote in normalise(source.text) else "quote is not in the source"


def _same_company(fact: Fact, source: Source) -> Optional[str]:
    a, b = fact.cik.strip().lstrip("0"), source.cik.strip().lstrip("0")
    return None if a and a == b else "the source was filed by another company"


def _numbers_printed(fact: Fact) -> Optional[str]:
    printed = numbers_in(fact.quote)
    missing = [v for v in fact.values if not any(_close(abs(v), p) for p in printed)]
    return f"{len(missing)} stated number(s) not in the quote" if missing else None


def _label_supported(fact: Fact) -> Optional[str]:
    quote = normalise(fact.quote)
    if fact.kind == "delisting":
        return None if _DELISTING.search(quote) else "the quote says nothing about listing compliance"
    if fact.kind == "non_reliance":
        return None if _NON_RELIANCE.search(quote) else "the quote does not withdraw or restate earlier statements"
    if fact.kind == "equity_offering":
        if not _EQUITY.search(quote):
            return "the quote names no equity security"
        return None if _SOLD.search(quote) else "the quote states no sale or issue"
    if fact.direction is None:
        return "a guidance fact needs a direction"
    outright = fx.clear_direction(fact.quote)
    if outright and fact.direction not in (outright[0], "stated"):
        return f"the quote says outright that guidance was {outright[0]}"
    if fact.direction in ("raised", "lowered"):
        return None if fx.direction_supported(fact.direction, fact.quote) else f"no word in the quote says guidance was {fact.direction}"
    if fact.direction == "maintained":
        return None if _MAINTAINED.search(quote) else "no word in the quote says guidance was maintained"
    return None if _INITIATED.search(quote) else "the quote gives no forward guidance"


def _is_new(fact: Fact, history: Sequence[Fact]) -> Optional[str]:
    for old in history:
        if old.fact_id == fact.fact_id or old.cik.lstrip("0") != fact.cik.lstrip("0") or old.kind != fact.kind:
            continue
        if not 0 <= (fact.published - old.published).days <= REPEAT_DAYS:
            continue
        same_fields = (bool(fact.values) and old.direction == fact.direction and old.period == fact.period and len(old.values) == len(fact.values)
                       and all(any(_close(v, w) for w in old.values) for v in fact.values))
        if same_fields or staleness(fact.quote, [old.quote]) >= SAME_WORDS_AT:
            return f"already stated on {old.published.isoformat()}"
    return None


def check(fact: Fact, source: Source, history: Sequence[Fact] = ()) -> Verdict:
    """The first rule the fact fails, or a pass."""
    for step, run in zip(STEPS, (lambda: _quote_in_source(fact, source), lambda: _same_company(fact, source), lambda: _numbers_printed(fact),
                                 lambda: _label_supported(fact), lambda: _is_new(fact, history))):
        reason = run()
        if reason:
            return Verdict(passed=False, failed_step=step, reason=reason)
    return Verdict(passed=True)


__all__ = ["Fact", "MIN_QUOTE_CHARS", "REPEAT_DAYS", "STEPS", "Source", "Verdict", "check", "normalise", "numbers_in"]
