"""
shared/utils/fact_check.py

Does what an agent wrote stand on what it was given?

Agents that answer without outside feedback drift, and their memories keep
their own mistakes (Round 19's research). The analyst already refuses an answer
whose cited fact numbers do not exist (shared/utils/analyst.py `verified`).
This is the same check for agents that write free text: every number in the
answer must appear in the prompt it was given, within a tolerance, and every
ticker it names must appear there or be a listed equity the caller knows.

  numbers   pulled from the answer, with $, % and thousands separators
            removed. A number counts as supported when some number in the
            source is within REL_TOL of it, or equals it as a percent and a
            fraction (12.5% vs 0.125). Written with opposite signs they do
            not match (+4.2% on a -4.2% move); with one sign missing they may
            ("fell 4.2%" on -4.2%). Small counts (0-10) and years are not
            claims and are skipped.
  tickers   the caller passes the symbols the answer names; each must appear
            in the source as a word, or be in `known`.

`check` is loose on purpose: a random figure passes it about one time in four,
because a percent may match a price and 2% of a large number is wide.
`check_units` reads the same numbers with their unit, to the precision they
are written in, and with "rose" and "fell" as signs. It is recorded beside `check` since 24 Dec 2026 and decides
nothing until its counts have been read.

Pure: text in, report out.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Iterable, List, Optional, Sequence, Set, Tuple

REL_TOL = 0.02
MIN_NUMBERS = 2              # fewer numbers than this cannot fail the number test
MAX_UNSUPPORTED_SHARE = 0.5

_NUM = re.compile(r"(?<![A-Za-z0-9_.])[-+]?\$?\d{1,3}(?:,\d{3})+(?:\.\d+)?%?|(?<![A-Za-z0-9_.])[-+]?\$?\d+(?:\.\d+)?%?")
_WORD = re.compile(r"[A-Z][A-Z0-9.\-=]{0,9}")
_SIGN = re.compile(r"(?:^|[\s(\[|:;,=/\"'])([-+\u2212])\$?$")            # "5%-7%" and "10-20" are ranges, not signs
_BY = r"\s+(?:by\s+)?(?:about\s+|around\s+|roughly\s+|nearly\s+|almost\s+|over\s+|more\s+than\s+|at\s+least\s+)?\$?\s?$"
_ROSE = re.compile(r"\b(?:up|rose|risen|rises|gained|gains|climbed|climbs|jumped|jumps|surged|surges|rallied|added)" + _BY, re.I)
_FELL = re.compile(r"\b(?:down|fell|fallen|falls|dropped|drops|declined|declines|lost|loses|slid|slides|plunged|plunges|tumbled|sank)" + _BY, re.I)


@dataclass
class Report:
    numbers_checked: int = 0
    unsupported_numbers: List[float] = field(default_factory=list)
    unknown_tickers: List[str] = field(default_factory=list)

    @property
    def numbers_ok(self) -> bool:
        if self.numbers_checked < MIN_NUMBERS:
            return True
        return len(self.unsupported_numbers) / self.numbers_checked <= MAX_UNSUPPORTED_SHARE

    @property
    def ok(self) -> bool:
        return self.numbers_ok and not self.unknown_tickers

    def summary(self) -> str:
        parts = []
        if self.unsupported_numbers:
            parts.append(f"{len(self.unsupported_numbers)} of {self.numbers_checked} numbers not in the data")
        if self.unknown_tickers:
            parts.append("unknown: " + ", ".join(self.unknown_tickers[:5]))
        return "; ".join(parts) or "all cited numbers and tickers found in the data"


def _numbers_with_kind(text: str) -> List[tuple]:
    out = []
    for m in _NUM.finditer(text or ""):
        s = m.group(0).replace("$", "").replace(",", "")
        pct = s.endswith("%")
        try:
            v = float(s.rstrip("%"))
        except ValueError:
            continue
        out.append((v / 100.0 if pct else v, pct))
    return out


def numbers(text: str) -> List[float]:
    return [v for v, _ in _numbers_with_kind(text)]


def _written_sign(text: str, at: int, words: bool = False) -> int:
    """1 or -1 when the number that starts at `at` is written with a sign, or with `words` straight after "rose" or "fell"; else 0."""
    before = text[max(0, at - 40):at]
    if m := _SIGN.search(before):
        return 1 if m[1] == "+" else -1
    if words:
        return 1 if _ROSE.search(before) else -1 if _FELL.search(before) else 0
    return 0


def _signs(text: str) -> List[int]:
    """The written sign of each number numbers() finds, in the same order."""
    return [_written_sign(text, m.start() + len(m[0]) - len(m[0].lstrip("+-$"))) for m in _NUM.finditer(text or "")]


def _trivial(x: float, is_pct: bool = False) -> bool:
    if is_pct:
        return False
    return (float(x).is_integer() and 0 <= x <= 10) or (float(x).is_integer() and 1900 <= x <= 2100)


def supported(x: float, pool: Sequence[float], rel: float = REL_TOL) -> bool:
    for p in pool:
        for a, b in ((x, p), (x * 100.0, p), (x, p * 100.0), (abs(x), abs(p))):
            if abs(a - b) <= rel * max(abs(b), 1e-9) or abs(a - b) < 1e-9:
                return True
    return False


def check(answer: str, source: str, tickers: Iterable[str] = (), known: Optional[Set[str]] = None) -> Report:
    """Numbers in `answer` and the `tickers` it names, against `source`."""
    pool = numbers(source)
    signs = _signs(source)
    # The numbers a claim may stand on, by the sign it is written with: all but those written with the opposite one.
    pools = {s: [x for x, given in zip(pool, signs) if not s or given != -s] for s in (-1, 0, 1)}
    claims = [(x, s) for (x, is_pct), s in zip(_numbers_with_kind(answer), _signs(answer)) if not _trivial(x, is_pct)]
    words = set(_WORD.findall(source or ""))
    known = known or set()
    rep = Report(numbers_checked=len(claims))
    rep.unsupported_numbers = [x for x, s in claims if not supported(x, pools[s])]
    for t in tickers:
        s = str(t or "").strip().upper()
        if s and s not in words and s not in known:
            rep.unknown_tickers.append(s)
    return rep


_UNIT_NUM = re.compile(
    r"(?<![A-Za-z0-9_.,])(?P<cur>\$\s?)?(?P<num>\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)"
    r"(?:(?P<scale>[KMB])(?![A-Za-z0-9])|\s?(?P<word>thousand|million|billion|trillion)\b)?"
    r"(?P<unit>\s?%|\s?(?:percent|pct)\b|\s?(?:x|\u00d7)(?![A-Za-z0-9])|\s?times\b|\s?(?:dollars|USD)\b)?(?![0-9A-Za-z])", re.IGNORECASE)
_SCALES = {"k": 1e3, "m": 1e6, "b": 1e9, "thousand": 1e3, "million": 1e6, "billion": 1e9, "trillion": 1e12}


@dataclass(frozen=True)
class Figure:
    value: float
    step: float         # what half of one unit in its last written digit may hide
    unit: str           # "percent", "money", "multiple" or "" when none is written
    text: str
    sign: int = 0       # 1 or -1 when a sign or a word straight before it ("rose", "fell") says which way


def figures(text: str) -> List[Figure]:
    """The numbers in `text` with their unit and the precision they are written to."""
    out = []
    for m in _UNIT_NUM.finditer(text or ""):
        num = m["num"].replace(",", "")
        letter = m["scale"] if m["scale"] != "m" or m["cur"] else None          # "$5m" is money, "5m" is five minutes
        scale = _SCALES[(letter or m["word"]).lower()] if (letter or m["word"]) else 1.0
        whole, _, decimals = num.partition(".")
        zeros = len(whole) - len(whole.rstrip("0")) if not decimals and len(whole) >= 4 else 0       # 4,200,000 is written to the nearest 100,000
        unit = (m["unit"] or "").strip().lower()
        kind = ("percent" if unit in ("%", "percent", "pct") else "multiple" if unit in ("x", "\u00d7", "times")
                else "money" if unit or m["cur"] else "")
        out.append(Figure(float(num) * scale, scale * 10.0 ** (zeros - len(decimals)) / 2, kind, m.group(0).strip(),
                          _written_sign(text, m.start("cur") if m["cur"] else m.start("num"), words=True)))
    return out


def _stands_on(claim: Figure, given: Figure) -> bool:
    if claim.unit and given.unit and claim.unit != given.unit:
        return False
    if claim.sign * given.sign < 0:
        return False
    slack = claim.step * (1 + 1e-9)
    values = [given.value]
    if claim.unit == "percent" and not given.unit:
        values.append(given.value * 100.0)          # 0.031 in a table is 3.1%
    return any(abs(claim.value - v) <= slack for v in values)


def check_units(answer: str, source: str) -> Tuple[int, List[str]]:
    """(figures checked, those not in `source` in the same unit at the precision written). A figure without a unit on either side
    is compared by value alone, small counts and years are skipped as in `check`, and one figure is enough to be reported."""
    given = figures(source)
    claims = [f for f in figures(answer) if f.unit or not _trivial(f.value)]
    return len(claims), [f.text for f in claims if not any(_stands_on(f, g) for g in given)]


_DATE = re.compile(r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)?")


def without_dates(text: str) -> str:
    """`text` with written-out dates and times removed: the 24 of 2026-12-24 is no figure anyone measured."""
    return _DATE.sub(" ", text or "")


def trace_figures(answer: str, given: Sequence[Sequence[Figure]]) -> List[Tuple[str, List[int]]]:
    """Each figure in `answer` as written, with the indexes of the evidence texts that state it: same unit, at the precision written.
    `given` holds each evidence text's figures(). Small counts and years are skipped, as in check_units."""
    return [(f.text, [i for i, found in enumerate(given) if any(_stands_on(f, g) for g in found)])
            for f in figures(without_dates(answer)) if f.unit or not _trivial(f.value)]


__all__ = ["Figure", "check_units", "figures", "trace_figures", "without_dates", "MAX_UNSUPPORTED_SHARE", "MIN_NUMBERS", "REL_TOL", "Report", "check", "numbers", "supported"]
