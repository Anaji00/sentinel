"""The contract one pattern follows (5 December 2026, owner: "we need to do more than spot patterns and we need more patterns").

A pattern is one pure module in this package that sets `PATTERN` (or a list, `PATTERNS`). It spots something, says what may be behind it, names up to
three checks with the sessions after which each is due, and later judges them. The runner (services/pattern-runner) does all reading, storing and
sending, so a pattern has no I/O: it declares the bounded queries it needs and is handed the rows.

Rules every pattern keeps (tests/test_pattern_contract.py):
- Its findings are recorded at WATCH: stored, graded and followed up, never pushed. Raising a tier is the owner's decision.
- `claim` is "size" (how big a move), "operational" (about this system) or "context" (describes). "direction" (up or down, or a return) needs
  `registration`: the path of a test written before anyone looked.
- Each query reads a bounded window: its SQL takes the window's start as $1.
- No model calls here.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import themes as th

CLAIMS = ("size", "operational", "context", "direction")
MAX_CHECKS = 3
MAX_DAILY = 50


@dataclass(frozen=True)
class Query:
    name: str
    sql: str                     # $1 is the earliest moment wanted (timestamptz); keep it to that window
    days: int


@dataclass(frozen=True)
class Check:
    sessions: int                # due once this many sessions have closed after the finding's session
    what: str                    # what will be looked at, in words
    spec: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Finding:
    subject: str                 # the ticker, or the name of the thing (a strait, a feed)
    session: date
    headline: str
    cause: Sequence[str] = ()    # lines that can be pointed to; empty is said as "no cause found"
    numbers: Mapping[str, Any] = field(default_factory=dict)
    stocks: Sequence[str] = ()
    evidence_ids: Sequence[str] = ()
    checks: Sequence[Check] = ()
    # The filing, event or week behind the finding, for a pattern whose window shows the same one for days: said once for it, where `session`
    # alone would say it again each day (switch MARKET_WATCH_FIXES).
    about: str = ""


@dataclass(frozen=True)
class Verdict:
    held: Optional[bool]         # None: looked, and cannot tell
    result: str


@dataclass(frozen=True)
class Inputs:
    now: datetime
    closes: th.Closes            # stored daily closes only
    rows: Mapping[str, List[Mapping[str, Any]]]   # by query name; timestamps may arrive as text
    # ticker -> "stock", "fund" or "other" (warrants, units, preferreds, notes) from the broker's asset list; filled when the pattern sets
    # needs_kinds. Empty or a missing ticker means unknown, never "a company's stock".
    kinds: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Pattern:
    id: str                      # fixed for life: records are kept by id and version
    version: int
    title: str                   # the alert's rule name is "Pattern: <title>"; grades follow it, so do not reword it
    claim: str
    daily_cap: int
    detect: Callable[[Inputs], List[Finding]]
    judge: Optional[Callable[[Check, Finding, Inputs], Optional[Verdict]]] = None      # None until it can be judged
    queries: Tuple[Query, ...] = ()
    needs_closes: bool = False
    every_minutes: int = 360
    registration: Optional[str] = None
    needs_kinds: bool = False

    def problems(self) -> List[str]:
        out: List[str] = []
        if not self.id.replace("_", "").isalnum() or self.id != self.id.lower():
            out.append("id must be lower-case letters, digits and underscores")
        if self.claim not in CLAIMS:
            out.append(f"claim must be one of {CLAIMS}")
        if self.claim == "direction" and not self.registration:
            out.append("a direction claim needs a registered test")
        if not 0 < self.daily_cap <= MAX_DAILY:
            out.append(f"daily_cap must be 1..{MAX_DAILY}")
        if self.every_minutes < 15:
            out.append("every_minutes must be at least 15")
        out += [f"query {q.name} must take its window start as $1 and look back a positive number of days"
                for q in self.queries if "$1" not in q.sql or q.days <= 0]
        return out


def rows_of(inputs: Inputs, name: str) -> List[Mapping[str, Any]]:
    return list(inputs.rows.get(name) or [])


def spec_of(finding: Finding) -> Dict[str, Any]:
    """What a stored check needs to rebuild its finding later."""
    return {"headline": finding.headline, "numbers": dict(finding.numbers), "stocks": list(finding.stocks)}


__all__ = ["CLAIMS", "Check", "Finding", "Inputs", "MAX_CHECKS", "MAX_DAILY", "Pattern", "Query", "Verdict", "rows_of", "spec_of"]
