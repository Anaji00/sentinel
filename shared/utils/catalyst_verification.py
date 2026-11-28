"""
shared/utils/catalyst_verification.py

Surgical language-model check of the few quant candidates worth the inference: is the move explained?

Every new model call must state four things (CLAUDE.md, "Inference is the scarcest resource"); this one does:

  trigger    a quant candidate whose expected value ranks in the day's top TOP_N after the rules-only gates, with a
             structured point-in-time packet complete enough to judge (MIN_FIELDS of the packet filled)
  dedupe/cap one verdict per (ticker, session day, packet hash); at most DAILY_CAP calls a day across all names; a
             changed packet the same day is a new call only if its hash changed and the cap has room
  admission  the shared inference budget must be free (the caller passes `budget_free`) and the flag
             SENTINEL_CATALYST_VERIFY must be on; it is OFF by default, so nothing here runs until the owner enables it
  consumer   apply_verdict(): a FUNDAMENTAL_IMPAIRMENT_TRAP is a hard veto on the candidate, CROWDED_NO_EDGE drops it,
             the other two label the setup family (mean reversion or momentum) for the meta-model's interaction terms

The packet is point-in-time to the second: every field carries the TIME it became known (timezone-aware), and anything
not known by the candidate's decision time is left out and named (build_packet). A bare date counts only when the
whole of that day, New York time, was over by the decision; an unknown or timezone-less time is not a pass. Every claim
in a verdict names a packet key AND repeats the value or words it rests on, which code compares with the packet; every
number in the reason must be one of those claimed. A verdict that fails is rejected as unsupported. This checks that
the evidence is real, not that the conclusion follows from it. Malformed output is the only thing retried, once.
The admission state can be saved and restored so that a restart does not reset the daily cap (the caller stores it).
Pure: no I/O and no model call; the caller owns the call, the budget, the flag and the storage.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple, Union
from zoneinfo import ZoneInfo

from pydantic import BaseModel, Field, ValidationError, field_validator

FLAG = "SENTINEL_CATALYST_VERIFY"
PROMPT_VERSION = "claims-1"            # part of the dedupe digest: a changed prompt or schema is a new question
NUMBER_REL_TOL = 0.005                 # a claimed number may be the packet's rounded to about three figures
MIN_QUOTE_CHARS = 3
_NY = ZoneInfo("America/New_York")
_NUMBER = re.compile(r"(?<![A-Za-z0-9_.])[-+]?\d+(?:\.\d+)?")
TOP_N = 5
DAILY_CAP = 20
MIN_FIELDS = 3

UNEXPLAINED_DISLOCATION = "UNEXPLAINED_DISLOCATION"
CONFIRMED_CATALYST_DRIFT = "CONFIRMED_CATALYST_DRIFT"
FUNDAMENTAL_IMPAIRMENT_TRAP = "FUNDAMENTAL_IMPAIRMENT_TRAP"
CROWDED_NO_EDGE = "CROWDED_NO_EDGE"
CLASSES = (UNEXPLAINED_DISLOCATION, CONFIRMED_CATALYST_DRIFT, FUNDAMENTAL_IMPAIRMENT_TRAP, CROWDED_NO_EDGE)
FAMILY = {UNEXPLAINED_DISLOCATION: "mean_reversion", CONFIRMED_CATALYST_DRIFT: "momentum"}
PACKET_KEYS = ("peer_residual", "filing_change", "comment_letters", "insider_clusters", "gex", "skew_25d",
               "fundamentals_pit", "short_data", "p6_probabilities")


def enabled(env: Optional[Mapping[str, str]] = None) -> bool:
    return str((env if env is not None else os.environ).get(FLAG, "")).strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class Candidate:
    ticker: str
    as_of: date
    direction: int                      # +1 long, -1 short
    expected_value: float               # net of cost, from the rules-only gates
    decision_at: datetime               # when the decision is taken (timezone-aware)

    def __post_init__(self) -> None:
        if self.decision_at.tzinfo is None:
            raise ValueError("decision_at must carry a timezone")


@dataclass
class Packet:
    ticker: str
    as_of: date
    fields: Dict[str, Any] = field(default_factory=dict)
    dropped_future: List[str] = field(default_factory=list)

    def digest(self) -> str:
        blob = json.dumps({"t": self.ticker, "d": self.as_of.isoformat(), "f": self.fields, "v": PROMPT_VERSION},
                          sort_keys=True, default=str)
        return hashlib.sha256(blob.encode()).hexdigest()[:16]


def _known_by(known: Union[datetime, date, None], decision_at: datetime) -> bool:
    if isinstance(known, datetime):
        return known.tzinfo is not None and known <= decision_at
    if isinstance(known, date):
        end_of_day = datetime.combine(known + timedelta(days=1), time(0, 0), _NY)
        return end_of_day <= decision_at
    return False


def build_packet(cand: Candidate, raw: Mapping[str, Tuple[Any, Union[datetime, date, None]]]) -> Packet:
    """A packet from {key: (value, time it became known)}. Unknown keys are ignored, missing values are left out (not
    filled), and anything not shown to be known by the decision time is dropped and named: no look-ahead reaches the
    model."""
    pkt = Packet(cand.ticker, cand.as_of)
    for key in PACKET_KEYS:
        if key not in raw:
            continue
        value, known = raw[key]
        if value is None:
            continue
        if not _known_by(known, cand.decision_at):
            pkt.dropped_future.append(key)
            continue
        stamp = known.astimezone(timezone.utc) if isinstance(known, datetime) else known
        pkt.fields[key] = {"value": value, "known": stamp.isoformat()}
    return pkt


class Claim(BaseModel):
    key: str
    quote: str = Field(min_length=1, max_length=300)      # the value or the words in the packet the claim rests on


class Verdict(BaseModel):
    classification: str
    claims: List[Claim] = Field(default_factory=list)
    reason: str = Field(default="", max_length=400)

    @property
    def evidence_keys(self) -> List[str]:
        return [c.key for c in self.claims]

    @field_validator("classification")
    @classmethod
    def _known(cls, v: str) -> str:
        if v not in CLASSES:
            raise ValueError(f"unknown class {v}")
        return v


def _leaves(value: Any) -> Iterator[Any]:
    if isinstance(value, Mapping):
        for v in value.values():
            yield from _leaves(v)
    elif isinstance(value, (list, tuple)):
        for v in value:
            yield from _leaves(v)
    else:
        yield value


def _close(a: float, b: float) -> bool:
    return math.isclose(a, b, rel_tol=NUMBER_REL_TOL, abs_tol=1e-12)


def claim_supported(claim: Claim, value: Any) -> bool:
    """True when the quote is one of the field's numbers (alone), or words found inside one of its texts."""
    quote = " ".join(claim.quote.split())
    try:
        number = float(quote.replace(",", ""))
    except ValueError:
        number = None
    leaves = list(_leaves(value))
    if number is not None:
        return any(isinstance(x, (int, float)) and not isinstance(x, bool) and _close(number, float(x)) for x in leaves)
    return len(quote) >= MIN_QUOTE_CHARS and any(isinstance(x, str) and quote.lower() in " ".join(x.split()).lower() for x in leaves)


def numbers_claimed(reason: str, claims: Sequence[Claim]) -> bool:
    """Every number written in the reason appears in some claim's quote."""
    claimed = [float(n) for c in claims for n in _NUMBER.findall(c.quote.replace(",", ""))]
    return all(any(_close(float(n), c) for c in claimed) for n in _NUMBER.findall(reason.replace(",", "")))


def render_prompt(cand: Candidate, pkt: Packet) -> str:
    side = "long" if cand.direction > 0 else "short"
    return (
        "Classify why this stock moved. Use only the packet.\n"
        f"Candidate: {side} {cand.ticker}, as of {cand.as_of.isoformat()}.\n"
        f"Classes: {', '.join(CLASSES)}.\n"
        "UNEXPLAINED_DISLOCATION: a move with no catalyst in the packet (mean-reversion setup). "
        "CONFIRMED_CATALYST_DRIFT: a real catalyst the market is still absorbing (momentum setup). "
        "FUNDAMENTAL_IMPAIRMENT_TRAP: the packet shows lasting damage to the business, so cheap is not mispriced. "
        "CROWDED_NO_EDGE: positioning is crowded or the packet shows no edge.\n"
        f"Packet: {json.dumps(pkt.fields, sort_keys=True, default=str)}\n"
        "For each piece of evidence give the packet key and copy the exact number, or the exact words, you rely on. "
        "Write no number in the reason that is not one of those.\n"
        'Answer as JSON: {"classification": <class>, "claims": [{"key": <packet key>, "quote": <number or words>}], '
        '"reason": <one sentence>}'
    )


def parse_verdict(text: str, pkt: Packet) -> Optional[Verdict]:
    """The model's JSON as a Verdict, or None if it is malformed (the one thing a caller may retry) or any claim is not
    borne out by the packet (not retried). Tolerates a fenced block."""
    body = text.strip()
    if body.startswith("```"):
        body = body.strip("`")
        body = body[body.find("{"):] if "{" in body else body
    try:
        v = Verdict.model_validate_json(body)
    except (ValidationError, ValueError):
        return None
    if not v.claims or any(c.key not in pkt.fields or not claim_supported(c, pkt.fields[c.key]["value"]) for c in v.claims):
        return None
    return v if numbers_claimed(v.reason, v.claims) else None


@dataclass
class Admission:
    """Per-day admission: top-EV candidates, one call per packet hash, a daily cap."""

    day: Optional[date] = None
    seen: Dict[Tuple[str, str], str] = field(default_factory=dict)
    calls: int = 0

    def state(self) -> Dict[str, Any]:
        """JSON-able state for the caller to store after each admission."""
        return {"day": self.day.isoformat() if self.day else None, "calls": self.calls,
                "seen": [[t, d, h] for (t, d), h in self.seen.items()]}

    @classmethod
    def restore(cls, state: Optional[Mapping[str, Any]]) -> "Admission":
        """From stored state; None is a first run. Unreadable state raises: starting from zero would reset the daily cap."""
        if state is None:
            return cls()
        day = date.fromisoformat(state["day"]) if state["day"] else None
        return cls(day=day, calls=int(state["calls"]), seen={(t, d): h for t, d, h in state["seen"]})

    def admit(self, ranked: Sequence[Tuple[Candidate, Packet]], budget_free: bool,
              env: Optional[Mapping[str, str]] = None) -> List[Tuple[Candidate, Packet]]:
        if not enabled(env) or not budget_free or not ranked:
            return []
        today = ranked[0][0].as_of
        if self.day != today:
            self.day, self.seen, self.calls = today, {}, 0
        out: List[Tuple[Candidate, Packet]] = []
        top = sorted(ranked, key=lambda cp: cp[0].expected_value, reverse=True)[:TOP_N]
        for cand, pkt in top:
            if cand.expected_value <= 0 or len(pkt.fields) < MIN_FIELDS or self.calls >= DAILY_CAP:
                continue
            key = (cand.ticker, today.isoformat())
            digest = pkt.digest()
            if self.seen.get(key) == digest:
                continue
            self.seen[key] = digest
            self.calls += 1
            out.append((cand, pkt))
        return out


@dataclass(frozen=True)
class Outcome:
    keep: bool
    family: Optional[str]
    reason: str


def apply_verdict(cand: Candidate, verdict: Optional[Verdict]) -> Outcome:
    """What the meta-model does with a verdict. No verdict is no change (the rules-only decision stands)."""
    if verdict is None:
        return Outcome(True, None, "no verdict")
    c = verdict.classification
    if c == FUNDAMENTAL_IMPAIRMENT_TRAP:
        return Outcome(False, None, f"hard veto: {verdict.reason}")
    if c == CROWDED_NO_EDGE:
        return Outcome(False, None, f"no edge: {verdict.reason}")
    return Outcome(True, FAMILY[c], verdict.reason)


__all__ = ["Admission", "CLASSES", "Candidate", "Claim", "Outcome", "PROMPT_VERSION", "Packet", "Verdict", "apply_verdict",
           "build_packet", "claim_supported", "enabled", "numbers_claimed", "parse_verdict", "render_prompt"]
