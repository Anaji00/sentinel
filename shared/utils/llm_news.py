"""
shared/utils/llm_news.py

A language model's read of single-stock headlines, as a factor-model input.

Lopez-Lira & Tang (2023, revised 2025) found large models' answers to "is this
headline good or bad for the stock?" predict next-day returns and the drift
after, where BERT-sized models did not. Measured here on 29 Oct 2026, FinBERT
tone over 361,126 stock-days had a daily rank IC of 0.0005 (t 0.2): the same
null. So the question is put to a large hosted model instead, in their form.

Two constraints from the research shape it:
  forward only  a model can recall what prices did before its training cutoff
                (parametric look-ahead bias), so headlines are scored as they
                arrive and every score carries the model and its cutoff; only
                headlines after the cutoff can test it.
  monthly       daily news strategies lose most of their return to costs, and
                LLM-conditioned momentum did better rebalanced monthly. The
                feature is a trailing 30-day mean per stock, read by the monthly
                model, not traded on its own.

Pure: headlines in, prompt out; answers in, scores out; scores in, feature out.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from typing import Dict, Iterable, List, Mapping, Sequence, Tuple

from pydantic import BaseModel, Field, field_validator

from shared.utils.untrusted_text import sanitize_lines

FEATURE = "llm_news_30"
WINDOW_DAYS = 30
MIN_HEADLINES = 2            # a stock's mean over fewer is too noisy to publish
BATCH = 20
TOKENS_PER_REQUEST = 1500       # a 20-headline request: about 1,470 measured, with the model's reasoning counted against the same quota


def pace_seconds(tpm_limit: int, tokens_per_request: int = TOKENS_PER_REQUEST, use_share: float = 0.8) -> float:
    """Seconds to leave between requests so they spend at most `use_share` of a tokens-a-minute limit; 0 when the model has no such limit.
    Requests were sent back to back and the third in a minute met a full 8,000-token bucket (38 refusals in a day, 13 Nov 2026)."""
    if not tpm_limit or tpm_limit <= 0 or use_share <= 0:
        return 0.0
    return round(60.0 * tokens_per_request / (tpm_limit * use_share), 2)
MAX_HEADLINE_CHARS = 240
MAX_WAIT_SECONDS = 30 * 60      # a partial batch waits this long for more headlines before it is sent


def ready_to_send(n_rows: int, oldest_age_seconds: float, batch: int = BATCH, max_wait: float = MAX_WAIT_SECONDS) -> bool:
    """A request is worth its fixed prompt cost when it carries a full batch, or when its oldest headline has waited `max_wait`. Overnight the job sent one
    headline per request ("scored 1, requests 1" repeated); the scores are the same, the calls fewer. Nothing waiting is never ready."""
    if n_rows <= 0:
        return False
    return n_rows >= batch or oldest_age_seconds >= max_wait

EVENT_TYPES = ("earnings", "guidance", "merger", "regulatory", "litigation", "management", "contract", "offering",
               "analyst", "product", "other")

SYSTEM = ("You are a financial expert with stock recommendation experience. For each numbered headline, answer "
          "whether it is good news (1), bad news (-1) or unclear (0) for the named company's stock price in the "
          "short term, and what kind of event it reports: " + ", ".join(EVENT_TYPES) + ". Judge the headline alone. "
          'Answer in JSON only: {"scores": [{"i": 0, "s": 1, "e": "earnings"}, ...]} with one entry per headline.')


class Scored(BaseModel):
    i: int = Field(ge=0, le=BATCH - 1)
    s: int = Field(ge=-1, le=1)
    # The event type, read in the same call (Li, Qiao & Zheng 2025: effects
    # differ by type). Anything off the list is "other".
    e: str = "other"

    @field_validator("e", mode="before")
    @classmethod
    def _event(cls, v: object) -> str:
        t = str(v or "").strip().lower()
        return t if t in EVENT_TYPES else "other"


class Scores(BaseModel):
    scores: List[Scored] = Field(default_factory=list, max_length=BATCH)


def prompt(items: Sequence[Tuple[str, str]]) -> str:
    """The user prompt for up to BATCH (ticker, headline) pairs."""
    lines = [f"{k}. {t}: {sanitize_lines(h.strip()[:MAX_HEADLINE_CHARS])}" for k, (t, h) in enumerate(items[:BATCH])]
    return "Headlines:\n" + "\n".join(lines)


def parse(answer: Scores, n: int) -> Dict[int, int]:
    """{index: score} for indexes the batch had; a repeat keeps the first."""
    out: Dict[int, int] = {}
    for s in answer.scores:
        if 0 <= s.i < n and s.i not in out:
            out[s.i] = s.s
    return out


def events(answer: Scores, n: int) -> Dict[int, str]:
    """{index: event type}, as parse keeps scores."""
    out: Dict[int, str] = {}
    for s in answer.scores:
        if 0 <= s.i < n and s.i not in out:
            out[s.i] = s.e
    return out


def feature_rows(scores: Iterable[Tuple[str, datetime, int]], day: date) -> List[Tuple[str, date, str, float]]:
    """(ticker, day, FEATURE, mean score) over headlines in the WINDOW_DAYS up to
    and including `day`, for stocks with at least MIN_HEADLINES of them."""
    lo = day - timedelta(days=WINDOW_DAYS)
    acc: Dict[str, List[int]] = {}
    for t, at, s in scores:
        d = at.date() if isinstance(at, datetime) else at
        if lo < d <= day:
            acc.setdefault(str(t).upper(), []).append(int(s))
    return [(t, day, FEATURE, round(sum(v) / len(v), 4)) for t, v in sorted(acc.items()) if len(v) >= MIN_HEADLINES]


def cutoff_of(model: str, cutoffs: Mapping[str, str]) -> date | None:
    """The training cutoff configured for a model, if any (ISO date)."""
    raw = cutoffs.get(model)
    try:
        return date.fromisoformat(raw) if raw else None
    except ValueError:
        return None


def parse_cutoffs(spec: str) -> Dict[str, str]:
    """'provider/model=YYYY-MM-DD;...' -> {model: date string}."""
    out: Dict[str, str] = {}
    for part in (spec or "").split(";"):
        m, _, d = part.partition("=")
        if m.strip() and d.strip():
            out[m.strip()] = d.strip()
    return out


# A headline restating one of the stock's previous ten is stale (Tetlock, RFS
# 2011: stale news moves prices less, and that move reverses). On 30 Oct 2026
# 14.1% of single-ticker headlines restated one at a token overlap of 0.4 or
# more, and the 120B scored 1,208 of them in a week: a syndicated story counted
# several times in the 30-day mean. Stale ones are skipped, not scored.
STALE_AT = 0.4
PREVIOUS = 10
STALE_SUFFIX = "#stale"          # the model label a skipped headline is recorded under
_WORD = re.compile(r"[a-z0-9]+")
_STOP = frozenset("the a an of to in on for and or with at by from as is are be its it this that new says said".split())


def tokens(headline: str) -> frozenset:
    return frozenset(w for w in _WORD.findall((headline or "").lower()) if w not in _STOP and len(w) > 2)


def staleness(headline: str, previous: Iterable[str]) -> float:
    """The highest token overlap (Jaccard) with any of the earlier headlines."""
    t = tokens(headline)
    if not t:
        return 0.0
    best = 0.0
    for p in previous:
        q = tokens(p)
        if q:
            best = max(best, len(t & q) / len(t | q))
    return best


def stale_ids(rows: Sequence[Mapping[str, object]], history: Sequence[Mapping[str, object]]) -> set:
    """Ids of the rows (id, ticker, created_at, headline) that restate one of the
    same ticker's PREVIOUS earlier headlines in `history` (ticker, created_at, headline)."""
    by: Dict[str, List[Tuple[object, str]]] = {}
    for h in history:
        by.setdefault(str(h["ticker"]).upper(), []).append((h["created_at"], str(h["headline"])))
    for v in by.values():
        v.sort(key=lambda x: str(x[0]))
    out = set()
    for r in rows:
        earlier = [h for at, h in by.get(str(r["ticker"]).upper(), []) if str(at) < str(r["created_at"])]
        if staleness(str(r["headline"]), earlier[-PREVIOUS:]) >= STALE_AT:
            out.add(r["id"])
    return out


__all__ = ["BATCH", "EVENT_TYPES", "FEATURE", "MIN_HEADLINES", "PREVIOUS", "STALE_AT", "STALE_SUFFIX", "SYSTEM", "Scored", "Scores",
           "WINDOW_DAYS", "cutoff_of", "events", "feature_rows", "parse", "parse_cutoffs", "prompt", "stale_ids", "staleness",
           "tokens"]
