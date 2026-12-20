"""
shared/utils/case_file.py

One structured file of facts per stock, shared by every agent.

Agents each re-queried the database for the same stock, and what they passed
each other was model-written prose (cross-agent context: up to ~800 tokens of
unverified bulletins). A case file is the opposite: every fact carries an id,
a kind, its value, its source and when it was true, so an agent cites ids
instead of restating numbers, and a checker can confirm every citation exists.

Kinds (each optional; a missing source is simply absent, never zero):
  rank      the factor model's monthly percentile
  move      the stock's 1, 5 and 21-session returns
  news      the hosted model's 30-day headline read, and the latest scored headlines
  alert     recent correlation alerts, marked when the family is graded to
            precede bigger moves than the stock's own headline days
  feature   each stored model feature's latest value (customer, co-mention,
            commodity exposure, insider, 8-K, activist 13D), in words
            (feature_words.py), with its stored name in `feature`;
            absent once past the feature's own valid window
  customer  the major customers its latest 10-K names
  context   alternative-data figures (Wikipedia attention, official retail sales, chokepoint traffic), marked as not predictive

Pure: inputs in, file out.
"""
from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import AbstractSet, Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from shared.utils.feature_words import FEATURE_SENTENCE, sentence
from shared.utils.osint_provenance import is_high_grade_code
from shared.utils.stock_features import expired
from shared.utils.text import clip_words
from shared.utils.untrusted_text import strip_hidden

CASE_KEY = "sentinel:case:{ticker}"
CASE_INDEX_KEY = "sentinel:case:index"
CASE_TTL_SEC = 2 * 86400
MAX_FACTS = 30


def _pct(x: float) -> str:
    return f"{x * 100:+.1f}%"


def build(ticker: str, *, rank: Optional[Tuple[float, str]] = None,
          closes: Sequence[float] = (), news: Optional[Mapping[str, Any]] = None,
          headlines: Sequence[Tuple[str, str, int]] = (), alerts: Sequence[Tuple[Any, ...]] = (),
          features: Mapping[str, Tuple[float, str, str]] = {}, customers: Sequence[Tuple[str, Optional[float]]] = (),
          context: Sequence[Tuple[str, float, str]] = (),
          osint: Sequence[Mapping[str, Any]] = (),
          subject: Optional[Mapping[str, Any]] = None,
          now: Optional[datetime] = None) -> Dict[str, Any]:
    """The case file. closes are newest first; headlines (when, text, score);
    alerts (when, family, family graded to precede bigger moves[, direction tendency]); features
    {name: (value, day, description)}; customers (ticker, % of revenue); context
    (text, value, day) from feeds shown to have no predictive value; osint
    verified Admiralty A1-B2 evidence packets."""
    now = now or datetime.now(timezone.utc)
    facts: List[Dict[str, Any]] = []

    def add(kind: str, text: str, value: Any, as_of: str, source: str, extra: Optional[Mapping[str, Any]] = None) -> None:
        item: Dict[str, Any] = {"id": f"F{len(facts) + 1}", "kind": kind, "text": text, "value": value,
                                "as_of": as_of, "source": source}
        if extra:
            item.update(extra)
        facts.append(item)

    if rank:
        add("rank", f"Factor model ranks {ticker} at the {rank[0] * 100:.0f}th percentile (monthly)",
            round(rank[0], 4), rank[1], "factor_model")
    for k, label in ((1, "last session"), (5, "last 5 sessions"), (21, "last 21 sessions")):
        if len(closes) > k and closes[0] is not None and closes[k]:
            c0, ck = float(closes[0]), float(closes[k])
            if math.isfinite(c0) and math.isfinite(ck) and ck > 0:
                add("move", f"{ticker} moved {_pct(c0 / ck - 1)} over the {label}",
                    round(c0 / ck - 1, 5), "latest close", "daily_bars")
    if news and news.get("n") and news.get("mean") is not None:
        mean_v = float(news["mean"])
        if math.isfinite(mean_v):
            add("news", f"Hosted model read of {news['n']} headlines over 30 days: mean {mean_v:+.2f} (-1 bad, +1 good)",
                round(mean_v, 3), str(news.get("as_of", "")), "stock_news_llm")
    for when, text, score in list(headlines)[:3]:
        word = {1: "good", -1: "bad"}.get(int(score), "unclear")
        add("news", f"Headline ({word}): {clip_words(strip_hidden(text)[0], 160)}", int(score), when, "stock_news_llm")
    for when, family, flags, *tendency in list(alerts)[:5]:
        tag = "graded to precede bigger moves" if flags else "not graded to add information"
        # tendency: how this family's alerts were followed (producer_grades.follow_tendencies).
        after = f"; after past alerts the stock {tendency[0]}" if tendency and tendency[0] else ""
        add("alert", f"Alert: {family} ({tag}{after})", bool(flags), when, "correlations")
    # Verified Admiralty A1-B2 OSINT packets and customer concentration links
    # are appended BEFORE the 23+ quantitative features so they are never
    # silently truncated by MAX_FACTS.
    for pkt in list(osint)[:4]:
        if not isinstance(pkt, Mapping):
            continue
        code = str(pkt.get("admiralty_code") or "").strip().upper()
        if not is_high_grade_code(code):
            continue
        horizon = str(pkt.get("horizon") or "5d").strip()
        corr = list(pkt.get("corroborating_sources") or [])
        headline = clip_words(strip_hidden(str(pkt.get("headline") or pkt.get("feature") or "Verified OSINT event"))[0], 160)
        corr_tag = f"; corroborated by {len(corr)} source(s)" if corr else ""
        extra: Dict[str, Any] = {
            "admiralty_code": code,
            "horizon": horizon,
            "corroborating_sources": corr,
        }
        if pkt.get("primary_ref"):
            extra["primary_ref"] = str(pkt["primary_ref"])
        if pkt.get("primary_url"):
            extra["primary_url"] = str(pkt["primary_url"])
        raw_val = pkt.get("value")
        val_f = 0.0 if raw_val is None else float(raw_val)
        if not math.isfinite(val_f):
            val_f = 0.0
        add(
            "osint",
            f"OSINT [{code}, {horizon}]: {headline}{corr_tag}",
            round(val_f, 6),
            str(pkt.get("observed_at") or "")[:16],
            "osint_verified",
            extra=extra,
        )
    if subject and subject.get("groups"):
        groups = list(subject["groups"])
        add("subject", f"Unusual on {subject.get('day', '')} in {len(groups)} independent kinds of data: {', '.join(groups)}",
            len(groups), str(subject.get("day", "")), "subject_readings")
    for cust, pct in list(customers)[:3]:
        add("customer", f"Major customer {cust}" + (f" ({pct:.0f}% of revenue)" if pct else ""),
            pct, "latest 10-K", "customer_links")
    for text, value, day in list(context)[:2]:
        val_f = 0.0 if value is None else float(value)
        if math.isfinite(val_f):
            add("context", f"{text} (background only: tested, did not predict returns)", round(val_f, 6), day, "alternative_data")
    for name, (value, day, desc) in sorted(features.items()):
        if value is not None and math.isfinite(float(value)) and not expired(name, day, now.date()):
            add("feature", sentence(name, float(value), desc), round(float(value), 6), day, "stock_features_daily", {"feature": name})
    return {"ticker": ticker, "built_at": now.isoformat(), "facts": facts[:MAX_FACTS]}


def readable(case: Mapping[str, Any], now: Optional[datetime] = None) -> Dict[str, Any]:
    """The stored case file as every reader should see it. A file lives up to CASE_TTL_SEC, so a feature fact can pass its valid window
    after it was written: it is dropped, and the facts left keep their ids. One written before 18 Dec 2026 ("fil_change = 0.01416: One
    minus...") is put in words from its stored value."""
    today = (now or datetime.now(timezone.utc)).date()
    facts = []
    for f in case.get("facts") or []:
        name, eq, _ = str(f.get("text") or "").partition(" = ")
        if f.get("kind") == "feature" and eq and name in FEATURE_SENTENCE and f.get("value") is not None:
            f = {**f, "text": sentence(name, float(f["value"])), "feature": name}
        if f.get("feature") and expired(str(f["feature"]), str(f.get("as_of") or ""), today):
            continue
        facts.append(f)
    return {**case, "facts": facts}


def subject_groups(rows: Sequence[Mapping[str, Any]], groups: Mapping[str, str], echo: AbstractSet[str],
                   min_surprise: float, min_count: int) -> Dict[str, Dict[str, Any]]:
    """{ticker: {"day", "groups"}} for stocks with 2+ independent groups unusual on their newest day in `rows` (subject, day, kind, events, surprise).
    A story and the price it moved (the echo groups) count once. No model call: the stored readings are only restated."""
    by: Dict[str, Dict[str, Set[str]]] = {}
    for r in rows:
        subject, kind = str(r.get("subject") or ""), str(r.get("kind") or "")
        group = groups.get(kind)
        surprise = r.get("surprise")
        if not subject.startswith("stock:") or not group or surprise is None or float(surprise) < min_surprise \
                or int(r.get("events") or 0) < min_count:
            continue
        by.setdefault(subject[6:].upper(), {}).setdefault(str(r.get("day"))[:10], set()).add(group)
    out: Dict[str, Dict[str, Any]] = {}
    for ticker, days in by.items():
        day = max(days)
        found = days[day]
        if len(found - echo) + (1 if found & echo else 0) >= 2:
            out[ticker] = {"day": day, "groups": sorted(found)}
    return out


def fact_lines(case: Optional[Mapping[str, Any]]) -> List[str]:
    """The facts as lines an agent can be shown: '[F3] ... (as of ...)'."""
    out = []
    for f in (case or {}).get("facts") or []:
        out.append(f"[{f['id']}] {f['text']} (as of {f['as_of']})" if f.get("as_of") else f"[{f['id']}] {f['text']}")
    return out


def cited_ids_exist(cited: Sequence[str], case: Optional[Mapping[str, Any]]) -> bool:
    """Every id an answer cites is in the case file."""
    ids = {f["id"] for f in (case or {}).get("facts") or []}
    return bool(cited) and all(c in ids for c in cited)


__all__ = ["CASE_INDEX_KEY", "CASE_KEY", "CASE_TTL_SEC", "MAX_FACTS", "build", "cited_ids_exist", "fact_lines", "readable"]
