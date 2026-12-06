"""A company read about far more than usual with no headline naming it and no 8-K: an open question, looked at again five sessions later.

Attention only. A registered test found it says nothing about the next week's return, and nothing here claims otherwise.
"""
from __future__ import annotations

import math
import re
from datetime import timedelta
from typing import Any, List, Mapping, Optional, Sequence, Tuple

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import altdata_wiki as wiki
from shared.utils.alt_episodes import as_day

TIMES = 3.0
QUIET_DAYS = 7
FRESH_DAYS = 2
_SUFFIX = re.compile(r"[,\s]+(inc\.?|incorporated|corporation|corp\.?|company|co\.|group|holdings?|plc|ltd\.?|limited|n\.v\.|s\.a\.)$", re.I)

ATTENTION_SQL = """
    SELECT f.ticker, f.day, f.value, a.article FROM stock_features_daily f JOIN wiki_articles a ON a.ticker = f.ticker
    WHERE f.feature = 'alt_wiki_attention' AND f.day >= ($1::timestamptz)::date
"""
HEADLINES_SQL = """
    SELECT event_id::text AS id, headline, occurred_at, named_entities FROM events
    WHERE type = 'headline' AND occurred_at > $1 ORDER BY occurred_at DESC LIMIT 20000
"""
FILINGS_SQL = """
    SELECT event_id::text AS id, headline, occurred_at, upper(primary_entity_id) AS ticker FROM events
    WHERE type = 'filing' AND occurred_at > $1 AND 'form:8-K' = ANY(tags)
"""


def company_name(article: str) -> str:
    """The words a headline would use, from a Wikipedia article title."""
    name = re.sub(r"\s*\(.*\)$", "", article.replace("_", " ")).strip()
    while True:
        shorter = _SUFFIX.sub("", name).strip(" ,")
        if shorter == name or not shorter:
            return name
        name = shorter


def mentions(ticker: str, name: str, rows: Sequence[Mapping[str, Any]]) -> List[Mapping[str, Any]]:
    """Headlines that name the company: its name, a cashtag, or the ticker written in capitals. Stored entity tags are not enough on their
    own: they upper-case ordinary words, and "Fort Hood" was counted as news about HOOD."""
    spoken = re.compile(rf"(?<![A-Za-z0-9]){re.escape(name)}(?![A-Za-z0-9])", re.I)
    marked = rf"\${re.escape(ticker)}\b|\({re.escape(ticker)}\)"
    written = re.compile(marked + (rf"|(?<![A-Za-z0-9]){re.escape(ticker)}(?![A-Za-z0-9])" if len(ticker) >= 3 else ""))
    out = []
    for r in rows:
        headline = str(r.get("headline") or "")
        named = {str(x).lower() for x in (r.get("named_entities") or [])}
        if name.lower() in named or spoken.search(headline) or written.search(headline):
            out.append(r)
    return out


def _arrived(ticker: str, name: str, inputs: Inputs, after: Any, until: Any) -> Tuple[List[Mapping[str, Any]], List[Mapping[str, Any]]]:
    """(8-Ks, headlines) for the company on days after `after`, to `until`."""
    def within(rows: Sequence[Mapping[str, Any]]) -> List[Mapping[str, Any]]:
        return [r for r in rows if after < as_day(r["occurred_at"]) <= until]

    return [r for r in within(rows_of(inputs, "filings")) if r.get("ticker") == ticker], mentions(ticker, name, within(rows_of(inputs, "headlines")))


def detect(inputs: Inputs) -> List[Finding]:
    rows = rows_of(inputs, "attention")
    today = inputs.now.date()
    if not rows or not rows_of(inputs, "headlines"):
        return []                        # no headlines at all is a stopped feed, not a quiet week
    newest = max(as_day(r["day"]) for r in rows)
    if (today - newest).days > FRESH_DAYS:
        return []
    week_end = wiki.last_wednesday(newest - timedelta(days=2))          # the views the figure was computed from
    out: List[Finding] = []
    articles: set = set()
    for r in sorted((r for r in rows if as_day(r["day"]) == newest), key=lambda r: (-float(r["value"]), str(r["ticker"]))):
        times = math.exp(float(r["value"]))
        ticker, article = str(r["ticker"]), str(r["article"])
        if times < TIMES or article in articles:
            continue
        articles.add(article)
        name = company_name(article)
        filed, said = _arrived(ticker, name, inputs, today - timedelta(days=QUIET_DAYS), today)
        if filed or said:
            continue
        out.append(Finding(
            subject=ticker, session=week_end,
            headline=f"{ticker}: Wikipedia readers {times:.1f}x usual with no headline or 8-K to explain it",
            cause=[f"Page \"{article.replace('_', ' ')}\", week to {week_end:%d %b} against the eight weeks before. No headline naming "
                   f"\"{name}\" or {ticker} and no 8-K stored in the last {QUIET_DAYS} days.",
                   "It can be a namesake, a front-page link or news outside the sources read."],
            numbers={"times": round(times, 2), "name": name, "seen": today.isoformat()}, stocks=[ticker],
            checks=[Check(5, "did an 8-K or a headline naming the company arrive?")],
        ))
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    if not rows_of(inputs, "headlines"):
        return None
    seen = as_day(finding.numbers.get("seen") or finding.session)
    filed, said = _arrived(finding.subject, str(finding.numbers.get("name") or finding.subject), inputs, seen - timedelta(days=1), inputs.now.date())
    if filed:
        return Verdict(True, f"an 8-K arrived: {filed[0].get('headline')}")
    if said:
        return Verdict(True, f"headlines named it ({len(said)}), the latest: {said[0].get('headline')}")
    return Verdict(False, "nothing arrived: no 8-K and no headline naming it in the stored sources")


PATTERN = Pattern(
    id="alt_unexplained_attention", version=1, title="Attention nobody has explained", claim="context", daily_cap=5, detect=detect, judge=judge,
    queries=(Query("attention", ATTENTION_SQL, 3), Query("headlines", HEADLINES_SQL, 16), Query("filings", FILINGS_SQL, 16)), every_minutes=720,
)
