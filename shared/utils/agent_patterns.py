"""What the agent suite's patterns share: stored headlines as the ripple linker reads them, and judging the size of a stock's move. Pure; no I/O.

Built 5 December 2026. Dates here are the UTC date of a headline, as in shared/utils/ripple.py.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from shared.patterns.base import Check, Finding, Inputs, Query, Verdict, rows_of
from shared.utils import pattern_followup as pf
from shared.utils import ripple as rp
from shared.utils import themes as th
from shared.utils.untrusted_text import strip_hidden

HEADLINES_SQL = """
    SELECT headline, coalesce(primary_entity_id, '') AS entity, tags, coalesce(anomaly_score, 0) AS score, source, occurred_at FROM events
    WHERE type = 'headline' AND occurred_at > $1 AND headline IS NOT NULL
"""
DISPUTE = re.compile(r"\b(den(y|ies|ied|ial)\b|refut\w*|disput\w*|push(es|ed) back|says? (the )?report is (false|wrong|inaccurate)|not true\b)", re.I)


RANKED_SQL = "SELECT DISTINCT ticker FROM factor_scores_daily WHERE horizon = 'monthly' AND as_of >= ($1::timestamptz)::date"
RANKED = Query("ranked", RANKED_SQL, 45)        # wide enough that a stop of the model leaves the last stored ranking in use


def headlines(days: int) -> Query:
    return Query("headlines", HEADLINES_SQL, days)


def when(value: Any) -> datetime:
    at = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return at.astimezone(timezone.utc) if at.tzinfo else at.replace(tzinfo=timezone.utc)


def items(rows: Sequence[Mapping[str, Any]]) -> List[Tuple[datetime, str, rp.Headline]]:
    """(time, source, headline) for each stored row."""
    out = []
    for r in rows:
        at = when(r["occurred_at"])
        out.append((at, str(r.get("source") or ""), rp.Headline(day=at.date(), text=str(r["headline"]), entity=str(r.get("entity") or ""),
                                                                tags=[str(t) for t in r.get("tags") or []], score=float(r.get("score") or 0))))
    return out


def bursts_on(day: date, heads: Sequence[rp.Headline], listed: Set[str], lookback: int) -> List[Dict[str, Any]]:
    """The names that burst on `day` (shared/utils/ripple.burst), judged against the `lookback` days before it."""
    today = [h for h in heads if h.day == day]
    history = [h for h in heads if day - timedelta(days=lookback) <= h.day < day]
    if not today or not history:
        return []
    span = (day - min(h.day for h in history)).days
    found = (rp.burst(name, today, history, span) for name in rp.anchors_of(today, listed))
    return sorted((b for b in found if b), key=lambda b: -b["ratio"] * b["headlines"])


def quoted(text: str, limit: int = 150) -> str:
    return f'"{strip_hidden(text)[0].strip()[:limit]}"'


def size_verdict(check: Check, finding: Finding, inputs: Inputs, larger_holds: bool) -> Optional[Verdict]:
    """Whether the first stock's move against the S&P 500 was larger than its own usual; `larger_holds` says which answer confirms the finding.
    None while the sessions or prices are not all there. Size only."""
    if not finding.stocks:
        return None
    got = pf.size_after(finding.stocks[0], finding.session, check.sessions, inputs.closes)
    if got is None:
        return None
    said = "larger" if got["larger"] else "no larger"
    return Verdict(held=got["larger"] == larger_holds,
                   result=f"{finding.stocks[0]} moved {said} than its own usual against the S&P 500 ({got['ratio']:.1f}x) to {got['to']}.")


def stocks_of(inputs: Inputs) -> Set[str]:
    """The stocks the model ranks. The runner's closes hold every liquid instrument, so without this a story's trading group filled with index and sector
    funds, and a private company's tag matched a ticker (dry run, 5 December). No ranking read means no stock: never "everything qualifies"."""
    return {str(r["ticker"]).upper() for r in rows_of(inputs, "ranked")} - {th.BENCH}


__all__ = ["DISPUTE", "HEADLINES_SQL", "RANKED", "RANKED_SQL", "bursts_on", "headlines", "items", "quoted", "size_verdict", "stocks_of", "when"]
