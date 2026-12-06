"""A feed whose volume or share of high scores changed sharply overnight. About this system, not the market. Follows up whether it persisted."""
from __future__ import annotations

from datetime import timedelta
from typing import List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import anom_patterns as ap

FEEDS_SQL = """
    SELECT type, source, (created_at AT TIME ZONE 'UTC')::date AS day, count(*) AS n, count(*) FILTER (WHERE anomaly_score >= 0.8) AS high
    FROM events WHERE occurred_at > $1 AND created_at > $1 GROUP BY 1, 2, 3
"""
TOP_SQL = """
    SELECT type, source, day, primary_entity_id AS t, n FROM (
        SELECT type, source, (created_at AT TIME ZONE 'UTC')::date AS day, primary_entity_id, count(*) AS n,
               row_number() OVER (PARTITION BY type, source, (created_at AT TIME ZONE 'UTC')::date ORDER BY count(*) DESC) AS k
        FROM events WHERE occurred_at > $1 AND created_at > $1 AND primary_entity_id IS NOT NULL GROUP BY 1, 2, 3, 4) x
    WHERE k <= 3
"""


def _last_full_day(inputs: Inputs):
    return (inputs.now - timedelta(days=1)).date()          # `now` is UTC: yesterday is the last complete day


def detect(inputs: Inputs) -> List[Finding]:
    day = _last_full_day(inputs)
    top = rows_of(inputs, "top")
    out = []
    for c in ap.feed_changes(rows_of(inputs, "feeds"), day):
        name = f"{c['type']}/{c['source']}"
        lead = [r for r in top if r["type"] == c["type"] and r["source"] == c["source"] and str(r["day"])[:10] == day.isoformat()]
        named = ", ".join(f"{r['t']} ({r['n']})" for r in lead)
        out.append(Finding(
            subject=name, session=day,
            headline=f"Feed {name} changed on {day}: {'; '.join(c['words'])}",
            cause=[f"Most frequent subjects that day: {named}." if named else "No subject stands out.",
                   "The platform as a whole delivered at its usual level, so this is not the host being off."],
            numbers={k: c[k] for k in ("n", "usual", "share", "usual_share", "kinds")},
            checks=[Check(1, "whether the feed was still changed on the next complete day", {"kind": "persisted"})]))
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    day = _last_full_day(inputs)
    if day <= finding.session:
        return None
    rows = rows_of(inputs, "feeds")
    if not any(str(r["day"])[:10] == day.isoformat() for r in rows):
        return None
    now = {f"{c['type']}/{c['source']}": c for c in ap.feed_changes(rows, day)}
    still = set(finding.numbers.get("kinds") or []) & set((now.get(finding.subject) or {}).get("kinds") or [])
    return Verdict(bool(still), f"on {day}: " + (f"still changed ({'; '.join(now[finding.subject]['words'])})" if still else "back to its usual range or the whole platform was thin"))


PATTERN = Pattern(
    id="anom_feed_character", version=1, title="A Feed Changes Character", claim="operational", daily_cap=8, detect=detect, judge=judge,
    queries=(Query("feeds", FEEDS_SQL, 15), Query("top", TOP_SQL, 2)), needs_closes=False, every_minutes=720)
