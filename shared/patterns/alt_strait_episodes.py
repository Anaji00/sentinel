"""A waterway whose ship transits have just moved a quarter or more from a year earlier: opened, explained as far as headlines go, and come back to."""
from __future__ import annotations

from datetime import date, timedelta
from statistics import median
from typing import List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import alt_episodes as ep

HISTORY_DAYS = 3000                      # PortWatch starts in 2019; the whole table is about 81,000 rows
NEW_WITHIN_DAYS = 14                     # of the newest day held: older openings are history, not news
ENOUGH_PAST = 5
PERSIST_AFTER = ((15, 7), (30, 28))      # (sessions after the opening, days of data past the opening that the look needs)

TRANSITS_SQL = """
    SELECT DISTINCT ON (entity_id, obs_date) entity_id, name, obs_date, n_total FROM portwatch_daily
    WHERE kind = 'chokepoint' AND obs_date >= ($1::timestamptz)::date ORDER BY entity_id, obs_date, first_seen_at DESC
"""
HEADLINES_SQL = """
    SELECT event_id::text AS id, headline, occurred_at FROM events
    WHERE type = 'headline' AND occurred_at > $1
      AND headline ~* '(strait|canal|channel|passage|hormuz|mandeb|red sea|suez|bosporus|bosphorus|malacca|kerch|good hope)'
    ORDER BY occurred_at DESC LIMIT 3000
"""


def _past(found: List[ep.Episode], last: date) -> str:
    closed = [e.days(last) for e in found if e.closed is not None]
    if len(closed) < ENOUGH_PAST:
        return f"Earlier episodes here since 2019: {len(closed)}, too few to say how long they last."
    still = sum(d >= 28 for d in closed)
    return (f"Earlier episodes here since 2019: {len(closed)}, lasting a median {median(closed):.0f} days; {still} of them ran 28 days or more "
            "(counted on the IMF's current rewrite of the history).")


def detect(inputs: Inputs) -> List[Finding]:
    out: List[Finding] = []
    headlines = rows_of(inputs, "headlines")
    for entity, (name, daily) in ep.series_of(rows_of(inputs, "transits")).items():
        found = ep.episodes(daily)
        if not found or found[-1].closed is not None:
            continue
        live, last = found[-1], max(daily)
        if (last - live.opened).days > NEW_WITHIN_DAYS:
            continue
        said = ep.naming(name, headlines, live.opened - timedelta(days=28))
        cause = [f"Headlines naming it (what was said, not a proven cause): {' | '.join(h for _, h in said)}"] if said else \
            ["No headline naming it in the four weeks before the opening or since."]
        cause.append(_past(found[:-1], last))
        cause.append(f"IMF PortWatch estimate from ship position signals, data to {last:%d %b}, open to revision. Source: IMF PortWatch.")
        out.append(Finding(
            subject=name, session=live.opened,
            headline=f"{name}: ship transits {live.pct:+.0f}% on a year earlier, episode opened {live.opened:%d %b}",
            cause=cause, numbers={"entity": entity, "opened": live.opened.isoformat(), "pct": round(live.pct, 1), "data_to": last.isoformat()},
            evidence_ids=[i for i, _ in said],
            checks=[Check(sessions, f"is the 28-day change still {ep.CLOSE_PCT:.0f}% or more the same way, and does the opening survive revision?",
                          {"need_days": need}) for sessions, need in PERSIST_AFTER],
        ))
    return sorted(out, key=lambda f: -abs(float(f.numbers["pct"])))


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    got = ep.series_of(rows_of(inputs, "transits")).get(str(finding.numbers.get("entity")))
    if got is None:
        return None
    daily = got[1]
    opened, was = ep.as_day(finding.numbers["opened"]), float(finding.numbers["pct"])
    last = max(daily)
    if (last - opened).days < int(check.spec.get("need_days", 7)):
        return None
    then, now = ep.change_pct(daily, opened), ep.change_pct(daily, last)
    if then is not None and (abs(then) < ep.CLOSE_PCT or (then > 0) != (was > 0)):
        return Verdict(False, f"revised away: the IMF now puts the change on {opened:%d %b} at {then:+.0f}%, first read {was:+.0f}%")
    if now is None:
        return Verdict(None, f"cannot tell: too little data to {last:%d %b}")
    held = abs(now) >= ep.CLOSE_PCT and (now > 0) == (was > 0)
    return Verdict(held, f"{'persisted' if held else 'reverted'}: {now:+.0f}% on a year earlier to {last:%d %b}, opened at {was:+.0f}%")


PATTERN = Pattern(
    id="alt_strait_episode", version=1, title="Strait transit episode", claim="context", daily_cap=5, detect=detect, judge=judge,
    queries=(Query("transits", TRANSITS_SQL, HISTORY_DAYS), Query("headlines", HEADLINES_SQL, 60)), every_minutes=720,
)
