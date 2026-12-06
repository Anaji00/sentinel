"""Events carry a stated chance that the stock's next session moves twice its usual. Nothing checked whether those chances came true.
This does, per producer, with every stored stock on the same days beside it. About this system, not a call on any stock.

Version 2 (5 Dec 2026): once a week, on the week's last session; version 1 repeated the same five findings every day."""
from __future__ import annotations

from typing import List, Optional

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import anom_patterns as ap
from shared.utils import themes as th

MIN_GAP, STILL_GAP = 0.05, 0.03

CHANCE_SQL = """
    SELECT type, source, upper(coalesce(nullif(financial_data->>'ticker', ''), primary_entity_id)) AS t,
           (occurred_at AT TIME ZONE 'America/New_York')::date AS day,
           avg((anomaly_breakdown->>'calibrated_p_big_move')::float) AS p
    FROM events
    WHERE occurred_at > $1 AND created_at > $1 AND anomaly_breakdown->>'calibrated_p_big_move' IS NOT NULL
      AND source NOT ILIKE 'coinbase%'
    GROUP BY 1, 2, 3, 4
"""


def detect(inputs: Inputs) -> List[Finding]:
    days = th.sessions_of(inputs.closes)
    if not days or not ap.week_is_done(days[-1], inputs.now):
        return []
    out = []
    for g in ap.chance_gaps(rows_of(inputs, "chances"), inputs.closes):
        gap = g["happened"] - g["stated"]
        if abs(gap) < MIN_GAP or g["days"] < 3:
            continue
        name = f"{g['type']}/{g['source']}"
        ctl = "unknown" if g["any_stock"] is None else f"{g['any_stock']:.0%}"
        out.append(Finding(
            subject=name, session=days[-1],
            headline=f"Stated big-move chance for {name} was {g['stated']:.0%}; on large stocks it happened in {g['happened']:.0%} of {g['n']:,} stock-days",
            cause=[f"Over {g['days']} days. Any of the same large stocks (over $50M traded a day) on those days moved that much in {ctl} of cases.",
                   "Only those stocks are checked here; the chance is fitted on all stocks with events, smaller ones included.",
                   "A big move: the next session at least twice the stock's mean absolute move of the 20 before."],
            numbers={**g, "gap": round(gap, 4)},
            checks=[Check(5, "whether the gap is still there on the newer days", {"kind": "gap"})]))
    return sorted(out, key=lambda f: -abs(f.numbers["gap"]))


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    newer = [r for r in rows_of(inputs, "chances") if str(r["day"])[:10] > finding.session.isoformat()]
    got = {f"{g['type']}/{g['source']}": g for g in ap.chance_gaps(newer, inputs.closes, min_n=100)}.get(finding.subject)
    if got is None:
        return None
    gap = got["happened"] - got["stated"]
    held = abs(gap) >= STILL_GAP and (gap > 0) == (float(finding.numbers.get("gap", 0)) > 0)
    return Verdict(held, f"on newer days stated {got['stated']:.0%}, happened {got['happened']:.0%} ({got['n']:,} stock-days)")


PATTERN = Pattern(
    id="anom_stated_chance", version=2, title="Stated Move Chance Off", claim="operational", daily_cap=6, detect=detect, judge=judge,
    queries=(Query("chances", CHANCE_SQL, 12),), needs_closes=True, every_minutes=1440)
