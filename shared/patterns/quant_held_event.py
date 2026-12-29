"""A filing or insider sale on a name the practice account holds, of a kind the reaction study measured on tradable names, with what that study
found beside it. It sets no flag and no weight (the risk-warning flag of the agent retool plan, T3, belongs to the agent side). The past figures
are the 7 November study's (G4, reports/Event backtest scope.md); the follow-up here judges only the size of what happened next."""
from __future__ import annotations

from typing import List, Optional
from zoneinfo import ZoneInfo

from shared.patterns.base import Check, Finding, Inputs, Pattern, Query, Verdict, rows_of
from shared.utils import pattern_followup as pf
from shared.utils import quant_patterns as qp
from shared.utils import signal_families as sf

NY = ZoneInfo("America/New_York")
REGISTRATION = "reports/Event backtest scope.md"
# family -> (words, independent units, aligned mean bps over 30 days, t, share of units that fell against peers)
STUDY = {
    "8k_delisting_notice": ("a delisting or listing-rule notice", 28, 449, 2.65, 0.79),
    "8k_dilution": ("an unregistered sale of shares", 51, 324, 3.00, 0.67),
    "insider_opportunistic_sell": ("an insider sale outside their usual pattern", 59, 91, 3.33, 0.71),
}
_HELD = """
    SELECT symbol FROM auto_trade_orders WHERE portfolio = 'b1_extremes' AND filled_qty > 0 AND status <> 'duplicate' AND day > CURRENT_DATE - 400
    GROUP BY symbol HAVING abs(sum(CASE WHEN side = 'buy' THEN filled_qty ELSE -filled_qty END)) > 0.001
"""
_FILLS_SQL = "SELECT symbol, side, filled_qty FROM auto_trade_orders WHERE portfolio = 'b1_extremes' AND filled_qty > 0 AND status <> 'duplicate' AND day > ($1::timestamptz)::date"
_EVENTS_SQL = f"""
    SELECT event_id::text AS event_id, type, source, headline, summary, tags, primary_entity_id, financial_data, occurred_at, created_at
    FROM events
    WHERE occurred_at > $1::timestamptz - INTERVAL '5 days' AND created_at > $1 AND type IN ('filing', 'insider_trade')
      AND primary_entity_id IN ({_HELD})
      AND (summary LIKE 'Material 8-K Event%' OR 'insider_opportunistic' = ANY(tags))
    ORDER BY created_at
"""


def detect(inputs: Inputs) -> List[Finding]:
    held = qp.held_positions(rows_of(inputs, "fills"))
    out: List[Finding] = []
    seen = set()
    for row in rows_of(inputs, "events"):
        ticker = row.get("primary_entity_id")
        if ticker not in held:
            continue
        for obs in sf.observations(dict(row)):
            if obs.family not in STUDY or obs.instrument != ticker:
                continue
            session = obs.known_at.astimezone(NY).date()
            if (ticker, session) in seen:
                continue
            seen.add((ticker, session))
            words, units, bps, t, fell = STUDY[obs.family]
            side = "long" if held[ticker] > 0 else "short"
            out.append(Finding(
                subject=ticker, session=session, stocks=(ticker,), evidence_ids=(str(row.get("event_id")),),
                headline=f"{ticker}, which the account is {side}, has {words}",
                cause=(str(row.get("summary") or row.get("headline") or "")[:200],
                       f"Past study (7 Nov, liquid and borrowable names, 30 days): {units} independent cases, {fell:.0%} fell against comparable "
                       f"names, mean {bps / 100:.1f}% (t {t:.1f}), before borrow fees. That history is {'against' if side == 'long' else 'with'} "
                       "this position. It is a past record, not a forecast for this one."),
                numbers={"family": obs.family, "position": side, "study_units": units, "study_mean_bps": bps, "study_t": t},
                checks=tuple(Check(n, "whether the stock moved against the S&P 500 by more than its own usual") for n in (5, 21)),
            ))
            break
    return out


def judge(check: Check, finding: Finding, inputs: Inputs) -> Optional[Verdict]:
    got = pf.size_after(finding.subject, finding.session, check.sessions, inputs.closes)
    return None if got is None else Verdict(got["larger"], f"moved {got['ratio']:.2f}x its own usual over {check.sessions} sessions")


PATTERN = Pattern(id="quant_held_event", version=1, title="Studied event on a held name", claim="direction", registration=REGISTRATION,
                  daily_cap=10, detect=detect, judge=judge, queries=(Query("events", _EVENTS_SQL, 3), Query("fills", _FILLS_SQL, 400)),
                  needs_closes=True, every_minutes=60)
