"""Grades each agent call over 1, 3, 5, 10 and 20 sessions, and builds the daily reports that read the graded calls and the figure checks
(shared/utils/call_horizons.py, call_confidence.py, figure_check.py). Report only: no gate, alert, prompt or trade reads any of it.

`grade_horizons_pending` runs in the grader's daily pass after the after-call grade, which needs the same beta. It is idempotent, works in even batches, and
gives up a horizon after MAX_ATTEMPTS passes that find no close. The reports are written into the daily grades blob by services/agents/grades_v2_job.py.
"""
from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Set, Tuple

from shared.utils import early_stop, fuller_card
from shared.utils.agent_clusters import signed_excess
from shared.utils.call_confidence import ConfidenceCall, confidence_report
from shared.utils.call_horizons import HORIZONS, HorizonCall, held_back, horizon_rows, released, usual_move
from shared.utils.excess_return import after_call_window, beta_excess
from shared.utils.grade_rule import MAX_ATTEMPTS
from shared.utils.preregistered_reads import AGENT_CALLS_SINCE, AGENT_FIRST_LOOK, AGENT_HORIZON_H
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.stock_agent_reads import against_rule, cited_rows

logger = logging.getLogger("agents.call_horizons")

BATCH, MAX_BATCHES = 2000, 40
HISTORY_DAYS = 100              # calendar days that hold the sessions a usual move is measured on
REPORT_DAYS = 365

# `before`: a call made on an earlier day than this has all its closes for that horizon. A call of the late-December sample waits for its agent to be read ($4 all, $7 these).
_PENDING_SQL = """
    WITH reach AS (
        SELECT h.held, (SELECT s.day FROM daily_bars s WHERE s.ticker = 'SPY' ORDER BY s.day DESC OFFSET h.held LIMIT 1) AS before
        FROM unnest($2::int[]) AS h(held)
    )
    SELECT p.id, upper(p.ticker) AS ticker, p.occurred_at, p.beta_126d, r.held, coalesce(g.attempts, 0) AS attempts
    FROM agent_predictions p
    JOIN reach r ON (p.occurred_at AT TIME ZONE 'America/New_York')::date < r.before
    LEFT JOIN agent_call_horizons g ON g.call_id = p.id AND g.held = r.held
    WHERE (g.call_id IS NULL OR (g.excess_beta IS NULL AND g.attempts < $1))
      AND p.ticker IS NOT NULL AND p.direction IN ('up', 'down') AND p.beta_126d IS NOT NULL AND coalesce(p.horizon_hours, 0) > 0
      AND ($4::boolean OR p.agent_name = ANY($7::text[]) OR p.occurred_at < $5::timestamptz OR p.horizon_hours <> $6)
    ORDER BY p.occurred_at, p.id, r.held LIMIT $3
"""
_BARS_SQL = """
    SELECT ticker, day, close FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day >= $2::date AND day <= $3::date AND close > 0 ORDER BY ticker, day
"""
_SET_SQL = """
    INSERT INTO agent_call_horizons (call_id, held, entry_day, exit_day, excess_beta, usual_move, attempts)
    VALUES ($1, $2, $3, $4, $5, $6, 1)
    ON CONFLICT (call_id, held) DO UPDATE SET entry_day = EXCLUDED.entry_day, exit_day = EXCLUDED.exit_day, excess_beta = EXCLUDED.excess_beta,
        usual_move = EXCLUDED.usual_move, attempts = agent_call_horizons.attempts + 1, graded_at = NOW()
"""
_HORIZONS_SQL = """
    SELECT p.agent_name, p.occurred_at, p.direction, p.horizon_hours, g.entry_day, g.held, g.excess_beta, g.usual_move
    FROM agent_call_horizons g JOIN agent_predictions p ON p.id = g.call_id
    WHERE g.excess_beta IS NOT NULL AND p.agent_name IS NOT NULL AND p.occurred_at > NOW() - make_interval(days => $1)
"""
_CONFIDENCE_SQL = """
    SELECT agent_name, occurred_at, direction, horizon_hours, source_type, after_call_entry, after_call_exit, after_call_beta, confidence
    FROM agent_predictions
    WHERE after_call_beta IS NOT NULL AND agent_name IS NOT NULL AND direction IN ('up', 'down') AND occurred_at > NOW() - make_interval(days => $1)
"""
_FIGURES_SQL = """
    WITH checks AS (
        SELECT agent_name, occurred_at, figures_checked, figures_unsupported FROM agent_telemetry WHERE figures_checked IS NOT NULL
        UNION ALL SELECT job, occurred_at, figures_checked, figures_unsupported FROM model_job_checks
    )
    SELECT agent_name, count(*) AS answers, count(*) FILTER (WHERE figures_checked > 0) AS with_figures, sum(figures_checked) AS figures,
           sum(cardinality(figures_unsupported)) AS unsupported, count(*) FILTER (WHERE cardinality(figures_unsupported) > 0) AS answers_flagged
    FROM checks WHERE occurred_at > NOW() - INTERVAL '30 days' GROUP BY agent_name ORDER BY agent_name
"""

_CITED_SQL = """
    SELECT agent_name, occurred_at, direction, horizon_hours, after_call_entry, after_call_beta, evidence_cited FROM agent_predictions
    WHERE evidence_cited IS NOT NULL AND after_call_beta IS NOT NULL AND direction IN ('up', 'down') AND occurred_at > NOW() - make_interval(days => $1)
"""
# The model's calls made where the rules disagree, and the baseline rule's call on the same stock and entry session.
_AGAINST_RULE_SQL = """
    SELECT m.occurred_at, m.horizon_hours, m.after_call_entry, m.direction, m.after_call_beta FROM agent_predictions m
    WHERE m.agent_name = 'stock_correlation_agent.disagree' AND m.direction IN ('up', 'down') AND m.after_call_beta IS NOT NULL AND m.occurred_at >= $1
      AND EXISTS (SELECT 1 FROM agent_predictions b WHERE b.agent_name = 'stock_correlation_agent.baseline' AND upper(b.ticker) = upper(m.ticker)
                  AND b.after_call_entry = m.after_call_entry AND b.direction IN ('up', 'down') AND b.direction <> m.direction)
      AND NOT EXISTS (SELECT 1 FROM agent_predictions b WHERE b.agent_name = 'stock_correlation_agent.baseline' AND upper(b.ticker) = upper(m.ticker)
                      AND b.after_call_entry = m.after_call_entry AND b.direction = m.direction)
"""
_FULLER_SQL = """
    SELECT made_at, ticker, arm, live_direction, live_answered_by, direction, answered_by, cited FROM agent_fuller_answers
    WHERE made_at > NOW() - make_interval(days => $1) ORDER BY made_at
"""
_FULLER_BARS_SQL = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0 ORDER BY ticker, day"


def _day(value: Any) -> date:
    return value if isinstance(value, date) and not isinstance(value, datetime) else date.fromisoformat(str(value)[:10])


def _at(value: Any) -> datetime:
    at = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


async def grade_horizons_pending(db: Any, limit: int = BATCH, max_batches: int = MAX_BATCHES) -> Dict[str, int]:
    """Counts: selected, graded, no_bars (attempt counted), given_up, late, failed."""
    out = {"selected": 0, "graded": 0, "no_bars": 0, "given_up": 0, "late": 0, "failed": 0}
    every, read = released(""), [a for a in AGENT_FIRST_LOOK if released(a)]
    tried: Set[Tuple[Any, int]] = set()
    for _ in range(max_batches):
        waiting = len(tried) - out["graded"]            # only these can be selected again in this pass
        rows = [r for r in await db.query(_PENDING_SQL, MAX_ATTEMPTS, list(HORIZONS), limit + waiting, every, AGENT_CALLS_SINCE,
                                          AGENT_HORIZON_H, read) or [] if (r["id"], r["held"]) not in tried]
        if not rows:
            break
        tried.update((r["id"], r["held"]) for r in rows)
        out["selected"] += len(rows)
        await _grade(db, rows, out)
    return out


async def _grade(db: Any, rows: List[Dict[str, Any]], out: Dict[str, int]) -> None:
    made = {r["id"]: _at(r["occurred_at"]) for r in rows}
    first = min(made.values()).date() - timedelta(days=HISTORY_DAYS)
    last = max(made.values()).date() + timedelta(days=2 * max(HORIZONS) + 10)
    closes: Dict[str, Dict[date, float]] = defaultdict(dict)
    tickers = sorted({str(r["ticker"]) for r in rows} | {"SPY"})
    for i in range(0, len(tickers), 200):
        for b in await db.query(_BARS_SQL, tickers[i:i + 200], first, last) or []:
            closes[str(b["ticker"]).upper()][_day(b["day"])] = float(b["close"])
    spy = closes["SPY"]
    sessions = sorted(spy)
    usual: Dict[Any, Any] = {}
    for r in rows:
        call, held = r["id"], int(r["held"])
        try:
            window = after_call_window(made[call], sessions, held)
            if window is None:
                out["late"] += 1
                continue
            (entry, exit_), own, beta = window, closes.get(str(r["ticker"]), {}), float(r["beta_126d"])
            if entry not in own or exit_ not in own:
                await db.execute(_SET_SQL, call, held, entry, exit_, None, None)
                out["no_bars"] += 1
                if int(r["attempts"]) + 1 >= MAX_ATTEMPTS:
                    out["given_up"] += 1
                    dropped("agents.call_horizons.unpriceable", "a call's stock has no close on its entry or exit day; that horizon is given up", logger,
                            detail=f"{r['ticker']} {entry} to {exit_}")
                continue
            if call not in usual:
                usual[call] = usual_move(own, spy, beta, entry)
            excess = beta_excess(own[exit_] / own[entry] - 1.0, spy[exit_] / spy[entry] - 1.0, beta)
            await db.execute(_SET_SQL, call, held, entry, exit_, excess, usual[call])
            out["graded"] += 1
        except Exception as e:
            swallowed("agents.call_horizons.row", e, logger)
            out["failed"] += 1
            try:
                await db.execute(_SET_SQL, call, held, None, None, None, None)
            except Exception as e2:
                swallowed("agents.call_horizons.attempt", e2, logger)


async def _horizon_calls(db: Any) -> List[HorizonCall]:
    return [HorizonCall(str(r["agent_name"]), _at(r["occurred_at"]), str(r["direction"]), _day(r["entry_day"]), int(r["held"]), float(r["excess_beta"]),
                         None if r["usual_move"] is None else float(r["usual_move"]))
            for r in await db.query(_HORIZONS_SQL, REPORT_DAYS) or [] if not held_back(_at(r["occurred_at"]), r["horizon_hours"], str(r["agent_name"]))]


async def horizon_report(db: Any) -> List[Dict[str, Any]]:
    return await asyncio.to_thread(horizon_rows, await _horizon_calls(db))


async def early_stop_report(db: Any) -> List[Dict[str, Any]]:
    return await asyncio.to_thread(early_stop.rows, await _horizon_calls(db))


async def cited_report(db: Any) -> List[Dict[str, Any]]:
    calls = []
    for r in await db.query(_CITED_SQL, REPORT_DAYS) or []:
        signed = signed_excess(r["direction"], float(r["after_call_beta"]))
        if signed is not None and not held_back(_at(r["occurred_at"]), r["horizon_hours"], str(r["agent_name"])):
            calls.append((str(r["agent_name"]), _day(r["after_call_entry"]), signed, list(r["evidence_cited"])))
    return cited_rows(calls)


async def against_rule_report(db: Any) -> Dict[str, Any]:
    rows = []
    for r in await db.query(_AGAINST_RULE_SQL, early_stop.FROM) or []:
        signed = signed_excess(r["direction"], float(r["after_call_beta"]))
        if signed is not None and not held_back(_at(r["occurred_at"]), r["horizon_hours"], "stock_correlation_agent.disagree"):
            rows.append((_day(r["after_call_entry"]), signed))
    return against_rule(rows)


async def fuller_report(db: Any) -> Dict[str, Any]:
    answers = [fuller_card.ShadowAnswer(_at(r["made_at"]), str(r["ticker"]), str(r["arm"]), str(r["live_direction"]), str(r["direction"]),
                                        any(k in fuller_card.ADDED_KINDS for k in r["cited"] or []), r["answered_by"] == r["live_answered_by"])
               for r in await db.query(_FULLER_SQL, REPORT_DAYS) or []]
    closes: Dict[str, Dict[date, float]] = defaultdict(dict)
    if answers:
        first = min(a.at for a in answers).date() - timedelta(days=5)
        for b in await db.query(_FULLER_BARS_SQL, sorted({a.ticker for a in answers} | {"SPY"}), first) or []:
            closes[str(b["ticker"])][_day(b["day"])] = float(b["close"])
    return await asyncio.to_thread(fuller_card.report, answers, closes, sorted(closes["SPY"]))


async def confidence_shadow(db: Any) -> Dict[str, Any]:
    calls = [ConfidenceCall(str(r["agent_name"]), _at(r["occurred_at"]), str(r["direction"]), int(r["horizon_hours"] or 0), str(r["source_type"] or "none"),
                            _day(r["after_call_entry"]), _day(r["after_call_exit"]), float(r["after_call_beta"]),
                            None if r["confidence"] is None else float(r["confidence"]))
             for r in await db.query(_CONFIDENCE_SQL, REPORT_DAYS) or [] if not held_back(_at(r["occurred_at"]), r["horizon_hours"], str(r["agent_name"]))]
    return await asyncio.to_thread(confidence_report, calls)


async def figure_report(db: Any) -> List[Dict[str, Any]]:
    out = []
    for r in await db.query(_FIGURES_SQL) or []:
        answers = int(r["answers"])
        out.append({"agent": r["agent_name"], "answers": answers, "with_figures": int(r["with_figures"]), "figures": int(r["figures"] or 0),
                    "unsupported": int(r["unsupported"] or 0), "answers_flagged": int(r["answers_flagged"]),
                    "unsupported_per_100_answers": round(100.0 * int(r["unsupported"] or 0) / answers, 1)})
    return out


async def reports(db: Any) -> Dict[str, Any]:
    """The reports; one that fails is counted and left out, and the others stand."""
    out: Dict[str, Any] = {"note": "Shadow records, registered 24 December 2026. Nothing acts on them."}
    if not released(""):
        out["held_back"] = "24-hour calls made since 26 November are left out until their agent's late-December read is done."
    for name, build in (("horizons", horizon_report), ("confidence", confidence_shadow), ("figures", figure_report),
                        ("early_stop", early_stop_report), ("against_rule", against_rule_report), ("cited_evidence", cited_report),
                        ("fuller_card", fuller_report)):
        try:
            out[name] = await build(db)
        except Exception as exc:
            swallowed("agents.call_horizons.report", exc, logger, detail=name)
    return out


__all__ = ["against_rule_report", "cited_report", "confidence_shadow", "early_stop_report", "figure_report", "fuller_report", "grade_horizons_pending", "horizon_report", "reports"]
