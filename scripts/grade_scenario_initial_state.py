"""P6 Phase 1, read-only (reports/P6 scenario probabilities design - 21 Nov.md): grades the generator's initial probabilities and confidence against how scenarios resolved.

Refuses to grade until 200 resolved scenarios carry `initial_state` (no early peek); until then it prints the count and the projected date. Outcome is `confirmed` against
`denied`, one row per scenario, intervals bootstrapped over days. Writes nothing.
    MSYS_NO_PATHCONV=1 docker exec -i -w /app sentinel-api_gateway python - < scripts/grade_scenario_initial_state.py
Add --force-peek to see numbers early; they are then not the registered result.

Void since 24 Dec 2026: the outcome was the tracker's keyword label, which is not an outcome (shared/utils/scenario_labels.py). It prints the reason and grades nothing.
Replaced by section `probabilities` of scripts/scenario_shadow_report.py.
"""
import asyncio
import json
import sys
from datetime import datetime, timezone

sys.path.insert(0, "/app")
from shared.db import get_timescale  # noqa: E402
from shared.utils import scenario_grading as sg  # noqa: E402
from shared.utils import scenario_labels  # noqa: E402
from shared.utils.producer_grades import rule_family  # noqa: E402

HISTORICAL_RESOLVED_SHARE = 0.85
_ROWS = """
    SELECT s.scenario_id, s.created_at, s.status, s.initial_state, s.hypotheses, c.rule_name
    FROM scenarios s LEFT JOIN correlations c ON c.correlation_id::text = (s.initial_state->>'correlation_id')
    WHERE s.initial_state IS NOT NULL
"""


def _ts(v):
    """created_at comes back as text on some database paths."""
    return v if isinstance(v, datetime) else datetime.fromisoformat(str(v).replace("Z", "+00:00"))


def _as_json(v):
    return json.loads(v) if isinstance(v, str) else v


async def main(peek: bool) -> None:
    if not scenario_labels.teach():
        print(f"not graded: the registered outcome is void ({scenario_labels.WHY})")
        return
    db = await get_timescale()
    rows = await db.query(_ROWS) or []
    resolved = [r for r in rows if r["status"] in ("confirmed", "denied")]
    now = datetime.now(timezone.utc)
    first = min((_ts(r["created_at"]) for r in rows), default=None)
    span_days = max(1.0, (now - first).total_seconds() / 86400.0) if first else 1.0
    share = (len(resolved) / len(rows)) if rows else 0.0
    print(f"scenarios with initial_state {len(rows)}, resolved {len(resolved)} of the {sg.MIN_RESOLVED} needed; creation {len(rows) / span_days:.1f} a day, resolved share {share:.0%}")
    # The observed share is low while the scenarios are young, so the projection uses the 90-day share (1,650 of 1,932 resolved, 85%); resolution lag is not included.
    print("projected date for 200 resolved (earliest, before resolution lag):", sg.projected_date(len(resolved), len(rows) / span_days, HISTORICAL_RESOLVED_SHARE, now.date()))
    if len(resolved) < sg.MIN_RESOLVED and not peek:
        print(f"not graded: fewer than {sg.MIN_RESOLVED} resolved scenarios carry initial_state")
        return
    data, orderings = [], []
    for r in resolved:
        st = _as_json(r["initial_state"]) or {}
        probs = [p for p in (st.get("probabilities") or []) if p is not None]
        data.append({"day": _ts(r["created_at"]).date().isoformat(), "family": rule_family(str(r["rule_name"] or "")), "confirmed": r["status"] == "confirmed",
                     "confidence": st.get("confidence_overall"), "lead": max(probs) if probs else None})
        hyp = _as_json(r["hypotheses"]) or []
        orderings.append({"initial": st.get("probabilities") or [], "final": [h.get("probability") if isinstance(h, dict) else None for h in hyp]})
    g = sg.grade(data)
    print(json.dumps({"registered": len(resolved) >= sg.MIN_RESOLVED, "grades": g, "decision": sg.decision(g), "M3_ordering": sg.ordering_agreement(orderings)}, default=str, indent=1))


asyncio.run(main("--force-peek" in sys.argv))
