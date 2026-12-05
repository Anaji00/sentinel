"""Grades the forward record of F5 (`book_shadow_ledger`, kind `fair_combined`) by the rules fixed on 30 Nov 2026 before any forward row
(reports/Phase 4 fair repeat pre-registration - 30 Nov.md). Read-only. Under 60 scored sessions it computes no return at all and says only how
many sessions it has; from 60 it describes the first 60; from 126 it gives the one registered reading on the first 126.

Rules as registered: each row's weights earn the next session's close-to-close returns; both books pay 10 bps on every change in recorded weights
and the same short fee; a day with a missing row or price is left out of both books.
Details the registration left open, fixed on 4 Dec 2026 before any forward return was computed:
  session       a SPY session from the first row's day on; it is "scored" when it has a row, a later session exists, and every name with weight in
                either book has a close on both days. The 60 and 126 counts are of scored sessions.
  trade cost    charged on the change from the previous recorded row. The cost of a row whose day is left out is carried to the next scored day,
                so no recorded trade is ever free. The first row's entry is charged to neither book.
  short fee     b1_variants.SHORT_FEE_BPS per 21 sessions on the short side held, a twenty-first of it each scored day.
  turnover      the sum of absolute weight changes over the rows from the first scored session to the last one read.

Run (scripts/ is not mounted in the services; use a container of its own):
  docker run --rm --memory 768m --network sentinel-network --env-file .env -v <repo>/shared:/app/shared:ro -v <repo>/scripts:/app/scripts:ro \
      -w /app -e PYTHONPATH=/app sentinel-agents-heavy python scripts/grade_fair_combined.py
"""
import asyncio
import json
import math
import statistics
import sys
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.utils.b1_variants import SHORT_FEE_BPS  # noqa: E402

DESCRIBE_AT, JUDGE_AT = 60, 126
COST = 10.0 / 1e4
FEE_PER_SESSION = SHORT_FEE_BPS / 1e4 / 21.0
TURNOVER_CUT = 0.30
DRAWDOWN_SLACK = 0.01
SIDE_MIN, SIDE_MAX = 0.45, 0.55
BOOKS = ("F5", "B1")
Closes = Mapping[str, Mapping[date, float]]


def _change(a: Mapping[str, float], b: Mapping[str, float]) -> float:
    return sum(abs(b.get(n, 0.0) - a.get(n, 0.0)) for n in set(a) | set(b))


def scored_days(rows: Mapping[date, Mapping[str, Any]], sessions: Sequence[date], closes: Closes) -> Tuple[List[Dict[str, Any]], int]:
    """One entry per scored session, in order, and how many completed sessions since the first row were left out. Computes no return."""
    if not rows:
        return [], 0
    days = [d for d in sorted(sessions) if d >= min(rows)]
    out: List[Dict[str, Any]] = []
    left_out = 0
    carried = {k: 0.0 for k in BOOKS}
    previous: Optional[Mapping[str, Mapping[str, float]]] = None
    for day, following in zip(days, days[1:]):
        row = rows.get(day)
        if row is None:
            left_out += 1
            continue
        weights = row["weights"]
        if previous is not None:
            for k in BOOKS:
                carried[k] += _change(previous[k], weights[k])
        previous = weights
        names = {n for k in BOOKS for n, w in weights[k].items() if w}
        if any(day not in closes.get(n, {}) or following not in closes.get(n, {}) for n in names):
            left_out += 1
            continue
        out.append({"day": day, "next": following, "weights": weights, "held": row.get("held") or {}, "traded": dict(carried)})
        carried = {k: 0.0 for k in BOOKS}
    return out, left_out


def _describe(days: Sequence[Mapping[str, Any]], closes: Closes) -> Dict[str, Dict[str, float]]:
    out: Dict[str, Dict[str, float]] = {}
    for k in BOOKS:
        level = peak = 1.0
        worst = 0.0
        rets: List[float] = []
        for d in days:
            w = d["weights"][k]
            gross = sum(x * (closes[n][d["next"]] / closes[n][d["day"]] - 1.0) for n, x in w.items() if x)
            short = -sum(x for x in w.values() if x < 0)
            r = gross - COST * d["traded"][k] - FEE_PER_SESSION * short
            rets.append(r)
            level *= 1.0 + r
            peak = max(peak, level)
            worst = min(worst, level / peak - 1.0)
        out[k] = {"net_return": level - 1.0, "annual_volatility": statistics.pstdev(rets) * math.sqrt(252), "max_drawdown": worst,
                  "turnover": sum(d["traded"][k] for d in days)}
    return out


def grade(rows: Mapping[date, Mapping[str, Any]], sessions: Sequence[date], closes: Closes) -> Dict[str, Any]:
    days, left_out = scored_days(rows, sessions, closes)
    out: Dict[str, Any] = {"rows": len(rows), "scored_sessions": len(days), "left_out": left_out, "describe_at": DESCRIBE_AT, "judge_at": JUDGE_AT}
    if len(days) < DESCRIBE_AT:
        return {**out, "status": "too early: no return is computed"}
    if len(days) < JUDGE_AT:
        return {**out, "status": "description only", "first_60": _describe(days[:DESCRIBE_AT], closes)}
    window = days[:JUDGE_AT]
    got = _describe(window, closes)
    sides = [s for d in window for s in (d["held"].get("F5", {}).get("long"), d["held"].get("F5", {}).get("short"))]
    f5, b1 = got["F5"], got["B1"]
    bars = {"turnover_at_least_30pct_lower": b1["turnover"] > 0 and f5["turnover"] <= (1.0 - TURNOVER_CUT) * b1["turnover"],
            "net_return_not_lower": f5["net_return"] >= b1["net_return"],
            "largest_fall_within_1_point": f5["max_drawdown"] >= b1["max_drawdown"] - DRAWDOWN_SLACK,
            "sides_within_bounds_every_row": all(s is not None and SIDE_MIN <= s <= SIDE_MAX for s in sides)}
    return {**out, "status": "registered reading", "window_end": window[-1]["next"].isoformat(), "books": got, "bars": bars,
            "supports_promotion_discussion": all(bars.values())}


async def main() -> None:
    from shared.db import get_timescale

    db = await get_timescale()
    rows: Dict[date, Mapping[str, Any]] = {}
    for r in await db.query("SELECT day, payload FROM book_shadow_ledger WHERE kind = 'fair_combined' ORDER BY day") or []:
        p = r["payload"]
        rows[r["day"]] = json.loads(p) if isinstance(p, (str, bytes)) else p
    if not rows:
        print(json.dumps(grade({}, [], {})))
        return
    first = min(rows)
    sessions = [r["day"] for r in await db.query("SELECT day FROM daily_bars WHERE ticker = 'SPY' AND day >= $1::date ORDER BY day", first) or []]
    names = sorted({n for p in rows.values() for k in BOOKS for n in p["weights"][k]})
    closes: Dict[str, Dict[date, float]] = {}
    for k in range(0, len(names), 200):
        for r in await db.query("SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0",
                                names[k:k + 200], first) or []:
            closes.setdefault(r["ticker"], {})[r["day"]] = float(r["close"])
    print(json.dumps(grade(rows, sessions, closes), indent=1, default=str))


if __name__ == "__main__":
    asyncio.run(main())
