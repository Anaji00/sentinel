"""Does a subject's set of unusual readings say how much its stock moves next, beyond how much it just moved? (13 December 2026)

Pure. A ridge regression on the readings, tested week by week on days it was not fitted on, against the same regression given
only the previous session's move. It trades nothing and sets no alert.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Mapping, Sequence

import numpy as np

from shared.utils import subject_grading as grading
from shared.utils.alert_move_model import MIN_TRAIN, PURGE_DAYS, _spearman, report
from shared.utils.paper_ledger import entry_session
from shared.utils.subject_readings import GROUPS

FEATURES = tuple(sorted(set(GROUPS.values())))
RIDGE = 10.0


@dataclass(frozen=True)
class Row:
    day: date
    prior: float                      # log move ratio of the session before
    readings: tuple                   # surprise per group, in FEATURES order
    target: float                     # log move ratio of the next session


def rows_from(readings: Sequence[Mapping[str, Any]], bars: Mapping[str, grading.Series], spy: grading.Spy) -> List[Row]:
    """One row per stock and target session. The readings of day D are known at D's end, so the target is the next session
    after D; days that share that session (a weekend) are one row."""
    by_key: Dict[tuple, Dict[str, float]] = {}
    for r in readings:
        group = GROUPS.get(r["kind"])
        if group:
            ticker = str(r["subject"]).split(":", 1)[1]
            series = bars.get(ticker)
            if not series:
                continue
            known = datetime.combine(r["day"] + timedelta(days=1), time(0), tzinfo=timezone.utc)
            entry = entry_session(series[0], known)
            if entry is None:
                continue
            found = by_key.setdefault((series[0][entry], ticker), {})
            found[group] = max(found.get(group, 0.0), min(float(r["surprise"] or 0.0), 6.0))
    out = []
    for (day, ticker), found in by_key.items():
        series = bars[ticker]
        known = datetime.combine(day, time(0), tzinfo=timezone.utc)
        prior, target = grading.prior_ratio(series, spy, known), grading.outcome(series, spy, known, 1)
        if prior is None or target is None:
            continue
        out.append(Row(day, math.log(prior + 0.05), tuple(found.get(g, 0.0) for g in FEATURES), math.log(target + 0.05)))
    return sorted(out, key=lambda r: r.day)


def _predict(train: Sequence[Row], test: Sequence[Row], with_readings: bool) -> np.ndarray:
    def matrix(rows: Sequence[Row]) -> np.ndarray:
        return np.array([[1.0, r.prior, *(r.readings if with_readings else ())] for r in rows], dtype=float)

    x, y = matrix(train), np.array([r.target for r in train])
    penalty = np.eye(x.shape[1]) * RIDGE
    penalty[0, 0] = 0.0
    return matrix(test) @ np.linalg.solve(x.T @ x + penalty, x.T @ y)


def walk_forward(rows: Sequence[Row]) -> Dict[str, Any]:
    if len(rows) < MIN_TRAIN:
        return {"rows": len(rows), "weeks": 0, "validated": False, "reason": "too few rows"}
    start = rows[0].day
    weeks: Dict[int, List[Row]] = {}
    for r in rows:
        weeks.setdefault((r.day - start).days // 7, []).append(r)
    model, base = [], []
    for w in sorted(weeks):
        test = weeks[w]
        cut = start + timedelta(days=7 * w - PURGE_DAYS)
        train = [r for r in rows if r.day < cut]
        if len(train) < MIN_TRAIN or len(test) < 20:
            continue
        y = np.array([r.target for r in test])
        ic, base_ic = _spearman(_predict(train, test, True), y), _spearman(_predict(train, test, False), y)
        if ic is not None and base_ic is not None:
            model.append(ic - base_ic)              # judged on what the readings add
            base.append(0.0)
    out = report(model, base, len(rows))
    out["rows"] = out.pop("alerts")
    return out


__all__ = ["FEATURES", "Row", "rows_from", "walk_forward"]
