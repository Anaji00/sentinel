"""Senior review, low items built 27 Nov 2026: S4 (a failed anomaly calibration is counted), S5 (a host asleep through the refit hour no
longer loses the day, and a refit that stays due is not repeated), G7 (the open-prediction count counts open predictions), and the
plain wording when no factor report can be read."""
from __future__ import annotations

import asyncio
import json
import pathlib
from datetime import datetime, timedelta, timezone

from services.agents import news_model_refit as nmr
from services.api_gateway.routes.agents import count_open_predictions
from shared.utils import auto_trade as at

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_s4_a_failed_anomaly_calibration_is_counted():
    src = (ROOT / "services/agents/grader.py").read_text(encoding="utf-8")
    block = src[src.index("models = await self.anomaly_calibration()"):src.index("async def _bars(")]
    assert 'swallowed("agents.grader.anomaly_calibration", exc, logger)' in block
    assert "type(exc).__name__" in block
    from services.agents import grader
    assert callable(grader.swallowed)


def _refit(due=True, fails=False):
    job = nmr.NewsModelRefit.__new__(nmr.NewsModelRefit)
    runs = []

    async def _due():
        return due

    async def run_once():
        runs.append(True)
        if fails:
            raise RuntimeError("out of memory")

    job._due, job.run_once = _due, run_once
    return job, runs


def _at(day: int, hour: int) -> datetime:
    return datetime(2026, 11, day, hour, 5, tzinfo=timezone.utc)


def test_s5_waking_after_the_hour_still_runs_once():
    job, runs = _refit()
    assert asyncio.run(job._attempt(_at(27, 13))) is False
    assert asyncio.run(job._attempt(_at(27, 19))) is True            # asleep through 14:00
    for hour in (20, 21, 23):
        assert asyncio.run(job._attempt(_at(27, hour))) is False     # still due (it did not publish), not repeated
    assert len(runs) == 1
    assert asyncio.run(job._attempt(_at(28, 14))) is True


def test_s5_a_failed_refit_is_not_retried_the_same_day_and_not_due_means_no_run():
    job, runs = _refit(fails=True)
    try:
        asyncio.run(job._attempt(_at(27, 14)))
    except RuntimeError:
        pass
    assert asyncio.run(job._attempt(_at(27, 15))) is False
    assert len(runs) == 1
    idle, none = _refit(due=False)
    assert asyncio.run(idle._attempt(_at(27, 14))) is False and not none


class _Raw:
    def __init__(self, values: dict, sets: tuple = ()):
        self.values, self.sets = values, sets

    async def scan(self, cursor=0, match=None, count=None):
        return 0, [*self.values, *self.sets]

    async def mget(self, keys):
        return [self.values.get(k) for k in keys]       # Redis answers None for a key that holds a set


def test_g7_only_open_predictions_are_counted():
    now = datetime(2026, 11, 27, 12, 0, tzinfo=timezone.utc)

    def pred(age_h, horizon=24, **extra):
        return json.dumps({"created_at": (now - timedelta(hours=age_h)).isoformat(), "time_horizon_hours": horizon, **extra})

    raw = _Raw({
        "sentinel:predictions:a:open1": pred(1),
        "sentinel:predictions:a:open72": pred(48, 72).encode(),
        "sentinel:predictions:a:overdue": pred(30),
        "sentinel:predictions:a:judged": pred(1, verified=True),
        "sentinel:predictions:a:junk": "1",
        "sentinel:predictions:claim:a:AAPL:up": "1",
        "sentinel:predictions:claim:a.baseline:AAPL:up": "1",
    }, sets=("sentinel:predictions:by_ticker:AAPL",))
    assert asyncio.run(count_open_predictions(raw, now)) == 2


def test_an_unreadable_score_date_names_the_missing_report_and_still_halts():
    why = at.scores_too_old(None)
    assert why and "no factor report" in why
    assert at.scores_too_old(0) is None and at.scores_too_old(at.MAX_SESSIONS_BEHIND)
