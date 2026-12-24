"""The figure check for jobs that ask a model directly and send no telemetry (shared/utils/figure_check.py; table model_job_checks, 24 December 2026).
Counted and stored; no answer waits for it or is changed by it, and a failed write is counted."""
from __future__ import annotations

import asyncio
import logging
from typing import Any

from shared.utils.figure_check import check_answer
from shared.utils.ollama import last_answered_by
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("agents.figure_log")

_INSERT_SQL = """
    INSERT INTO model_job_checks (job, task_id, answered_by, figures_checked, figures_unsupported, figure_inputs, answer)
    VALUES ($1, $2, $3, $4, $5::text[], $6, $7::jsonb)
"""


async def record_figures(db: Any, job: str, answer: Any, given: str, task_id: str) -> None:
    try:
        payload = answer.model_dump(mode="json")
        got = await asyncio.to_thread(check_answer, payload, given, f"{job}:{task_id}")
        # The answer is kept only where its input is, for the hand check: the job stores its own result elsewhere.
        await db.execute(_INSERT_SQL, job, str(task_id)[:200], last_answered_by.get(), got.checked, got.unsupported, got.inputs,
                         payload if got.inputs is not None else None)
    except Exception as exc:
        swallowed("agents.figure_log.write", exc, logger, detail=job)


__all__ = ["record_figures"]
