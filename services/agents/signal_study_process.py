"""
services/agents/signal_study_process.py

The six-hourly reaction study (signal_engine.run_study) in a process of its own.

The study builds hundreds of thousands of small objects and drops them again. Python cannot hand such space back while anything small still sits in the
same block, so agents-heavy kept about 1 GB for good after a job that runs a few minutes every six hours (31 Dec 2026). When a process ends, all of its
memory goes back. The study itself is the same code on the same rows; its cells come back to the live loop as they are.
"""

from __future__ import annotations

import asyncio
import logging
import multiprocessing as mp
import os
from multiprocessing.connection import wait
from typing import Any, Dict, Optional, Tuple

from shared.utils import quiet_failures
from shared.utils.retry_sleep import is_connection_error

logger = logging.getLogger("agent.signal_study")

Cells = Dict[Tuple[str, str], Dict[str, Any]]


class StudyFailed(RuntimeError):
    """The study raised, or its process ended without an answer."""


class StudyConnectionLost(ConnectionError):
    """The study lost the database, which a short retry can cure."""


def own_process() -> bool:
    """SIGNAL_STUDY_IN_SERVICE=1 runs it inside agents-heavy again, as before."""
    return os.getenv("SIGNAL_STUDY_IN_SERVICE", "").strip() != "1"


async def _study() -> Tuple[Dict[str, Any], Cells]:
    from services.agents.signal_engine import SignalEngine
    from shared.db import get_redis, get_timescale

    engine = SignalEngine(await get_timescale(), await get_redis())
    return await engine.run_study(), engine._cells


def _child(out: Any) -> None:
    """Sends (summary, cells, None, counts) or, after an error, (None, None, (lost the connection, text), counts)."""
    logging.basicConfig(level=logging.INFO)      # does nothing where the service's own logging is already set up
    try:
        summary, cells = asyncio.run(_study())
        answer = (summary, cells, None)
    except Exception as exc:
        logger.error("Reaction study raised in its own process: %s", exc, exc_info=True)
        answer = (None, None, (is_connection_error(exc), f"{type(exc).__name__}: {exc}"))
    out.send((*answer, quiet_failures.counts()))
    out.close()


def _receive(conn: Any, child: Any) -> Optional[Tuple[Any, ...]]:
    """The child's answer, or None once it has ended without one. It waits on the child too: on Windows this process keeps a copy of the sending
    end until the child has collected it, so a child that ends while starting would leave the pipe open and the read waiting for good."""
    try:
        if conn not in wait([conn, child.sentinel]) and not conn.poll():
            return None
        return conn.recv()
    except (EOFError, BrokenPipeError):               # it was killed, for example for memory
        return None


async def run_in_own_process(target: Any = _child) -> Tuple[Dict[str, Any], Cells]:
    ctx = mp.get_context("spawn")                     # never fork: this process has threads and open connections
    receiver, sender = ctx.Pipe(duplex=False)
    child = ctx.Process(target=target, args=(sender,), name="signal-study", daemon=True)
    try:
        await asyncio.to_thread(child.start)
        sender.close()
        got = await asyncio.to_thread(_receive, receiver, child)
        await asyncio.to_thread(child.join, 30)
    finally:
        if child.pid is not None and child.is_alive():
            child.terminate()
    receiver.close()
    if got is None:
        raise StudyFailed(f"its process ended without an answer (exit code {child.exitcode})")
    summary, cells, error, counts = got
    quiet_failures.add_counts(counts)
    if error is not None:
        lost, text = error
        raise (StudyConnectionLost if lost else StudyFailed)(text)
    return summary, cells
