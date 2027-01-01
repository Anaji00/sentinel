import asyncio
import multiprocessing as mp
import os
import threading
import time

import pytest

from services.agents import signal_engine as se, signal_study_process as sp
from shared.utils import quiet_failures

CELLS = {("filing_8k", "1d"): {"family": "filing_8k", "horizon": "1d", "verdict": "proven", "t": 2.25, "odd": float("inf")}}


def _answers(out):
    out.send(({"episodes": 3, "pid": os.getpid()}, CELLS, None, {"study.test_site": 2}))
    out.close()


def _loses_the_database(out):
    out.send((None, None, (True, "ConnectionResetError: gone"), {}))
    out.close()


def _fails(out):
    out.send((None, None, (False, "ValueError: bad row"), {}))
    out.close()


def _is_killed(out):
    os._exit(137)


def _never_answers(out):
    time.sleep(60)


def test_cells_and_counts_come_back_from_another_process():
    before = quiet_failures.counts().get("study.test_site", 0)
    summary, cells = asyncio.run(sp.run_in_own_process(_answers))
    assert summary["episodes"] == 3 and summary["pid"] != os.getpid()
    assert cells == CELLS
    assert quiet_failures.counts()["study.test_site"] == before + 2


@pytest.mark.parametrize("target, error", [(_loses_the_database, sp.StudyConnectionLost), (_fails, sp.StudyFailed), (_is_killed, sp.StudyFailed)])
def test_failures_are_raised_and_only_a_lost_connection_is_retried_soon(target, error):
    with pytest.raises(error) as caught:
        asyncio.run(sp.run_in_own_process(target))
    assert sp.is_connection_error(caught.value) is (error is sp.StudyConnectionLost)


def test_stopping_the_service_stops_the_study():
    async def run():
        task = asyncio.create_task(sp.run_in_own_process(_never_answers))
        await asyncio.sleep(1.5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    start = time.monotonic()
    asyncio.run(run())
    assert time.monotonic() - start < 20


def test_a_child_that_ends_is_noticed_while_a_copy_of_the_sending_end_is_open():
    # Windows keeps such a copy in the parent until the child collects it (1 Jan 2027: the read never ended there).
    ctx = mp.get_context("spawn")
    receiver, sender = ctx.Pipe(duplex=False)
    child = ctx.Process(target=_is_killed, args=(sender,), daemon=True)
    child.start()
    got = []
    reader = threading.Thread(target=lambda: got.append(sp._receive(receiver, child)), daemon=True)
    reader.start()
    reader.join(30)
    sender.close()                                            # open until here
    assert got == [None]


def test_the_real_child_runs_the_engine_and_reports_its_errors(monkeypatch):
    class Out:
        def send(self, x):
            self.got = x

        def close(self):
            pass

    async def study():
        quiet_failures.dropped("study.child_site", "x")
        return {"cells": 1}, CELLS

    out = Out()
    monkeypatch.setattr(sp, "_study", study)
    sp._child(out)
    assert out.got[:3] == ({"cells": 1}, CELLS, None) and out.got[3]["study.child_site"] >= 1

    async def timeout():
        raise asyncio.TimeoutError()

    monkeypatch.setattr(sp, "_study", timeout)
    sp._child(out)
    assert out.got[0] is None and out.got[2][0] is False      # a timeout means an overloaded host: no early retry


@pytest.mark.parametrize("inside", [False, True])
def test_the_loop_keeps_the_cells_either_way(monkeypatch, inside):
    monkeypatch.setenv("SIGNAL_STUDY_IN_SERVICE", "1" if inside else "")
    engine = se.SignalEngine(None, None)

    async def own():
        return {"where": "own"}, dict(CELLS)

    async def here():
        engine._cells = dict(CELLS)
        return {"where": "service"}

    naps = []

    async def nap(seconds):
        naps.append(seconds)
        if len(naps) == 2:
            raise asyncio.CancelledError

    monkeypatch.setattr(sp, "run_in_own_process", own if not inside else None)
    monkeypatch.setattr(engine, "run_study", here if inside else None)
    monkeypatch.setattr(se.asyncio, "sleep", nap)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(engine._study_loop())
    assert engine._cells == CELLS and naps == [30, se.STUDY_INTERVAL_SEC]
