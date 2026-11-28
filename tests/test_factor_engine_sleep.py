"""The factor engine's nightly wait follows the wall clock, so a host that sleeps does not make the next run late.

26 Nov 2026: the container clock advanced 13.6 h in 80.4 real hours. run() slept once for the whole stretch to 22:00 UTC, and asked
whether it was behind only at startup.
"""
import asyncio
from datetime import date, datetime, timedelta, timezone

from services.agents import factor_engine as fe
from shared.utils import wall_sleep as ws

START = datetime(2026, 11, 23, 2, 0, tzinfo=timezone.utc)
TARGET = datetime(2026, 11, 23, 22, 0, tzinfo=timezone.utc)


class Clock:
    """A wall clock that moves with every sleep. `suspend` maps a sleep's number (from 1) to the time the host was suspended during
    it, which the sleeper's timer does not see."""

    def __init__(self, start=START, suspend=None):
        self.t, self.suspend, self.sleeps = start, dict(suspend or {}), []

    def now(self):
        return self.t

    async def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.t += timedelta(seconds=seconds) + self.suspend.get(len(self.sleeps), timedelta(0))


def wait(clock, on_jump=None, target=TARGET):
    return asyncio.run(ws.sleep_until(target, clock.now, clock.sleep, on_jump))


def test_an_undisturbed_wait_ends_on_the_target():
    clock = Clock()
    assert wait(clock) is False
    assert clock.t == TARGET
    assert max(clock.sleeps) <= ws.STEP_SEC


def test_a_long_suspend_does_not_make_the_wake_late():
    clock = Clock(suspend={3: timedelta(hours=11, minutes=24)})
    assert wait(clock) is False
    assert TARGET <= clock.t < TARGET + timedelta(seconds=ws.STEP_SEC)


def test_a_suspend_across_the_target_ends_the_wait_at_once():
    clock = Clock(suspend={1: timedelta(hours=30)})
    assert wait(clock) is False
    assert len(clock.sleeps) == 1


def test_after_a_jump_the_check_decides_whether_to_stop_early():
    asked = []

    async def due():
        asked.append(True)
        return True

    clock = Clock(suspend={2: timedelta(hours=3)})
    assert wait(clock, due) is True
    assert len(asked) == 1 and clock.t < TARGET


def test_a_short_pause_is_not_a_jump():
    async def due():
        raise AssertionError("asked without a jump")

    clock = Clock(suspend={2: timedelta(seconds=ws.JUMP_SEC)})
    assert wait(clock, due) is False


class Db:
    def __init__(self, newest):
        self.newest, self.fail = newest, False

    async def query_one(self, sql, *params):
        if self.fail:
            raise RuntimeError("db down")
        return {"d": self.newest}


def engine(db, behind=True):
    eng = fe.FactorEngine.__new__(fe.FactorEngine)
    eng.db = db

    async def _behind():
        return behind

    eng._behind = _behind
    return eng


def test_one_extra_run_per_newest_session():
    db = Db(date(2026, 11, 24))
    eng = engine(db)
    assert asyncio.run(eng._catch_up_due()) is True
    assert asyncio.run(eng._catch_up_due()) is False
    db.newest = date(2026, 11, 25)
    assert asyncio.run(eng._catch_up_due()) is True


def test_no_extra_run_when_current_or_when_the_newest_session_cannot_be_read():
    db = Db(date(2026, 11, 25))
    assert asyncio.run(engine(db, behind=False)._catch_up_due()) is False
    db.fail = True
    assert asyncio.run(engine(db)._catch_up_due()) is False
    assert asyncio.run(engine(Db(None))._catch_up_due()) is False


class Stop(BaseException):
    """Ends run() from inside the test."""


def drive(fail_runs=False):
    """run() with every run still behind: how many runs happen before the first nightly wait."""
    eng = engine(Db(date(2026, 11, 25)))
    runs = []

    class Raw:
        async def exists(self, key):
            return 1

    eng.redis = Raw()

    async def run_once():
        runs.append(True)
        assert len(runs) < 5, "catch-up runs are not bounded"
        if fail_runs:
            raise RuntimeError("model timed out")
        return {}

    async def warn():
        return 3

    waits = []

    async def wait_for_next_run():
        waits.append(len(runs))
        if runs:
            raise Stop()

    eng.run_once, eng._warn_if_still_behind, eng._wait_for_next_run = run_once, warn, wait_for_next_run
    original = fe.FIRST_RUN_DELAY_SEC
    fe.FIRST_RUN_DELAY_SEC = 0
    try:
        asyncio.run(eng.run())
    except Stop:
        pass
    finally:
        fe.FIRST_RUN_DELAY_SEC = original
    return len(runs)


def test_a_run_still_behind_is_followed_by_exactly_one_more():
    # Behind at startup: the startup run, then one catch-up for the newest session, then the nightly wait.
    assert drive() == 2


def test_a_failed_run_is_not_retried_at_once():
    assert drive(fail_runs=True) == 1
