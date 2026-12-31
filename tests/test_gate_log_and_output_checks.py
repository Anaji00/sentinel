"""The model gate's decisions are logged without changing them, and model answers are checked for out-of-scale numbers and repeats without rejecting any
(27 Nov 2026)."""
import asyncio
import inspect

from services.agents import gate_log as writer
from services.agents.base import SentinelAgent
from shared.utils import gate_log as gl
from shared.utils.llm_output_checks import MAX_PROBLEMS, output_problems


def test_a_row_names_the_correlation_trigger_and_rule():
    msg = {"correlation_id": "c1", "rule_id": "r9", "trigger_event_id": "e7", "primary_entity": {"id": "nvda"}}
    row = gl.row("analyst_shadow", msg, 0.4, False, "hosted", "below_bar")
    assert len(row) == len(gl.COLUMNS)
    assert row[1:] == ("analyst_shadow", "NVDA", "e7", "r9", 0.4, False, "hosted", "below_bar", False)


def test_a_message_that_names_nothing_still_logs():
    assert gl.row("a", None, None, True, "local", "admitted")[2:6] == (None, None, None, None)
    assert gl.subject_of({"event_id": "e1", "type": "headline", "ticker": "aapl"}) == ("AAPL", "e1", "headline")


class _Db:
    def __init__(self, boom=False):
        self.batches, self.boom = [], boom

    async def execute_many(self, sql, rows):
        if self.boom:
            raise RuntimeError("no such table")
        self.batches.append((sql, rows))


def test_rows_are_written_in_batches_and_flushed_at_close():
    async def run():
        db = _Db()
        log = writer.GateLog(db)
        for _ in range(writer.FLUSH_ROWS + 3):
            log.add(gl.row("a", {}, None, True, "local", "admitted"))
        await asyncio.sleep(0)
        await log.flush()
        return db

    db = asyncio.run(run())
    assert sorted(len(rows) for _, rows in db.batches) == [3, writer.FLUSH_ROWS]
    assert db.batches[0][0].count("$") == len(gl.COLUMNS)


def test_a_failed_write_or_no_database_never_reaches_the_caller():
    async def run():
        log = writer.GateLog(_Db(boom=True))
        log.add(gl.row("a", {}, None, True, "local", "admitted"))
        await log.flush()
        none = writer.GateLog(None)
        none.add(gl.row("a", {}, None, True, "local", "admitted"))
        await none.flush()

    asyncio.run(run())


def test_every_gate_outcome_is_logged_and_the_refusals_still_raise():
    src = inspect.getsource(SentinelAgent._execute_with_telemetry)
    # 27 Nov 2026: a third refusal was added with the random draw (RANDOM_ADMIT_SHARE), "not_drawn"; it is logged like the others.
    # 28 Nov 2026: a fourth refusal. A hosted admission whose route then fails claims the local slot before any local call; a busy slot is logged and shed.
    # 22 Dec 2026 (97319bc): a fifth, "hosted_unavailable" -- the route is cooling or over quota, so the call is shed rather than retried into an overloaded host.
    # 31 Dec 2026: a sixth, the same "below_bar" asked before a wait for a model to reopen, so that only a candidate worth it waits.
    # Six refusals and one admission: every refusal logs then raises, which is the rule this counts.
    assert src.count("self._log_gate(") == 7 and src.count("raise InferenceShed(") == 6
    assert 'False, "random_slot", "not_drawn"' in src
    assert 'False, "local", "hosted_unavailable_slot_busy"' in src
    for refusal in ('False, "hosted", "below_bar")', 'False, "local",'):
        assert src.index(refusal) < src.index("raise InferenceShed(", src.index(refusal))
    admitted = src.index('True, "hosted" if _hosted else "local"')
    assert admitted > src.rindex("raise InferenceShed(", 0, src.index("async def _claim_local_slot"))      # every admission refusal comes first
    assert admitted < src.index("async def _claim_local_slot")


def test_numbers_outside_their_scale_and_repeats_are_named():
    answer = {"assessments": [{"conviction": 3.2, "sympathy_movers": [{"ticker": "A", "conviction": 0.5}] * 2}], "severity": 9}
    assert output_problems(answer) == ["conviction=3.2", "sympathy_movers.repeated=1", "severity=9"]
    assert output_problems({"p_beat": float("nan")}) == ["p_beat=nan"]


def test_answers_inside_their_scales_raise_nothing():
    assert output_problems({"conviction": 1.0, "p_beat": 0, "severity": 5, "confidence": True, "detected_covariance": 7.0, "cited": ["F1", "F1"]}) == []
    assert output_problems("text") == [] and len(output_problems({"x": [{"conviction": 2 + i} for i in range(40)]})) == MAX_PROBLEMS
