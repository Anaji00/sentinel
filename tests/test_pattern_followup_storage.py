"""What the runner stores in the jsonb columns comes back usable, and a family's record is printed beside the same days' other stocks.

5 Dec 2026: the pool's jsonb codec encodes parameters itself, the runner passed it JSON strings, and every stored spec became a string inside the
column, so no pattern's own follow-up could be judged. The first usual lines also called an ordinary day "about 50%"; it ran from 42% to 78%."""
import asyncio
import json
from datetime import date, datetime, timezone

from shared.patterns.base import Check, Finding, Pattern, Verdict
from shared.utils import pattern_followup as pf
from tests.test_pattern_runner import _closes, _Producer, _Redis, _runner, _Store


class _Codec:
    """The pool's jsonb codec: every jsonb parameter is json.dumps'd, and `spec::text` hands that text back."""

    def __init__(self):
        self.rows, self.done = [], []

    async def query(self, sql, *args):
        return list(self.rows) if "attempts FROM pattern_followups" in sql else []

    async def execute(self, sql, *args):
        if "INSERT INTO pattern_followups" in sql:
            for cid, no, pid, family, subject, day, sessions, spec in zip(*args):
                self.rows.append({"id": cid, "check_no": no, "pattern_id": pid, "family": family, "subject": subject,
                                  "from_day": day.isoformat(), "sessions": sessions, "spec": json.dumps(spec), "attempts": 0})
        elif "SET checked_at" in sql:
            self.done.append((args[2], json.loads(json.dumps(args[3]))))


def _pattern(seen):
    def judge(check, finding, inputs):
        seen.append((check.what, dict(check.spec), finding.headline, finding.numbers))
        return Verdict(True, "it did")

    return Pattern(id="probe", version=1, title="Probe", claim="context", daily_cap=5, detect=lambda i: [], judge=judge)


def test_a_stored_findings_check_is_judged_with_its_own_spec_and_old_double_encoded_rows_still_read():
    m, db, seen = _runner(), _Codec(), []
    closes, days = _closes()
    r = m.Runner(db, _Redis(), _Store(), _Producer())
    p = _pattern(seen)
    r.patterns = [p]
    finding = Finding(subject="AAA", session=days[-2], headline="AAA did a thing", numbers={"n": 2, "on": date(2026, 10, 1)}, stocks=["AAA"],
                      checks=[Check(1, "whether it held", {"kind": "size"})])
    assert asyncio.run(r.record(p, finding, datetime(2026, 12, 5, tzinfo=timezone.utc)))
    assert isinstance(json.loads(db.rows[0]["spec"]), dict), "the column holds an object, not a string"
    old = dict(db.rows[0], check_no=1, spec=json.dumps(db.rows[0]["spec"]))
    db.rows.append(old)
    out = asyncio.run(r.judge(datetime(2026, 12, 6, tzinfo=timezone.utc), closes))
    assert out["judged"] == 2
    assert seen[0] == seen[1] == ("whether it held", {"kind": "size"}, "AAA did a thing", {"n": 2, "on": "2026-10-01"})
    assert db.done[0] == (True, {"text": "it did"})


def test_a_record_is_set_beside_the_liquid_stocks_on_the_same_days_and_says_so_when_it_cannot_be():
    closes, days = _closes(last_jump=0.08)
    closes["BBB"] = {d: 100.0 * (1 + (0.01 if i % 2 else 0.0)) for i, d in enumerate(days)}
    closes["BBB"][days[-1]] = closes["BBB"][days[-2]]          # no move at all on the day judged
    row = {"family": "F", "sessions": 1, "subject": "AAA", "from_day": days[-2].isoformat(), "held": True}
    got = pf.same_days([row, dict(row)], closes, ["AAA", "BBB", "SPY"], {})
    assert got == {("F", 1): 0.5}, "AAA jumped, BBB did its usual, the benchmark is not one of the stocks"
    counts = {("F", 1): (40, 30, 12)}
    assert "Liquid stocks on the same days: 50%." in pf.usual_lines(counts, got)["F"]
    assert "Not compared with other stocks" in pf.usual_lines(counts)["F"]
