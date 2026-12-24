"""The subject board, its grading, the investigator's checker and the model test (13 December 2026)."""
import asyncio
import json
from datetime import date, datetime, timedelta, timezone

import pytest

from services.agents import subject_board as job
from services.agents import subject_investigator as si
from shared.utils import investigation as inv
from shared.utils import subject_grading as grading
from shared.utils import subject_model
from shared.utils import subject_readings as sr

DAY = date(2026, 12, 9)                                   # a Wednesday


def _history(subject, kind, per_day, days=28):
    out = []
    for i in range(1, days + 1):
        d = DAY - timedelta(days=i)
        out.append({"day": d, "subject": sr.ALL, "kind": kind, "events": 100})
        if per_day:
            out.append({"day": d, "subject": subject, "kind": kind, "events": per_day})
    return out


def _event(i, kind, subject, headline, score=0.7, entity=None):
    return {"event_id": f"e{i}", "type": kind, "tags": [f"subject:{subject}"], "primary_entity_id": entity,
            "primary_entity_type": "company", "anomaly_score": score, "headline": headline}


def test_one_event_on_a_silent_subject_is_not_near_impossible():
    """A median and spread score divides by nothing on an all-zero past (the reviewer measured 674 million)."""
    p = sr.tail_probability(1, [0] * 20)
    assert 0.005 < p < 0.1
    assert sr.tail_probability(8, [0] * 20) < 0.001
    assert sr.tail_probability(3, [3] * 20) > 0.3


def test_a_day_the_collector_was_not_running_is_not_a_quiet_day():
    cells = job.event_cells([_event(1, "options_flow", "stock:ACME", "a"), _event(2, "options_flow", "stock:ACME", "b")], {})
    assert all(r.surprise is None for r in job.readings_for(cells, DAY, []))
    ran = job.readings_for(cells, DAY, _history("stock:ACME", "options_flow", 0))
    assert next(r for r in ran if r.subject == "stock:ACME").unusual


def test_a_story_repeated_counts_once():
    cells = job.event_cells([_event(i, "headline", "stock:ACME", "Acme wins a contract!") for i in range(5)], {})
    assert len(cells[("stock:ACME", "headline")].keys) == 1


def _board(kinds):
    rows = [_event(f"{k}{i}", k, "stock:ACME", f"{k} story {i}", entity=f"{k}{i}") for k in kinds for i in range(6)]
    history = [h for k in kinds for h in _history("stock:ACME", k, 0)]
    cells = job.event_cells(rows, {})
    return sr.board(job.readings_for(cells, DAY, history)), cells


def test_the_board_needs_two_independent_kinds():
    assert _board(["headline", "social_signal"])[0] == []                  # one group
    assert _board(["headline", "market_anomaly"])[0] == []                 # a story and the move it made
    entries, cells = _board(["headline", "options_flow"])
    assert [e.subject for e in entries] == ["stock:ACME"] and entries[0].groups == ("news", "options")
    item = sr.as_dict(entries[0], cells)
    assert item["readings"][0]["events"][0]["headline"]


def _series(last_move, days=80):
    start = date(2026, 9, 1)
    ds = [start + timedelta(days=i) for i in range(days)]
    closes = [101.0] * (days - 1) + [100.0 * (1 + last_move)]
    return (ds, [100.0] * days, closes)


def test_only_the_biggest_move_in_sixty_sessions_is_unusual():
    series = _series(0.20)
    spy = {d: (100.0, 100.0) for d in series[0]}
    latest = series[0][-1]
    assert job.price_reading("stock:ACME", series, spy, latest).unusual
    assert not job.price_reading("stock:ACME", _series(0.01), spy, latest).unusual
    # A newer market session without this stock's bar: its last move is not today's.
    assert job.price_reading("stock:ACME", series, spy, latest + timedelta(days=1)) is None
    # Opens equal to closes leave no usual move to divide by (the board failed on this, 14 Dec 2026).
    days, opens, _ = series
    assert job.price_reading("stock:FLAT", (days, opens, list(opens)), spy, latest) is None


def test_a_big_price_move_joins_the_board_with_another_kind():
    series = _series(0.20)
    spy = {d: (100.0, 100.0) for d in series[0]}
    price = job.price_reading("stock:ACME", series, spy, series[0][-1])
    _, cells = _board(["options_flow"])
    other = job.readings_for(cells, DAY, _history("stock:ACME", "options_flow", 0))
    assert [e.groups for e in sr.board([*other, price])] == [("options", "tape")]


def test_the_control_is_matched_on_the_previous_session():
    # 30 controls since 15 Dec 2026 (liquid pool); one more is the stock itself.
    names = {f"T{i}": _series(0.01) for i in range(30)}
    names["HOT"] = _series(0.01)
    spy = {d: (100.0, 100.0) for d in names["T0"][0]}
    d = names["T0"][0][70]
    at = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
    want = grading.bucket(grading.prior_ratio(names["HOT"], spy, at))
    assert grading.control(names, spy, at, 1, want, "HOT") == pytest.approx(1.0, rel=0.05)
    assert grading.control(names, spy, at, 1, (want + 1) % 3, "HOT") is None
    # A control reporting earnings around the same session is left out, and 29 are too few.
    assert grading.control(names, spy, at, 1, want, "HOT", skip={"T0"}) is None
    assert grading.verdict([(DAY, 2.0, 1.0)])["verdict"] == "too few"


def test_a_sentence_that_cites_nothing_shown_is_dropped():
    records = {"R1": "a"}
    claims = [inv.Claim(text="kept", records=["R1"]), inv.Claim(text="bare"), inv.Claim(text="invented", records=["R9"])]
    assert [c["text"] for c in inv.supported(claims, records)] == ["kept"]
    with pytest.raises(ValueError):
        inv.Lookup(query="events", subject="stock:ACME'; DROP")
    assert inv.allowed([inv.Lookup(query="price", subject="stock:OTHER")], {"stock:ACME"}) == []
    assert inv.Lookup(query="events", subject="stock:ACME", days=500, kind="nonsense").model_dump()["days"] == 30


class _Raw:
    def __init__(self, board):
        self.store = {job.BOARD_KEY: json.dumps({"subjects": board})}
        self.sets = {}

    async def get(self, k):
        return self.store.get(k)

    async def set(self, k, v, ex=None, nx=False):
        if nx and k in self.store:
            return None
        self.store[k] = v
        return True

    async def sismember(self, k, v):
        return v in self.sets.get(k, set())

    async def hget(self, k, f):
        return self.store.get(k, {}).get(f)

    async def hincrby(self, k, f, n):
        self.store.setdefault(k, {})[f] = int(self.store.get(k, {}).get(f) or 0) + n
        return self.store[k][f]

    async def incr(self, k):
        self.store[k] = int(self.store.get(k) or 0) + 1
        return self.store[k]

    async def expire(self, k, s):
        return True

    async def sadd(self, k, v):
        if v in self.sets.setdefault(k, set()):
            return 0
        self.sets[k].add(v)
        return 1


class _Db:
    def __init__(self):
        self.saved = []

    async def query(self, sql, *args):
        if "FROM earnings_estimates" in sql:
            return []
        # The database layer returns timestamps as ISO text, not datetimes.
        return [{"occurred_at": "2026-12-09T00:00:00+00:00", "type": "filing", "headline": "Acme files"}]

    async def execute(self, sql, *args):
        self.saved.append(args)


class _Llm:
    def __init__(self, broken=False):
        self.calls, self.broken = 0, broken

    def is_circuit_open(self, model):
        return self.broken

    async def infer(self, system, prompt, schema, **kw):
        self.calls += 1
        assert kw["fallback_model"] is None and kw["max_retries"] == 1
        if self.calls == 1:
            return inv.Step(requests=[inv.Lookup(query="events", subject="stock:ACME")])
        return inv.Step(claims=[inv.Claim(text="Filed the same day as the options.", records=["R2"])], direction="up")


def test_an_investigation_looks_up_then_answers_once_a_day(monkeypatch):
    entry = {"subject": "stock:ACME", "readings": [{"kind": "options_flow", "count": 6, "usual": 0.0,
                                                    "events": [{"id": "e1", "headline": "Acme calls bought"}]}]}
    raw, db, llm = _Raw([entry]), _Db(), _Llm()
    agent = si.SubjectInvestigator(db, raw, graph=None)

    async def model():
        return "groq/x"

    monkeypatch.setattr(agent, "_model", model)
    now = datetime(2026, 12, 9, tzinfo=timezone.utc)
    assert asyncio.run(agent.run_once(llm, now)) == 1
    # 24 Dec 2026: each answer's figure check is stored too (services/agents/figure_log.py), so the investigation is found by its subject.
    saved = [a for a in db.saved if a[0] == "stock:ACME"]
    assert len(saved) == 1 and saved[0][3] == "up" and [a[0] for a in db.saved].count("subject_investigator") == 2
    assert asyncio.run(agent.run_once(llm, now)) is None and llm.calls == 2
    # A failing hosted model means no call at all, never a local one.
    failing = _Llm(broken=True)
    other = si.SubjectInvestigator(db, _Raw([entry]), graph=None)
    monkeypatch.setattr(other, "_model", model)
    assert asyncio.run(other.run_once(failing, now)) is None and failing.calls == 0


def test_the_model_test_needs_the_readings_to_add_something():
    import random

    rng = random.Random(3)
    rows = []
    for w in range(14):
        for i in range(120):
            x = rng.choice([0.0, 0.0, 4.0])
            prior = rng.gauss(0, 1)
            target = 0.3 * prior + 0.4 * x + rng.gauss(0, 1)
            readings = [0.0] * len(subject_model.FEATURES)
            readings[0] = x
            rows.append(subject_model.Row(date(2026, 1, 5) + timedelta(days=7 * w + i % 5), prior, tuple(readings), target))
    rows.sort(key=lambda r: r.day)
    assert subject_model.walk_forward(rows)["validated"]
    flat = [subject_model.Row(r.day, r.prior, r.readings, rng.gauss(0, 1)) for r in rows]
    assert not subject_model.walk_forward(flat)["validated"]
    assert subject_model.walk_forward(rows[:10])["reason"] == "too few rows"


class _GradeDb:
    """One ungraded row of each kind, timestamps as text, as the real database layer returns them."""

    def __init__(self, series):
        self.series, self.saved = series, []

    async def query(self, sql, *args):
        days, opens, closes = self.series
        at = f"{days[-10].isoformat()}T12:00:00+00:00"
        if "FROM daily_bars" in sql and "GROUP BY ticker" in sql:
            return [{"ticker": f"T{i}"} for i in range(40)]
        if "FROM daily_bars" in sql:
            # The index is flat, so a stock's move against it is its own.
            return [{"ticker": t, "day": d, "open": o, "close": 100.0 if t == "SPY" else c}
                    for t in args[0] for d, o, c in zip(days, opens, closes)]
        if "FROM subject_board" in sql and "WHERE ratio_5 IS NULL" in sql:
            return [{"day": days[-10], "subject": "stock:ACME", "entered_at": at, "ratio_1": None}]
        if "FROM subject_investigations" in sql and "WHERE move_5 IS NULL" in sql:
            return [{"id": 1, "subject": "stock:ACME", "asked_at": at}]
        return []

    async def execute(self, sql, *args):
        self.saved.append(args)


def test_both_graders_read_timestamps_stored_as_text():
    series = _series(0.01)
    now = datetime.combine(series[0][-1], datetime.min.time(), tzinfo=timezone.utc) + timedelta(days=1)
    db = _GradeDb(series)
    assert asyncio.run(job.SubjectBoardJob(db, _Raw([])).grade(now)) == 1
    assert asyncio.run(si.SubjectInvestigator(db, None, None).grade(now)) == 1


def test_a_flag_raised_after_the_open_is_matched_on_that_day():
    """The outcome starts at the next open, so the day of the flag is the previous session (reviewer, 13 Dec 2026)."""
    days, opens, closes = _series(0.01)
    closes = list(closes)
    closes[70] = 120.0                                              # the big day
    series = (days, opens, closes)
    spy = {d: (100.0, 100.0) for d in days}
    late = datetime(days[70].year, days[70].month, days[70].day, 22, tzinfo=timezone.utc)
    early = datetime(days[70].year, days[70].month, days[70].day, 9, tzinfo=timezone.utc)
    assert grading.prior_ratio(series, spy, late) > 2
    assert grading.prior_ratio(series, spy, early) == pytest.approx(1.0, rel=0.05)


def test_weekend_rows_that_share_a_session_are_one_row():
    days, opens, closes = _series(0.01, days=120)
    sessions = [i for i, d in enumerate(days) if d.weekday() < 5]
    bars = {"ACME": ([days[i] for i in sessions], [opens[i] for i in sessions], [closes[i] for i in sessions])}
    spy = {d: (100.0, 100.0) for d in bars["ACME"][0]}
    friday = [d for d in bars["ACME"][0] if d.weekday() == 4][-3]
    readings = [{"day": friday + timedelta(days=i), "subject": "stock:ACME", "kind": "headline", "surprise": 3.0} for i in range(3)]
    assert len(subject_model.rows_from(readings, bars, spy)) == 1


def test_a_window_is_compared_with_the_kind_of_day_it_mostly_covers(monkeypatch):
    seen = []

    class Db:
        async def query(self, sql, *args):
            if "subject_readings WHERE day >= $1 AND day < $2" in sql:
                seen.append(args[1])
            return []

        async def execute(self, sql, *args):
            return None

    class Raw:
        async def set(self, *a, **k):
            return True

        async def hgetall(self, key):
            return {}

        async def get(self, key):
            return None

    board = job.SubjectBoardJob(Db(), Raw())

    async def names():
        return {}

    monkeypatch.setattr(board, "_names", names)
    asyncio.run(board.board_now(datetime(2026, 12, 12, 1, tzinfo=timezone.utc)))       # early Saturday
    assert seen == [date(2026, 12, 11)]


def test_a_partly_down_day_is_stored_but_never_used_as_history():
    """The host slept from 00:08 to 19:25 UTC on 15 Dec 2026: a day with events in a few hours is not a quiet day."""
    saved = []

    class Db:
        def __init__(self, hours):
            self.hours = hours

        async def query(self, sql, *args):
            if "FROM events" in sql:
                return [{**_event(i, "options_flow", "stock:ACME", None, entity=f"o{i}"), "hour": i % self.hours}
                        for i in range(30)]
            return []

        async def execute_many(self, sql, rows):
            saved.append(rows)

    class Raw:
        async def get(self, key):
            return None

        async def hgetall(self, key):
            return {}

    now = datetime(2026, 12, 16, 1, tzinfo=timezone.utc)
    for hours in (5, 24):
        board = job.SubjectBoardJob(Db(hours), Raw())
        job.BACKFILL_DAYS, old = 1, job.BACKFILL_DAYS
        try:
            asyncio.run(board.store_days(now))
        finally:
            job.BACKFILL_DAYS = old
    partial, full = saved
    assert not [r for r in partial if r[1] == sr.ALL] and partial[-1][1:4] == ("~", "coverage", 5)
    assert [r for r in full if r[1] == sr.ALL] and full[-1][3] == 24


def test_a_failed_call_spends_neither_the_subject_nor_the_day(monkeypatch):
    entry = {"subject": "stock:ACME", "readings": [{"kind": "options_flow", "count": 6, "usual": 0.0,
                                                    "events": [{"id": "e1", "headline": "Acme calls bought"}]}]}
    raw = _Raw([entry])

    class Failing(_Llm):
        async def infer(self, *a, **kw):
            raise RuntimeError("route busy")

    agent = si.SubjectInvestigator(_Db(), raw, graph=None)

    async def model():
        return "groq/x"

    monkeypatch.setattr(agent, "_model", model)
    now = datetime(2026, 12, 9, tzinfo=timezone.utc)
    with pytest.raises(RuntimeError):
        asyncio.run(agent.run_once(Failing(), now))
    assert not raw.sets and not any(k.startswith("sentinel:subjects:investigations") for k in raw.store)


def test_a_failing_route_is_not_retried_all_day(monkeypatch):
    entry = {"subject": "stock:ACME", "readings": [{"kind": "options_flow", "count": 6, "usual": 0.0,
                                                    "events": [{"id": "e1", "headline": "Acme calls bought"}]}]}
    raw = _Raw([entry])

    class Failing(_Llm):
        async def infer(self, *a, **kw):
            raise RuntimeError("route busy")

    agent = si.SubjectInvestigator(_Db(), raw, graph=None)

    async def model():
        return "groq/x"

    monkeypatch.setattr(agent, "_model", model)
    now = datetime(2026, 12, 9, tzinfo=timezone.utc)
    for _ in range(si.MAX_FAILURES):
        with pytest.raises(RuntimeError):
            asyncio.run(agent.run_once(Failing(), now))
    assert asyncio.run(agent.run_once(Failing(), now)) is None


def test_findings_are_stored_as_objects_and_the_model_is_told_the_date(monkeypatch):
    entry = {"subject": "stock:ACME", "readings": [{"kind": "options_flow", "count": 6, "usual": 0.0,
                                                    "events": [{"id": "e1", "headline": "Acme calls bought"}]}]}
    db, prompts = _Db(), []

    class Llm(_Llm):
        async def infer(self, system, prompt, schema, **kw):
            prompts.append(prompt)
            return await super().infer(system, prompt, schema, **kw)

    agent = si.SubjectInvestigator(db, _Raw([entry]), graph=None)

    async def model():
        return "groq/x"

    monkeypatch.setattr(agent, "_model", model)
    asyncio.run(agent.run_once(Llm(), datetime(2026, 12, 9, tzinfo=timezone.utc)))
    assert "TODAY: 09 Dec 2026" in prompts[0] and "last 24h options_flow" in prompts[0]
    subject, _, claims, _, records, _ = db.saved[-1]
    assert isinstance(claims, list) and isinstance(records, dict)


def test_entries_near_earnings_are_found_from_the_calendar_as_it_stood():
    entry = date(2026, 12, 9)
    reports = [(date(2026, 12, 8), date(2026, 11, 1)), (date(2026, 12, 30), date(2026, 12, 20))]
    assert job.earnings_days(reports, entry, date(2026, 12, 9)) == -1
    assert grading.near_earnings(-1) and grading.near_earnings(7) and not grading.near_earnings(8)
    assert not grading.near_earnings(None)
    # A date that reached the calendar only after the entry was graded does not count.
    assert job.earnings_days([(date(2026, 12, 10), date(2026, 12, 12))], entry, date(2026, 12, 9)) is None


def test_a_kind_far_under_its_usual_total_is_not_history():
    history = [{"day": DAY - timedelta(days=7 * w), "subject": sr.ALL, "kind": "headline", "events": 1000} for w in range(1, 4)]
    cells = {(sr.ALL, "headline"): sr.Cell(keys={f"e{i}" for i in range(100)})}
    assert job.short_kinds(cells, DAY, history) == {"headline"}
    cells = {(sr.ALL, "headline"): sr.Cell(keys={f"e{i}" for i in range(600)})}
    assert job.short_kinds(cells, DAY, history) == set()


def test_retagged_kinds_start_their_history_again():
    day = date(2026, 12, 20)
    history = [{"day": day - timedelta(days=d), "subject": s, "kind": "insider_trade", "events": n}
               for d in range(1, 29) for s, n in ((sr.ALL, 50), ("stock:ACME", 0))]
    cells = {("stock:ACME", "insider_trade"): sr.Cell(keys={"a", "b", "c", "d", "e"}), (sr.ALL, "insider_trade"): sr.Cell(keys={"a"})}
    got = [r for r in job.readings_for(cells, day, history) if r.subject == "stock:ACME"]
    assert got and not got[0].unusual


def test_instrument_events_get_their_stock():
    from shared.utils.subject_links import subjects_of
    assert subjects_of("insider_trade", [], "NVDA", "instrument", None, {}) == ["subject:stock:NVDA"]
