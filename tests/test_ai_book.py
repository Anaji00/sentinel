"""The AI book (reports/AI book rules - 1 Dec.md): who votes, no look-ahead, sizes, costs, and that the job records one session and trades nothing."""
import asyncio
import json
from datetime import date, timedelta
from pathlib import Path

import pytest

from services.agents import ai_book_job as job
from shared.utils import ai_book as ab

D = [date(2026, 11, 23), date(2026, 11, 24), date(2026, 11, 25), date(2026, 11, 27), date(2026, 11, 30)]      # Thanksgiving left out
STOCKS = {"AAA", "BBB", "CCC"}


def _row(agent="quant_trading_engine", ticker="AAA", direction="long", hours=24, at="2026-11-24T15:00:00+00:00"):
    return {"agent_name": agent, "ticker": ticker, "direction": direction, "horizon_hours": hours, "occurred_at": at}


def test_rows_no_model_made_do_not_vote_and_side_claims_share_a_voter():
    assert ab.voter("stock_correlation_agent.baseline") is None and ab.voter("stock_correlation_agent.evidence") is None
    assert ab.voter("stock_correlation_agent.sympathy") == "stock_correlation_agent"
    assert ab.voter("analyst_shadow") == ab.voter("analyst_agent") == "analyst"
    assert ab.voter("macro_intelligence_engine") == "macro_intelligence_engine"


def test_only_listed_stocks_and_directional_calls_count():
    rows = [_row(), _row(ticker="SPY"), _row(ticker="BTCUSDT"), _row(direction="neutral"), _row(agent="x.baseline"), _row(direction="down")]
    assert [(c.ticker, c.sign) for c in ab.parse_calls(rows, STOCKS)] == [("AAA", 1), ("AAA", -1)]


def test_a_calls_life_follows_the_graders_rule():
    assert [ab.life_sessions(h) for h in (None, 4, 24, 168, 720)] == [1, 1, 1, 5, 21]


def _held(at, hours=24):
    return [sorted(v) for v in ab.holdings(ab.parse_calls([_row(at=at, hours=hours)], STOCKS), D)]


def test_a_call_made_before_the_close_joins_that_close_and_one_after_it_the_next():
    assert _held("2026-11-24T20:59:00+00:00") == [[], ["AAA"], [], [], []]          # 15:59 New York
    assert _held("2026-11-24T21:01:00+00:00") == [[], [], ["AAA"], [], []]          # 16:01 New York: not knowable at that day's close
    assert _held("2026-11-26T18:00:00+00:00") == [[], [], [], ["AAA"], []]          # a holiday call counts from the next session
    assert _held("2026-11-30T22:00:00+00:00") == [[], [], [], [], []]               # after the last close: not used yet
    assert _held("2026-11-24T15:00:00+00:00", hours=168) == [[], ["AAA"], ["AAA"], ["AAA"], ["AAA"]]


def test_a_call_from_before_the_first_session_is_not_pulled_into_it():
    assert _held("2026-11-18T15:00:00+00:00") == [[], [], [], [], []]


def test_each_voter_counts_once_a_stock_and_a_tie_is_left_out():
    rows = [_row(), _row(), _row(agent="stock_correlation_agent"), _row(agent="stock_correlation_agent.sympathy"),
            _row(ticker="BBB"), _row(agent="macro_intelligence_engine", ticker="BBB", direction="short"),
            _row(ticker="CCC", direction="short")]
    assert ab.holdings(ab.parse_calls(rows, STOCKS), D)[1] == {"AAA": 2, "CCC": -1}


def test_sides_are_half_each_capped_a_stock_and_a_thin_side_is_not_topped_up():
    w = ab.weights({**{f"L{i}": 1 for i in range(40)}, "S1": -1, "S2": -2})
    assert sum(v for v in w.values() if v > 0) == pytest.approx(0.5) and w["L0"] == pytest.approx(0.0125)
    assert w["S1"] == w["S2"] == pytest.approx(-0.05) and ab.weights({}) == {}


def test_a_session_earns_the_move_less_costs_and_borrow_and_counts_unpriced_names():
    drifted, got = ab.step({}, {"AAA": 0.05, "BBB": -0.05, "CCC": 0.05}, {"AAA": 10, "BBB": 10, "CCC": 10}, {"AAA": 11, "BBB": 9})
    assert got["gross"] == pytest.approx(0.01) and got["traded"] == pytest.approx(0.15) and got["unpriced"] == 1
    assert got["net"] == pytest.approx(0.01 - 0.00015 - 0.02 / 252 * 0.05)
    assert drifted["AAA"] == pytest.approx(0.055 / (1 + got["net"]))
    _, again = ab.step(drifted, drifted, {}, {})
    assert again["traded"] == pytest.approx(0.0)                                     # holding on costs nothing


def test_the_summary_recovers_a_planted_beta_and_gives_no_t_on_a_few_days():
    spy = [0.01, -0.01, 0.02, -0.02, 0.005, -0.005, 0.012, -0.012, 0.003, -0.003, 0.007, -0.007]
    rows = [{"net": 0.001 + 0.5 * x + (0.0001 if i % 4 < 2 else -0.0001), "spy": x} for i, x in enumerate(spy)]
    got = ab.summarise(rows)
    assert got["beta"] == pytest.approx(0.5, abs=0.02) and got["alpha_daily"] == pytest.approx(0.001, abs=0.0001) and got["alpha_t"] > 5
    assert ab.summarise(rows[:9])["alpha_t"] is None and ab.summarise([])["sessions"] == 0


# ── The job ─────────────────────────────────────────────────────────────────

class _Db:
    def __init__(self, calls, sessions):
        self.calls, self.sessions, self.stored, self.writes = calls, sessions, {}, []

    async def query(self, sql, *args):
        if sql == job._CALLS_SQL:
            return self.calls
        if sql == job._SESSIONS_SQL:
            return [{"day": d} for d in self.sessions if d >= args[0]]
        if sql == job._CLOSES_SQL:
            return [{"ticker": t, "day": d, "close": 100.0 + i} for i, d in enumerate(self.sessions) for t in args[1]]
        if sql == job._STORED_SQL:
            return [{"day": d, "payload": p} for d, p in sorted(self.stored.items())]
        raise AssertionError("unexpected query")

    async def execute(self, sql, *args):
        assert sql == job._INSERT_SQL                                                # the only thing it may write
        self.writes.append(args)
        self.stored.setdefault(args[0], args[2])


class _Redis:
    def __init__(self):
        self.kv = {job.AUTO_TRADE_BOOK_KEY: json.dumps({"long": ["BBB"], "short": ["CCC"]})}

    async def get(self, key):
        return self.kv.get(key)

    async def set(self, key, value, **_kw):
        self.kv[key] = value


def _job(db, redis, monkeypatch):
    j = job.AiBookJob(db, redis)

    async def stocks():
        return STOCKS

    monkeypatch.setattr(j, "_stocks", stocks)
    return j


def test_the_job_records_the_latest_session_once_and_publishes_replay_then_forward(monkeypatch):
    db, redis = _Db([_row(at="2026-11-24T15:00:00+00:00", hours=168), _row(ticker="BBB", direction="short", at="2026-11-23T15:00:00+00:00")], D), _Redis()
    j = _job(db, redis, monkeypatch)
    now = ab.close_of(D[-1]) + timedelta(hours=2)
    first = asyncio.run(j.run_once(now))
    assert first["recorded"] == "2026-11-30" and len(db.writes) == 1 and db.writes[0][1] == job.KIND
    assert db.writes[0][2]["b1"] == {"BBB": 0.5, "CCC": -0.5}
    assert asyncio.run(j.run_once(now))["recorded"] is None and len(db.writes) == 1
    report = json.loads(redis.kv[job.REPORT_KEY])
    assert report["first_record"] == "2026-11-30" and len(report["replay"]["rows"]) == 4 and report["forward"]["ai"]["rows"] == []
    assert [p["ticker"] for p in report["holds"]["long"]] == ["AAA"]
    # A later session: the forward record now has a day, earned on the book as recorded.
    db.sessions = D + [date(2026, 12, 1)]
    asyncio.run(j.run_once(ab.close_of(date(2026, 12, 1)) + timedelta(hours=2)))
    forward = json.loads(redis.kv[job.REPORT_KEY])["forward"]
    assert [r["day"] for r in forward["ai"]["rows"]] == ["2026-12-01"] == [r["day"] for r in forward["current_picks"]["rows"]]


def test_the_job_does_not_write_a_session_it_could_not_have_recorded_at_the_time(monkeypatch):
    db, redis = _Db([_row()], D), _Redis()
    j = _job(db, redis, monkeypatch)
    assert asyncio.run(j.run_once(ab.close_of(D[-1]) + timedelta(days=4)))["recorded"] is None and db.writes == []
    assert asyncio.run(j.run_once(ab.close_of(D[-1]) + timedelta(hours=2), record=False))["recorded"] is None and db.writes == []


def test_a_session_is_not_used_until_an_hour_after_its_close(monkeypatch):
    db, redis = _Db([_row()], D), _Redis()
    got = asyncio.run(_job(db, redis, monkeypatch).run_once(ab.close_of(D[-1]) + timedelta(minutes=30)))
    assert got["sessions"] == 3                                                    # 24, 25 and 27 Nov: from the first call, without the 30th


def test_an_evening_call_before_the_first_listed_session_still_counts_for_it():
    assert _held("2026-11-23T01:00:00+00:00") == [["AAA"], [], [], [], []]          # Sunday evening in New York


def test_the_ai_book_cannot_trade_and_the_trader_does_not_read_it():
    root = Path(__file__).resolve().parents[1]
    for path in ("services/agents/ai_book_job.py", "shared/utils/ai_book.py"):
        source = (root / path).read_text(encoding="utf-8")
        assert "shared.broker" not in source and "submit_order" not in source and "AlpacaBroker" not in source, path
    for path in ("services/agents/auto_trader.py", "services/agents/trader_service.py", "shared/utils/auto_trade.py"):
        assert "ai_book" not in (root / path).read_text(encoding="utf-8"), path
