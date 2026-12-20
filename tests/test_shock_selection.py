"""Choosing which big movers the analyst studies (reports/Big-mover selection pre-registration - 18 Dec.md)."""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

import pytest

from services.agents import analyst_agent as aa
from services.agents import shock_selector as sel
from services.agents.base import InferenceShed
from shared.utils import shock_select as ss
from shared.utils.quote_cache import quote_key

MON = date(2026, 12, 21)                       # an ordinary Monday; New York is UTC-5


def _utc(h: int, m: int, day: int = 21) -> datetime:
    return datetime(2026, 12, day, h, m, tzinfo=timezone.utc)


# ── The clock ──

def test_rounds_run_from_half_an_hour_after_the_open_to_half_an_hour_before_the_close() -> None:
    assert ss.rounds_in(MON) == 12 and ss.rounds_in(date(2026, 12, 24)) == 6      # Christmas Eve closes at 13:00
    assert ss.rounds_in(date(2026, 12, 25)) == 0 and ss.rounds_in(date(2026, 12, 19)) == 0
    assert ss.round_at(_utc(14, 59)) is None                                      # 09:59 in New York
    assert ss.round_at(_utc(15, 0)) == (MON, 1) and ss.round_at(_utc(20, 59)) == (MON, 12)
    assert ss.round_at(_utc(21, 0)) is None
    assert ss.round_at(_utc(17, 45, 24)) == (date(2026, 12, 24), 6) and ss.round_at(_utc(18, 0, 24)) is None


def test_slots_open_evenly_and_unused_ones_carry_forward() -> None:
    assert [ss.open_slots(8, n, 12, 0) for n in range(1, 13)] == [1, 2, 2, 3, 4, 4, 5, 6, 6, 7, 8, 8]
    assert ss.open_slots(8, 5, 12, 1) == 3 and ss.open_slots(8, 1, 12, 5) == 0 and ss.open_slots(8, 0, 12, 0) == 0


def test_an_alert_after_the_close_waits_for_the_next_day_the_market_trades() -> None:
    assert ss.session_for(_utc(20, 59)) == MON and ss.session_for(_utc(21, 0)) == date(2026, 12, 22)
    assert ss.session_for(_utc(2, 0, 22)) == date(2026, 12, 22)                   # 21:00 the evening before in New York
    assert ss.session_for(_utc(22, 0, 24)) == date(2026, 12, 28)                  # over Christmas and the weekend


# ── The comparison ──

def _c(ticker: str, **kw: Any) -> ss.Candidate:
    return ss.Candidate(**{"ticker": ticker, "quality": 50.0, "balance_sheet": 50.0, "move_pct": 10.0, "atr_pct": 5.0, "sector": "Energy", **kw})


def test_a_large_move_cannot_buy_a_weak_company_in() -> None:
    # The first design averaged the two: on 18 Dec the picks' median quality was 43 against 47.5 for everything offered.
    weak = _c("WEAK", quality=30.0, balance_sheet=30.0, move_pct=60.0)
    assert not ss.is_eligible(weak, 50.0) and ss.is_eligible(_c("OK"), 50.0)
    assert not ss.is_eligible(_c("A", quality=None, balance_sheet=None), 50.0)    # no figures, no entry
    assert not ss.is_eligible(_c("A", move_pct=None), 50.0) and not ss.is_eligible(_c("A", atr_pct=None), 50.0)


def test_the_floor_is_the_markets_middle_or_the_pools_when_that_is_higher() -> None:
    def pool(*q: float) -> List[ss.Candidate]:
        return [_c(f"P{i}", quality=v, balance_sheet=v) for i, v in enumerate(q)]
    assert ss.quality_floor(pool(10.0, 20.0, 30.0)) == 50.0 and ss.quality_floor(pool(60.0, 70.0, 80.0)) == 70.0
    assert ss.quality_floor([]) == ss.quality_floor([_c("A", quality=None, balance_sheet=None)]) == 50.0


def test_the_most_unusual_move_goes_first_up_or_down() -> None:
    assert ss.score(_c("A"), {}) == 2.0 and ss.score(_c("A", move_pct=-20.0), {}) == 4.0
    assert ss.score(_c("A"), {"Energy": 1}) == 1.0                                # shared with one already chosen from its sector


def test_one_sector_does_not_take_every_slot() -> None:
    chips = [_c(f"C{i}", sector="IT", move_pct=15.0) for i in range(5)]
    assert ss.score_picks([*chips, _c("OIL")], 3, {}) == ["C0", "OIL", "C1"]
    assert ss.ranked(chips, {})[0].peers_moving == 4


def test_every_second_slot_goes_to_stocks_that_have_emerged_since_the_last_such_turn() -> None:
    # 17 Dec replay: without this nothing that first moved after 11:00 was chosen all day.
    old, new = _c("OLD", first_seen=_utc(14, 31).isoformat()), _c("NEW", first_seen=_utc(16, 45).isoformat(), quality=10.0)
    since = ss.first_round_at(MON).astimezone(timezone.utc).isoformat()
    assert ss.turn([old, new], 1, since) == ([old, new], False)
    assert ss.turn([old, new], 2, since) == ([new], True)
    assert ss.turn([old], 2, since) == ([old], False)                             # nothing new: open to all


def test_the_models_answer_is_held_to_the_list_and_the_open_slots() -> None:
    listed = [_c("A"), _c("B")]
    def ans(*t: str) -> ss.Selection:
        return ss.Selection(picks=[ss.Pick(ticker=x, reason="r") for x in t])
    assert list(ss.read_picks(ans("b", "B", "ZZZ", "A"), listed, 2) or {}) == ["B", "A"]
    assert list(ss.read_picks(ans("A", "B"), listed, 1) or {}) == ["A"]
    assert ss.read_picks(ans(), listed, 1) == {}                                  # a decision to hold
    assert ss.read_picks(ans("ZZZ"), listed, 1) is None                           # a bad answer, not a hold


def test_the_prompt_says_what_is_not_known() -> None:
    _, user = ss.prompt([_c("A", quality=None, headline="Beats")], 2, 5, ["NVDA"])
    assert "quality not known" in user and "2.0x its normal daily range" in user and "Already chosen today: NVDA" in user and "at most 2 picks" in user


# ── The agent, with its stores and model faked ──

class _Raw:
    def __init__(self) -> None:
        self.kv: Dict[str, Any] = {}
        self.sets: Dict[str, set] = {}
        self.hashes: Dict[str, Dict[str, Any]] = {}

    async def get(self, k: str) -> Any:
        return self.kv.get(k)

    async def set(self, k: str, v: Any, nx: bool = False, ex: int = 0) -> Optional[bool]:
        assert ex > 0, f"{k} has no expiry"
        if nx and k in self.kv:
            return None
        self.kv[k] = v
        return True

    async def delete(self, k: str) -> None:
        self.kv.pop(k, None)

    async def hsetnx(self, k: str, f: str, v: Any) -> None:
        self.hashes.setdefault(k, {}).setdefault(f, v)

    async def hgetall(self, k: str) -> Dict[str, Any]:
        return dict(self.hashes.get(k, {}))

    async def sadd(self, k: str, *v: str) -> None:
        self.sets.setdefault(k, set()).update(v)

    async def smembers(self, k: str) -> set:
        return set(self.sets.get(k, set()))

    async def expire(self, k: str, s: int) -> None:
        return None


class _Db:
    def __init__(self) -> None:
        self.rows: List[tuple] = []

    async def query(self, sql: str, tickers: List[str], *a: Any) -> List[Dict[str, Any]]:
        if "stock_numbers_daily" in sql:
            return [{"ticker": t, "sector": "Energy", "quality": 20.0 if t == "WEAK" else 90.0, "balance_sheet": None, "growth": None,
                     "momentum": None, "atr_pct": 5.0} for t in tickers]
        return [{"ticker": t, "close": 100.0} for t in tickers] if "daily_bars" in sql else []

    async def execute(self, sql: str, *a: Any) -> None:
        self.rows.append(a)


@pytest.fixture(autouse=True)
def _live(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(aa, "SHOCK_SELECT", "1")                # the tests below that want test mode say so


def _agent(answer: Any) -> Any:
    a = aa.AnalystAgent.__new__(aa.AnalystAgent)
    a.redis, a.db, a.name = type("R", (), {"raw": _Raw()})(), _Db(), "analyst_shadow"
    a.model, a.logger, a._batcher = "gemini/x", logging.getLogger("t"), object()
    a.asked, a.studied = [], []

    async def infer(message: Dict[str, Any], system: str, user: str, **kw: Any) -> Any:
        a.asked.append((message, user))
        if isinstance(answer, BaseException):
            raise answer
        return answer

    async def rank(raw: Any, ticker: str) -> float:
        return 0.5

    async def reserve(ticker: str, shock: bool) -> bool:
        for k in ("", ":shock"):
            a.redis.raw.sets.setdefault(a._day_key(MON.isoformat()) + k, set()).add(ticker)
        return True

    async def view(message: Dict[str, Any], ticker: str, rank: float, shock: bool) -> Dict[str, Any]:
        a.studied.append((ticker, message, shock))
        return {}

    a._execute_with_telemetry, a._rank, a._reserve, a._view = infer, rank, reserve, view
    return a


def _pool(a: Any, *tickers: str, at: datetime = _utc(14, 35)) -> None:
    for t in tickers:
        msg = {"primary_entity_id": t, "rule_id": "rule_trial_shock_after_news", "confidence_score": 0.3, "summary_headline": t}
        asyncio.run(a._pool_shock(msg, t, at))
        a.redis.raw.kv[quote_key(t)] = "110.0"


def _picks(*t: str) -> ss.Selection:
    return ss.Selection(picks=[ss.Pick(ticker=x, reason="sound company") for x in t])


def test_the_model_chooses_among_the_eligible_and_every_waiting_stock_is_recorded() -> None:
    a = _agent(_picks("SOUND"))
    _pool(a, "GOOD", "SOUND", "WEAK")
    out = asyncio.run(a.run_round(_utc(15, 1)))
    assert out and out["picks"] == ["SOUND"] and out["by"] == "model" and out["score_would"] == ["GOOD"]
    assert "WEAK" not in a.asked[0][1]                            # never shown to the model, so it cannot be picked
    ticker, message, shock = a.studied[0]
    # Its confidence (0.3, below the bar most alerts must clear) stays behind: a chosen stock is not ranked a second time.
    assert (ticker, shock, message["selected"]) == ("SOUND", True, True) and "confidence_score" not in message
    assert "confidence_score" not in a.asked[0][0]
    rows = {(r[3], r[16], r[18], r[21]) for r in a.db.rows}        # ticker, chosen, the score's choice, eligible
    assert rows == {("SOUND", True, False, True), ("GOOD", False, True, True), ("WEAK", False, False, False)}
    assert asyncio.run(a.run_round(_utc(15, 2))) is None and len(a.asked) == 1     # once a round


@pytest.mark.parametrize("answer", [InferenceShed("a", "m"), RuntimeError("down"), None, _picks("NOPE")])
def test_without_a_usable_answer_the_score_chooses(answer: Any) -> None:
    a = _agent(answer)
    _pool(a, "GOOD", "WEAK")
    out = asyncio.run(a.run_round(_utc(15, 1)))
    assert out and out["by"] == "score" and [s[0] for s in a.studied] == ["GOOD"]


def test_a_held_slot_carries_over_and_the_same_question_is_not_asked_twice() -> None:
    a = _agent(_picks())
    _pool(a, "GOOD")
    assert asyncio.run(a.run_round(_utc(15, 1)))["picks"] == [] and not a.studied
    assert asyncio.run(a.run_round(_utc(15, 31))) is None and len(a.asked) == 1
    _pool(a, "LATE", at=_utc(15, 45))
    out = asyncio.run(a.run_round(_utc(16, 31)))
    assert out and out["slots"] == 3 and len(a.asked) == 2


def test_the_second_slot_is_offered_to_new_arrivals_only() -> None:
    a = _agent(InferenceShed("a", "m"))
    _pool(a, "GOOD", "GOODISH")
    asyncio.run(a.run_round(_utc(15, 1)))
    _pool(a, "LATE", at=_utc(15, 20))
    out = asyncio.run(a.run_round(_utc(15, 31)))
    assert out and out["picks"] == ["LATE"]


def test_no_call_outside_the_session_or_with_no_slot_or_nothing_waiting() -> None:
    a = _agent(_picks("GOOD"))
    assert asyncio.run(a.run_round(_utc(15, 1))) is None                          # nothing waiting
    _pool(a, "GOOD")
    assert asyncio.run(a.run_round(_utc(13, 0))) is None
    a.redis.raw.sets[a._day_key(MON.isoformat())] = {f"O{i}" for i in range(24)}  # the day's 24 are used
    assert asyncio.run(a.run_round(_utc(15, 31))) is None and a.asked == []


def test_a_big_mover_waits_only_when_selection_is_switched_on_and_the_model_is_hosted(monkeypatch: pytest.MonkeyPatch) -> None:
    a = _agent(None)
    for mode, live, test in (("1", True, False), ("test", False, True), ("0", False, False), ("", False, False)):
        monkeypatch.setattr(aa, "SHOCK_SELECT", mode)
        assert (a._selects(), a.shock_test) == (live, test)
    a._batcher = None
    for mode in ("1", "test"):
        monkeypatch.setattr(aa, "SHOCK_SELECT", mode)
        assert not a._selects() and not a.shock_test


def test_test_mode_records_its_choice_and_touches_no_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(aa, "SHOCK_SELECT", "test")
    a = _agent(_picks("GOOD"))
    _pool(a, "GOOD", "SOUND", "TAKEN")
    real = {a._day_key(MON.isoformat()): {f"O{i}" for i in range(23)} | {"GOOD"}, a._day_key(MON.isoformat()) + ":shock": {"GOOD"}}
    a.redis.raw.sets.update({k: set(v) for k, v in real.items()})
    out = asyncio.run(a.run_round(_utc(15, 1)))
    # A full day and a stock the first-come slots already took do not stop it: it runs as if it were the one choosing.
    assert out and out["picks"] == ["GOOD"] and a.studied == []
    assert all(a.redis.raw.sets[k] == v for k, v in real.items()) and {r[2] for r in a.db.rows} == {"analyst_shadow.test"}
    out = asyncio.run(a.run_round(_utc(15, 31)))
    assert out and out["slots"] == 1 and out["waiting"] == 2      # its own choice counts against its own slots


def test_in_test_mode_a_big_mover_is_pooled_and_still_analysed_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    from tests.test_everyday_wiring import _alert, _shock_analyst

    monkeypatch.setattr(aa, "SHOCK_SELECT", "test")
    for broken in (False, True):
        a, pooled = _shock_analyst("5e9"), []

        async def pool(message: Dict[str, Any], ticker: str) -> None:
            pooled.append(ticker)
            if broken:
                raise RuntimeError("store down")

        monkeypatch.setattr(aa.AnalystAgent, "shock_test", property(lambda self: True))
        a._pool_shock = pool
        assert asyncio.run(a.analyse(_alert("rule_trial_shock_after_news"))) is not None
        assert pooled == ["NVDA"] and len(a.recorded) == 1


def test_the_record_says_which_stocks_were_eligible_also_on_a_new_arrivals_turn() -> None:
    a = _agent(InferenceShed("a", "m"))
    _pool(a, "GOOD", "SOUND", "WEAK")
    asyncio.run(a.run_round(_utc(15, 1)))
    _pool(a, "LATE", at=_utc(15, 20))
    asyncio.run(a.run_round(_utc(15, 31)))
    assert {r[3]: r[21] for r in a.db.rows if r[1] == 2} == {"SOUND": True, "LATE": True, "WEAK": False}


def test_test_mode_stops_by_itself(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(aa, "SHOCK_SELECT", "test")
    monkeypatch.setattr(sel, "TEST_THROUGH", date(2026, 12, 18))
    a = _agent(_picks("GOOD"))
    _pool(a, "GOOD")
    assert asyncio.run(a.run_round(_utc(15, 1))) is None and a.asked == []


def test_with_no_sound_company_waiting_the_slot_is_kept_and_no_call_is_made() -> None:
    a = _agent(_picks("WEAK"))
    _pool(a, "WEAK")
    out = asyncio.run(a.run_round(_utc(15, 1)))
    assert out and out["by"] == "none" and out["picks"] == [] and a.asked == [] and a.db.rows[0][21] is False


def test_a_stored_alert_is_plain_json_and_keeps_the_first_time() -> None:
    a = _agent(None)
    _pool(a, "GOOD")
    _pool(a, "GOOD", at=_utc(18, 0))
    (entry,) = a.redis.raw.hashes[sel.POOL_KEY.format(agent=a.name, session=MON.isoformat())].values()
    assert json.loads(entry)["first_seen"] == _utc(14, 35).isoformat()
