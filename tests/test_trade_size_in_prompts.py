"""A block's size is given as one trade beside the stock's usual day (SCENARIO_TRADE_SIZE), and the radar agent is not told that it is a
minute's flow (RADAR_TRADE_LABELS). Found 31 Dec 2026, when a scenario called TLT's trading negligible from one $39k print."""
import pytest

from services.agents import radar_agent as radar
from services.reasoning.context_builder import ContextBuilder
from shared.utils import reasoning_switches, switches

BLOCK = {"type": "equity_block", "source": "finnhub", "primary_entity_id": "TLT", "headline": "Block Trade | TLT $0.21M",
         "financial_data": {"ticker": "TLT", "notional_usd": 214_000}}
MOVE = {"type": "market_anomaly", "source": "finnhub", "primary_entity_id": "TLT", "headline": "TLT fell 0.73% in 4 hours on $0.0M of trading",
        "financial_data": {"ticker": "TLT", "notional_usd": 39_000}}
OPTION = {"type": "options_flow", "source": "alpaca", "primary_entity_id": "TLT", "headline": "A buyer paid $296k for calls",
          "financial_data": {"ticker": "TLT", "notional_usd": 47_000_000}}


class _Db:
    def __init__(self, rows=(), fails=False):
        self.rows, self.fails, self.asked = list(rows), fails, []

    async def query(self, sql, *args):
        self.asked.append(args)
        if self.fails:
            raise RuntimeError("down")
        return self.rows


BARS = [{"ticker": "TLT", "close": 80.0, "volume": 20_000_000.0}] * 20


async def _table(db, events=(BLOCK, MOVE, OPTION)):
    builder = ContextBuilder(db)
    return builder._compress_event_sequence(list(events), await builder._fetch_usual_day(list(events))).split("\n")[2:]


@pytest.mark.asyncio
async def test_off_the_table_is_as_it_was_and_nothing_is_read(monkeypatch):
    monkeypatch.delenv(reasoning_switches.TRADE_SIZE, raising=False)
    db = _Db(BARS)
    rows = await _table(db)
    assert rows == ContextBuilder(db)._compress_event_sequence([BLOCK, MOVE, OPTION]).split("\n")[2:] and db.asked == []
    assert "[notional $214k]" in rows[0] and "[notional $39k]" in rows[1]


@pytest.mark.asyncio
async def test_on_a_block_is_one_trade_and_the_usual_day_is_given(monkeypatch):
    monkeypatch.setenv(reasoning_switches.TRADE_SIZE, "1")
    db = _Db(BARS)
    block, move, option = await _table(db)
    assert "[notional $214k; one trade, not the day's volume; usually trades $1.6B a day]" in block
    assert "[notional $39k; usually trades $1.6B a day]" in move
    assert "usually" not in option and "one trade" not in option
    assert db.asked == [(["TLT"],)]
    assert reasoning_switches.in_prompt() == [reasoning_switches.TRADE_SIZE], "the stock-facts comparison leaves these scenarios out"


@pytest.mark.asyncio
@pytest.mark.parametrize("db", [_Db(), _Db(BARS[:3]), _Db(fails=True)])
async def test_an_unknown_usual_day_is_left_out(monkeypatch, db):
    monkeypatch.setenv(reasoning_switches.TRADE_SIZE, "1")
    block, move, _ = await _table(db)
    assert "one trade, not the day's volume]" in block and "usually" not in block + move


def test_the_radar_agent_is_told_what_the_dollars_are(monkeypatch):
    monkeypatch.delenv(switches.RADAR_TRADE_LABELS, raising=False)
    for message in (BLOCK, OPTION, MOVE, {}):
        assert radar._amount(message, 214_000)[0] == "1-minute flow $0.21M"
        assert radar.radar_bulletin_summary("TLT", 4.0, 214_000, message).endswith("with $0.21M traded in a minute.")
    monkeypatch.setenv(switches.RADAR_TRADE_LABELS, "1")
    assert radar._amount(BLOCK, 214_000)[0] == "one trade of $0.21M, not the day's volume"
    assert radar.radar_bulletin_summary("TLT", 4.0, 214_000, BLOCK).endswith("after one trade of $0.21M.")
    assert radar._amount(OPTION, 296_000)[0] == "option premium $0.30M"
    assert radar._amount({"raw_payload": {}}, 214_000)[0] == "1-minute flow $0.21M"
    assert radar._amount(MOVE, 214_000)[0] == "flow $0.21M during its move"
    assert radar._amount({"type": "market_anomaly", "raw_payload": {}}, 214_000)[0] == "1-minute flow $0.21M", "the radar's own bars"
