"""Daily exchange flows raise a headline only when unusual, and direction calls are graded without look-ahead."""
from __future__ import annotations

from datetime import datetime, timezone

from shared.utils import development_calls as calls
from shared.utils import developments as dv
from shared.utils import exchange_flows as ef


def _days(last_in: float, last_out: float) -> list:
    rows = [{"time": f"2026-{1 + i // 28:02d}-{1 + i % 28:02d}T00:00:00Z", "FlowInExNtv": str(20000 + i * 10), "FlowOutExNtv": "20000"}
            for i in range(200)]
    rows.append({"time": "2026-12-12T00:00:00Z", "FlowInExNtv": str(last_in), "FlowOutExNtv": str(last_out)})
    return ef.parse({"data": rows + [{"time": "2026-12-13T00:00:00Z"}]})


def test_only_an_unusual_day_makes_a_headline() -> None:
    assert ef.headline(_days(20100, 20000)) is None
    found = ef.headline(_days(26000, 232000))
    assert found and "out of exchanges" in found["title"] and "exposes:BTC" in found["tags"] and "netflow_out" in found["tags"]
    assert ef.headline(ef.parse({"data": []}) or _days(26000, 232000)[-10:]) is None, "too little history says nothing"


def test_a_call_is_measured_from_the_first_close_after_it() -> None:
    fund = {"2026-12-07": 100.0, "2026-12-08": 110.0, "2026-12-09": 121.0}
    spy = {"2026-12-07": 100.0, "2026-12-08": 100.0, "2026-12-09": 101.0}
    during = datetime(2026, 12, 7, 15, 0, tzinfo=timezone.utc)
    after = datetime(2026, 12, 7, 22, 0, tzinfo=timezone.utc)
    assert round(calls.move("USO", during, 1, fund, spy), 4) == 0.10
    assert round(calls.move("USO", after, 1, fund, spy), 4) == 0.09, "starts at the next close, less the market"
    assert calls.move("USO", after, 5, fund, spy) is None
    assert round(calls.move("BTC", after, 1, fund, {}), 4) == 0.10
    assert calls.record([("up", 0.1), ("down", 0.1), ("up", None)]) == {"calls": 2, "hits": 1, "hit_rate": 0.5}


def test_the_register_keeps_the_expected_directions() -> None:
    update = dv.Update(developments=[dv.Development(id="x", title="Gulf shipping halted", effect="more_risk", affects=["USO"],
                                                    moves=[{"symbol": "uso", "direction": "up"}, {"symbol": "ZZZ", "direction": "up"}],
                                                    evidence=[1])])
    _, changes = dv.apply({}, update, ["Gulf shipping halted"], {"USO"}, datetime(2026, 12, 13, tzinfo=timezone.utc))
    assert changes[0]["moves"] == {"USO": "up"}


def test_a_coin_pair_joins_the_coin_it_names() -> None:
    from types import SimpleNamespace

    from services.correlation import main as corr

    candle = SimpleNamespace(tags=["crypto", "btcusdt"], named_entities=[], primary_entity=SimpleNamespace(id="BTCUSDT", name="BTCUSDT"))
    headline = SimpleNamespace(tags=["crypto_news", "exposes:BTC"], named_entities=["Bitcoin"], primary_entity=None)
    identity = corr._identity_tokens(candle)
    assert corr._shares_a_subject(identity, identity | corr._fold(candle.tags), headline)


def test_a_followed_development_is_recognised_in_other_word_order() -> None:
    register = {"x": {"words": ["iran gulf oil attacks"], "affects": ["USO"]}}
    assert dv.recognise(register, "Oil exports fall as attacks by Iran spread across the Gulf") == ["development:x", "exposes:USO"]
    assert dv.recognise(register, "Iran and Iraq discuss oil") == []
