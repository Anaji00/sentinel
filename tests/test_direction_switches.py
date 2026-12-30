"""Four changes that wait for the owner (26 Dec 2026): off, everything is as before; on, an alert's trades must point the same way, a large purchase is
raised as much as a sale, Congress adds nothing to the policy score, and options that span an earnings report are not read as panic."""
import importlib.util
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from services.api_gateway.routes import intel_hub
from services.enrichment.enrichers import tradfi
from shared.utils import correlation_switches as sw
from shared.utils import lean_record as lr
from shared.utils import stock_signals as ss
from shared.utils import switches
from shared.utils.trade_side import side_of
from tests.test_correlation_switches import _clean, _event, _fires  # noqa: F401

HOUR = 3600
CALL_BUY, PUT_BUY = ("call", "buyer_initiated"), ("put", "buyer_initiated")


def _move(pct: float, **extra):
    return _event("market_anomaly", "AAPL", 0.8, financial_data={"ticker": "AAPL", "instrument_type": "equity", "change_pct_day": pct}, **extra)


@pytest.mark.parametrize("kind,tags,move,side", [
    ("insider_trade", ["open_market_buy"], None, 1), ("insider_trade", ["open_market_sale"], None, -1),
    ("insider_trade", ["open_market_sale", "planned_10b5_1"], None, 0), ("insider_trade", ["open_market_sale", "insider_routine"], None, 0),
    ("insider_trade", ["gift"], None, 0), ("options_flow", CALL_BUY, None, 1), ("options_flow", ("call", "seller_initiated"), None, -1),
    ("options_flow", PUT_BUY, None, -1), ("options_flow", ("put", "seller_initiated"), None, 1), ("options_flow", ("call",), None, 0),
    ("options_flow", ("call", "put", "buyer_initiated"), None, 0), ("equity_block", ["aggressor_buy"], None, 1), ("equity_block", ["aggressor_sell"], None, -1),
    ("market_anomaly", [], 4.0, 1), ("market_anomaly", [], -4.0, -1), ("market_anomaly", [], None, 0), ("dark_pool", ["aggressor_buy"], None, 0),
])
def test_which_way_an_event_points(kind, tags, move, side) -> None:
    assert side_of(kind, tags, move) == side


def test_the_tags_are_the_ones_the_enricher_writes() -> None:
    source = Path(tradfi.__file__).read_text(encoding="utf-8")
    assert {tradfi.FORM4_CODES[c].lower().replace(" ", "_") for c in "PS"} == {"open_market_buy", "open_market_sale"}
    for tag in ("buyer_initiated", "seller_initiated", "aggressor_buy", "aggressor_sell", "planned_10b5_1"):
        assert f'"{tag}"' in source


def _sequence(insider: tuple, option: tuple, move: float) -> int:
    evidence = [_event("insider_trade", "AAPL", 0.6, insider, age=10 * HOUR, source="sec"),
                _event("options_flow", "AAPL", 0.7, option, age=5 * HOUR, source="alpaca_options")]
    return _fires("rule_informed_trading_sequence", evidence, _move(move))


def test_the_sequence_needs_one_direction_only_when_switched_on(monkeypatch) -> None:
    mixed = (("open_market_sale",), CALL_BUY, 9.0)
    planned = (("open_market_sale", "planned_10b5_1"), PUT_BUY, -9.0)
    agreed = [(("open_market_buy",), CALL_BUY, 9.0), (("open_market_sale",), PUT_BUY, -9.0)]
    assert [_sequence(*c) for c in (mixed, planned, *agreed)] == [1, 1, 1, 1]
    monkeypatch.setenv(sw.SAME_SIDE, "1")
    assert [_sequence(*c) for c in (mixed, planned, *agreed)] == [0, 0, 1, 1]
    assert sw.settings_now() == sw.SAME_SIDE


def test_accumulation_needs_the_other_trades_on_the_same_side(monkeypatch) -> None:
    trigger = _event("options_flow", "AAPL", 0.7, CALL_BUY)
    sided = {tag: [_event("equity_block", "AAPL", 0.7, (tag,), age=HOUR, source="alpaca"), _move(5.0 if tag == "aggressor_buy" else -5.0, age=HOUR)]
             for tag in ("aggressor_buy", "aggressor_sell")}
    unsided = _event("options_flow", "AAPL", 0.7, ("call",))
    rule = "rule_options_darkpool_surge"
    assert _fires(rule, sided["aggressor_buy"], trigger) == _fires(rule, sided["aggressor_sell"], trigger) == 1
    monkeypatch.setenv(sw.SAME_SIDE, "1")
    assert _fires(rule, sided["aggressor_buy"], trigger) == 1
    assert _fires(rule, sided["aggressor_sell"], trigger) == 0
    assert _fires(rule, sided["aggressor_buy"], unsided) == 0


async def _block_score(side: str, notional: float, conditions: str = "") -> float:
    """The score one large trade ends with, from a base of 0.4 and nothing else on it."""
    async def _batch(*_a):
        return [{"score": 0.4}]

    async def _none(*_a):
        return 0.0

    async def _calendar(*_a):
        return {}

    enricher = object.__new__(tradfi.TradFiEnricher)
    enricher.scorer = SimpleNamespace(score_financial_trade_batch=_batch, check_watchlist=_none, track_frequency=_none, get_hawkes_intensity=lambda _d: 1.0,
                                      record_hawkes_event=lambda _d: None)

    async def _execute(*_a, **_k):
        return []

    enricher.redis_client = SimpleNamespace(raw=SimpleNamespace(pipeline=lambda *a, **k: SimpleNamespace(set=lambda *a, **k: None, execute=_execute)))
    enricher._fetch_earnings_calendar = _calendar
    seen = []

    async def _finalize(*args, **kwargs):
        seen.append((args, kwargs))

    enricher._finalize_equity_trade = _finalize
    raw = SimpleNamespace(raw_payload={"ticker": "ACME", "price": 100.0, "volume": notional / 100.0, "side": side, "conditions": conditions}, event_id="e",
                          occurred_at=None)
    await enricher._enrich_equity_trade_batch([raw])
    args, kwargs = seen[0]
    return next(x for x in (*args, *kwargs.values()) if isinstance(x, float) and 0.39 < x <= 1.0)


@pytest.mark.asyncio
@pytest.mark.parametrize("notional,conditions", [(2e6, ""), (9e6, ""), (9e6, "average price")])
async def test_a_large_purchase_is_raised_as_a_sale_is_when_switched_on(monkeypatch, notional, conditions) -> None:
    monkeypatch.delenv(switches.BLOCK_BUYS_AS_SALES, raising=False)
    sale, buy = [await _block_score(s, notional, conditions) for s in ("SELL", "BUY")]
    assert buy < sale
    monkeypatch.setenv(switches.BLOCK_BUYS_AS_SALES, "1")
    assert await _block_score("BUY", notional, conditions) == sale == await _block_score("SELL", notional, conditions)


def test_dear_short_options_before_a_report_are_not_panic() -> None:
    iv = dict(put_25d_iv=0.70, call_25d_iv=0.58, front_atm_iv=0.65, back_atm_iv=0.50)
    assert ss.compute_options_skew_regime("X", **iv)["regime"] == "event_panic_hedging"
    before = ss.compute_options_skew_regime("X", **iv, spans_earnings=True)
    assert before["regime"] == "steep_downside_skew" and before["term_inverted"], "the skew itself is not explained by the report"
    flat = dict(iv, call_25d_iv=0.69)
    assert [ss.compute_options_skew_regime("X", **flat, spans_earnings=s)["regime"] for s in (False, True)] == ["term_inverted", "normal"]


class _Db:
    """A page with panic-like options and two members' purchases; the next report is `report` days away."""

    def __init__(self, report: int) -> None:
        self.report = report

    async def query(self, sql: str, *_args) -> list:
        today = date.today()
        if "option_surface_indicative" in sql:
            return [{"day": today - timedelta(days=1), "atm_iv": 0.65, "iv30": 0.50, "skew_25d": 0.12, "pcr_oi": 1.0, "expiry_days": 9}]
        if "earnings_estimates" in sql:
            return [{"report_date": today + timedelta(days=self.report)}]
        if "congress_trades" in sql:
            return [{"member": m, "side": "buy", "traded_date": today} for m in "AB"]
        return []


@pytest.mark.asyncio
async def test_the_page_uses_them_only_when_switched_on(monkeypatch) -> None:
    async def page(report: int) -> tuple:
        got = await intel_hub.get_stock_signals("ACME", db=_Db(report), redis=None, _user={})
        return got["options_skew"]["regime"], got["policy_convergence"]["congress_buys"]

    for name in (switches.SKEW_KNOWS_EARNINGS, switches.POLICY_NO_CONGRESS_POINTS):
        monkeypatch.delenv(name, raising=False)
    assert await page(5) == ("event_panic_hedging", 2)
    monkeypatch.setenv(switches.SKEW_KNOWS_EARNINGS, "1")
    monkeypatch.setenv(switches.POLICY_NO_CONGRESS_POINTS, "1")
    assert await page(5) == ("steep_downside_skew", 0)
    assert (await page(20))[0] == "event_panic_hedging", "the short options end before the report"


def test_every_lean_switch_has_a_number_no_sum_can_repeat() -> None:
    numbers = sorted(lr.SWITCH_VERSIONS.values())
    assert all(b >= 2 * a for a, b in zip(numbers, numbers[1:])) and numbers[0] > lr.LEAN_VERSION


def test_the_count_of_the_effect_reads_alerts_as_the_rule_does() -> None:
    spec = importlib.util.spec_from_file_location("trade_side_effect", Path(__file__).parents[1] / "scripts" / "trade_side_effect.py")
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    from services.correlation import main as corr

    assert set(script.NEEDS) == set(corr.SAME_SIDE_RULES) and script.MAX_SHARE == tradfi.MAX_TOTAL_LIFT_SHARE
    for rule in corr.SHIPPED_RULES:
        if rule["rule_id"] in script.NEEDS:
            assert tuple(set(c["event_types"]) for c in rule["correlations"]) == script.NEEDS[rule["rule_id"]]
    up = {"type": "market_anomaly", "tags": [], "move": 6.0}
    insider, option = {"type": "insider_trade", "tags": ["open_market_buy"], "move": None}, {"type": "options_flow", "tags": list(CALL_BUY), "move": None}
    name = "rule_informed_trading_sequence"
    assert script.verdict(name, up, [insider, option]) == "kept"
    assert script.verdict(name, up, [insider]).startswith("evidence does not say")
    assert script.verdict(name, up, [dict(insider, tags=["open_market_sale"]), option]) == "evidence points the other way"
    assert script.verdict(name, dict(up, move=None), [insider, option]).startswith("trigger")
    assert script.as_a_sale(0.5, ["aggressor_buy"], 2e6, []) == pytest.approx(0.6)
    assert script.as_a_sale(0.5, ["aggressor_buy"], 9e6, [{"reason": "accumulation_sweep_x1.1"}, {"reason": "watchlist_boost"}]) == pytest.approx(0.65)


@pytest.mark.asyncio
async def test_the_page_comparison_reads_the_page_that_is_served(monkeypatch) -> None:
    spec = importlib.util.spec_from_file_location("page_switch_effect", Path(__file__).parents[1] / "scripts" / "page_switch_effect.py")
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    assert set(script.SWITCHES) == {switches.SKEW_KNOWS_EARNINGS, switches.POLICY_NO_CONGRESS_POINTS}

    async def read(on: str) -> dict:
        for name in script.SWITCHES:
            monkeypatch.setenv(name, "1" if name == on else "0")
        return script.reading(await intel_hub.get_stock_signals("ACME", db=_Db(5), redis=None, _user={}))

    now = await read("")
    said = script.changes([("ACME", now, await read(switches.SKEW_KNOWS_EARNINGS))])
    assert "options: 1 of 1 changed (ACME event_panic_hedging -> steep_downside_skew)" in said[0] and "1 of 1" in said[1]
    said = script.changes([("ACME", now, await read(switches.POLICY_NO_CONGRESS_POINTS))])
    assert "0 of 1" in said[0] and "policy score: 1 of 1" in said[3]
