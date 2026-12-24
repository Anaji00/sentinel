"""Every name a stock-page rule waits for must be one its producer emits.

On 23 Dec 2026 the 13F penalty waited for a regime called "crowded_long_unwind_risk" that nothing produced, the portfolio radar read "score" from a
conviction that has "conviction_score", and the smart-money reading asked for a squeeze key that did not exist. None of it raised: a missing key read
as the default and a misspelled regime as "no match", so the rules were silently off. The hand-written dicts in the older tests had the misspelling too.

The stock route runs here on real producers whose results record what is asked of them: a key they lack, or a regime they never emit, fails.
"""
from __future__ import annotations

import ast
import asyncio
import inspect
import textwrap
from datetime import date, timedelta
from typing import Any, Dict, List, Set, Tuple

import pytest

from services.api_gateway.routes import intel_hub
from shared.utils import stock_signals as ss
from shared.utils import user_intel as ui

PRODUCERS = {
    ss: ("compute_squeeze_stress_score", "compute_options_skew_regime", "summarize_13f_crowding", "detect_stock_trend_and_regime",
         "synthesize_stock_conviction", "compute_smart_money_divergence", "detect_cross_domain_lead_lag_anomalies",
         "detect_policy_catalyst_convergence", "compute_early_warning_radar"),
    ui: ("compute_lobbying_contract_roi", "compute_physical_disruption_beta", "synthesize_cross_domain_context", "build_stock_event_stack"),
}


def _regimes(fn: Any) -> Set[str]:
    """Every string a producer can put in its `regime`, read from its source."""
    out: Set[str] = set()
    for node in ast.walk(ast.parse(textwrap.dedent(inspect.getsource(fn)))):
        values: List[ast.AST] = []
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "regime" for t in node.targets):
            values.append(node.value)
        if isinstance(node, ast.Dict):
            values += [v for k, v in zip(node.keys, node.values) if isinstance(k, ast.Constant) and k.value == "regime"]
        while values:
            v = values.pop()
            if isinstance(v, ast.IfExp):
                values += [v.body, v.orelse]
            elif isinstance(v, ast.Constant) and isinstance(v.value, str):
                out.add(v.value)
    return out


class _Regime(str):
    """A regime that keeps what it is compared with, through str(), lower() and `or`."""
    emitted: Set[str]
    asked: Set[Tuple[str, str]]
    producer: str

    def __eq__(self, other: object) -> bool:
        if isinstance(other, str) and other not in self.emitted:
            self.asked.add((self.producer, other))
        return str.__eq__(self, other)

    def __ne__(self, other: object) -> bool:
        return not self == other

    __hash__ = str.__hash__

    def __str__(self) -> str:
        return self

    def lower(self) -> str:
        return self

    def strip(self, *_: Any) -> str:
        return self


class _Result(dict):
    missing: Set[Tuple[str, str]]
    producer: str

    def get(self, key: Any, default: Any = None) -> Any:
        if key not in self:
            self.missing.add((self.producer, key))
        return dict.get(self, key, default)


def _watch(monkeypatch: pytest.MonkeyPatch, force: Dict[str, str]) -> Tuple[Set[Tuple[str, str]], Set[Tuple[str, str]]]:
    """Wrap every producer. `force` replaces a producer's regime, so each branch behind one can be reached."""
    missing: Set[Tuple[str, str]] = set()
    asked: Set[Tuple[str, str]] = set()
    for module, names in PRODUCERS.items():
        for name in names:
            real = getattr(module, name)
            emitted = _regimes(real) | {"", "None"}

            def wrapped(*args: Any, _real: Any = real, _name: str = name, _emitted: Set[str] = emitted, **kwargs: Any) -> _Result:
                got = _Result(_real(*args, **kwargs))
                got.missing, got.producer = missing, _name
                if "regime" in got:
                    regime = _Regime(force.get(_name, dict.__getitem__(got, "regime")))
                    regime.emitted, regime.asked, regime.producer = _emitted, asked, _name
                    got["regime"] = regime
                return got

            monkeypatch.setattr(module, name, wrapped)
    return missing, asked


class _Redis:
    async def get(self, _key: str) -> None:
        return None


class _Db:
    """A stock with something in every table the rules read."""

    async def query(self, sql: str, *_: Any) -> List[Dict[str, Any]]:
        today = date.today()
        rows: Dict[str, List[Dict[str, Any]]] = {
            "FROM short_interest": [{"days_to_cover": 9.0, "change_pct": 20.0}],
            "FROM borrow_rates": [{"fee_rate": 60.0}],
            "FROM option_surface_indicative": [{"atm_iv": 0.60, "iv30": 0.45, "skew_25d": 0.12, "pcr_oi": 1.5}],
            "FROM insider_transactions": [{"ticker": "ACME", "side": "S", "insider_name": n, "trade_date": today - timedelta(days=3),
                                           "value_usd": 2e6, "is_10b5_1": False} for n in ("CEO", "CFO", "COO", "CTO")],
            "FROM inst_holdings_13f": [{"period": date(2026, 9, 30), "holders": 300, "shares": 9e8, "filers": 8000},
                                       {"period": date(2026, 6, 30), "holders": 400, "shares": 9e8, "filers": 8000}],
            "FROM lobbying_shocks": [{"current_spend_usd": 400_000.0}],
            "FROM material_federal_contracts": [{"award_usd": 24_000_000.0}],
            "FROM federal_register_inspection": [{"is_material": True}],
            "FROM daily_bars": [{"close": 100.0 - 0.4 * k + (k % 3), "volume": 1e6 + 1e4 * (k % 5)} for k in range(65)],
            "FROM earnings_estimates": [{"report_date": today + timedelta(days=5)}],
        }
        return next((r for table, r in rows.items() if table in sql), [])


SKEWS = sorted(_regimes(ss.compute_options_skew_regime))
TRENDS = sorted(_regimes(ss.detect_stock_trend_and_regime))
CROWDS = sorted(_regimes(ss.summarize_13f_crowding))


def test_the_vocabularies_are_read_from_the_producers() -> None:
    assert SKEWS == ["event_panic_hedging", "normal", "steep_downside_skew", "term_inverted", "upside_call_chase"]
    assert "distribution_breakdown" in TRENDS and CROWDS == ["crowded_exit_risk", "normal", "unknown"]
    assert set(ss.PANIC_SKEW + ss.PUT_SKEW + ss.CALL_SKEW) <= set(SKEWS)


def test_every_name_the_stock_rules_wait_for_is_emitted(monkeypatch: pytest.MonkeyPatch) -> None:
    problems: Set[Tuple[str, str]] = set()
    cases = [(s, "normal", "distribution_breakdown") for s in SKEWS] + [("event_panic_hedging", c, "mean_reverting_chop") for c in CROWDS]
    cases += [("normal", "crowded_exit_risk", t) for t in TRENDS]
    for skew, crowd, trend in cases:
        with monkeypatch.context() as m:
            missing, asked = _watch(m, {"compute_options_skew_regime": skew, "summarize_13f_crowding": crowd, "detect_stock_trend_and_regime": trend})
            pack = asyncio.run(intel_hub.get_stock_signals("ACME", db=_Db(), redis=_Redis(), _user={}))
            ui.scan_cross_domain_opportunities([pack])
            problems |= missing | asked
    assert not problems, f"(producer, name it never emits): {sorted(problems)}"


def test_the_radar_reads_the_conviction_it_is_given() -> None:
    scan = ui.scan_cross_domain_opportunities([
        {"ticker": "UP", "conviction": {"conviction_score": 40.0, "veto_gates": []}},
        {"ticker": "FLAT", "conviction": {"conviction_score": 0.0, "veto_gates": []}},
        {"ticker": "DOWN", "conviction": {"conviction_score": -40.0, "veto_gates": []}},
    ])
    assert [(x["ticker"], x["conviction_score"]) for x in scan["asymmetric_longs"]] == [("UP", 70.0)]
    assert [(x["ticker"], x["conviction_score"]) for x in scan["fragile_shorts_or_avoids"]] == [("DOWN", 30.0)]


def test_unmeasured_shorting_is_not_read_as_few_shorts() -> None:
    nothing = ss.compute_squeeze_stress_score("X")
    assert nothing["has_data"] is False
    assert "short_sellers" not in ss.compute_smart_money_divergence("X", squeeze=nothing)["cohorts"]
    quiet = ss.compute_squeeze_stress_score("X", days_to_cover=1.0)
    assert ss.compute_smart_money_divergence("X", squeeze=quiet)["cohorts"]["short_sellers"] == 0.35


def test_the_swing_and_the_smart_money_reading_use_this_stocks_own_data() -> None:
    pack = asyncio.run(intel_hub.get_stock_signals("ACME", db=_Db(), redis=_Redis(), _user={}))
    assert set(pack["smart_money_divergence"]["cohorts"]) == {"insiders", "institutions_13f", "options_desk", "short_sellers"}
    # 28 is the stand-in for a stock with no volatility known; every page showed it until 23 Dec 2026.
    blank = ss.compute_regime_conditioned_move_band("ACME")
    assert pack["expected_move_band"]["base_symmetric_move_pct"] != blank["base_symmetric_move_pct"]


def test_holder_change_is_against_the_filers_of_each_quarter() -> None:
    now, before = {"holders": 420, "filers": 8400}, {"holders": 400, "filers": 8000}
    assert ss.summarize_13f_crowding("X", latest=now, previous=before)["holder_change_pct"] == 0.0
    assert ss.summarize_13f_crowding("X", latest=now)["holder_change_pct"] is None


def test_crowding_warns_and_never_votes() -> None:
    calm = ss.summarize_13f_crowding("X", days_to_exit=4.0, exit_percentile=0.5)
    packed = ss.summarize_13f_crowding("X", days_to_exit=60.0, exit_percentile=0.93)
    assert (calm["regime"], packed["regime"]) == ("normal", "crowded_exit_risk")
    assert ss.summarize_13f_crowding("X", days_to_exit=60.0)["regime"] == "unknown"
    assert "institutions_13f" not in ss.compute_smart_money_divergence("X", crowding_13f=packed)["cohorts"]
    assert "crowding_13f" not in inspect.signature(ss.synthesize_stock_conviction).parameters
