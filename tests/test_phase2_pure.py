"""Phase 2, pure parts: Net-of-Reality accruals, order timing and routing rules, close types, and the combined microstructure report."""
import math
import random
from datetime import time
from types import SimpleNamespace

import pytest

from shared.utils import execution_policy as ex
from shared.utils import microstructure as ms
from shared.utils import net_of_reality as nr
from shared.utils import position_lifecycle as pl


# -- net of reality --------------------------------------------------------------------------------------------------------------

def test_borrow_is_a_yearly_percent_over_360_per_calendar_day():
    usd, missing = nr.borrow_accrual({"A": -10_000.0, "B": 5_000.0, "C": -1_000.0}, {"A": 3.6, "B": 7.2, "C": None}, days=3)
    assert usd == pytest.approx(10_000 * 0.036 / 360 * 3 + 5_000 * 0.072 / 360 * 3)
    assert missing == ["C"]                                   # no fee is invented for it


def test_regulatory_fees_are_on_sales_with_the_per_trade_cap():
    assert nr.regulatory_fees([(100.0, 50.0)]) == pytest.approx(5_000 * 20.60e-6 + 100 * 0.000195)
    big = nr.regulatory_fees([(1_000_000.0, 1.0)])
    assert big == pytest.approx(1_000_000 * 20.60e-6 + nr.TAF_MAX_PER_TRADE)
    assert nr.regulatory_fees([(0.0, 10.0), (5.0, float("nan"))]) == 0.0


def test_impact_skips_and_counts_what_the_model_could_not_estimate():
    usd, unknown = nr.impact_usd([{"usd": 2_000.0, "impact_bps": 5.0}, {"usd": 1_000.0, "impact_bps": None}])
    assert usd == pytest.approx(1.0) and unknown == 1


def test_dividends_are_signed():
    assert nr.dividend_cash({"L": 10.0, "S": -4.0, "N": 3.0}, {"L": 0.5, "S": 1.0}) == pytest.approx(5.0 - 4.0)


def test_net_series_accumulates_and_says_when_a_part_is_missing():
    rows = nr.net_series([{"day": "d1", "equity": 100.0, "borrow": 1.0, "impact": 0.5, "fees": 0.1, "dividends": 0.0},
                          {"day": "d2", "equity": 101.0, "borrow": 1.0, "impact": None, "fees": 0.0, "dividends": 0.4}])
    assert rows[0]["net_equity"] == pytest.approx(98.4) and rows[0]["complete"]
    assert rows[1]["net_equity"] == pytest.approx(101.0 - 2.6 + 0.4) and not rows[1]["complete"] and rows[1]["unmeasured"] == ["impact"]


# -- execution policy ------------------------------------------------------------------------------------------------------------

def test_rebalance_after_defaults_and_stays_out_of_the_open_and_close():
    assert ex.rebalance_after(None) == ex.rebalance_after("soon") == time(10, 15)
    assert ex.rebalance_after("11:00") == time(11, 0)
    assert ex.rebalance_after("09:00") == time(9, 40) and ex.rebalance_after("15:59") == time(15, 45)


def test_only_risk_reducing_orders_are_hurried():
    plans = [SimpleNamespace(symbol=s, reason=r) for s, r in
             [("A", "flip-close"), ("A", "flip-open"), ("B", "close"), ("C", "trim"), ("D", "add"), ("E", "close"), ("B", "open")]]
    urgent, routine = ex.split_by_urgency(plans, ["b", "c", "d"])
    assert [(p.symbol, p.reason) for p in urgent] == [("A", "flip-close"), ("B", "close"), ("C", "trim")]
    assert ("D", "add") in [(p.symbol, p.reason) for p in routine] and len(urgent) + len(routine) == len(plans)


def test_the_adaptive_offset_only_tightens_the_old_flat_one():
    assert ex.adaptive_offset(None) == ex.adaptive_offset(float("nan")) == 0.005
    assert ex.adaptive_offset(1.0) == 0.001 and ex.adaptive_offset(20.0) == pytest.approx(0.003) and ex.adaptive_offset(500.0) == 0.005


def test_crumbling_quote_needs_a_leaning_book_and_adverse_flow():
    assert ex.crumbling_quote("buy", -0.8, -2.5) and ex.crumbling_quote("sell", 0.8, 2.5)
    assert ex.crumbling_quote("buy", -0.8, None, vpin=0.9, vpin_direction=-0.4)
    assert not ex.crumbling_quote("buy", -0.8, None) and not ex.crumbling_quote("buy", 0.8, -3.0) and not ex.crumbling_quote("buy", None, -3.0)


def test_slicing_starts_above_the_participation_limit():
    assert ex.slice_count(300.0, 20_000.0) == 1 and ex.slice_count(301.0, 20_000.0) == 2
    assert ex.slice_count(1e9, 20_000.0) == ex.MAX_SLICES and ex.slice_count(500.0, None) == 1


@pytest.mark.parametrize("qty,n,whole", [(37.0, 5, True), (3.0, 8, True), (1.234567, 4, False), (0.000002, 5, False)])
def test_slices_add_up_exactly_and_are_never_empty(qty, n, whole):
    for seed in range(50):
        lots = ex.slice_quantities(qty, n, random.Random(seed), whole)
        assert sum(lots) == pytest.approx(qty, abs=1e-9) and all(q > 0 for q in lots) and len(lots) <= n
        if whole:
            assert all(q == int(q) for q in lots)


def test_waits_are_seeded_positive_and_capped():
    waits = ex.inter_arrival_seconds(200, 10.0, random.Random(1))
    assert len(waits) == 199 and all(0 <= w <= 40.0 for w in waits) and ex.inter_arrival_seconds(1, 10.0, random.Random(1)) == []


# -- close types -----------------------------------------------------------------------------------------------------------------

def test_close_types():
    assert pl.exit_reason("open") is None and pl.exit_reason("add", "8-K item 4.02") is None
    assert pl.exit_reason("close") == pl.ExitReason.REBALANCE and pl.exit_reason("flip-close") == pl.ExitReason.THESIS_FLIP
    assert pl.exit_reason("trim", "8-K item 4.02") == pl.ExitReason.VETO_8K
    assert pl.exit_reason("close", "adverse peer divergence 3.4 sigma") == pl.ExitReason.VETO_DIVERGENCE
    assert pl.exit_reason("close", "8-K item 1.03", killed=True) == pl.ExitReason.MANUAL_KILL


def test_the_distribution_shows_every_type_and_what_was_never_recorded():
    got = pl.distribution(["REBALANCE", "REBALANCE", None, "VETO_8K"])
    assert got["REBALANCE"] == 2 and got["VETO_8K"] == 1 and got["unrecorded"] == 1 and got["STOP_LOSS"] == 0


# -- the combined microstructure report ------------------------------------------------------------------------------------------

KEYS = {"mode", "ofi_z", "vpin", "microprice_skew", "estimated_spread_bps", "yang_zhang_vol", "iceberg_levels", "toxicity_regime"}


def _bars(n=60):
    rng, out, px = random.Random(7), [], 100.0
    for _ in range(n):
        o = px * math.exp(rng.gauss(0, 0.002))
        c = o * math.exp(rng.gauss(0, 0.003))
        out.append((o, max(o, c) * 1.002, min(o, c) * 0.998, c, 1000.0 + rng.random() * 500))
        px = c
    return out


def test_bar_mode_reports_every_key_and_ticks_add_to_it():
    ms.reset()
    ms.observe_bars("ABC", _bars())
    bar = ms.get_microstructure_state("abc").as_report()
    assert set(bar) == KEYS and bar["mode"] == "bar" and bar["microprice_skew"] is None
    assert bar["vpin"] is not None and bar["estimated_spread_bps"] is not None and bar["yang_zhang_vol"] is not None
    ms.observe_quote("ABC", 1000.0, 99.99, 100.0, 100.01, 300.0)
    tick = ms.get_microstructure_state("ABC", now=1001.0).as_report()
    assert set(tick) == KEYS and tick["mode"] == "tick" and tick["microprice_skew"] == pytest.approx(-0.5)
    assert tick["vpin"] == bar["vpin"] and tick["yang_zhang_vol"] == bar["yang_zhang_vol"]          # kept, not lost, when ticks arrive
    assert tick["estimated_spread_bps"] == pytest.approx(2.0, rel=1e-3)                             # the live quote
    stale = ms.get_microstructure_state("ABC", now=1000.0 + ms.TICK_FRESH_SEC + 1).as_report()
    assert stale["mode"] == "bar"
    ms.reset()


def test_nothing_is_guessed_without_data():
    ms.reset()
    assert ms.get_microstructure_state("NONE") is None
