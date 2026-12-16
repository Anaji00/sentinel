"""The trader numbers view's calculations (shared/utils/valuation.py, 16 Dec 2026).

Made-up filings with known answers: point in time, missing stays missing, losses have no multiple, the cross search is right,
and the scorecard ranks the way its signs say.
"""
from datetime import date, timedelta

import pytest

from shared.utils import valuation as v
from shared.utils.fundamentals_pit import Fact


def _q(concept, end, value, filed, months=3):
    start = end - timedelta(days=91 if months == 3 else 364)
    return Fact(concept, start, end, value, filed, f"a-{concept}-{end}")


def _bal(concept, end, value, filed):
    return Fact(concept, None, end, value, filed, f"b-{concept}-{end}")


QUARTERS = [date(2025, 12, 31), date(2026, 3, 31), date(2026, 6, 30), date(2026, 9, 30)]


def _company(rev=100.0, ni=10.0, op=15.0, cfo=14.0, capex=4.0, da=3.0, interest=1.0, shares=100.0):
    facts = []
    for k, e in enumerate(QUARTERS):
        filed = e + timedelta(days=35)
        facts += [_q("Revenues", e, rev, filed), _q("NetIncomeLoss", e, ni, filed), _q("OperatingIncomeLoss", e, op, filed),
                  _q("NetCashProvidedByUsedInOperatingActivities", e, cfo, filed),
                  _q("PaymentsToAcquirePropertyPlantAndEquipment", e, capex, filed),
                  _q("DepreciationDepletionAndAmortization", e, da, filed), _q("InterestExpense", e, interest, filed),
                  _q("GrossProfit", e, rev * 0.4, filed),
                  _q("WeightedAverageNumberOfDilutedSharesOutstanding", e, shares, filed),
                  _bal("Assets", e, 1000.0, filed), _bal("StockholdersEquity", e, 500.0, filed),
                  _bal("CashAndCashEquivalentsAtCarryingValue", e, 50.0, filed), _bal("LongTermDebtNoncurrent", e, 200.0, filed),
                  _bal("AssetsCurrent", e, 300.0, filed), _bal("LiabilitiesCurrent", e, 150.0, filed)]
    return facts


def test_trailing_figures_and_multiples():
    fig = v.figures_at(v.prepare(_company()), date(2026, 12, 1))
    assert fig.flows["revenue"] == 400 and fig.flows["capex"] == 16 and fig.shares == 100
    d = v.derived(fig)
    assert d["ebitda"] == 4 * 15 + 4 * 3 and d["fcf"] == 4 * 14 - 16 and d["net_debt"] == 150
    m = v.multiples(d, 800.0)
    assert m["pe"] == pytest.approx(800 / 40) and m["ev"] == 950 and m["ev_ebitda"] == pytest.approx(950 / 72)
    assert m["p_fcf"] == pytest.approx(800 / 40) and d["interest_coverage"] == pytest.approx(60 / 4)


def test_a_filing_counts_only_from_the_day_it_was_filed():
    p = v.prepare(_company())
    before = v.figures_at(p, QUARTERS[-1] + timedelta(days=34))
    after = v.figures_at(p, QUARTERS[-1] + timedelta(days=35))
    # Three quarters known the day before: no trailing year yet, rather than three quarters passed off as twelve months.
    assert "revenue" not in before.flows and before.period_end is None
    assert after.flows["revenue"] == 400 and after.period_end == QUARTERS[-1]


def test_a_loss_has_no_pe_and_missing_capex_has_no_free_cash_flow():
    facts = [f for f in _company(ni=-5.0) if f.concept != "PaymentsToAcquirePropertyPlantAndEquipment"]
    d = v.derived(v.figures_at(v.prepare(facts), date(2026, 12, 1)))
    m = v.multiples(d, 800.0)
    assert m["pe"] is None and d["fcf"] is None and m["p_fcf"] is None and m["fcf_yield"] is None


def test_growth_needs_two_positive_years():
    assert v.growth({"revenue": 110, "eps": 1.1, "fcf": -1}, {"revenue": 100, "eps": 1.0, "fcf": 2})["fcf_growth"] is None
    g = v.growth({"revenue": 110, "eps": 1.1, "fcf": 3}, {"revenue": 100, "eps": 1.0, "fcf": 2})
    assert g["revenue_growth"] == pytest.approx(0.1) and g["fcf_growth"] == pytest.approx(0.5)


def test_piotroski_scores_only_when_enough_tests_can_be_scored():
    p = v.prepare(_company())
    now = v.figures_at(p, date(2026, 12, 1))
    thin = v.Figures(date(2025, 12, 1), None, {}, {}, None)
    assert v.piotroski(now, thin) is None
    got = v.piotroski(now, now)
    assert got is not None and got["of"] >= 7 and got["tests"]["positive_operating_cash"] is True


def test_the_golden_cross_is_found_and_trend_read():
    days = [date(2025, 1, 1) + timedelta(days=i) for i in range(400)]
    closes = [100.0 - 0.1 * i for i in range(250)] + [75.0 + 0.5 * i for i in range(150)]
    px = v.price_block(days, closes, closes, closes, [1.0] * 400, {})
    assert px["last_cross"]["kind"] == "golden" and px["trend"] == "up"
    assert px["rsi14"] == 100


def test_revisions_compare_the_same_report():
    today = date(2026, 12, 16)
    q = (2026, 4)
    # The expected report date moved from 20 to 27 January between snapshots: still the same quarter.
    snaps = [(today - timedelta(days=95), date(2027, 1, 20), 1.00, q), (today - timedelta(days=31), date(2027, 1, 20), 1.05, q),
             (today, date(2027, 1, 27), 1.10, q), (today, date(2026, 11, 1), 9.0, (2026, 3)), (today, date(2027, 4, 25), 2.0, (2027, 1))]
    got = v.revisions(snaps, today)
    assert got["report_date"] == "2027-01-27"
    assert got["change_30d"] == pytest.approx(4.8, abs=0.1) and got["change_90d"] == pytest.approx(10.0)


def test_debt_needs_its_long_term_line_and_a_bank_has_no_enterprise_value():
    facts = [f for f in _company() if f.concept != "LongTermDebtNoncurrent"]
    d = v.derived(v.figures_at(v.prepare(facts), date(2026, 12, 1)))
    assert d["debt"] is None and d["net_debt"] is None
    assert v.multiples(d, 800.0)["ev"] is None, "no net debt: no EV, rather than EV passed off as market cap"
    full = v.derived(v.figures_at(v.prepare(_company()), date(2026, 12, 1)))
    bank = v.multiples(full, 800.0, financial=True)
    assert bank["ev"] is None and bank["ev_ebitda"] is None and bank["pe"] == pytest.approx(20.0)


def test_scorecard_signs_and_missing_measures():
    rows = {"CHEAP": {"pe": 5.0, "earnings_yield": 0.2, "ev_sales": 1.0}, "DEAR": {"pe": 50.0, "earnings_yield": 0.02, "ev_sales": 9.0},
            "BLANK": {"pe": None}}
    card = v.scorecard(rows)
    assert card["CHEAP"]["value"] > card["DEAR"]["value"] and card["BLANK"]["value"] is None
    assert card["CHEAP"]["growth"] is None, "a part with too few measures is blank, not zero"
    by_sector = v.scorecard(rows, {"CHEAP": "A", "DEAR": "B", "BLANK": "A"})
    assert by_sector["DEAR"]["value"] == 50


def test_against_its_own_past_needs_enough_history():
    assert v.percentile_of(10.0, [8.0] * 5) is None
    assert v.percentile_of(10.0, [8.0] * 6 + [12.0] * 6) == 50


def test_assemble_builds_a_card_with_history():
    days = [date(2021, 1, 4) + timedelta(days=i) for i in range(0, 2160)]
    closes = [20.0 + 0.001 * i for i in range(len(days))]
    card = v.assemble(v.prepare(_company()), days, closes, closes, closes, [1e6] * len(days), {}, [])
    assert card["valuation"]["pe"] is not None and card["business"]["fcf_margin"] == pytest.approx(10.0)
    assert card["against_own_past"]["pe"]["points"] > 0
    assert set(card["flat"]) >= {"pe", "roic", "ret_12_1"}


def test_debt_from_the_annual_report_only_is_used_with_cash_from_the_same_date():
    """Caterpillar and Chevron tag long-term debt in the 10-K only (16 Dec 2026): a 200-day limit left 800 stocks without EV."""
    year_end = date(2025, 12, 31)
    filed = date(2026, 2, 13)
    facts = [f for f in _company() if f.concept not in ("LongTermDebtNoncurrent", "CashAndCashEquivalentsAtCarryingValue")]
    facts += [_bal("LongTermDebtNoncurrent", year_end, 300.0, filed), _bal("CashAndCashEquivalentsAtCarryingValue", year_end, 40.0, filed),
              _bal("CashAndCashEquivalentsAtCarryingValue", QUARTERS[-1], 90.0, QUARTERS[-1] + timedelta(days=35))]
    fig = v.figures_at(v.prepare(facts), date(2026, 12, 15))
    d = v.derived(fig)
    assert fig.debt_end == year_end and d["debt"] == 300 and d["net_debt"] == 260, "cash at the debt's own date, not the later 90"
    assert v.figures_at(v.prepare(facts), date(2027, 3, 1)).debt_end is None, "over 400 days old: unknown"


def test_ebitda_falls_back_to_pretax_plus_interest_without_an_operating_line():
    end = QUARTERS[-1]
    facts = [f for f in _company() if f.concept != "OperatingIncomeLoss"]
    facts += [_q("IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest", e, 12.0,
                 e + timedelta(days=35)) for e in QUARTERS]
    d = v.derived(v.figures_at(v.prepare(facts), end + timedelta(days=40)))
    assert d["ebitda"] == 4 * (12 + 1 + 3) and d["operating_margin"] is None, "EBIT from pre-tax plus interest; no margin invented"
