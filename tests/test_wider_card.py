"""The wider stock card, 17 Dec 2026: the extra SEC measures (shared/utils/valuation_more.py), the market-side blocks
(shared/utils/stock_context.py), and how numbers_job and the stock route carry them."""
from __future__ import annotations

import importlib.util
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from shared.utils import stock_context as sc  # noqa: E402
from shared.utils import valuation_more as vm  # noqa: E402
from shared.utils.valuation import BALANCE_ITEMS, FLOW_ITEMS, VALUATION_TAGS, Figures  # noqa: E402

TODAY = date(2026, 12, 16)


def _fig(flows=None, balances=None, shares=None, as_of=TODAY):
    return Figures(as_of, as_of, dict(flows or {}), dict(balances or {}), shares)


def _load(rel: str, name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# --- the SEC side ---------------------------------------------------------------------------------------------------

def test_new_line_items_are_collected():
    for item in ("rnd", "sga", "acquisitions", "nii", "provision", "nonint_income", "nonint_expense", "premiums"):
        assert item in FLOW_ITEMS
    for item in ("receivables", "inventory", "payables", "goodwill", "intangibles", "liabilities", "retained", "ppe",
                 "deferred_revenue", "rpo", "deposits", "loans"):
        assert item in BALANCE_ITEMS
    for tag in ("ResearchAndDevelopmentExpense", "AccountsReceivableNetCurrent", "RetainedEarningsAccumulatedDeficit",
                "RevenueRemainingPerformanceObligation", "Deposits"):
        assert tag in VALUATION_TAGS


def test_collector_rereads_every_issuer_once_for_the_new_tags():
    src = (ROOT / "services/collector-filings/company_facts.py").read_text(encoding="utf-8")
    assert 'TAGS_ADDED_AT = "2026-12-17' in src


def test_operations_cycle_and_spending_mix():
    fig = _fig({"revenue": 1000.0, "cogs": 600.0, "gross_profit": 400.0, "rnd": 100.0, "sga": 150.0, "capex": 80.0,
                "dep_amort": 40.0, "net_income": 90.0, "pretax": 120.0, "tax": 30.0},
               {"assets": 2000.0, "receivables": 100.0, "inventory": 120.0, "payables": 60.0, "rpo": 1500.0})
    prev = _fig(balances={"rpo": 1000.0})
    o = vm.operations(fig, prev)
    assert o["rnd_to_revenue"] == 10.0 and o["sga_to_revenue"] == 15.0 and o["capex_to_depreciation"] == 2.0
    assert o["receivable_days"] == 36 and o["inventory_days"] == 73 and o["payable_days"] == 36
    assert o["cash_cycle_days"] == 73
    assert o["asset_turnover"] == 0.5 and o["roa"] == 4.5 and o["effective_tax_rate"] == 25.0
    assert o["backlog_growth"] == 50.0 and o["backlog_years_of_revenue"] == 1.5


def test_missing_inventory_is_not_a_zero_cycle():
    o = vm.operations(_fig({"revenue": 1000.0, "cogs": 600.0}, {"receivables": 100.0, "payables": 60.0}), _fig())
    assert o["receivable_days"] == 36 and o["cash_cycle_days"] is None


def test_balance_sheet_book_and_tangible_book():
    b = vm.balance_sheet(_fig(balances={"equity": 500.0, "assets": 2000.0, "goodwill": 200.0, "intangibles": 100.0,
                                        "debt_at": 400.0, "cash": 100.0, "current_assets": 600.0, "current_liabilities": 300.0,
                                        "inventory": 150.0}), 1500.0, 100.0)
    assert b["tangible_book"] == 200.0 and b["price_to_book"] == 3.0 and b["price_to_tangible_book"] == 7.5
    assert b["book_per_share"] == 5.0 and b["goodwill_to_assets"] == 15.0 and b["debt_to_equity"] == 0.8
    assert b["liabilities_to_assets"] == 75.0 and b["quick_ratio"] == 1.5


def test_negative_equity_gives_no_price_to_book():
    b = vm.balance_sheet(_fig(balances={"equity": -50.0, "assets": 100.0}), 1000.0, 10.0)
    assert b["price_to_book"] is None and b["debt_to_equity"] is None


def test_capital_return_and_split_guard():
    fig = _fig({"dividends": 30.0, "buyback": 50.0, "issuance": 10.0, "net_income": 100.0, "cfo": 150.0, "capex": 50.0},
               shares=98.0)
    c = vm.capital_return(fig, _fig(shares=100.0), 1000.0, 98.0)
    assert c["dividend_yield"] == 3.0 and c["net_buyback_yield"] == 4.0 and c["payout_ratio"] == 30.0
    assert c["returned_to_fcf"] == 80.0 and c["share_count_change_1y"] == -2.0
    # a 2-for-1 split between the filings is not a 100% dilution
    assert vm.capital_return(_fig(shares=200.0), _fig(shares=100.0), 1000.0, 200.0)["share_count_change_1y"] is None


def test_altman_z_zones():
    fig = _fig({"op_income": 300.0, "revenue": 2000.0},
               {"assets": 1000.0, "current_assets": 500.0, "current_liabilities": 200.0, "retained": 400.0, "liabilities": 400.0})
    z = vm.altman_z(fig, 2000.0)
    # 1.2*.3 + 1.4*.4 + 3.3*.3 + .6*5 + 1.0*2 = 6.91
    assert z == {"z": 6.91, "zone": "safe"}
    assert vm.altman_z(_fig({"revenue": 1.0}, {"assets": 1.0}), 1.0) is None


def _beneish_year(rev, rec, gp, sga, da, ni, cfo, ca, ppe, assets, liab):
    return _fig({"revenue": rev, "gross_profit": gp, "sga": sga, "dep_amort": da, "net_income": ni, "cfo": cfo},
                {"receivables": rec, "current_assets": ca, "ppe": ppe, "assets": assets, "liabilities": liab})


def test_beneish_flat_company_scores_low_and_stuffed_receivables_warn():
    same = dict(rev=1000.0, rec=100.0, gp=400.0, sga=100.0, da=50.0, ni=80.0, cfo=120.0, ca=400.0, ppe=300.0, assets=1000.0,
                liab=500.0)
    flat = vm.beneish_m(_beneish_year(**same), _beneish_year(**same))
    assert flat["warning"] is False and flat["m"] < -2.0
    stuffed = vm.beneish_m(_beneish_year(**{**same, "rec": 300.0, "ni": 200.0, "cfo": 20.0, "rev": 1400.0}), _beneish_year(**same))
    assert stuffed["warning"] is True


def test_bank_gets_its_own_ratios_and_no_industrial_scores():
    fig = _fig({"nii": 300.0, "nonint_income": 100.0, "nonint_expense": 240.0, "provision": 20.0},
               {"assets": 10000.0, "loans": 6000.0, "deposits": 8000.0, "equity": 1000.0})
    m = vm.more(fig, _fig(), 1200.0, financial=True)
    assert m["altman_z"] is None and m["beneish_m"] is None
    assert m["bank"]["efficiency_ratio"] == 60.0 and m["bank"]["loans_to_deposits"] == 75.0 and m["bank"]["nii_to_assets"] == 3.0
    assert vm.more(fig, _fig(), 1200.0)["bank"] is None


# --- the market side ------------------------------------------------------------------------------------------------

def _days(n, start=TODAY):
    return [start - timedelta(days=i) for i in range(n)][::-1]


def test_positioning():
    si = [{"settlement_date": date(2026, 8, 29), "short_qty": 80.0}, {"settlement_date": date(2026, 11, 30), "short_qty": 100.0,
                                                                        "days_to_cover": 2.5, "change_pct": 5.0}]
    br = [{"day": d, "fee_rate": 0.25, "available": 10_000_001} for d in _days(10)]
    sv = [{"day": d, "short_volume": 40.0, "total_volume": 100.0} for d in _days(60)]
    ftd = [{"settle_day": TODAY - timedelta(days=3), "quantity": 1000.0, "price": 20.0}]
    p = sc.positioning(si, br, sv, ftd, [TODAY - timedelta(days=1)], 1000.0, TODAY)
    assert p["short_pct_shares"] == 10.0 and p["days_to_cover"] == 2.5 and p["short_change_3m_pct"] == 25.0
    assert p["borrow_plenty"] is True and p["borrow_available"] is None and p["borrow_fee_pct"] == 0.25
    assert p["short_volume_share_5d"] == 40.0 and p["fails_30d_value"] == 20000 and p["regsho_listed"] is True


def test_positioning_ignores_rows_after_the_card_day_and_is_none_without_data():
    later = [{"settlement_date": TODAY + timedelta(days=1), "short_qty": 5.0}]
    assert sc.positioning(later, [], [], [], [], 100.0, TODAY) is None


def test_ownership_uses_only_filings_public_by_the_day():
    rows = [{"period": date(2026, 6, 30), "holders": 900, "shares": 500.0, "public_day": date(2026, 8, 14)},
            {"period": date(2026, 9, 30), "holders": 950, "shares": 550.0, "public_day": date(2026, 11, 14)},
            {"period": date(2026, 12, 31), "holders": 1, "shares": 1.0, "public_day": date(2027, 2, 14)}]
    o = sc.ownership(rows, [], 1000.0, TODAY)
    assert o["institution_holders"] == 950 and o["institution_holders_change"] == 50
    assert o["institution_shares_change_pct"] == 10.0 and o["institution_pct_shares"] == 55.0


def test_insiders_and_earnings_record():
    i = sc.insiders({"through": date(2026, 9, 30), "buy_value": 1_000_000, "sell_value": 250_000, "buyers": 2, "sellers": 1},
                    {"notices": 3, "value": 5e6, "sellers": 2})
    assert i["insider_net_value_1y"] == 750000 and i["planned_sale_notices_90d"] == 3
    assert sc.insiders(None, None) is None
    # Code review, 17 Dec 2026: a failed Form 4 read beside a Form 144 notice showed $0 of insider buying and selling.
    lost = sc.insiders(None, {"notices": 3, "value": 5e6, "sellers": 2}, failed=("insider",))
    assert lost["insider_net_value_1y"] is None and lost["insider_buy_value_1y"] is None and lost["planned_sale_notices_90d"] == 3
    assert sc.blocks({"form144": {"notices": 1}, sc.FAILED: ("insider",)}, None, None, TODAY)["insiders"]["insider_net_value_1y"] is None
    assert sc.insiders({"buy_value": 1.0}, None, failed=("insider", "form144")) is None
    surprises = [{"period": date(2026, m, 28), "eps_actual": a, "eps_estimate": 1.0, "surprise_pct": (a - 1) * 100}
                 for m, a in ((3, 0.9), (6, 1.1), (9, 1.2))]
    e = sc.earnings_record(surprises, TODAY)
    assert e["beats"] == 2 and e["streak"] == 2 and e["last_surprise_pct"] == pytest.approx(20.0)


def test_options_percentile_needs_history_and_fresh_reading():
    rows = [{"day": d, "atm_iv": 0.30 + 0.001 * k, "call_volume": 100.0, "put_volume": 50.0, "put_call_ratio": 0.5}
            for k, d in enumerate(_days(200))]
    o = sc.options(rows, 25.0, TODAY)
    assert o["implied_vol_percentile_1y"] == 100 and o["implied_minus_realized"] == pytest.approx(24.9, abs=0.1)
    assert o["put_call_ratio_20d"] == 0.5
    assert sc.options(rows[-50:], 25.0, TODAY)["implied_vol_percentile_1y"] is None
    assert sc.options(rows, 25.0, TODAY + timedelta(days=10)) is None


def test_attention_against_usual():
    wiki = [{"day": d, "views": 300.0 if (TODAY - d).days < 7 else 100.0} for d in _days(90)]
    retail = [{"day": d, "source": "apewisdom_all", "mentions": 10.0} for d in _days(30)]
    a = sc.attention(wiki, retail, {"n7": 14, "n90": 90}, TODAY)
    assert a["page_views_vs_usual"] > 2.0 and a["posts_vs_usual"] == 1.0 and a["news_vs_usual"] == 2.0
    assert sc.attention([], [], None, TODAY) is None


# --- the job and the route ------------------------------------------------------------------------------------------

def test_job_groups_context_and_reads_are_bounded():
    job = _load("services/agents/numbers_job.py", "numbers_job_wider")
    g = job.group_context({"insider": [{"ticker": "aa", "buy_value": 1}], "regsho": [{"ticker": "AA", "list_date": TODAY}],
                           "iv": [{"ticker": "AA", "day": TODAY}]})
    assert g["AA"]["insider"]["buy_value"] == 1 and g["AA"]["regsho"] == [TODAY] and len(g["AA"]["iv"]) == 1
    for name, sql in job._CONTEXT_SQL.items():
        assert "ANY($1::text[])" in sql and "$2::date" in sql, name      # every read: the chunk's tickers and a date bound


def test_route_passes_the_new_blocks():
    src = (ROOT / "services/api_gateway/routes/stock_numbers.py").read_text(encoding="utf-8")
    for k in ("operations", "balance_sheet", "capital_return", "altman_z", "beneish_m", "bank", "positioning", "ownership",
              "insiders", "earnings_record", "options", "attention"):
        assert f'"{k}"' in src
