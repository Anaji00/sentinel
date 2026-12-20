"""
shared/utils/valuation_more.py

The wider stock card (17 December 2026, reports/Wider stock card - 17 Dec.md): how a company spends and turns over its money,
its balance sheet, what it returns to shareholders, two published accounting-risk scores, and a bank's own ratios. Every figure
comes from SEC filings as filed by the card's day (shared/utils/valuation.py figures_at), so nothing here looks ahead.

Description, not a signal: none of these is in the five-part scorecard or read by the trader. Pure: no I/O.
"""
from __future__ import annotations

from typing import Dict, Mapping, Optional

from shared.utils.valuation import Figures

DAYS_YEAR = 365.0
SPLIT_LIKE = (0.53, 1.9)                 # a share count that halves or doubles in a year is a split, not dilution
# Altman (1968) zones for the original public-manufacturer Z; Beneish (1999) 8-variable cut-off.
ALTMAN_DISTRESS, ALTMAN_SAFE = 1.81, 2.99
BENEISH_FLAG = -1.78

Block = Dict[str, Optional[float]]


def _div(a: Optional[float], b: Optional[float]) -> Optional[float]:
    return a / b if a is not None and b not in (None, 0) else None


def _pos_div(a: Optional[float], b: Optional[float]) -> Optional[float]:
    """a / b only when b is positive: a ratio over a negative base (equity, earnings, cash flow) reads backwards."""
    return a / b if a is not None and b is not None and b > 0 else None


def _r(x: Optional[float], nd: int = 2) -> Optional[float]:
    return None if x is None else round(x, nd)


def _pct(x: Optional[float]) -> Optional[float]:
    return None if x is None else round(100.0 * x, 1)


def _liabilities(b: Mapping[str, float]) -> Optional[float]:
    """Total liabilities as filed, else assets less equity (many filers tag only the balance sheet's total)."""
    if "liabilities" in b:
        return b["liabilities"]
    if "assets" in b and "equity" in b:
        return b["assets"] - b["equity"]
    return None


def operations(fig: Figures, prev: Figures) -> Block:
    """Spending mix, turnover and the working-capital cycle, over the trailing year and the latest balance sheet."""
    f, b = fig.flows, fig.balances
    rev, cogs, assets = f.get("revenue"), f.get("cogs"), b.get("assets")
    if cogs is None and rev is not None and "gross_profit" in f:
        cogs = rev - f["gross_profit"]
    rec_days = _pos_div(b.get("receivables"), rev)
    inv_days = _pos_div(b.get("inventory"), cogs)
    pay_days = _pos_div(b.get("payables"), cogs)
    pretax, tax = f.get("pretax"), f.get("tax")
    deferred, deferred_prev = b.get("deferred_revenue"), prev.balances.get("deferred_revenue")
    rpo, rpo_prev = b.get("rpo"), prev.balances.get("rpo")
    da = f.get("dep_amort")
    return {
        "rnd_to_revenue": _pct(_pos_div(f.get("rnd"), rev)),
        "sga_to_revenue": _pct(_pos_div(f.get("sga"), rev)),
        "capex_to_revenue": _pct(_pos_div(f.get("capex"), rev)),
        "capex_to_depreciation": _r(_pos_div(f.get("capex"), da)),
        "acquisitions_to_revenue": _pct(_pos_div(f.get("acquisitions"), rev)),
        "asset_turnover": _r(_pos_div(rev, assets)),
        "gross_profit_to_assets": _pct(_pos_div(f.get("gross_profit"), assets)),
        "roa": _pct(_pos_div(f.get("net_income"), assets)),
        "receivable_days": _r(None if rec_days is None else rec_days * DAYS_YEAR, 0),
        "inventory_days": _r(None if inv_days is None else inv_days * DAYS_YEAR, 0),
        "payable_days": _r(None if pay_days is None else pay_days * DAYS_YEAR, 0),
        # Only with all three: a filer that tags no inventory may hold some, so a missing line is not a zero.
        "cash_cycle_days": _r((rec_days + inv_days - pay_days) * DAYS_YEAR, 0)
        if rec_days is not None and inv_days is not None and pay_days is not None else None,
        "effective_tax_rate": _pct(_pos_div(tax, pretax)) if tax is not None and tax >= 0 else None,
        "interest_rate_on_debt": _pct(_pos_div(f.get("interest"), b.get("debt_at"))),
        "deferred_revenue_growth": _pct(deferred / deferred_prev - 1.0) if deferred is not None and deferred_prev else None,
        "backlog": rpo,
        "backlog_growth": _pct(rpo / rpo_prev - 1.0) if rpo is not None and rpo_prev else None,
        "backlog_years_of_revenue": _r(_pos_div(rpo, rev)),
    }


def balance_sheet(fig: Figures, market_cap: Optional[float], share_count: Optional[float]) -> Block:
    """Book value and what the market pays for it, intangibles, leverage and liquidity, on the latest balance sheet."""
    b = fig.balances
    equity, assets = b.get("equity"), b.get("assets")
    soft = (b.get("goodwill") or 0.0) + (b.get("intangibles") or 0.0) if ("goodwill" in b or "intangibles" in b) else None
    tangible = equity - soft if equity is not None and soft is not None else None
    liab = _liabilities(b)
    ca, cl = b.get("current_assets"), b.get("current_liabilities")
    return {
        "book_value": equity,
        "tangible_book": tangible,
        "book_per_share": _r(_pos_div(equity, share_count)),
        "price_to_book": _r(_pos_div(market_cap, equity)),
        "price_to_tangible_book": _r(_pos_div(market_cap, tangible)),
        "goodwill_to_assets": _pct(_pos_div(soft, assets)),
        "debt_to_equity": _r(_pos_div(b.get("debt_at"), equity)),
        "liabilities_to_assets": _pct(_pos_div(liab, assets)),
        "cash_to_assets": _pct(_pos_div(b.get("cash"), assets)),
        "quick_ratio": _r(_pos_div(ca - (b.get("inventory") or 0.0), cl)) if ca is not None and "inventory" in b else None,
    }


def capital_return(fig: Figures, prev: Figures, market_cap: Optional[float], share_count: Optional[float]) -> Block:
    """Dividends, buybacks net of new shares, and how the share count changed over the year."""
    f = fig.flows
    div, buy, issue = f.get("dividends"), f.get("buyback"), f.get("issuance")
    net_buy = (buy or 0.0) - (issue or 0.0) if buy is not None or issue is not None else None
    fcf = f["cfo"] - f["capex"] if "cfo" in f and "capex" in f else None
    change = None
    if fig.shares and prev.shares:
        r = fig.shares / prev.shares
        change = r - 1.0 if SPLIT_LIKE[0] < r < SPLIT_LIKE[1] else None
    return {
        "dividend_yield": _pct(_pos_div(div, market_cap)),
        "net_buyback_yield": _pct(_pos_div(net_buy, market_cap)),
        "dividend_per_share": _r(_pos_div(div, share_count)),
        "payout_ratio": _pct(_pos_div(div, f.get("net_income"))),
        "returned_to_fcf": _pct(_pos_div((div or 0.0) + (buy or 0.0), fcf)) if div is not None or buy is not None else None,
        "share_count_change_1y": _pct(change),
    }


def altman_z(fig: Figures, market_cap: Optional[float]) -> Optional[Dict[str, object]]:
    """Altman's Z for a non-financial company: working capital, retained earnings, operating income, market value over
    liabilities and sales, each scaled by assets. None unless every input is filed."""
    f, b = fig.flows, fig.balances
    assets, liab = b.get("assets"), _liabilities(b)
    need = (b.get("current_assets"), b.get("current_liabilities"), b.get("retained"), f.get("op_income"), f.get("revenue"))
    if not assets or assets <= 0 or not liab or liab <= 0 or market_cap is None or any(x is None for x in need):
        return None
    ca, cl, re, ebit, rev = need
    z = 1.2 * (ca - cl) / assets + 1.4 * re / assets + 3.3 * ebit / assets + 0.6 * market_cap / liab + 1.0 * rev / assets
    zone = "distress" if z < ALTMAN_DISTRESS else "safe" if z > ALTMAN_SAFE else "grey"
    return {"z": round(z, 2), "zone": zone}


def beneish_m(fig: Figures, prev: Figures) -> Optional[Dict[str, object]]:
    """Beneish's 8-variable M-score, comparing this year with last: above -1.78 is the published earnings-quality warning.
    None unless both years file every input."""
    def parts(x: Figures) -> Optional[Dict[str, float]]:
        f, b = x.flows, x.balances
        vals = {"rev": f.get("revenue"), "gp": f.get("gross_profit"), "sga": f.get("sga"), "da": f.get("dep_amort"),
                "ni": f.get("net_income"), "cfo": f.get("cfo"), "rec": b.get("receivables"), "ca": b.get("current_assets"),
                "ppe": b.get("ppe"), "assets": b.get("assets"), "liab": _liabilities(b)}
        if any(v is None for v in vals.values()) or vals["rev"] <= 0 or vals["assets"] <= 0:
            return None
        return {k: float(v) for k, v in vals.items()}
    now, was = parts(fig), parts(prev)
    if now is None or was is None:
        return None
    try:
        dsri = (now["rec"] / now["rev"]) / (was["rec"] / was["rev"])
        gmi = (was["gp"] / was["rev"]) / (now["gp"] / now["rev"])
        aqi = (1 - (now["ca"] + now["ppe"]) / now["assets"]) / (1 - (was["ca"] + was["ppe"]) / was["assets"])
        sgi = now["rev"] / was["rev"]
        depi = (was["da"] / (was["da"] + was["ppe"])) / (now["da"] / (now["da"] + now["ppe"]))
        sgai = (now["sga"] / now["rev"]) / (was["sga"] / was["rev"])
        lvgi = (now["liab"] / now["assets"]) / (was["liab"] / was["assets"])
        tata = (now["ni"] - now["cfo"]) / now["assets"]
    except ZeroDivisionError:
        return None
    m = (-4.84 + 0.92 * dsri + 0.528 * gmi + 0.404 * aqi + 0.892 * sgi + 0.115 * depi - 0.172 * sgai + 4.679 * tata
         - 0.327 * lvgi)
    return {"m": round(m, 2), "warning": m > BENEISH_FLAG}


def bank(fig: Figures, market_cap: Optional[float]) -> Block:
    """A bank's own ratios, used in place of enterprise value: net interest income on assets, the efficiency ratio (lower is
    leaner), loans against deposits and the year's loan-loss provision against loans."""
    f, b = fig.flows, fig.balances
    nii, nonint_inc = f.get("nii"), f.get("nonint_income")
    income = nii + nonint_inc if nii is not None and nonint_inc is not None else None
    return {
        "nii_to_assets": _pct(_pos_div(nii, b.get("assets"))),
        "efficiency_ratio": _pct(_pos_div(f.get("nonint_expense"), income)),
        "loans_to_deposits": _pct(_pos_div(b.get("loans"), b.get("deposits"))),
        "provision_to_loans": _pct(_pos_div(f.get("provision"), b.get("loans"))),
        "equity_to_assets": _pct(_pos_div(b.get("equity"), b.get("assets"))),
        "premiums": f.get("premiums"),
    }


def more(fig: Figures, prev: Figures, market_cap: Optional[float], share_scale: float = 1.0,
         financial: bool = False) -> Dict[str, object]:
    """The wider card's blocks. A bank or insurer gets its own ratios and no Altman or Beneish score (both were built on
    industrial companies). Share counts are corrected by `share_scale` for a split after the last filing."""
    shares = fig.shares * share_scale if fig.shares else None
    return {
        "operations": operations(fig, prev),
        "balance_sheet": balance_sheet(fig, market_cap, shares),
        "capital_return": capital_return(fig, prev, market_cap, shares),
        "altman_z": None if financial else altman_z(fig, market_cap),
        "beneish_m": None if financial else beneish_m(fig, prev),
        "bank": bank(fig, market_cap) if financial else None,
    }


__all__ = ["ALTMAN_DISTRESS", "ALTMAN_SAFE", "BENEISH_FLAG", "altman_z", "balance_sheet", "bank", "beneish_m", "capital_return",
           "more", "operations"]
