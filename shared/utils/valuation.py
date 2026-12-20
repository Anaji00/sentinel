"""
shared/utils/valuation.py

The numbers a trader reads on a stock (16 December 2026, reports/Trader numbers view - proposal - 16 Dec.md): what the business
earns and owes from SEC filings, what the market charges for it, where that charge sits against the company's own past, what the
price is doing, and a five-part scorecard ranked against every stock and against its sector.

Pure: facts, closes and estimates in, plain dicts out. Nothing here is a forecast or a trading signal, nothing reads it to trade,
and no model is called. Figures are point in time: a filing counts from the day it was filed. A figure whose inputs are missing,
or whose denominator is not positive, is None, never 0.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import edgar_fundamentals as ef
from shared.utils import fundamentals_pit as fpit
from shared.utils.fundamentals_pit import Fact

# Line items, most preferred tag first. Flows over a period:
FLOW_ITEMS: Dict[str, Tuple[str, ...]] = {
    "revenue": ef.PERIOD_TAGS["revenue"],
    "gross_profit": ef.PERIOD_TAGS["gross_profit"],
    "cogs": ef.PERIOD_TAGS["cogs"],
    "op_income": ("OperatingIncomeLoss",),
    "net_income": ef.PERIOD_TAGS["net_income"],
    "pretax": ("IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest",
               "IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments"),
    "tax": ("IncomeTaxExpenseBenefit",),
    "interest": ("InterestExpense", "InterestExpenseNonoperating", "InterestExpenseDebt"),
    "cfo": ef.PERIOD_TAGS["cfo"],
    "capex": ("PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets"),
    "dep_amort": ef.PERIOD_TAGS["dep_amort"],
    "sbc": ("ShareBasedCompensation", "AllocatedShareBasedCompensationExpense"),
    "buyback": ef.PERIOD_TAGS["buyback"],
    "issuance": ef.PERIOD_TAGS["issuance"],
    "dividends": ("PaymentsOfDividends", "PaymentsOfDividendsCommonStock"),
    # 17 Dec 2026, the wider card (shared/utils/valuation_more.py): spending mix, deals, and a bank's or insurer's own lines.
    "rnd": ("ResearchAndDevelopmentExpense", "ResearchAndDevelopmentExpenseExcludingAcquiredInProcessCost"),
    "sga": ("SellingGeneralAndAdministrativeExpense",),
    "acquisitions": ("PaymentsToAcquireBusinessesNetOfCashAcquired",),
    "nii": ("InterestIncomeExpenseNet",),
    "provision": ("ProvisionForLoanLeaseAndOtherLosses", "ProvisionForCreditLossExpenseReversal", "ProvisionForLoanAndLeaseLosses"),
    "nonint_income": ("NoninterestIncome",),
    "nonint_expense": ("NoninterestExpense",),
    "premiums": ("PremiumsEarnedNet",),
}
# Balances at a date:
BALANCE_ITEMS: Dict[str, Tuple[str, ...]] = {
    "assets": ("Assets",),
    "equity": fpit.INSTANT_TAGS["equity"],
    "cash": ef.BALANCE_TAGS["cash"],
    "current_assets": ("AssetsCurrent",),
    "current_liabilities": ("LiabilitiesCurrent",),
    "debt_current": ef.BALANCE_TAGS["debt_current"],
    "debt_long": ("LongTermDebtNoncurrent", "LongTermDebt", "LongTermDebtAndCapitalLeaseObligations"),
    # 17 Dec 2026, the wider card: working capital, intangibles, the Altman and Beneish inputs, backlog, a bank's book.
    "receivables": ("AccountsReceivableNetCurrent",),
    "inventory": ("InventoryNet",),
    "payables": ("AccountsPayableCurrent",),
    "goodwill": ("Goodwill",),
    "intangibles": ("IntangibleAssetsNetExcludingGoodwill", "FiniteLivedIntangibleAssetsNet"),
    "liabilities": ("Liabilities",),
    "retained": ("RetainedEarningsAccumulatedDeficit",),
    "ppe": ("PropertyPlantAndEquipmentNet",),
    "deferred_revenue": ("ContractWithCustomerLiabilityCurrent", "DeferredRevenueCurrent"),
    "rpo": ("RevenueRemainingPerformanceObligation",),
    "deposits": ("Deposits",),
    "loans": ("LoansAndLeasesReceivableNetReportedAmount", "FinancingReceivableExcludingAccruedInterestAfterAllowanceForCreditLoss"),
}
SHARE_ITEMS: Dict[str, Tuple[str, ...]] = {"shares_dil": fpit.AVERAGE_TAGS["shares_dil"]}

# Tags the collector stores for this view beyond the model's own (services/collector-filings/company_facts.py).
VALUATION_TAGS: Tuple[str, ...] = tuple(sorted({t for d in (FLOW_ITEMS, BALANCE_ITEMS, SHARE_ITEMS) for tags in d.values()
                                                for t in tags}))

STALE_DAYS = 200                 # a figure whose period ended this long before the day is not current
# Many large filers (Caterpillar, Chevron) tag long-term debt in the annual report only, so debt may date from the last one; cash and
# short-term debt are then taken at that same date, so net debt is one balance sheet's, not two halves of different ones.
DEBT_STALE_DAYS = 400
YEAR_AGO_DAYS = (330, 400)
HISTORY_YEARS = 5
SESSIONS_YEAR = 252
MIN_HISTORY_POINTS = 12          # monthly points before a "against its own past" percentile is shown


@dataclass(frozen=True)
class Figures:
    """One company's figures as known on `as_of`: flows are trailing twelve months, balances the latest."""
    as_of: date
    period_end: Optional[date]
    flows: Dict[str, float]
    balances: Dict[str, float]
    shares: Optional[float]
    debt_end: Optional[date] = None      # the balance-sheet date of balances["debt_at"] and ["cash_at_debt"]


Prepared = Dict[str, List[Fact]]


def prepare(facts: Sequence[Fact]) -> Prepared:
    """Each line item's facts under its preferred tag, in filing order. Preference is settled filing by filing
    (fundamentals_pit._preferred), so cutting this list at a date gives the same as preparing only what was filed by then."""
    out: Prepared = {}
    for item, tags in {**FLOW_ITEMS, **BALANCE_ITEMS, **SHARE_ITEMS}.items():
        kept = sorted(fpit._preferred(facts, tags), key=lambda f: f.filed)
        if kept:
            out[item] = kept
    return out


def _known(prepared: Prepared, item: str, as_of: date) -> Dict[Tuple[Optional[date], date], float]:
    out: Dict[Tuple[Optional[date], date], float] = {}
    for f in prepared.get(item, ()):
        if f.filed > as_of:
            break
        out[(f.start, f.end)] = f.value              # a later filing of the same period (a restatement) wins
    return out


def figures_at(prepared: Prepared, as_of: date) -> Figures:
    """Point-in-time figures from every fact filed on or before `as_of`."""
    flows: Dict[str, float] = {}
    ends: List[date] = []
    for item in FLOW_ITEMS:
        got = ef.ttm_from_ytd(_known(prepared, item, as_of))
        if got and (as_of - got[0]).days <= STALE_DAYS:
            flows[item] = got[1]
            ends.append(got[0])
    if "gross_profit" not in flows and "revenue" in flows and "cogs" in flows:
        flows["gross_profit"] = flows["revenue"] - flows["cogs"]
    balances: Dict[str, float] = {}
    for item in BALANCE_ITEMS:
        known = _known(prepared, item, as_of)
        if known:
            end = max(e for _, e in known)
            if (as_of - end).days <= STALE_DAYS:
                balances[item] = [v for k, v in known.items() if k[1] == end][-1]
    debt_end = None
    long = _known(prepared, "debt_long", as_of)
    if long:
        end = max(e for _, e in long)
        if (as_of - end).days <= DEBT_STALE_DAYS:
            def at(k: Dict[Tuple[Optional[date], date], float]) -> Optional[float]:
                vals = [v for (_s, e), v in k.items() if e == end]
                return vals[-1] if vals else None
            debt_end = end
            balances["debt_at"] = (at(long) or 0.0) + (at(_known(prepared, "debt_current", as_of)) or 0.0)
            cash = at(_known(prepared, "cash", as_of))
            if cash is not None:
                balances["cash_at_debt"] = cash
    shares = None
    known = {k: v for k, v in _known(prepared, "shares_dil", as_of).items()
             if k[0] is not None and fpit._between((k[1] - k[0]).days, fpit.QUARTER_DAYS)}
    if known:
        end = max(e for _, e in known)
        if (as_of - end).days <= STALE_DAYS:
            shares = max(v for k, v in known.items() if k[1] == end)
    return Figures(as_of, max(ends) if ends else None, flows, balances, shares, debt_end)


def _div(a: Optional[float], b: Optional[float]) -> Optional[float]:
    return a / b if a is not None and b is not None and b > 0 else None


def _r(x: Optional[float], nd: int = 2) -> Optional[float]:
    return None if x is None or not math.isfinite(x) else round(x, nd)


def _pct(x: Optional[float]) -> Optional[float]:
    return _r(None if x is None else 100.0 * x, 1)


def derived(fig: Figures) -> Dict[str, Optional[float]]:
    """Business figures that do not need a price: EBITDA, free cash flow, debt, returns and margins."""
    f, b = fig.flows, fig.balances
    op, da = f.get("op_income"), f.get("dep_amort")
    # Filers without an operating-income line (REITs, many holding companies): EBIT as pre-tax income plus interest, for EBITDA only.
    ebit = op if op is not None else (f["pretax"] + f["interest"] if "pretax" in f and "interest" in f else None)
    ebitda = ebit + da if ebit is not None and da is not None else None
    fcf = f["cfo"] - f["capex"] if "cfo" in f and "capex" in f else None
    # Known only with the long-term line, the bulk of it; a missing short-term line is none. Cash from the same balance sheet.
    debt = b.get("debt_at")
    net_debt = debt - b["cash_at_debt"] if debt is not None and "cash_at_debt" in b else None
    rev = f.get("revenue")
    pretax, tax = f.get("pretax"), f.get("tax")
    tax_rate = min(max(tax / pretax, 0.0), 0.5) if pretax and pretax > 0 and tax is not None else 0.21
    invested = b["equity"] + (debt or 0.0) - b.get("cash", 0.0) if "equity" in b else None
    eps = _div(f.get("net_income"), fig.shares)
    return {
        "revenue": rev, "net_income": f.get("net_income"), "ebitda": ebitda, "fcf": fcf, "debt": debt, "net_debt": net_debt,
        "eps": eps,
        "gross_margin": _div(f.get("gross_profit"), rev), "operating_margin": _div(op, rev), "net_margin": _div(f.get("net_income"), rev),
        "fcf_margin": _div(fcf, rev), "sbc_to_revenue": _div(f.get("sbc"), rev),
        "roe": _div(f.get("net_income"), b.get("equity")),
        "roic": _div(op * (1.0 - tax_rate) if op is not None else None, invested),
        "net_debt_to_ebitda": net_debt / ebitda if net_debt is not None and ebitda and ebitda > 0 else None,
        "interest_coverage": _div(op, f.get("interest")),
        "current_ratio": _div(b.get("current_assets"), b.get("current_liabilities")),
        "accruals_to_assets": _div(f["net_income"] - f["cfo"], b.get("assets")) if "net_income" in f and "cfo" in f else None,
        # A company that pays no dividend or buys back nothing files no line for it; with neither line it is unknown.
        "payout": (f.get("dividends", 0.0) + f.get("buyback", 0.0) - f.get("issuance", 0.0))
                  if "dividends" in f or "buyback" in f else None,
    }


def multiples(d: Mapping[str, Optional[float]], market_cap: Optional[float], financial: bool = False) -> Dict[str, Optional[float]]:
    """What the market charges: each is None where earnings, cash flow or the base is not positive. Enterprise value needs net
    debt, and a bank or insurer has none that means anything (deposits and float are its raw material), so it has no EV."""
    cap = market_cap if market_cap and market_cap > 0 else None
    ev = cap + d["net_debt"] if cap is not None and d.get("net_debt") is not None and not financial else None
    ni, fcf, ebitda, rev = d.get("net_income"), d.get("fcf"), d.get("ebitda"), d.get("revenue")
    return {
        "market_cap": cap, "ev": ev,
        "pe": cap / ni if cap and ni and ni > 0 else None,
        "ev_ebitda": ev / ebitda if ev and ebitda and ebitda > 0 else None,
        "ev_sales": ev / rev if ev and rev and rev > 0 else None,
        "p_fcf": cap / fcf if cap and fcf and fcf > 0 else None,
        "fcf_yield": _div(fcf, cap),
        "earnings_yield": _div(ni, cap),
        "shareholder_yield": _div(d.get("payout"), cap),
    }


def growth(now: Mapping[str, Optional[float]], year_ago: Mapping[str, Optional[float]]) -> Dict[str, Optional[float]]:
    """Year-on-year change. EPS and free cash flow change only when both years are positive: a swing from a loss has no rate."""
    def g(k: str) -> Optional[float]:
        a, b = now.get(k), year_ago.get(k)
        return a / b - 1.0 if a is not None and b is not None and b > 0 and a > 0 else None
    rev = now.get("revenue"), year_ago.get("revenue")
    return {"revenue_growth": rev[0] / rev[1] - 1.0 if rev[0] is not None and rev[1] and rev[1] > 0 else None,
            "eps_growth": g("eps"), "fcf_growth": g("fcf")}


def piotroski(now: Figures, prev: Figures) -> Optional[Dict[str, object]]:
    """Piotroski (2000) F-score: nine yes/no tests against the year before. None unless at least seven can be scored; the score is
    over the tests that could be, with that count."""
    f, b, pf, pb = now.flows, now.balances, prev.flows, prev.balances
    roa = _div(f.get("net_income"), b.get("assets"))
    roa_prev = _div(pf.get("net_income"), pb.get("assets"))
    lev = _div(b.get("debt_long"), b.get("assets"))
    lev_prev = _div(pb.get("debt_long"), pb.get("assets"))
    cr = _div(b.get("current_assets"), b.get("current_liabilities"))
    cr_prev = _div(pb.get("current_assets"), pb.get("current_liabilities"))
    gm = _div(f.get("gross_profit"), f.get("revenue"))
    gm_prev = _div(pf.get("gross_profit"), pf.get("revenue"))
    turn = _div(f.get("revenue"), b.get("assets"))
    turn_prev = _div(pf.get("revenue"), pb.get("assets"))
    cfo = f.get("cfo")

    def cmp(a: Optional[float], c: Optional[float], higher: bool = True) -> Optional[bool]:
        return None if a is None or c is None else (a > c if higher else a < c)

    tests = {
        "positive_return_on_assets": None if roa is None else roa > 0,
        "positive_operating_cash": None if cfo is None else cfo > 0,
        "return_on_assets_rising": cmp(roa, roa_prev),
        "cash_above_earnings": None if cfo is None or f.get("net_income") is None else cfo > f["net_income"],
        "leverage_falling": True if b.get("debt_long") is None and pb.get("debt_long") is None and "assets" in b else cmp(lev, lev_prev, False),
        "current_ratio_rising": cmp(cr, cr_prev),
        "no_new_shares": None if now.shares is None or prev.shares is None else now.shares <= prev.shares * 1.005,
        "gross_margin_rising": cmp(gm, gm_prev),
        "asset_turnover_rising": cmp(turn, turn_prev),
    }
    scored = {k: v for k, v in tests.items() if v is not None}
    if len(scored) < 7:
        return None
    return {"score": sum(scored.values()), "of": len(scored), "tests": scored}


def percentile_of(value: Optional[float], history: Sequence[float]) -> Optional[float]:
    """Where `value` sits in `history`, 0 to 100 (share of points at or below it). None with too little history."""
    h = [x for x in history if x is not None and math.isfinite(x)]
    if value is None or len(h) < MIN_HISTORY_POINTS:
        return None
    return _r(100.0 * sum(1 for x in h if x <= value) / len(h), 0)


def _sma(closes: Sequence[float], n: int) -> Optional[float]:
    return sum(closes[-n:]) / n if len(closes) >= n else None


def _ret(closes: Sequence[float], back: int, skip: int = 0) -> Optional[float]:
    if len(closes) <= back:
        return None
    a, b = closes[-1 - back], closes[-1 - skip]
    return b / a - 1.0 if a > 0 else None


def _rsi(closes: Sequence[float], n: int = 14) -> Optional[float]:
    """Wilder's RSI over the closes."""
    if len(closes) < n + 1:
        return None
    gains = losses = 0.0
    for a, b in zip(closes[:n], closes[1:n + 1]):
        gains += max(b - a, 0.0)
        losses += max(a - b, 0.0)
    ag, al = gains / n, losses / n
    for a, b in zip(closes[n:-1], closes[n + 1:]):
        ag = (ag * (n - 1) + max(b - a, 0.0)) / n
        al = (al * (n - 1) + max(a - b, 0.0)) / n
    return 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)


def _returns(closes: Sequence[float]) -> List[float]:
    return [b / a - 1.0 for a, b in zip(closes, closes[1:]) if a > 0]


def price_block(days: Sequence[date], closes: Sequence[float], highs: Sequence[float], lows: Sequence[float],
                volumes: Sequence[float], spy: Mapping[date, float]) -> Dict[str, object]:
    """Trend, momentum, range, volatility and volume from daily bars, oldest first."""
    if not closes:
        return {}
    c = list(closes)
    last = c[-1]
    s20, s50, s200 = _sma(c, 20), _sma(c, 50), _sma(c, 200)
    cross: Optional[Dict[str, object]] = None
    if len(c) >= 201:
        cum = [0.0]
        for x in c:
            cum.append(cum[-1] + x)
        prev_sign = None
        for i in range(199, len(c)):
            a, b = (cum[i + 1] - cum[i - 49]) / 50, (cum[i + 1] - cum[i - 199]) / 200
            sign = a > b
            if prev_sign is not None and sign != prev_sign:
                cross = {"day": days[i].isoformat(), "kind": "golden" if sign else "death"}
            prev_sign = sign
    year = c[-SESSIONS_YEAR:]
    hi = max(highs[-SESSIONS_YEAR:]) if highs else max(year)
    lo = min(lows[-SESSIONS_YEAR:]) if lows else min(year)
    rets = _returns(c[-64:])
    vol = (sum((r - sum(rets) / len(rets)) ** 2 for r in rets) / (len(rets) - 1)) ** 0.5 * SESSIONS_YEAR ** 0.5 if len(rets) > 20 else None
    tr = [max(h, pc) - min(lw, pc) for h, lw, pc in zip(highs[-14:], lows[-14:], c[-15:-1])] if len(c) >= 15 and highs else []
    pairs = [(days[i], c[i]) for i in range(max(0, len(c) - SESSIONS_YEAR - 1), len(c)) if days[i] in spy]
    beta = rel3 = None
    if len(pairs) > 120:
        sr = [spy[b[0]] / spy[a[0]] - 1.0 for a, b in zip(pairs, pairs[1:])]
        xr = [b[1] / a[1] - 1.0 for a, b in zip(pairs, pairs[1:])]
        ms, mx = sum(sr) / len(sr), sum(xr) / len(xr)
        var = sum((s - ms) ** 2 for s in sr)
        beta = sum((s - ms) * (x - mx) for s, x in zip(sr, xr)) / var if var > 0 else None
    if len(pairs) > 63:
        a, b = pairs[-64], pairs[-1]
        rel3 = (b[1] / a[1]) / (spy[b[0]] / spy[a[0]]) - 1.0
    v50 = _sma(list(volumes), 50) if volumes else None
    v5 = _sma(list(volumes), 5) if volumes else None
    return {
        "close": _r(last), "day": days[-1].isoformat(),
        "vs_sma20": _pct(last / s20 - 1.0) if s20 else None,
        "vs_sma50": _pct(last / s50 - 1.0) if s50 else None,
        "vs_sma200": _pct(last / s200 - 1.0) if s200 else None,
        "trend": None if s50 is None or s200 is None else
                 ("up" if last > s50 > s200 else "down" if last < s50 < s200 else "mixed"),
        "last_cross": cross,
        "ret_1m": _pct(_ret(c, 21)), "ret_3m": _pct(_ret(c, 63)), "ret_6m": _pct(_ret(c, 126)),
        "ret_12_1": _pct(_ret(c, 252, 21)),
        "from_52w_high": _pct(last / hi - 1.0) if hi else None,
        "from_52w_low": _pct(last / lo - 1.0) if lo else None,
        "rsi14": _r(_rsi(c[-200:]), 0),
        "atr_pct": _pct(sum(tr) / len(tr) / last) if tr and last else None,
        "vol_3m": _pct(vol),
        "beta_1y": _r(beta),
        "rel_spy_3m": _pct(rel3),
        "volume_vs_50d": _r(v5 / v50) if v5 and v50 else None,
    }


Snap = Tuple[date, date, Optional[float], Optional[Tuple[int, int]]]


def revisions(snaps: Sequence[Snap], today: date) -> Optional[Dict[str, object]]:
    """Next report's EPS estimate now against 30 and 90 days ago, from daily estimate snapshots (snap_day, report_date, eps,
    (fiscal year, quarter)). The same report is matched by its fiscal quarter, since its expected date moves between snapshots."""
    nxt = [r for r in snaps if r[1] >= today and r[2] is not None]
    if not nxt:
        return None
    latest = max(r[0] for r in nxt)
    _day, report, _eps, quarter = min((r for r in nxt if r[0] == latest), key=lambda r: r[1])
    same = sorted((s, e) for s, rd, e, q in snaps if e is not None and (q == quarter if quarter is not None else rd == report))
    now_day, now_eps = same[-1]

    def back(days: int) -> Optional[float]:
        old = [e for s, e in same if s <= now_day - timedelta(days=days)]
        if not old or old[-1] == 0:
            return None
        return (now_eps - old[-1]) / abs(old[-1])
    return {"report_date": report.isoformat(), "eps_estimate": _r(now_eps, 4),
            "change_30d": _pct(back(30)), "change_90d": _pct(back(90))}


# The scorecard: each part averages the percentiles of its measures (higher is better in every case after the sign).
SCORE_PARTS: Dict[str, Tuple[Tuple[str, int], ...]] = {
    "value": (("earnings_yield", 1), ("fcf_yield", 1), ("ev_ebitda", -1), ("ev_sales", -1), ("pe", -1)),
    "growth": (("revenue_growth", 1), ("eps_growth", 1), ("fcf_growth", 1)),
    "quality": (("roic", 1), ("gross_margin", 1), ("fcf_margin", 1), ("f_score", 1), ("accruals_to_assets", -1)),
    "balance_sheet": (("net_debt_to_ebitda", -1), ("interest_coverage", 1), ("current_ratio", 1)),
    "momentum": (("ret_12_1", 1), ("ret_6m", 1), ("vs_sma200", 1)),
}
MIN_PARTS = 2                    # measures a part needs before it is scored


def cross_percentiles(values: Mapping[str, Optional[float]]) -> Dict[str, float]:
    """{ticker: value} -> {ticker: percentile 0-100}, ties sharing the mid rank; tickers without a value are left out."""
    have = sorted((v, t) for t, v in values.items() if v is not None and math.isfinite(v))
    n = len(have)
    out: Dict[str, float] = {}
    i = 0
    while i < n:
        j = i
        while j + 1 < n and have[j + 1][0] == have[i][0]:
            j += 1
        p = 100.0 * ((i + j) / 2.0 + 0.5) / n
        for k in range(i, j + 1):
            out[have[k][1]] = p
        i = j + 1
    return out


def scorecard(rows: Mapping[str, Mapping[str, Optional[float]]], groups: Optional[Mapping[str, str]] = None) -> Dict[str, Dict[str, Optional[float]]]:
    """Each stock's five parts as percentiles against the given rows. With `groups` ({ticker: sector}) the ranks are taken within each group."""
    if groups is not None:
        out: Dict[str, Dict[str, Optional[float]]] = {}
        for g in set(groups.values()):
            members = {t: r for t, r in rows.items() if groups.get(t) == g}
            out.update(scorecard(members))
        return out
    ranks = {m: cross_percentiles({t: r.get(m) for t, r in rows.items()})
             for parts in SCORE_PARTS.values() for m, _ in parts}
    out = {}
    for t in rows:
        card: Dict[str, Optional[float]] = {}
        for part, measures in SCORE_PARTS.items():
            got = [ranks[m][t] if sign > 0 else 100.0 - ranks[m][t] for m, sign in measures if t in ranks[m]]
            card[part] = _r(sum(got) / len(got), 0) if len(got) >= MIN_PARTS else None
        out[t] = card
    return out


def rounded(d: Mapping[str, Optional[float]], pct_keys: Sequence[str] = ()) -> Dict[str, Optional[float]]:
    """Stored form: ratios to 2 places, the named keys as percentages to 1 place, money to whole dollars."""
    out: Dict[str, Optional[float]] = {}
    for k, v in d.items():
        if v is None:
            out[k] = None
        elif k in pct_keys:
            out[k] = _pct(v)
        elif abs(v) >= 1e5:
            out[k] = _r(v, 0)
        else:
            out[k] = _r(v)
    return out


HISTORY_MULTIPLES = ("pe", "ev_ebitda", "ev_sales", "p_fcf")


def month_ends(days: Sequence[date], since: date) -> List[int]:
    """Index of the last session of each calendar month from `since`, the current month left out."""
    out: List[int] = []
    for i, d in enumerate(days):
        if d < since:
            continue
        if i + 1 < len(days) and (days[i + 1].year, days[i + 1].month) != (d.year, d.month):
            out.append(i)
    return out


def assemble(prepared: Prepared, days: Sequence[date], closes: Sequence[float], highs: Sequence[float], lows: Sequence[float],
             volumes: Sequence[float], spy: Mapping[date, float], snaps: Sequence[Snap],
             share_scale: float = 1.0, financial: bool = False) -> Optional[Dict[str, object]]:
    """One stock's card on its latest session. `share_scale` corrects filed share counts for a split after the last filing;
    `financial` (a bank or insurer) drops the enterprise-value measures. None without a price or any filed figure."""
    if not closes or not prepared:
        return None
    today = days[-1]
    fig, prev = figures_at(prepared, today), figures_at(prepared, today - timedelta(days=365))
    if not fig.flows and not fig.balances:
        return None
    d, d_prev = derived(fig), derived(prev)
    if fig.shares:
        d["eps"] = _div(d.get("net_income"), fig.shares * share_scale)
    if prev.shares:
        d_prev["eps"] = _div(d_prev.get("net_income"), prev.shares * share_scale)
    cap = closes[-1] * fig.shares * share_scale if fig.shares else None
    if financial:
        for k in ("net_debt", "net_debt_to_ebitda", "roic", "current_ratio", "interest_coverage"):
            d[k] = None
    m = multiples(d, cap, financial)
    g = growth(d, d_prev)
    f_score = piotroski(fig, prev)
    from shared.utils.valuation_more import more     # imports Figures from here, so read at call time
    wide = more(fig, prev, cap, share_scale, financial)

    history: Dict[str, List[float]] = {k: [] for k in HISTORY_MULTIPLES}
    for i in month_ends(days, today - timedelta(days=365 * HISTORY_YEARS)):
        f_t = figures_at(prepared, days[i])
        if not f_t.shares:
            continue
        m_t = multiples(derived(f_t), closes[i] * f_t.shares * share_scale, financial)
        for k in HISTORY_MULTIPLES:
            if m_t.get(k) is not None:
                history[k].append(m_t[k])
    own = {}
    for k in HISTORY_MULTIPLES:
        h = sorted(history[k])
        own[k] = {"percentile": percentile_of(m.get(k), h), "median": _r(h[len(h) // 2]) if h else None, "points": len(h)}

    px = price_block(days, closes, highs, lows, volumes, spy)
    flat: Dict[str, Optional[float]] = {**d, **m, **g, "f_score": None if f_score is None else float(f_score["score"])}
    for k in ("ret_12_1", "ret_6m", "vs_sma200"):
        v = px.get(k)
        flat[k] = float(v) if isinstance(v, (int, float)) else None
    return {
        "as_of": today.isoformat(),
        "period_end": fig.period_end.isoformat() if fig.period_end else None,
        "debt_as_of": fig.debt_end.isoformat() if fig.debt_end else None,
        "business": rounded(d, PCT_KEYS),
        "valuation": rounded(m, PCT_KEYS),
        "growth": rounded(g, PCT_KEYS),
        "against_own_past": own,
        "f_score": f_score,
        "price": px,
        "estimates": revisions(snaps, today),
        **wide,
        "flat": flat,
    }


PCT_KEYS = ("gross_margin", "operating_margin", "net_margin", "fcf_margin", "sbc_to_revenue", "roe", "roic", "accruals_to_assets",
            "fcf_yield", "earnings_yield", "shareholder_yield", "revenue_growth", "eps_growth", "fcf_growth")

__all__ = ["BALANCE_ITEMS", "FLOW_ITEMS", "Figures", "PCT_KEYS", "Prepared", "SCORE_PARTS", "Snap", "VALUATION_TAGS", "cross_percentiles",
           "assemble", "derived", "figures_at", "growth", "month_ends", "multiples", "percentile_of", "piotroski", "prepare", "price_block", "revisions", "rounded",
           "scorecard"]
