"""
shared/utils/edgar_fundamentals.py

Point-in-time fundamental features from SEC company facts, and the Rule 10b5-1 flags from a filing's Inline XBRL.

Everything is dated by the day it was FILED, never by the fiscal period's end: after each filing date the features are recomputed from every fact
filed up to then, so a restatement counts from its own filing date. Flows are trailing twelve months built from year-to-date figures, which is how
10-Q cash-flow statements are reported: the latest year to date, plus the last fiscal year, less the same year to date a year earlier.

Missing stays missing. The one exception is stated where it is made: in shareholder_yield, a company that filed a cash-flow statement and
reported no dividend (or buyback, or debt) line is taken to have paid none, because an XBRL filer leaves out lines that do not apply.

Pure: facts in, series out.
"""
from __future__ import annotations

import re
from datetime import date
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.fundamentals_pit import Fact, _between, _by_filing, _preferred, ttm

# Line items, most preferred tag first. Balances at a date:
BALANCE_TAGS: Dict[str, Tuple[str, ...]] = {
    "assets": ("Assets",),
    "current_assets": ("AssetsCurrent",),
    "current_liabilities": ("LiabilitiesCurrent",),
    "cash": ("CashAndCashEquivalentsAtCarryingValue", "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"),
    "debt_current": ("DebtCurrent", "ShortTermBorrowings", "LongTermDebtCurrent"),
}
# Amounts over a period:
PERIOD_TAGS: Dict[str, Tuple[str, ...]] = {
    "revenue": ("Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax", "SalesRevenueNet",
                "RevenueFromContractWithCustomerIncludingAssessedTax"),
    "gross_profit": ("GrossProfit",),
    "cogs": ("CostOfRevenue", "CostOfGoodsAndServicesSold", "CostOfGoodsSold"),
    "net_income": ("NetIncomeLoss", "ProfitLoss", "NetIncomeLossAvailableToCommonStockholdersBasic"),
    "cfo": ("NetCashProvidedByUsedInOperatingActivities", "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations"),
    "dep_amort": ("DepreciationDepletionAndAmortization", "DepreciationAmortizationAndAccretionNet", "DepreciationAndAmortization",
                  "Depreciation"),
    "div_common": ("PaymentsOfDividendsCommonStock",),
    "div_total": ("PaymentsOfDividends",),
    "div_preferred": ("PaymentsOfDividendsPreferredStockAndPreferenceStock", "DividendsPreferredStockCash"),
    "buyback": ("PaymentsForRepurchaseOfCommonStock",),
    "issuance": ("ProceedsFromIssuanceOfCommonStock",),
    "debt_repaid": ("RepaymentsOfLongTermDebt", "RepaymentsOfDebt"),
    "debt_issued": ("ProceedsFromIssuanceOfLongTermDebt", "ProceedsFromIssuanceOfDebt"),
}
FEATURE_TAGS: Tuple[str, ...] = tuple(sorted({t for d in (BALANCE_TAGS, PERIOD_TAGS) for tags in d.values() for t in tags}))

FUNDAMENTAL_FEATURES = ("gross_prof_ta", "asset_growth_yoy", "op_accruals", "shareholder_payout_ttm", "gross_margin_chg", "roa_pit")
FINANCIAL_SIC = range(6000, 7000)
YEAR_AGO_DAYS = (330, 400)
ANNUAL_DAYS = (340, 390)
STALE_PERIOD_DAYS = 200          # a figure whose period ended this long before the filing is not current

Known = Dict[Tuple[Optional[date], date], float]


def ttm_from_ytd(known: Known) -> Optional[Tuple[date, float]]:
    """Trailing twelve months of a flow reported year to date: the year itself when the latest period is a year; else that year to date plus the
    fiscal year that ended just before it began, less the same length of year to date one year earlier. Falls back to the four-quarter sum of
    fundamentals_pit.ttm when the pieces are not there."""
    periods = [(s, e, v) for (s, e), v in known.items() if s is not None]
    if periods:
        end = max(e for _, e, _ in periods)
        start, _, value = min((p for p in periods if p[1] == end), key=lambda p: p[0])       # the longest period ending then
        length = (end - start).days
        if _between(length, ANNUAL_DAYS):
            return end, value
        years = [(e, v) for s, e, v in periods if _between((e - s).days, ANNUAL_DAYS) and 0 <= (start - e).days <= 10]
        prior = [v for s, e, v in periods if _between((end - e).days, YEAR_AGO_DAYS) and abs((e - s).days - length) <= 10]
        if years and prior:
            return end, value + max(years)[1] - prior[0]
    return ttm(known)


def _flow(known: Known, as_of_end: Optional[date] = None) -> Optional[Tuple[date, float]]:
    """ttm_from_ytd over the periods ending on or before `as_of_end`."""
    return ttm_from_ytd(known if as_of_end is None else {k: v for k, v in known.items() if k[1] <= as_of_end})


def _balance(known: Known, near: date, rng: Tuple[int, int] = (0, 10)) -> Optional[float]:
    """The balance dated `near` less a number of days inside `rng`, the closest to the middle of it."""
    cands = [(abs((near - e).days - sum(rng) / 2), v) for (_, e), v in known.items() if _between((near - e).days, rng)]
    return min(cands)[1] if cands else None


def _snapshot_features(known: Mapping[str, Known], filed: date, financial: bool) -> Dict[str, float]:
    out: Dict[str, float] = {}
    assets_known = known.get("assets") or {}
    if not assets_known:
        return out
    end = max(e for _, e in assets_known)
    if (filed - end).days > STALE_PERIOD_DAYS:
        return out
    assets = assets_known[(None, end)]
    if assets <= 0:
        return out
    prior_assets = _balance(assets_known, end, YEAR_AGO_DAYS)
    if prior_assets and prior_assets > 0:
        out["asset_growth_yoy"] = assets / prior_assets - 1.0

    def flow(item: str, as_of: Optional[date] = None) -> Optional[float]:
        got = _flow(known.get(item) or {}, as_of)
        anchor = as_of or end
        return got[1] if got and abs((anchor - got[0]).days) <= STALE_PERIOD_DAYS else None

    income = flow("net_income")
    if income is not None:
        out["roa_pit"] = income / assets

    def gross(as_of: Optional[date] = None) -> Tuple[Optional[float], Optional[float]]:
        revenue = flow("revenue", as_of)
        profit = flow("gross_profit", as_of)
        if profit is None and revenue is not None:
            cost = flow("cogs", as_of)
            profit = None if cost is None else revenue - cost
        return profit, revenue

    if not financial:
        profit, revenue = gross()
        if profit is not None:
            out["gross_prof_ta"] = profit / assets
        year_ago = [e for _, e in (known.get("revenue") or {}) if _between((end - e).days, YEAR_AGO_DAYS)]
        if profit is not None and revenue and revenue > 0 and year_ago:
            old_profit, old_revenue = gross(max(year_ago))
            if old_profit is not None and old_revenue and old_revenue > 0:
                out["gross_margin_chg"] = profit / revenue - old_profit / old_revenue

    def working_capital(at_end: date, rng: Tuple[int, int]) -> Optional[float]:
        parts = [_balance(known.get(k) or {}, at_end, rng) for k in ("current_assets", "cash", "current_liabilities")]
        if any(p is None for p in parts):
            return None
        debt = _balance(known.get("debt_current") or {}, at_end, rng) or 0.0        # no short-term debt line: none
        current_assets, cash, current_liabilities = parts
        return (current_assets - cash) - (current_liabilities - debt)

    now, before, depreciation = working_capital(end, (0, 10)), working_capital(end, YEAR_AGO_DAYS), flow("dep_amort")
    if now is not None and before is not None and depreciation is not None:
        out["op_accruals"] = (now - before - depreciation) / assets

    if flow("cfo") is not None:                     # a cash-flow statement is on file: an absent payout line is a zero
        common = flow("div_common")
        if common is None:
            total = flow("div_total")
            common = 0.0 if total is None else total - (flow("div_preferred") or 0.0)
        payout = (max(common, 0.0) + (flow("buyback") or 0.0) - (flow("issuance") or 0.0)
                  + (flow("debt_repaid") or 0.0) - (flow("debt_issued") or 0.0))
        out["shareholder_payout_ttm"] = payout        # dollars; divided by that day's market cap to give shareholder_yield
    return out


def feature_series(facts: Sequence[Fact], sic: Optional[int]) -> Dict[str, List[Tuple[date, float]]]:
    """One company's facts -> {feature: [(filed, value)]}: after each filing date, the features from everything filed by then. A feature that the
    newest filing can no longer support gets a NaN point, so a reader does not carry the old value on."""
    financial = sic is not None and int(sic) in FINANCIAL_SIC
    items: Dict[str, List[Fact]] = {}
    for key, tags in {**BALANCE_TAGS, **PERIOD_TAGS}.items():
        chosen = _preferred(facts, tags)
        items[key] = [f for f in chosen if (f.start is None) == (key in BALANCE_TAGS)]
    arrivals: Dict[date, List[Tuple[str, Fact]]] = {}
    for key, chosen in items.items():
        for filed, group in _by_filing(chosen):
            arrivals.setdefault(filed, []).extend((key, f) for f in group)
    known: Dict[str, Known] = {k: {} for k in items}
    out: Dict[str, List[Tuple[date, float]]] = {}
    for filed in sorted(arrivals):
        for key, f in arrivals[filed]:
            known[key][(f.start, f.end)] = f.value
        got = _snapshot_features(known, filed, financial)
        for name in FUNDAMENTAL_FEATURES:
            if name in got:
                out.setdefault(name, []).append((filed, got[name]))
            elif name in out and out[name][-1][1] == out[name][-1][1]:
                out[name].append((filed, float("nan")))
    return out


# -- Rule 10b5-1 trading arrangements (Item 408(a)), tagged in Inline XBRL since 2023 -------------------------------------

ADOPTED_TAG = "ecd:Rule10b51ArrAdoptedFlag"
_FACT = re.compile(r"<ix:nonNumeric\b([^>]*?)(?:/>|>(.*?)</ix:nonNumeric>)", re.S)
_ATTR = re.compile(r'([\w:]+)\s*=\s*"([^"]*)"')


def _flag_value(attrs: Mapping[str, str], body: str) -> Optional[bool]:
    shown = re.sub(r"<[^>]+>", "", body or "").strip()
    style = attrs.get("format", "").rsplit(":", 1)[-1].lower().replace("-", "")
    if style in ("fixedtrue", "booleantrue"):
        return True
    if style in ("fixedfalse", "booleanfalse"):
        return False
    if "ballotbox" in style:
        if "☒" in shown or "&#9746;" in shown or "☑" in shown:
            return True
        return False if ("☐" in shown or "&#9744;" in shown) else None
    return {"true": True, "false": False}.get(shown.lower())


def rule_10b5_1_adoption(html: str) -> Optional[bool]:
    """True when any Rule 10b5-1 adoption flag in the filing is true (one per officer or director who adopted a plan), False when the filing
    tags the flag only as false, None when it does not tag it or the value cannot be read."""
    values = []
    for match in _FACT.finditer(html):
        attrs = dict(_ATTR.findall(match.group(1)))
        if attrs.get("name") == ADOPTED_TAG:
            values.append(_flag_value(attrs, match.group(2) or ""))
    if any(v is True for v in values):
        return True
    return False if any(v is False for v in values) else None


__all__ = ["ADOPTED_TAG", "BALANCE_TAGS", "FEATURE_TAGS", "FINANCIAL_SIC", "FUNDAMENTAL_FEATURES", "PERIOD_TAGS", "feature_series",
           "rule_10b5_1_adoption", "ttm_from_ytd"]
