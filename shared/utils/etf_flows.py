"""
shared/utils/etf_flows.py

Fund sizes and holdings from each ETF's own quarterly Form N-PORT report, and the per-stock measures built from them: how much closing-auction
rebalancing leveraged funds force on a stock, and whether the ETFs holding it have run ahead of or behind their constituents.

The reports are free and official but old: a quarter-end snapshot filed up to two months later. A report counts from the day AFTER it was filed.
Fund size is the reported net assets, not rolled forward (no daily flows are free), so rebalance pressure is a ranking measure across stocks,
not a dollar forecast. A leveraged fund whose index differs from its stand-in ETF's (SOXL tracks a semiconductor index close to SOXX's) is an
approximation, said here.

Pure; services/collector-tradfi/sec_holdings.py fetches.
"""
from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import date
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import structural_flows as flows

FUND_LIST_URL = "https://www.sec.gov/files/company_tickers_mf.json"
REPORTS_URL = ("https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK={series}&type=NPORT-P&dateb=&owner=include"
               "&count=10&output=atom")
REPORT_DOC_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{accession}/primary_doc.xml"

# The ETFs whose holdings are kept: the sector ETFs, and SOXX as the semiconductor funds' stand-in.
HOLDING_ETFS: Tuple[str, ...] = tuple(sorted(set(flows.SECTOR_ETFS) | {"SOXX"}))
# Leveraged and inverse funds: ticker -> (the ETF standing for its index, daily leverage). Only their size is used; they hold swaps.
LEVERAGED: Dict[str, Tuple[str, float]] = {
    "TQQQ": ("QQQ", 3.0), "SQQQ": ("QQQ", -3.0), "QLD": ("QQQ", 2.0), "QID": ("QQQ", -2.0),
    "SOXL": ("SOXX", 3.0), "SOXS": ("SOXX", -3.0), "TECL": ("XLK", 3.0), "TECS": ("XLK", -3.0),
    "FAS": ("XLF", 3.0), "FAZ": ("XLF", -3.0), "LABU": ("XBI", 3.0), "LABD": ("XBI", -3.0),
    "ERX": ("XLE", 2.0), "ERY": ("XLE", -2.0),
}
WATCHED: Tuple[str, ...] = HOLDING_ETFS + tuple(sorted(LEVERAGED))
STALE_REPORT_DAYS = 200          # a quarterly report plus its filing lag, plus slack: older is a missed report
NAV_WINDOW = 5                   # sessions for the ETF-against-constituents gap
LEAD_LAG_SESSIONS = 60


@dataclass(frozen=True)
class Report:
    series_id: str
    report_date: date
    net_assets: float
    holdings: Tuple[Tuple[str, float], ...]        # (CUSIP, weight as a fraction) for long common stock


@dataclass(frozen=True)
class Stored:
    filed: date
    report_date: date
    net_assets: float
    weights: Mapping[str, float]                   # ticker -> weight


def series_ids(table: Mapping[str, object], wanted: Sequence[str] = WATCHED) -> Dict[str, Tuple[int, str]]:
    """company_tickers_mf.json -> {ticker: (cik, series id)} for the wanted funds."""
    fields = list(table.get("fields") or [])
    at = {name: fields.index(name) for name in ("cik", "seriesId", "symbol")}
    want = set(wanted)
    return {str(r[at["symbol"]]): (int(r[at["cik"]]), str(r[at["seriesId"]])) for r in table.get("data") or []
            if str(r[at["symbol"]]) in want}


def listed_reports(atom: str) -> List[Tuple[date, str]]:
    """(filing day, accession) from a series' EDGAR listing, newest first."""
    out = []
    for entry in re.findall(r"<entry>(.*?)</entry>", atom or "", re.S):
        accession = re.search(r"<accession-number>([\d-]+)</accession-number>", entry)
        filed = re.search(r"<filing-date>(\d{4}-\d{2}-\d{2})</filing-date>", entry)
        if accession and filed:
            out.append((date.fromisoformat(filed.group(1)), accession.group(1)))
    return sorted(out, reverse=True)


def parse_report(xml: str) -> Optional[Report]:
    """One N-PORT primary_doc.xml, or None when it lacks a series, a report date or positive net assets."""
    root = ET.fromstring(xml)

    def local(node: ET.Element) -> str:
        return node.tag.rsplit("}", 1)[-1]

    first: Dict[str, str] = {}
    holdings: Dict[str, float] = {}
    for node in root.iter():
        name = local(node)
        if name == "invstOrSec":
            fields = {local(c): (c.text or "").strip() for c in node}
            cusip = fields.get("cusip", "").upper()
            if fields.get("assetCat") != "EC" or fields.get("payoffProfile") != "Long" or len(cusip) != 9:
                continue
            try:
                weight = float(fields["pctVal"]) / 100.0
            except (KeyError, ValueError):
                continue
            if weight > 0:
                holdings[cusip] = holdings.get(cusip, 0.0) + weight
        elif name in ("seriesId", "repPdDate", "netAssets") and name not in first and node.text:
            first[name] = node.text.strip()
    try:
        report_date, net = date.fromisoformat(first["repPdDate"]), float(first["netAssets"])
        series = first["seriesId"]
    except (KeyError, ValueError):
        return None
    return Report(series, report_date, net, tuple(sorted(holdings.items()))) if net > 0 else None


def known_report(reports: Sequence[Stored], day: date) -> Optional[Stored]:
    """The newest report filed before `day` whose own date is recent enough."""
    usable = [r for r in reports if r.filed < day and (day - r.report_date).days <= STALE_REPORT_DAYS]
    return max(usable, key=lambda r: (r.report_date, r.filed)) if usable else None


def rebalance_by_underlying(day: date, reports: Mapping[str, Sequence[Stored]], day_returns: Mapping[str, float]) -> Dict[str, float]:
    """{underlying ETF: dollars its leveraged funds must trade into the close} from each fund's known size and the underlying's return that day.
    An underlying with no known fund, or no return, is absent."""
    funds: Dict[str, List[Tuple[float, float, float]]] = {}
    for fund, (underlying, beta) in LEVERAGED.items():
        report = known_report(reports.get(fund) or [], day)
        if report is not None and underlying in day_returns:
            funds.setdefault(underlying, []).append((report.net_assets, beta, day_returns[underlying]))
    return {u: v for u, rows in funds.items() if (v := flows.rebalance_flow(rows)) is not None}


def stock_pressure(day: date, reports: Mapping[str, Sequence[Stored]], by_underlying: Mapping[str, float],
                   adv_usd: Mapping[str, float]) -> Dict[str, float]:
    """Each held stock's share of the forced flow, as a fraction of its own 20-day dollar volume: sum over underlyings of weight x flow / ADV."""
    out: Dict[str, float] = {}
    for underlying, flow in by_underlying.items():
        report = known_report(reports.get(underlying) or [], day)
        if report is None:
            continue
        for ticker, weight in report.weights.items():
            share = flows.rebalance_pressure(weight * flow, adv_usd.get(ticker))
            if share is not None:
                out[ticker] = out.get(ticker, 0.0) + share
    return out


def nav_gaps(day: date, reports: Mapping[str, Sequence[Stored]], window_returns: Mapping[str, float]) -> Dict[str, float]:
    """{ETF: its return less its constituents' weighted return over the window}, for ETFs with a known report that covers enough of its weight."""
    out: Dict[str, float] = {}
    for etf in HOLDING_ETFS:
        report = known_report(reports.get(etf) or [], day)
        if report is None or etf not in window_returns:
            continue
        gap = flows.nav_divergence(window_returns[etf], report.weights, window_returns)
        if gap is not None:
            out[etf] = gap
    return out


def stock_nav_gaps(day: date, reports: Mapping[str, Sequence[Stored]], gaps: Mapping[str, float]) -> Dict[str, float]:
    """Each held stock's gap: the mean of its ETFs' gaps, weighted by its weight in each. Positive: its ETFs ran ahead of their names."""
    num: Dict[str, float] = {}
    den: Dict[str, float] = {}
    for etf, gap in gaps.items():
        report = known_report(reports.get(etf) or [], day)
        for ticker, weight in (report.weights if report else {}).items():
            num[ticker] = num.get(ticker, 0.0) + weight * gap
            den[ticker] = den.get(ticker, 0.0) + weight
    return {t: num[t] / den[t] for t in num if den[t] > 0}


__all__ = ["FUND_LIST_URL", "HOLDING_ETFS", "LEAD_LAG_SESSIONS", "LEVERAGED", "NAV_WINDOW", "REPORTS_URL", "REPORT_DOC_URL", "Report", "Stored",
           "WATCHED", "known_report", "listed_reports", "nav_gaps", "parse_report", "rebalance_by_underlying", "series_ids",
           "stock_nav_gaps", "stock_pressure"]
