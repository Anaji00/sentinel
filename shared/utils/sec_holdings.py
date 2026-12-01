"""
shared/utils/sec_holdings.py

Parses two free SEC bulk sets. Pure; services/collector-tradfi/sec_holdings.py fetches.

  Fails-to-deliver  twice-monthly pipe-delimited files. The SEC warns a fail is not
                    evidence of short selling, abusive or otherwise.
  Form N-PORT       quarterly zips of funds' monthly holdings. A row becomes public
                    well after its month, so readers must use `first_public`.
  Form 13F          zips of institutions' quarter-end holdings, one per three months of filing. Only filings made by the deadline are counted,
                    and the quarter is dated the day after it, so a reader cannot see a position before everyone could.

The fails files carry CUSIP and symbol together, which lets holdings be matched by
CUSIP without loading N-PORT's identifiers table (256 MB) into memory.
"""
from __future__ import annotations

import csv
import re
from array import array
from datetime import date, datetime, timedelta
from typing import Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

FTD_PAGE = "https://www.sec.gov/data/foiadocsfailsdatahtm"
NPORT_PAGE = "https://www.sec.gov/data-research/sec-markets-data/form-n-port-data-sets"
FTD_START_YEAR = 2016
MAX_FILE_ATTEMPTS = 3

csv.field_size_limit(10_000_000)

FtdRow = Tuple[date, str, str, int, Optional[float]]


def file_links(page: str, pattern: str) -> List[str]:
    """Absolute, de-duplicated links on an SEC page matching `pattern`."""
    out: List[str] = []
    for href in re.findall(rf'href="([^"]*{pattern}[^"]*)"', page):
        url = href if href.startswith("http") else "https://www.sec.gov" + href
        if url not in out:
            out.append(url)
    return out


def ftd_year(url: str) -> Optional[int]:
    m = re.search(r"cnsfails(\d{4})", url)
    return int(m.group(1)) if m else None


def parse_ftd(text: str) -> List[FtdRow]:
    """(settlement day, ticker, cusip, shares failed, price). The header, the trailer
    and malformed lines are skipped; repeats of a day and ticker are summed."""
    rows: Dict[Tuple[date, str], List] = {}
    for line in text.splitlines():
        p = line.split("|")
        if len(p) < 6 or not p[0].strip().isdigit():
            continue
        symbol, cusip = p[2].strip().upper(), p[1].strip().upper()
        try:
            day = datetime.strptime(p[0].strip(), "%Y%m%d").date()
            qty = int(p[3].strip())
        except ValueError:
            continue
        if not symbol or qty <= 0:
            continue
        try:
            price: Optional[float] = float(p[5].strip())
        except ValueError:
            price = None
        got = rows.get((day, symbol))
        if got:
            got[3] += qty
        else:
            rows[(day, symbol)] = [day, symbol, cusip, qty, price]
    return [tuple(r) for r in rows.values()]  # type: ignore[misc]


def ftd_public_on(settle: date) -> date:
    """When a settlement day's file is out, at the SEC's stated schedule: the first
    half of a month at its end, the second half about the 15th of the next."""
    first_next = (settle.replace(day=1) + timedelta(days=32)).replace(day=1)
    if settle.day <= 15:
        return first_next - timedelta(days=1)
    return first_next.replace(day=15)


def _day(text: str) -> Optional[date]:
    try:
        return datetime.strptime(text.strip().title(), "%d-%b-%Y").date()
    except (ValueError, AttributeError):
        return None


def latest_filings(submissions: Iterable[Mapping[str, str]],
                   funds: Iterable[Mapping[str, str]]) -> Dict[str, Tuple[date, date]]:
    """accession -> (month reported, filing day), one filing per fund and month: the
    latest, so an amendment replaces its original rather than adding to it."""
    series = {f["ACCESSION_NUMBER"]: f.get("SERIES_ID") or f["ACCESSION_NUMBER"] for f in funds}
    best: Dict[Tuple[str, date], Tuple[date, str]] = {}
    for s in submissions:
        acc = s["ACCESSION_NUMBER"]
        report, filed = _day(s.get("REPORT_DATE", "")), _day(s.get("FILING_DATE", ""))
        if not report or not filed or acc not in series:
            continue
        key = (series[acc], report.replace(day=1))
        if key not in best or filed >= best[key][0]:
            best[key] = (filed, acc)
    return {acc: (key[1], filed) for key, (filed, acc) in best.items()}


def aggregate_holdings(rows: Iterable[Mapping[str, str]], filings: Mapping[str, Tuple[date, date]],
                       tickers: Mapping[str, str]) -> Dict[Tuple[date, str], List]:
    """(month, ticker) -> [positions, shares, value, latest filing day]. Long common
    stock counted in shares only: bonds, derivatives and shorts say something else."""
    out: Dict[Tuple[date, str], List] = {}
    for r in rows:
        if r.get("ASSET_CAT") != "EC" or r.get("PAYOFF_PROFILE") != "Long" or r.get("UNIT") != "NS":
            continue
        filing = filings.get(r.get("ACCESSION_NUMBER", ""))
        ticker = tickers.get((r.get("ISSUER_CUSIP") or "").strip().upper())
        if not filing or not ticker:
            continue
        try:
            shares, value = float(r["BALANCE"]), float(r["CURRENCY_VALUE"])
        except (KeyError, TypeError, ValueError):
            continue
        rate = (r.get("EXCHANGE_RATE") or "").strip()
        if rate:
            try:
                value /= float(rate) or 1.0
            except ValueError:
                continue
        got = out.setdefault((filing[0], ticker), [0, 0.0, 0.0, filing[1]])
        got[0] += 1
        got[1] += shares
        got[2] += value
        got[3] = max(got[3], filing[1])
    return out


F13_PAGE = "https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets"
# 45 days by rule, rolled past a weekend and a holiday: 14 Feb 2026 was a Saturday before Presidents' Day, so that deadline was day 48. At 47,
# about 1,700 institutions' filings made on the day were left out of that quarter (seen in the first load, 29 Nov 2026).
F13_DEADLINE_DAYS = 49
F13_QUARTERS = 9                # the newest files loaded: two years of quarter-on-quarter changes


def f13_period(url: str) -> Optional[date]:
    """The quarter end a data set mainly holds: the last day of the first month of its three-month filing window
    ("01jun2026-31aug2026" holds 30 June). None for a name in any other shape."""
    m = re.search(r"01([a-z]{3})(\d{4})-\d{2}[a-z]{3}\d{4}_form13f\.zip", url.lower())
    if not m:
        return None
    try:
        first = datetime.strptime(f"01 {m.group(1)} {m.group(2)}", "%d %b %Y").date()
    except ValueError:
        return None
    end = (first + timedelta(days=32)).replace(day=1) - timedelta(days=1)
    return end if end.month in (3, 6, 9, 12) else None


def f13_public_day(period: date) -> date:
    return period + timedelta(days=F13_DEADLINE_DAYS + 1)


def f13_filings(submissions: Iterable[Mapping[str, str]], covers: Iterable[Mapping[str, str]], period: date) -> Dict[str, str]:
    """accession -> filer, for what each filer had on file for `period` by the deadline: its latest original or restatement, plus any
    new-holdings amendment filed after that one. Notices and later filings are left out."""
    kinds = {c["ACCESSION_NUMBER"]: (c.get("AMENDMENTTYPE") or "").strip().upper() for c in covers}
    deadline = period + timedelta(days=F13_DEADLINE_DAYS)
    by_filer: Dict[str, List[Tuple[date, str, str]]] = {}
    for s in submissions:
        filed, reported = _day(s.get("FILING_DATE", "")), _day(s.get("PERIODOFREPORT", ""))
        if not filed or reported != period or filed > deadline or not str(s.get("SUBMISSIONTYPE", "")).startswith("13F-HR"):
            continue
        by_filer.setdefault(s["CIK"], []).append((filed, s["ACCESSION_NUMBER"], kinds.get(s["ACCESSION_NUMBER"], "")))
    out: Dict[str, str] = {}
    for filer, rows in by_filer.items():
        rows.sort()
        bases = [k for k, (_, _, kind) in enumerate(rows) if kind != "NEW HOLDINGS"]
        for _, accession, _ in rows[bases[-1]:] if bases else rows:
            out[accession] = filer
    return out


def aggregate_13f(rows: Iterable[Mapping[str, str]], filings: Mapping[str, str],
                  tickers: Mapping[str, str]) -> Tuple[Dict[str, Tuple[int, float]], int]:
    """({ticker: (institutions holding it, shares they hold)}, institutions that filed). Common shares only: option rows and principal
    amounts say something else. Holder pairs are kept as packed integers, since a quarter has millions of rows."""
    filer_ids = {f: k for k, f in enumerate(sorted(set(filings.values())))}
    ticker_ids: Dict[str, int] = {}
    shares: Dict[str, float] = {}
    pairs = array("q")
    width = len(filer_ids) or 1
    for r in rows:
        filer = filings.get(r.get("ACCESSION_NUMBER", ""))
        if filer is None or (r.get("PUTCALL") or "").strip() or (r.get("SSHPRNAMTTYPE") or "").strip().upper() != "SH":
            continue
        ticker = tickers.get((r.get("CUSIP") or "").strip().upper())
        if not ticker:
            continue
        try:
            held = float(r["SSHPRNAMT"])
        except (KeyError, TypeError, ValueError):
            continue
        if held <= 0:
            continue
        shares[ticker] = shares.get(ticker, 0.0) + held
        pairs.append(ticker_ids.setdefault(ticker, len(ticker_ids)) * width + filer_ids[filer])
    holders: Dict[int, int] = {}
    last = None
    for code in sorted(pairs):
        if code != last:
            holders[code // width] = holders.get(code // width, 0) + 1
            last = code
    return {t: (holders.get(k, 0), shares[t]) for t, k in ticker_ids.items()}, len(filer_ids)


def tsv(lines: Iterable[str]) -> Iterable[Dict[str, str]]:
    """N-PORT's tab-separated rows, quotes being ordinary characters there."""
    return csv.DictReader(lines, delimiter="\t", quoting=csv.QUOTE_NONE)


def nport_quarter(url: str) -> Optional[str]:
    m = re.search(r"(\d{4}q[1-4])_nport\.zip", url)
    return m.group(1) if m else None


def retry_allowed(attempts: Optional[int]) -> bool:
    return (attempts or 0) < MAX_FILE_ATTEMPTS


__all__: Sequence[str] = ["F13_PAGE", "F13_QUARTERS", "aggregate_13f", "f13_filings", "f13_period", "f13_public_day", "FTD_PAGE", "FTD_START_YEAR", "MAX_FILE_ATTEMPTS", "NPORT_PAGE", "aggregate_holdings",
                          "file_links", "ftd_public_on", "ftd_year", "latest_filings", "nport_quarter", "parse_ftd",
                          "retry_allowed", "tsv"]
