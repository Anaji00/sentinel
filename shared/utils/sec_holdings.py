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
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Tuple

import numpy as np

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
F13_FIRST_PERIOD = date(2015, 12, 31)    # every quarter from here is summed per stock; the fails files that give a CUSIP its ticker start in 2016
_F13_PART = 250_000                      # positions gathered before they are packed
F13_POSITION_QUARTERS = 4                # each institution's own positions are kept for the newest quarters only: millions of rows a quarter


def f13_period(url: str) -> Optional[date]:
    """The quarter end a data set mainly holds: the last day of the first month of its three-month filing window
    ("01jun2026-31aug2026" holds 30 June). Until 2024 a file was a calendar quarter of filing ("2023q4" holds 30 September), and the two months
    between the schemes ("01jan2024-29feb2024") hold 31 December. None for a name in any other shape."""
    old = re.search(r"(\d{4})q([1-4])_form13f\.zip", url.lower())
    if old:
        return date(int(old.group(1)), 3 * int(old.group(2)) - 2, 1) - timedelta(days=1)
    m = re.search(r"01([a-z]{3})(\d{4})-\d{2}[a-z]{3}\d{4}_form13f\.zip", url.lower())
    if not m:
        return None
    try:
        first = datetime.strptime(f"01 {m.group(1)} {m.group(2)}", "%d %b %Y").date()
    except ValueError:
        return None
    if first.month == 1:
        return first - timedelta(days=1)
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


@dataclass(frozen=True)
class F13Quarter:
    """One quarter's 13F positions, one per institution and stock, sorted by stock. Arrays, because a quarter has millions."""
    tickers: List[str]
    filers: List[str]                # CIKs of every institution that filed, holding a matched stock or not
    ticker_at: np.ndarray            # position -> index into tickers
    filer_at: np.ndarray             # position -> index into filers
    shares: np.ndarray

    def stocks(self) -> Iterator[Tuple[str, int, float, float, float]]:
        """(ticker, institutions holding it, shares they hold, the five largest holders' part of those, Herfindahl index 0 to 10,000)."""
        starts = np.flatnonzero(np.r_[True, np.diff(self.ticker_at) != 0]) if len(self.ticker_at) else np.array([], dtype=np.int64)
        for a, b in zip(starts, np.r_[starts[1:], len(self.ticker_at)]):
            held = self.shares[a:b]
            total = float(held.sum())
            part = held / total
            yield self.tickers[int(self.ticker_at[a])], int(b - a), total, float(np.sort(part)[-5:].sum()), float((part * part).sum() * 10_000.0)

    def positions(self, size: int) -> Iterator[List[Tuple[str, int, float]]]:
        """(ticker, institution's CIK, shares), `size` rows at a time."""
        for a in range(0, len(self.shares), size):
            yield [(self.tickers[t], int(self.filers[f]), float(n))
                   for t, f, n in zip(self.ticker_at[a:a + size], self.filer_at[a:a + size], self.shares[a:a + size])]


def aggregate_13f(rows: Iterable[Mapping[str, str]], filings: Mapping[str, str], tickers: Mapping[str, str]) -> F13Quarter:
    """Each institution's common shares in each stock, summed over its lines. Option rows and principal amounts say something else and are left out."""
    filers = sorted(set(filings.values()))
    filer_ids = {f: k for k, f in enumerate(filers)}
    ticker_ids: Dict[str, int] = {}
    pairs, amounts = array("I"), array("d")
    width = len(filers) or 1
    code_parts: List[np.ndarray] = []
    amount_parts: List[np.ndarray] = []

    def keep_part() -> None:
        code_parts.append(np.array(pairs, dtype=np.uint32))
        amount_parts.append(np.array(amounts, dtype=np.float64))
        del pairs[:], amounts[:]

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
        if not 0 < held < float("inf"):
            continue
        # An unsigned 32-bit code holds 60,000 stocks times 70,000 institutions; a quarter has about 7,000 and 9,000, and array() refuses more.
        pairs.append(ticker_ids.setdefault(ticker, len(ticker_ids)) * width + filer_ids[filer])
        amounts.append(held)
        if len(pairs) >= _F13_PART:
            keep_part()
    # The collector has 512 MB for everything, so a growing array is never copied whole and each piece is dropped as soon as it is used.
    keep_part()
    codes = np.concatenate(code_parts)
    code_parts.clear()
    order = np.argsort(codes, kind="stable").astype(np.int32)
    codes = codes[order]
    held_by = np.concatenate(amount_parts)
    amount_parts.clear()
    held_by = held_by[order]
    del order
    starts = np.flatnonzero(np.r_[True, codes[1:] != codes[:-1]]) if len(codes) else np.array([], dtype=np.int64)
    summed = np.add.reduceat(held_by, starts) if len(codes) else held_by
    del held_by
    codes = codes[starts]
    return F13Quarter(list(ticker_ids), filers, (codes // width).astype(np.int32), (codes % width).astype(np.int32), summed)


def f13_names(covers: Iterable[Mapping[str, str]], filings: Mapping[str, str]) -> Dict[int, str]:
    """CIK -> the institution's name on the filing that counted."""
    return {int(filings[c["ACCESSION_NUMBER"]]): name for c in covers
            if c["ACCESSION_NUMBER"] in filings and (name := (c.get("FILINGMANAGER_NAME") or "").strip())}


def tsv(lines: Iterable[str]) -> Iterable[Dict[str, str]]:
    """N-PORT's tab-separated rows, quotes being ordinary characters there."""
    return csv.DictReader(lines, delimiter="\t", quoting=csv.QUOTE_NONE)


def nport_quarter(url: str) -> Optional[str]:
    m = re.search(r"(\d{4}q[1-4])_nport\.zip", url)
    return m.group(1) if m else None


def retry_allowed(attempts: Optional[int]) -> bool:
    return (attempts or 0) < MAX_FILE_ATTEMPTS


__all__: Sequence[str] = ["F13_FIRST_PERIOD", "F13_PAGE", "F13_POSITION_QUARTERS", "F13Quarter", "aggregate_13f", "f13_filings", "f13_names", "f13_period", "f13_public_day", "FTD_PAGE", "FTD_START_YEAR", "MAX_FILE_ATTEMPTS", "NPORT_PAGE", "aggregate_holdings",
                          "file_links", "ftd_public_on", "ftd_year", "latest_filings", "nport_quarter", "parse_ftd",
                          "retry_allowed", "tsv"]
