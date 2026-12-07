"""
shared/utils/macro_publishers.py

Live macro releases from the agencies that publish them, in the observation shape the release logic already reads
([{"date": "YYYY-MM-DD", "value": ...}], newest first). Switched from FRED on 4 Dec 2026 (reports/FRED terms and what Sentinel stores - 3 Dec.md).
Pure parsing and scheduling; services/collector-macro/publisher_releases.py fetches.

  CPI, core CPI, payrolls, unemployment   Bureau of Labor Statistics public API
  PCE, core PCE, real GDP                 Bureau of Economic Analysis NIPA flat files
  Federal funds target (upper bound)      New York Fed, with the Federal Reserve's FOMC statement ahead of it
  10y-2y and 10y-3m                       US Treasury daily par yield curve

Series keep the FRED ids as their names, so the record of what has already been announced carries over.
"""
from __future__ import annotations

import csv
import html
import io
import re
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import altdata_publishers as pub

Observation = Dict[str, str]

BLS_IDS: Tuple[str, ...] = tuple(pub.BLS_SERIES.values())
# file name -> {BEA series code: series id}
BEA_FILES: Dict[str, Dict[str, str]] = {
    "NipaDataM.txt": {"DPCERG": "PCEPI", "DPCCRG": "PCEPILFE"},
    "NipaDataQ.txt": {"A191RL": "A191RL1Q225SBEA"},
}
BEA_IDS: Dict[str, str] = {series: name for name, codes in BEA_FILES.items() for series in codes.values()}
# series id -> (long column, short column) in the Treasury CSV
CURVE_COLUMNS: Dict[str, Tuple[str, str]] = {"T10Y2Y": ("10 Yr", "2 Yr"), "T10Y3M": ("10 Yr", "3 Mo")}
PUBLISHED: frozenset = frozenset(BLS_IDS) | frozenset(BEA_IDS) | frozenset(CURVE_COLUMNS) | {pub.FED_TARGET}

# BLS allows 25 unregistered queries a day (500 with a free key). The shadow store takes two of them.
BLS_DAILY_CAP, BLS_DAILY_CAP_KEYED = 22, 400
# UTC hours spanning 08:30 New York in both winter and summer time, with room for a late posting.
BLS_WINDOW = (12 * 60 + 30, 15 * 60)
BLS_WINDOW_SEC, BLS_IDLE_SEC = 10 * 60, 4 * 3600


def bls_due(now: datetime, last: Optional[datetime], keyed: bool) -> bool:
    """Whether to ask BLS again: every ten minutes around the release hour on weekdays (always, with a key), else every four hours."""
    if last is None:
        return True
    minutes = now.hour * 60 + now.minute
    busy = keyed or (now.weekday() < 5 and BLS_WINDOW[0] <= minutes < BLS_WINDOW[1])
    return (now - last).total_seconds() >= (BLS_WINDOW_SEC if busy else BLS_IDLE_SEC) - 30


def observations(values: Sequence[pub.Value], series_id: str, limit: int) -> List[Observation]:
    rows = sorted((v for v in values if v.series == series_id), key=lambda v: v.period, reverse=True)
    return [{"date": v.period.isoformat(), "value": str(v.value)} for v in rows[:limit]]


_BEA_LINE = re.compile(r"^(\w+),(\d{4})([MQ])(\d{1,2}),\"?(-?[\d,.]+)\"?\s*$")


class BeaScanner:
    """Picks the wanted series out of a 35 MB NIPA file fed in chunks, keeping only their lines."""

    def __init__(self, codes: Mapping[str, str]):
        self.codes = dict(codes)
        self._wanted = re.compile(rb"^(?:" + b"|".join(c.encode() for c in codes) + rb"),[^\r\n]*", re.M)
        self._rest = b""
        self._lines: List[bytes] = []

    def feed(self, chunk: bytes) -> None:
        data = self._rest + chunk
        cut = data.rfind(b"\n") + 1
        self._lines += self._wanted.findall(data[:cut])
        self._rest = data[cut:]

    def values(self) -> List[pub.Value]:
        out = []
        for raw in self._lines + self._wanted.findall(self._rest):
            m = _BEA_LINE.match(raw.decode("ascii", "replace"))
            if not m:
                continue
            code, year, kind, number, value = m.groups()
            month = int(number) if kind == "M" else 3 * int(number) - 2      # a quarter is dated by its first month, as before
            out.append(pub.Value(series=self.codes[code], publisher="bea", period=date(int(year), month, 1),
                                 value=float(value.replace(",", ""))))
        missing = set(self.codes.values()) - {v.series for v in out}
        if missing:
            raise ValueError(f"the BEA file holds no values for {', '.join(sorted(missing))}")
        return out


def curve_observations(texts: Sequence[str], series_id: str, limit: int) -> List[Observation]:
    """The long yield less the short one, per day, from one or more years of the Treasury CSV."""
    long_col, short_col = CURVE_COLUMNS[series_id]
    by_day: Dict[date, float] = {}
    for text in texts:
        reader = csv.DictReader(io.StringIO(text))
        if not reader.fieldnames or not {"Date", long_col, short_col} <= set(reader.fieldnames):
            raise ValueError(f"not the Treasury yield curve file: {text[:80]!r}")
        for row in reader:
            if row[long_col] and row[short_col]:
                day = datetime.strptime(row["Date"], "%m/%d/%Y").date()
                by_day[day] = round(float(row[long_col]) - float(row[short_col]), 2)
    return [{"date": d.isoformat(), "value": str(by_day[d])} for d in sorted(by_day, reverse=True)[:limit]]


def newest_statement(feed: str) -> Optional[Tuple[str, datetime]]:
    """(link, published) of the latest FOMC statement in the Federal Reserve's monetary policy feed, if it lists one."""
    if not feed or not feed.strip():
        return None
    try:
        root = ET.fromstring(feed.lstrip("\ufeff"))
    except ET.ParseError:
        return None
    found = []
    for item in root.iter("item"):
        if "issues FOMC statement" in (item.findtext("title") or ""):
            try:
                link, when = (item.findtext("link") or "").strip(), parsedate_to_datetime((item.findtext("pubDate") or "").strip())
                found.append((link, when.astimezone(timezone.utc)))
            except (TypeError, ValueError):
                continue
    return max(found, key=lambda f: f[1]) if found else None


_NUMBER = r"(\d+-\d/\d|\d/\d|\d+)"
_TARGET = re.compile(r"Committee decided to (?:maintain|raise|lower) the target range for the federal funds rate"
                     r"(?: by \d/\d percentage points?)?(?: by \d+-\d/\d percentage points?)? (?:at|to) " + _NUMBER + " to " + _NUMBER + " percent")


def _rate(text: str) -> float:
    whole, _, fraction = text.rpartition("-")
    if "/" in fraction:
        top, bottom = fraction.split("/")
        return float(whole or 0) + int(top) / int(bottom)
    return float(fraction)


def statement_upper(page: str) -> float:
    """The upper bound of the target range the Committee decided on, read from the statement page."""
    text = html.unescape(re.sub(r"<[^>]+>", " ", page))
    text = re.sub(r"\s+", " ", re.sub("[‐-―]", "-", text))
    m = _TARGET.search(text)
    if not m:
        raise ValueError("no target-range decision found in the FOMC statement")
    return _rate(m.group(2))


def with_statement(target: List[Observation], published: datetime, upper: float) -> Tuple[List[Observation], bool]:
    """The New York Fed's history with the statement's range ahead of it, until the New York Fed reports the day it takes effect."""
    effective = (published + timedelta(days=1)).date().isoformat()
    if target and target[0]["date"] >= effective:
        return target, False
    return [{"date": effective, "value": str(upper)}] + target, True


__all__ = ["BEA_FILES", "BEA_IDS", "BLS_DAILY_CAP", "BLS_DAILY_CAP_KEYED", "BLS_IDS", "BeaScanner", "CURVE_COLUMNS", "Observation", "PUBLISHED",
           "bls_due", "curve_observations", "newest_statement", "observations", "statement_upper", "with_statement"]
