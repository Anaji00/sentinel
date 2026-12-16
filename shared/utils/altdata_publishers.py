"""
shared/utils/altdata_publishers.py

Macro figures from their original publishers: parsing, and a comparison with the first releases FRED had stored before the live releases moved to
the publishers on 4 Dec 2026 (reports/FRED terms and what Sentinel stores - 3 Dec.md). Pure.

BLS.gov cannot vouch for the data or analyses derived from these data after the data have been retrieved from BLS.gov.
Federal funds target range: © Federal Reserve Bank of New York, subject to the Terms of Use at newyorkfed.org.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence

from pydantic import BaseModel

# BLS series id -> the FRED series that republishes it.
# PPI final demand, seasonally adjusted, added 16 Dec 2026 (C2): in the same request, so it costs no extra BLS query.
BLS_SERIES: Dict[str, str] = {"CUSR0000SA0": "CPIAUCSL", "CUSR0000SA0L1E": "CPILFESL", "CES0000000001": "PAYEMS", "LNS14000000": "UNRATE",
                              "WPSFD4": "PPIFIS"}
FED_TARGET = "DFEDTARU"
# Not in the BLS and New York Fed reads: PCE and GDP come from BEA's flat files; the Labor Department's claims page refuses automated reads.
NOT_COVERED = ("ICSA",)
TOLERANCE = 0.0015                       # relative; first-release and revised values of an index differ by less than this when nothing is wrong


class Value(BaseModel):
    series: str                          # the FRED id, so both sources line up
    publisher: str
    period: date
    value: float


def parse_bls(payload: Mapping[str, Any]) -> List[Value]:
    if payload.get("status") != "REQUEST_SUCCEEDED":
        raise ValueError(f"BLS refused the request: {str(payload.get('message'))[:200]}")
    out = []
    for series in payload["Results"]["series"]:
        fred_id = BLS_SERIES.get(series["seriesID"])
        for d in series["data"]:
            if fred_id and str(d["period"]).startswith("M") and d["period"] != "M13":
                try:
                    value = float(d["value"])
                except ValueError:
                    continue             # "-" marks a month that was never published
                out.append(Value(series=fred_id, publisher="bls", period=date(int(d["year"]), int(d["period"][1:]), 1), value=value))
    if not out:
        raise ValueError("BLS answered with no monthly values")
    return out


def parse_effr(payload: Mapping[str, Any]) -> List[Value]:
    rows = [r for r in payload.get("refRates") or [] if r.get("targetRateTo") is not None]
    if not rows:
        raise ValueError("the New York Fed answered with no target range")
    return [Value(series=FED_TARGET, publisher="nyfed", period=date.fromisoformat(r["effectiveDate"]), value=float(r["targetRateTo"]))
            for r in rows]


class Comparison(BaseModel):
    series: str
    compared: int
    agreeing: int
    largest_gap: Optional[float]         # relative


def compare(original: Sequence[Value], fred: Mapping[tuple, float]) -> List[Comparison]:
    """Per series, how often the publisher's figure and FRED's stored first release agree, over the periods both hold."""
    gaps: Dict[str, List[float]] = {}
    for v in original:
        other = fred.get((v.series, v.period))
        if other:
            gaps.setdefault(v.series, []).append(abs(v.value - other) / abs(other))
    return [Comparison(series=s, compared=len(g), agreeing=sum(x <= TOLERANCE for x in g), largest_gap=max(g)) for s, g in sorted(gaps.items())]


__all__ = ["BLS_SERIES", "Comparison", "FED_TARGET", "NOT_COVERED", "TOLERANCE", "Value", "compare", "parse_bls", "parse_effr"]
