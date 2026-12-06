"""
shared/utils/company_registry.py

Company names for ticker symbols, read from the SEC's company_tickers.json. No table stores them: company_profile has
the symbol and industry only. Pure: parsed JSON in, plain records out.
"""
from __future__ import annotations

from typing import Any, List, Mapping, NamedTuple

REGISTRY_URL = "https://www.sec.gov/files/company_tickers.json"


class Company(NamedTuple):
    ticker: str
    cik: str
    name: str


def registry_companies(payload: Mapping[str, Any]) -> List[Company]:
    """One record per issuer, in the file's own order (largest first), keeping its first listed symbol."""
    out: List[Company] = []
    seen: set = set()
    for item in (payload or {}).values():
        if not isinstance(item, Mapping):
            continue
        ticker, name, cik = str(item.get("ticker") or "").strip().upper(), str(item.get("title") or "").strip(), item.get("cik_str")
        if not ticker or not name or not str(cik or "").isdigit() or str(cik) in seen:
            continue
        seen.add(str(cik))
        out.append(Company(ticker, str(int(cik)), name))
    return out


def rotation(items: List[Any], start: int, count: int) -> List[Any]:
    """`count` items from position `start`, wrapping round, so a small daily budget reaches the whole list in turn."""
    if not items:
        return []
    return [items[(start + i) % len(items)] for i in range(min(count, len(items)))]
