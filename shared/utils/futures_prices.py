"""
shared/utils/futures_prices.py

A futures symbol holds the contract's price or nothing.

The macro collector used to quote a future through a fund when it had no contract price: Brent at BNO's 58.82 with Brent near 90. October's
repair moved the old rows but left the fund as the fallback, so every closed market and failed request stored a fund's price again under the
contract's name (found 26 Dec 2026). A bar row has no field that says so, and every chart, correlation and price lookup read it as the
contract. Pure.
"""
from __future__ import annotations

import math
from datetime import datetime
from typing import Dict, Final, Literal, Mapping, Optional

# The fund each future was quoted through. Only to recognise old rows; nothing may quote a future from it.
FUND_OF: Final[Dict[str, str]] = {
    "CL=F": "USO", "BZ=F": "BNO", "NG=F": "UNG", "GC=F": "GLD", "SI=F": "SLV", "ZC=F": "CORN", "ZW=F": "WEAT", "NQ=F": "QQQ", "ES=F": "SPY",
}
# How far a stored price may sit from a reference and still be that instrument's, as a log difference.
NEAR: Final[float] = 0.10
# A quote was the contract's or the fund's. With no fund price to compare with, one this far from the contract's own bars was not the contract's.
FAR: Final[float] = 0.30

Kind = Literal["fund", "contract", "unclear"]


def is_future(ticker: object) -> bool:
    return str(ticker or "").strip().upper().endswith("=F")


def is_fund_price(payload: Mapping[str, object]) -> bool:
    """A bar named as a future but quoted from another instrument."""
    ticker = str(payload.get("ticker") or "").strip().upper()
    if not is_future(ticker):
        return False
    quoted = str(payload.get("proxy_symbol") or ticker).strip().upper()
    return bool(payload.get("is_proxy")) or quoted != ticker


def on_the_minute(at: datetime) -> bool:
    """A contract bar is stamped at its own minute, a quote at the moment it was fetched."""
    return at.second == 0 and at.microsecond == 0


def stored_price_kind(at: datetime, close: float, fund: Optional[float], contract: Optional[float]) -> Kind:
    """Whose price a row stored under a future's name is, from the fund's and the contract's own prices around that time.

    Only a row fetched as a quote can be a fund's. It must sit near the fund and at least twice as near to it as to the contract; silver and its
    fund are 8% apart, so nearness alone is not enough. Where the fund has no price, a row FAR from the contract is the fund's. Anything else
    that is not clearly the contract is unclear, and is left alone."""
    if on_the_minute(at):
        return "contract"
    if close <= 0 or not contract or contract <= 0:
        return "unclear"
    to_contract = abs(math.log(close / contract))
    if not fund or fund <= 0:
        return "fund" if to_contract >= FAR else "unclear"
    to_fund = abs(math.log(close / fund))
    if to_fund <= NEAR and to_fund * 2 <= to_contract:
        return "fund"
    if to_contract <= NEAR and to_contract * 2 <= to_fund:
        return "contract"
    return "unclear"


__all__ = ["FAR", "FUND_OF", "NEAR", "Kind", "is_fund_price", "is_future", "on_the_minute", "stored_price_kind"]
