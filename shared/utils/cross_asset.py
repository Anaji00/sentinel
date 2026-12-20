"""
shared/utils/cross_asset.py

An unusual day in a commodity or a country's equity market, told from its US-listed fund.

Futures prices are stored once an evening and raised no event, so "crude up 6%" reached no rule. The radar already snapshots
every US listing each minute; these funds are in that sweep. A commodity's fund stands in for its future, under the future's
symbol, which is what headlines, ships and odds markets are tagged with. A country's fund stands for itself. Pure.
"""
from __future__ import annotations

import statistics
from typing import Dict, List, Optional, Sequence, Tuple

SOURCE = "cross_asset_watch"
RAW_TYPE = "cross_asset_move"
TAG = "cross_asset_move"
MODEL_WATCH_KEY = "sentinel:cross_asset:model_watches"      # hash symbol -> expiry, added by the rule writer

# fund -> (the symbol the event is about, the name a reader sees)
COMMODITY_FUNDS: Dict[str, Tuple[str, str]] = {
    "USO": ("CL=F", "Crude oil"), "BNO": ("BZ=F", "Brent crude"), "UNG": ("NG=F", "Natural gas"),
    "GLD": ("GC=F", "Gold"), "WEAT": ("ZW=F", "Wheat"), "CORN": ("ZC=F", "Corn"), "CPER": ("HG=F", "Copper"),
}
# fund -> (ISO country, name)
COUNTRY_FUNDS: Dict[str, Tuple[str, str]] = {
    "ARGT": ("AR", "Argentina"), "EWZ": ("BR", "Brazil"), "EWW": ("MX", "Mexico"), "TUR": ("TR", "Turkey"),
    "EZA": ("ZA", "South Africa"), "EPOL": ("PL", "Poland"), "FXI": ("CN", "China"), "INDA": ("IN", "India"),
    "EWY": ("KR", "South Korea"), "EWT": ("TW", "Taiwan"), "EIS": ("IL", "Israel"), "KSA": ("SA", "Saudi Arabia"),
    "ECH": ("CL", "Chile"), "COLO": ("CO", "Colombia"), "EPU": ("PE", "Peru"), "GREK": ("GR", "Greece"),
}
# The market's own day (16 Dec 2026, X1): SPY fell 3.6% on 20 Nov and rose 4.7% on 23 Nov and no alert was about the market.
MARKET_FUNDS: Dict[str, str] = {
    "SPY": "S&P 500", "QQQ": "Nasdaq 100", "IWM": "Small caps", "SMH": "Chip stocks", "TLT": "Long Treasuries",
    "HYG": "High-yield bonds", "VIXY": "Volatility (VIX futures)",
}
FUNDS: Tuple[str, ...] = tuple(COMMODITY_FUNDS) + tuple(COUNTRY_FUNDS) + tuple(MARKET_FUNDS)

# Unusual is 2.5 of the fund's own daily standard deviations, held between a floor and a ceiling. Without the ceiling a
# volatile year (oil, 3.3% a day) would call a 6% day ordinary. Counted over a year of closes to 11 December 2026: about
# two commodity days and two to three country days a week.
SIGMAS = 2.5
COMMODITY_BOUNDS = (3.0, 5.0)
COUNTRY_BOUNDS = (4.0, 8.0)
MARKET_BOUNDS = (1.5, 10.0)        # SPY's 2.5 sigma is about 2.5%; VIXY's sits near the ceiling
WATCHED_BOUNDS = (3.0, 10.0)       # a stock or fund the rule writer asked for
MIN_SESSIONS = 60


def daily_sigma(closes: Sequence[float]) -> Optional[float]:
    """Standard deviation of daily percentage returns, or None with too little history."""
    returns = [(b / a - 1.0) * 100.0 for a, b in zip(closes, closes[1:]) if a > 0 and b > 0]
    if len(returns) < MIN_SESSIONS:
        return None
    return statistics.stdev(returns)


def threshold(fund: str, sigma: Optional[float]) -> float:
    """The move, in percent, this fund has to make. With no history, the ceiling: better to miss a small day than to guess."""
    if fund in COMMODITY_FUNDS:
        low, high = COMMODITY_BOUNDS
    elif fund in MARKET_FUNDS:
        low, high = MARKET_BOUNDS
    else:
        low, high = COUNTRY_BOUNDS if fund in COUNTRY_FUNDS else WATCHED_BOUNDS
    return high if sigma is None else min(high, max(low, SIGMAS * sigma))


def anomaly_score(move_pct: float, limit: float) -> float:
    """0.6 at the threshold, rising with the size of the move."""
    return round(min(0.95, 0.6 + 0.2 * (abs(move_pct) / limit - 1.0)), 4)


def payload(fund: str, move_pct: float, limit: float, price: float, breadth: Optional[Dict[str, int]] = None) -> Dict[str, object]:
    """The raw event's body. A market fund's day also carries how many covered stocks moved 8% either way, when known."""
    body: Dict[str, object] = {"fund": fund, "day_pct": round(move_pct, 2), "threshold_pct": round(limit, 2), "price": price}
    if breadth:
        body["stocks_up_8"], body["stocks_down_8"] = int(breadth.get("up", 0)), int(breadth.get("down", 0))
    return body


def breadth_text(p: Dict[str, object]) -> str:
    """", with 41 covered stocks up 8% or more and 3 down" for a market day; empty when the count is unknown."""
    up, down = p.get("stocks_up_8"), p.get("stocks_down_8")
    if up is None or down is None:
        return ""
    return f", with {up} covered stocks up 8% or more and {down} down"


def describe(fund: str, move_pct: float) -> Tuple[str, str, List[str]]:
    """(subject symbol, headline, tags) for one unusual day."""
    if fund in COMMODITY_FUNDS:
        symbol, name = COMMODITY_FUNDS[fund]
        kind, extra = "commodity", []
    elif fund in COUNTRY_FUNDS:
        iso, name = COUNTRY_FUNDS[fund]
        symbol, kind, extra = fund, "country_fund", [f"country:{iso.lower()}"]
    elif fund in MARKET_FUNDS:
        symbol, name, kind, extra = fund, MARKET_FUNDS[fund], "market_day", ["us", "market_wide"]
    else:
        symbol, name, kind, extra = fund, fund, "watched", []
    return (symbol, f"{name} {move_pct:+.1f}% on the day ({fund}), an unusual move for it",
            [TAG, kind, f"exposes:{symbol}", *extra])
