"""The cost of holding one perpetual on two venues, on one footing. Pure; services/collector-crypto reads and publishes.

Binance and Bybit refuse requests from the United States, so the comparison between them has never had a pair. OKX and Kraken answer. OKX charges a
rate per funding period, eight hours for most contracts and shorter for some, and gives the period's two ends; Kraken's is per hour. Both are put on eight
hours before they are compared: unscaled, a normal pair reads as a wide spread.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional

HOURS = 8.0
SPREAD_BPS, PRICE_GAP_PCT = 3.0, 0.35       # as for Binance against Bybit
REPEAT_SEC = 8 * 3600                       # a spread that stays is said again once a funding period
OKX_CONTRACTS = {"BTC": "BTC-USDT-SWAP", "ETH": "ETH-USDT-SWAP"}
KRAKEN_CONTRACTS = {"BTC": "PF_XBTUSD", "ETH": "PF_ETHUSD"}


@dataclass(frozen=True)
class Quote:
    venue: str
    rate_8h: float
    price: float


def _num(value: Any) -> Optional[float]:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def okx_quote(funding: Mapping[str, Any], mark: Mapping[str, Any]) -> Optional[Quote]:
    rate, price = _num(funding.get("fundingRate")), _num(mark.get("markPx"))
    now, following = _num(funding.get("fundingTime")), _num(funding.get("nextFundingTime"))
    if rate is None or not price or now is None or following is None or following <= now:
        return None                         # without the period the rate cannot be scaled
    return Quote("OKX", rate * HOURS / ((following - now) / 3_600_000), price)


def kraken_quotes(body: Mapping[str, Any]) -> Dict[str, Quote]:
    """{asset: quote}. `fundingRate` is dollars per coin per hour; `relativeFundingRate`, the same over the spot price, is sent when available."""
    by = {str(t.get("symbol") or "").upper(): t for t in body.get("tickers") or [] if isinstance(t, Mapping)}
    out: Dict[str, Quote] = {}
    for asset, symbol in KRAKEN_CONTRACTS.items():
        t = by.get(symbol) or {}
        price, relative, absolute = _num(t.get("markPrice")), _num(t.get("relativeFundingRate")), _num(t.get("fundingRate"))
        spot = _num(t.get("indexPrice")) or price
        if relative is None and absolute is not None and spot:
            relative = absolute / spot
        if price and relative is not None:
            out[asset] = Quote("Kraken", relative * HOURS, price)
    return out


def divergence(asset: str, a: Quote, b: Quote) -> Optional[Dict[str, Any]]:
    """The payload to publish, or None while the two agree."""
    spread = abs(a.rate_8h - b.rate_8h) * 10_000
    gap = abs(a.price - b.price) / a.price * 100
    if spread < SPREAD_BPS and gap < PRICE_GAP_PCT:
        return None
    return {"asset": asset, "trade_type": "CROSS_EXCHANGE_FUNDING_DIVERGENCE", "venue_a": a.venue, "venue_b": b.venue,
            "funding_rate_a": a.rate_8h, "funding_rate_b": b.rate_8h, "price_a": a.price, "price_b": b.price,
            "funding_spread_bps": round(spread, 2), "price_spread_pct": round(gap, 4)}


def worth_saying(spread_bps: float, now: float, said: Optional[tuple]) -> bool:
    """`said` is (spread, when) of the last one published for the asset: again only once it has widened by a full step, or a funding period later."""
    return said is None or spread_bps >= said[0] + SPREAD_BPS or now - said[1] >= REPEAT_SEC


__all__ = ["OKX_CONTRACTS", "Quote", "REPEAT_SEC", "divergence", "kraken_quotes", "okx_quote", "worth_saying"]
