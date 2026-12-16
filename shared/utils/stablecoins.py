"""Stablecoins off their dollar peg. Pure.

The stress test of 16 Dec 2026 had no price for a stablecoin, so USDC losing its peg in March 2023 (to about $0.88) could reach no
rule. Two free public tickers cover the two largest: USDT-USD on Coinbase and USDC/USD on Kraken (Coinbase has no USDC market;
it treats USDC as dollars). A reading at least DEPEG_PCT from $1 is an event, once per coin per hour.
"""
from __future__ import annotations

from typing import Any, Dict, Optional

SOURCE = "stablecoin_peg"
TAG = "stablecoin_depeg"
DEPEG_PCT = 0.5
POLL_SEC = 60
SENT_KEY = "sentinel:stablecoin:depeg:{coin}:{hour}"
SENT_TTL_SEC = 2 * 3600

TICKERS = {
    "USDT": ("coinbase", "https://api.exchange.coinbase.com/products/USDT-USD/ticker"),
    "USDC": ("kraken", "https://api.kraken.com/0/public/Ticker?pair=USDCUSD"),
}


def price_from(venue: str, body: Any) -> Optional[float]:
    """The last price in a venue's ticker reply, or None when the reply carries none."""
    try:
        if venue == "coinbase":
            return float(body["price"])
        if venue == "kraken":
            if body.get("error"):
                return None
            result = body.get("result") or {}
            pair = next(iter(result.values()))
            return float(pair["c"][0])
    except (KeyError, TypeError, ValueError, StopIteration, IndexError, AttributeError):
        return None
    return None


def off_peg_pct(price: Optional[float]) -> Optional[float]:
    """Percent from $1, signed; None for no price or an impossible one."""
    if price is None or not (0.0 < price < 2.0):
        return None
    return round((price - 1.0) * 100.0, 3)


def depeg(coin: str, price: Optional[float], threshold: float = DEPEG_PCT) -> Optional[Dict[str, Any]]:
    """Headline, tags and score when the coin is at least `threshold` percent from $1, else None."""
    off = off_peg_pct(price)
    if off is None or abs(off) < threshold:
        return None
    side = "below" if off < 0 else "above"
    score = round(min(0.95, 0.6 + 0.07 * (abs(off) - threshold)), 4)
    return {
        "headline": f"{coin} off its dollar peg: ${price:.4f} ({off:+.2f}%)",
        "tags": ["crypto", "stablecoin", TAG, f"{TAG}_{side}", coin.lower(), "subject:coin:" + coin],
        "score": score, "off_peg_pct": off, "price": price,
    }


__all__ = ["DEPEG_PCT", "POLL_SEC", "SENT_KEY", "SENT_TTL_SEC", "SOURCE", "TAG", "TICKERS", "depeg", "off_peg_pct", "price_from"]
