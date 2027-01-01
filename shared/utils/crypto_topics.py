"""
shared/utils/crypto_topics.py

What a headline says about crypto, and how crypto has been trading beside the stock indexes. Pure.
"""
from __future__ import annotations

import math
import re
from typing import Dict, Iterable, List, Mapping, Optional

SHARP_MOVE_PCT = 4.0                     # a clear rip or crash in one bar; smaller moves are ordinary for these coins
SHARP_TAG = "crypto_sharp_move"
THREAT_TAG = "crypto_threat"             # quantum computing or theft: what could break a wallet or a venue
CONTEXT_KEY = "sentinel:crypto:context"

_BTC = re.compile(r"\b(bitcoin|btc)\b", re.I)
_ETH = re.compile(r"\b(ethereum|ether|eth)\b", re.I)
# Stablecoins by name (16 Dec 2026): "Circle says USDC reserves held at Silicon Valley Bank" was not crypto news.
_ANY = re.compile(r"\b(crypto(currenc(y|ies))?s?|stablecoins?|coinbase|binance|digital assets?|usdc|usdt|tether)\b", re.I)
_TOPICS = (
    ("crypto_quantum", re.compile(r"\bquantum\b", re.I)),
    ("crypto_security", re.compile(r"\b(hack(ed|er|ers|s)?|exploit(ed)?|stolen|theft|drain(ed)?|phishing|breach(ed)?)\b", re.I)),
    ("crypto_policy", re.compile(r"\b(sec|regulat\w+|ban(s|ned)?|sanction\w*|etf|lawsuit|bill|treasury)\b", re.I)),
    ("crypto_macro", re.compile(r"\b(fed|fomc|interest rates?|rate (cut|hike)s?|inflation|cpi|jobs report|tariffs?|recession)\b", re.I)),
)


def topic_tags(title: str) -> List[str]:
    """Tags for a headline about crypto; none for anything else. `exposes:BTC` is what joins it to the coin's own events."""
    text = str(title or "")
    coins = [c for c, rx in (("BTC", _BTC), ("ETH", _ETH)) if rx.search(text)]
    if not coins and _ANY.search(text):
        coins = ["BTC", "ETH"]
    if not coins:
        return []
    topics = [tag for tag, rx in _TOPICS if rx.search(text)]
    threat = [THREAT_TAG] if {"crypto_quantum", "crypto_security"} & set(topics) else []
    return ["crypto_news", *[f"exposes:{c}" for c in coins], *topics, *threat]


def coin_of(tags: Iterable[str]) -> Optional[str]:
    """The coin a crypto headline is about, by its own tags: "BTC" before "ETH", or None."""
    return next((coin for coin in ("BTC", "ETH") if f"exposes:{coin}" in set(tags)), None)


def correlation(a: Mapping[str, float], b: Mapping[str, float], sessions: int = 30) -> Optional[float]:
    """Correlation of daily returns over the last `sessions` dates both have; None with fewer than 15."""
    days = sorted(set(a) & set(b))[-(sessions + 1):]
    pairs = [(a[d1] / a[d0] - 1.0, b[d1] / b[d0] - 1.0) for d0, d1 in zip(days, days[1:]) if a[d0] > 0 and b[d0] > 0]
    if len(pairs) < 15:
        return None
    xs, ys = zip(*pairs)
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    sx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    sy = math.sqrt(sum((y - my) ** 2 for y in ys))
    if not sx or not sy:
        return None
    return sum((x - mx) * (y - my) for x, y in pairs) / (sx * sy)


def context_line(closes: Mapping[str, Mapping[str, float]]) -> str:
    """One sentence: each series' latest daily change, and how closely Bitcoin has moved with the Nasdaq fund."""
    parts = []
    for name in ("BTC", "ETH", "SPY", "QQQ"):
        series = closes.get(name) or {}
        days = sorted(series)
        if len(days) >= 2 and series[days[-2]] > 0:
            parts.append(f"{name} {(series[days[-1]] / series[days[-2]] - 1.0) * 100.0:+.1f}% on {days[-1]}")
    if not parts:
        return ""
    line = "Latest daily changes: " + ", ".join(parts) + "."
    link = correlation(closes.get("BTC") or {}, closes.get("QQQ") or {})
    if link is not None:
        line += f" Over the last 30 shared days Bitcoin's correlation with QQQ was {link:+.2f}."
    return line


def daily_closes(bars: Mapping[str, list]) -> Dict[str, Dict[str, float]]:
    """{"BTC": {date: close}} from Alpaca's {"bars": {symbol: [{"t", "c"}]}} shape."""
    out: Dict[str, Dict[str, float]] = {}
    for symbol, rows in (bars or {}).items():
        series = {str(r["t"])[:10]: float(r["c"]) for r in rows or [] if r.get("t") and r.get("c")}
        out[str(symbol).split("/")[0]] = series
    return out
