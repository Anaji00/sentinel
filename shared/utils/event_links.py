"""A link for an event, built from an id the event already carries (17 December 2026, N12). Pure; no I/O.

8.7% of the week's events to 17 Dec had a link. Prediction-market trades (half of all events) carry their market id, insider
trades and big-stake filings carry the SEC filing's address, and none of them was stored as the event's link.

The market formats were checked in a browser on 17 Dec: Polymarket's `/market/<slug>` redirects to the market's own page,
and Kalshi's `/markets/<series>/<event ticker>` opens the event. Kalshi's full market ticker as one path gives a 404.
"""
from __future__ import annotations

import re
from typing import Optional
from urllib.parse import quote, urlsplit

_SLUG = re.compile(r"^[a-z0-9][a-z0-9\-]{0,200}$")
_KALSHI = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,120}$")
_SEC_HOSTS = frozenset({"www.sec.gov", "sec.gov"})


def polymarket_url(slug: Optional[str]) -> Optional[str]:
    """The market's page for a Polymarket slug, or None for anything that is not a slug. Real slugs are lower case; the
    enricher's stand-ins when a market has none ("PREDICTION-CONTRACT", a question cut to 30 characters) are not."""
    s = str(slug or "").strip()
    return f"https://polymarket.com/market/{s}" if _SLUG.match(s) else None


def kalshi_url(ticker: Optional[str]) -> Optional[str]:
    """The event page for a Kalshi market ticker: series, then the event (the ticker without its last part)."""
    t = str(ticker or "").strip().upper()
    if not _KALSHI.match(t) or t == "UNKNOWN":
        return None
    parts = t.split("-")
    series = parts[0].lower()
    if len(parts) < 2:
        return f"https://kalshi.com/markets/{quote(series)}"
    event = "-".join(parts[:2] if len(parts) == 2 else parts[:-1]).lower()
    return f"https://kalshi.com/markets/{quote(series)}/{quote(event)}"


def sec_link(url: Optional[str]) -> Optional[str]:
    """An address on sec.gov, as https, or None: a feed's link is stored only when it points at the SEC itself."""
    u = str(url or "").strip()
    try:
        parts = urlsplit(u)
    except ValueError:
        return None
    if parts.scheme not in ("http", "https") or parts.hostname not in _SEC_HOSTS:
        return None
    return "https" + u[len(parts.scheme):]


__all__ = ["kalshi_url", "polymarket_url", "sec_link"]
