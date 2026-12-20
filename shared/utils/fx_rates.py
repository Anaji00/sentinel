"""
shared/utils/fx_rates.py

Dollar values of figures quoted in another currency, from the European Central Bank's daily reference rates. Pure.

Finnhub gives a company's capitalisation in the currency of its primary listing. The cap store kept only "not in USD" for
those (shared/utils/market_cap.py, NOT_IN_USD), so SK hynix's ADR, $2.2B traded on 16 Dec 2026 and up 9%, had no cap and raised
no day move. The ECB's reference rates are free, need no key, and may be reused with the source acknowledged (Source: ECB). They
cover about 30 currencies (KRW, JPY, CNY, HKD, INR, GBP, CAD...), not TWD, so a Taiwan-listed figure stays unknown.
"""
from __future__ import annotations

import xml.etree.ElementTree as ElementTree
from typing import Dict, Mapping, Optional

ECB_DAILY_URL = "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-daily.xml"
FX_KEY = "sentinel:fx:ecb_per_eur"        # hash: currency -> units per euro, plus "_date"
FX_TTL_SEC = 5 * 86400                     # a long weekend and a holiday; an older table is not used
DATE_FIELD = "_date"


def parse_ecb_daily(xml_text: str) -> Dict[str, float]:
    """{currency: units per euro} from the ECB daily file, EUR included as 1.0 (the date is read by rates_date). Empty when the
    file has no USD rate, since nothing can be converted to dollars without it."""
    try:
        root = ElementTree.fromstring(xml_text)
    except ElementTree.ParseError:
        return {}
    rates: Dict[str, float] = {}
    for node in root.iter():
        ccy, rate = node.get("currency"), node.get("rate")
        if not ccy or not rate:
            continue
        try:
            value = float(rate)
        except ValueError:
            continue
        if value > 0:
            rates[ccy.strip().upper()] = value
    if "USD" not in rates:
        return {}
    rates["EUR"] = 1.0
    return rates


def rates_date(xml_text: str) -> Optional[str]:
    """The date the rates are for (YYYY-MM-DD), or None."""
    try:
        root = ElementTree.fromstring(xml_text)
    except ElementTree.ParseError:
        return None
    for node in root.iter():
        when = node.get("time")
        if when:
            return when[:10]
    return None


def to_usd(value: Optional[float], currency: Optional[str], per_eur: Mapping[str, float]) -> Optional[float]:
    """`value` in `currency` as US dollars, or None when either rate is missing or the value is not positive."""
    try:
        amount = float(value)
    except (TypeError, ValueError):
        return None
    ccy = str(currency or "").strip().upper()
    if amount != amount or amount <= 0 or not ccy:
        return None
    if ccy == "USD":
        return amount
    usd, local = per_eur.get("USD"), per_eur.get(ccy)
    if not usd or not local or usd <= 0 or local <= 0:
        return None
    return amount / local * usd


__all__ = ["DATE_FIELD", "ECB_DAILY_URL", "FX_KEY", "FX_TTL_SEC", "parse_ecb_daily", "rates_date", "to_usd"]
