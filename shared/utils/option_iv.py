"""
shared/utils/option_iv.py

Option-implied measures rebuilt from history. Pure; the collector supplies the
bars (services/collector-tradfi/option_history.py).

The live poller reads implied volatility and delta off Alpaca's snapshots,
which exist only for today. Daily option bars, though, go back to February
2024 for expired contracts too, and a contract's closing price with the
stock's closing price gives its implied volatility by inverting Black-Scholes.
That rebuilds the measures options_positioning computes live -- the
Xing-Zhang-Zhao skew, the Cremers-Weinbaum call-minus-put spread, the
put/call volume ratio -- for every session since, so they can be tested
against what followed instead of waited on.

What differs from the snapshots, and why it is tolerable for ranking stocks
against each other on the same day:
- Prices are each contract's last trade, not a closing quote, so they are not
  synchronous with the stock's close. Each measure averages or matches
  several contracts and the error is not signed.
- No dividends: a dividend payer's calls price lower and puts higher than
  Black-Scholes without them, which pulls its call-put spread down by about
  its yield. One flat rate (RISK_FREE): a rate error moves every stock's
  spread together, not their order.
- Monthly expiries only (the third Friday), which always leaves one 7-60 days
  out; the volume ratio is therefore a monthly-chain ratio.
Each measure is stored apart from the live table (option_iv_history), so a
study never mixes the two definitions.
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from shared.utils import options_positioning as op

RISK_FREE = 0.045
IV_LOW, IV_HIGH = 0.01, 5.0
_SQRT2 = math.sqrt(2.0)


def _ncdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / _SQRT2))


def bs_price(right: str, s: float, k: float, t: float, r: float, sigma: float) -> float:
    """European call ("C") or put ("P") price per share."""
    sd = sigma * math.sqrt(t)
    d1 = (math.log(s / k) + (r + 0.5 * sigma * sigma) * t) / sd
    d2 = d1 - sd
    disc = k * math.exp(-r * t)
    if right == "C":
        return s * _ncdf(d1) - disc * _ncdf(d2)
    return disc * _ncdf(-d2) - s * _ncdf(-d1)


def bs_delta(right: str, s: float, k: float, t: float, r: float, sigma: float) -> float:
    d1 = (math.log(s / k) + (r + 0.5 * sigma * sigma) * t) / (sigma * math.sqrt(t))
    return _ncdf(d1) if right == "C" else _ncdf(d1) - 1.0


def implied_vol(price: float, right: str, s: float, k: float, t: float, r: float = RISK_FREE) -> Optional[float]:
    """The volatility at which Black-Scholes gives `price`, by bisection
    (monotone in volatility); None outside the no-arbitrage bounds or the
    IV_LOW-IV_HIGH range."""
    if price <= 0 or s <= 0 or k <= 0 or t <= 0:
        return None
    lo, hi = IV_LOW, IV_HIGH
    if not bs_price(right, s, k, t, r, lo) < price < bs_price(right, s, k, t, r, hi):
        return None
    for _ in range(60):
        mid = 0.5 * (lo + hi)
        if bs_price(right, s, k, t, r, mid) < price:
            lo = mid
        else:
            hi = mid
        if hi - lo < 1e-5:
            break
    return 0.5 * (lo + hi)


def monthly_expiries(expiries: Iterable[date]) -> List[date]:
    """The standard monthly expiry of each month present: the third Friday,
    or the Thursday before it when that Friday is a market holiday."""
    by_month: Dict[Tuple[int, int], Tuple[bool, date]] = {}
    for e in expiries:
        friday = e.weekday() == 4 and 15 <= e.day <= 21
        # The Thursday before a holiday third Friday can be the 14th (Good Friday 15 April).
        thursday = e.weekday() == 3 and 14 <= e.day <= 20
        if friday or thursday:
            # The Friday wins when both are listed: a weekly Thursday the 21st replaced Friday the 15th.
            cur = by_month.get((e.year, e.month))
            if cur is None or (friday, e) > cur:
                by_month[(e.year, e.month)] = (friday, e)
    return sorted(day for _friday, day in by_month.values())


def day_measures(day: date, spot: float, contracts: Sequence[Tuple[date, float, str, float, float]],
                 r: float = RISK_FREE) -> Optional[Dict[str, Any]]:
    """One session's measures from (expiry, strike, right, close, volume) of
    every contract that traded that day, with the stock's unadjusted close:
    the same definitions as options_positioning, on rebuilt IV and delta."""
    if not spot or spot <= 0:
        return None
    chain: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
    volume: List[Tuple[str, Dict[str, Any]]] = []
    for expiry, strike, right, close, vol in contracts:
        if vol and vol > 0:
            volume.append((right, {"dailyBar": {"t": day.isoformat(), "v": vol}}))
        t = (expiry - day).days / 365.0
        iv = implied_vol(close, right, spot, strike, t, r) if t > 0 else None
        if iv is None:
            continue
        chain.append(({"strike": strike, "expiry": expiry.isoformat(), "option_type": "CALL" if right == "C" else "PUT"},
                      {"impliedVolatility": iv, "greeks": {"delta": bs_delta(right, spot, strike, t, r, iv)}}))
    out: Dict[str, Any] = dict(op.iv_measures(chain, day) or {})
    vols = op.summarize(volume, day.isoformat())
    if vols:
        out.update(call_volume=vols["call_volume"], put_volume=vols["put_volume"],
                   put_call_ratio=vols["put_call_ratio"])
    if not out:
        return None
    otm = otm_call_iv_from_closes(day, spot, contracts, r)
    if otm is not None:
        out["otm_call_iv"] = round(otm, 5)
    out["contracts"] = len(chain)
    return out


def charm_per_day(s: float, k: float, t: float, sigma: float, r: float = 0.0) -> Optional[float]:
    """Delta decay per calendar day of a call (the put's is the same without dividends): d(delta)/d(calendar time),
    from charm = -phi(d1) * (2 r t - d2 sigma sqrt(t)) / (2 t sigma sqrt(t)). Negative for an out-of-the-money call:
    its delta falls as expiry nears.
    None for an unusable input."""
    if not (s > 0 and k > 0 and t > 0 and sigma > 0) or not all(math.isfinite(x) for x in (s, k, t, sigma)):
        return None
    st = sigma * math.sqrt(t)
    d1 = (math.log(s / k) + (r + 0.5 * sigma * sigma) * t) / st
    d2 = d1 - st
    phi = math.exp(-0.5 * d1 * d1) / math.sqrt(2.0 * math.pi)
    charm = -phi * (2.0 * r * t - d2 * st) / (2.0 * t * st)
    return charm / 365.0


def net_charm(spot: float, rows: Iterable[Tuple[str, float, float, Optional[float], Optional[float]]]) -> Optional[float]:
    """Dollars of delta the dealer book sheds or gains per day from the passage of time, under the same naive sign
    convention as gex (customers long calls and short puts). rows: (right, strike, open interest, iv, years)."""
    if not (spot and spot > 0 and math.isfinite(spot)):
        return None
    total, used = 0.0, 0
    for right, strike, oi, iv, yrs in rows:
        if not (oi and oi > 0 and iv and yrs):
            continue
        c = charm_per_day(spot, strike, yrs, iv)
        if c is None:
            continue
        total += (1.0 if str(right).upper().startswith("C") else -1.0) * c * oi * 100.0 * spot
        used += 1
    return total if used >= 20 else None


def risk_reversal_25d(iv_25d_call: Optional[float], iv_25d_put: Optional[float]) -> Optional[float]:
    """IV(25-delta call) - IV(25-delta put): negative when puts are bid (the usual equity skew). The opposite sign
    to the chain summary's skew_25d, which is put minus call."""
    if iv_25d_call is None or iv_25d_put is None:
        return None
    return iv_25d_call - iv_25d_put


def butterfly_25d(iv_25d_call: Optional[float], iv_25d_put: Optional[float], atm_iv: Optional[float]) -> Optional[float]:
    """Smile curvature: the mean of the 25-delta wings less the at-the-money IV."""
    if iv_25d_call is None or iv_25d_put is None or atm_iv is None:
        return None
    return 0.5 * (iv_25d_call + iv_25d_put) - atm_iv


OTM_CALL_MONEYNESS = (1.05, 1.20)       # strike over spot
OTM_CALL_DAYS = (7, 365)
OTM_CALL_MIN_CONTRACTS = 3


def vanna(s: float, k: float, t: float, sigma: float, r: float = 0.0) -> Optional[float]:
    """d(delta)/d(sigma) per share, the same for a call and a put: -phi(d1) x d2 / sigma. None for an unusable input."""
    if not (s > 0 and k > 0 and t > 0 and sigma > 0) or not all(math.isfinite(x) for x in (s, k, t, sigma)):
        return None
    st = sigma * math.sqrt(t)
    d1 = (math.log(s / k) + (r + 0.5 * sigma * sigma) * t) / st
    return -math.exp(-0.5 * d1 * d1) / math.sqrt(2.0 * math.pi) * (d1 - st) / sigma


def is_otm_call(spot: float, strike: float, days: int, iv: Optional[float]) -> bool:
    return bool(spot and spot > 0 and OTM_CALL_MONEYNESS[0] <= strike / spot <= OTM_CALL_MONEYNESS[1]
                and OTM_CALL_DAYS[0] <= days <= OTM_CALL_DAYS[1] and iv is not None and IV_LOW <= iv <= IV_HIGH)


def weighted_iv(rows: Sequence[Tuple[float, float]]) -> Optional[float]:
    """(iv, weight) pairs -> the weighted mean over positive weights; None under OTM_CALL_MIN_CONTRACTS of them."""
    use = [(iv, w) for iv, w in rows if w and w > 0]
    return sum(iv * w for iv, w in use) / sum(w for _, w in use) if len(use) >= OTM_CALL_MIN_CONTRACTS else None


def otm_call_iv_from_closes(day: date, spot: float, contracts: Sequence[Tuple[date, float, str, float, float]],
                            r: float = RISK_FREE) -> Optional[float]:
    """The daily-bar fallback for out-of-the-money call IV, when there is no snapshot with open interest: IV from each traded call's close,
    weighted by the day's VOLUME (a daily bar carries no open interest, so this is not the same measure and is stored apart)."""
    rows: List[Tuple[float, float]] = []
    for expiry, strike, right, close, vol in contracts:
        days = (expiry - day).days
        if right != "C" or not vol or vol <= 0 or not spot or not OTM_CALL_MONEYNESS[0] <= strike / spot <= OTM_CALL_MONEYNESS[1]:
            continue
        iv = implied_vol(close, right, spot, strike, days / 365.0, r) if days > 0 else None
        if iv is not None and is_otm_call(spot, strike, days, iv):
            rows.append((iv, vol))
    return weighted_iv(rows)


def realized_vol(closes: Sequence[float], window: int = 20, min_returns: int = 15) -> Optional[float]:
    """Annualised close-to-close realised volatility as a fraction over the last `window` returns (log, sample standard
    deviation x sqrt(252)), closes oldest first. None under `min_returns` usable returns or when the series does not move:
    a flat series is missing data, not calm. (shared.utils.volatility needs 30 bars and reports percent; the 20-day figure
    the variance risk premium compares with IV30 needs neither.)"""
    px = [float(c) for c in closes[-(window + 1):] if isinstance(c, (int, float)) and math.isfinite(c) and c > 0]
    rets = [math.log(b / a) for a, b in zip(px, px[1:])]
    if len(rets) < min_returns:
        return None
    mean = sum(rets) / len(rets)
    var = sum((r - mean) ** 2 for r in rets) / (len(rets) - 1)
    return math.sqrt(var * 252.0) if var > 0 else None


def variance_risk_premium(iv30: Optional[float], rv20: Optional[float]) -> Optional[float]:
    """IV30^2 - RV20^2, both annualised fractions: the variance the option market charges over what the stock has
    just delivered. None when either is missing or non-positive."""
    if not iv30 or not rv20 or iv30 <= 0 or rv20 <= 0:
        return None
    return iv30 * iv30 - rv20 * rv20


def daily_chain_wings(day: date, spot: float, contracts: Sequence[Tuple[date, float, str, float, float]],
                      r: float = RISK_FREE, target_days: int = 30) -> Optional[Dict[str, Optional[float]]]:
    """The daily-chain fallback, when there is no live snapshot: 25-delta wing IVs, ATM IV and the risk reversal and
    butterfly from (expiry, strike, right, close, volume) closes alone, IV by inverting Black-Scholes, on the expiry
    nearest `target_days`. Same synchronisation caveats as day_measures. None without a usable pair of wings."""
    if not spot or spot <= 0:
        return None
    by_exp: Dict[date, List[Tuple[str, float, float]]] = {}
    for expiry, strike, right, close, vol in contracts:
        t = (expiry - day).days / 365.0
        if t <= 0 or (expiry - day).days < 7:
            continue
        iv = implied_vol(close, right, spot, strike, t, r)
        if iv is not None:
            by_exp.setdefault(expiry, []).append((right, bs_delta(right, spot, strike, t, r, iv), iv))
    if not by_exp:
        return None
    expiry = min(by_exp, key=lambda e: abs((e - day).days - target_days))

    def near(right: str, target: float) -> Optional[float]:
        rows = [(abs(d - target), iv) for rt, d, iv in by_exp[expiry] if rt == right]
        best = min(rows, default=None)
        return best[1] if best and best[0] <= 0.15 else None

    c25, p25 = near("C", 0.25), near("P", -0.25)
    c50, p50 = near("C", 0.5), near("P", -0.5)
    atm = (c50 + p50) / 2 if c50 is not None and p50 is not None else None
    if c25 is None or p25 is None:
        return None
    return {"iv_25d_call": c25, "iv_25d_put": p25, "atm_iv": atm, "risk_reversal_25d": c25 - p25,
            "butterfly_25d": butterfly_25d(c25, p25, atm)}


__all__ = ["RISK_FREE", "bs_delta", "bs_price", "butterfly_25d", "charm_per_day", "daily_chain_wings",
           "day_measures", "implied_vol", "is_otm_call", "otm_call_iv_from_closes", "vanna", "weighted_iv", "monthly_expiries", "net_charm", "realized_vol", "risk_reversal_25d",
           "variance_risk_premium"]
