"""
shared/utils/option_chain.py

One day's option chain for a stock, reduced to what a cross-sectional model
can rank: how much was traded and is held on each side, and what implied
volatility says about fear. From Cboe's free delayed chains (about fifteen
minutes late, taken after the close): every listed contract with its bid, ask,
implied volatility, delta, volume and open interest.

  call/put volume and open interest    the whole chain
  put/call ratios                      of volume and of open interest
  iv30                                 Cboe's own 30-day implied volatility
  atm_iv                               mean IV of the call and put nearest
                                       50 delta on the expiry nearest 30 days
  skew_25d                             25-delta put IV less 25-delta call IV,
                                       same expiry (Xing, Zhang & Zhao 2010
                                       read the put side's premium as fear)

Pure: the parsed JSON in, one row out.
"""
from __future__ import annotations

import math
import re
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import gex as gx
from shared.utils import option_iv as oiv

OCC = re.compile(r"^([A-Z]{1,6})(\d{2})(\d{2})(\d{2})([CP])(\d{8})$")
TARGET_DAYS = 30
TERM_FAR_DAYS = 60
TERM_FAR_RANGE = (45, 80)     # the far expiry used for the 30-60 day slope must fall here
MIN_DAYS = 7
GEX_MAX_DAYS = 45             # most of a chain's gamma sits in the next few expiries


def _f(x: Any) -> Optional[float]:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def parse_contract(symbol: str) -> Optional[Tuple[date, str, float]]:
    """(expiry, "C"/"P", strike) from an OCC symbol."""
    m = OCC.match(str(symbol or "").upper())
    if not m:
        return None
    try:
        expiry = date(2000 + int(m.group(2)), int(m.group(3)), int(m.group(4)))
    except ValueError:
        return None
    return expiry, m.group(5), int(m.group(6)) / 1000.0


def _nearest_delta(rows: Sequence[Mapping[str, Any]], target: float) -> Optional[float]:
    """IV of the contract whose delta is nearest `target`, among contracts with an IV."""
    best: Optional[Tuple[float, float]] = None
    for r in rows:
        d, iv = _f(r.get("delta")), _f(r.get("iv"))
        if d is None or iv is None or iv <= 0:
            continue
        gap = abs(d - target)
        if best is None or gap < best[0]:
            best = (gap, iv)
    return best[1] if best and best[0] <= 0.15 else None


def summarize(chain: Mapping[str, Any], as_of: date, rv20: Optional[float] = None) -> Optional[Dict[str, Any]]:
    """The day's summary for one stock, or None for an empty chain. `rv20` (annualised 20-day realised volatility, a
    fraction) lets it add the variance risk premium; without it that field is None."""
    data = chain.get("data") if isinstance(chain.get("data"), Mapping) else chain
    options: List[Mapping[str, Any]] = list((data or {}).get("options") or [])
    if not options:
        return None
    cv = pv = coi = poi = 0.0
    by_exp: Dict[date, List[Tuple[str, Mapping[str, Any]]]] = {}
    gex_rows: List[Tuple[str, float, float, Optional[float], Optional[float]]] = []   # right, strike, oi, iv, years
    gamma_rows: List[Tuple[str, float, Optional[float]]] = []
    spot_now = _f((data or {}).get("current_price"))
    otm_calls: List[Tuple[float, float]] = []                                        # (iv, open interest)
    greek_sums = {"delta": [0.0, 0.0], "gamma": [0.0, 0.0]}                          # [sum of greek x OI, sum of OI]
    for o in options:
        parsed = parse_contract(o.get("option"))
        if parsed is None:
            continue
        expiry, right, _strike = parsed
        vol, oi = _f(o.get("volume")) or 0.0, _f(o.get("open_interest")) or 0.0
        days = (expiry - as_of).days
        if 0 < days <= GEX_MAX_DAYS:
            gamma_rows.append((right, oi, _f(o.get("gamma"))))
            gex_rows.append((right, _strike, oi, _f(o.get("iv")), days / 365.0))
        contract_iv = _f(o.get("iv"))
        if right == "C" and spot_now and oiv.is_otm_call(spot_now, _strike, days, contract_iv):
            otm_calls.append((contract_iv, oi))
        for greek, total in greek_sums.items():
            value = _f(o.get(greek))
            if value is not None and oi > 0:
                total[0] += value * oi
                total[1] += oi
        if right == "C":
            cv, coi = cv + vol, coi + oi
        else:
            pv, poi = pv + vol, poi + oi
        if (expiry - as_of).days >= MIN_DAYS:
            by_exp.setdefault(expiry, []).append((right, o))
    atm_iv = skew = rr = bf = None
    expiry_days = None
    if by_exp:
        expiry = min(by_exp, key=lambda e: abs((e - as_of).days - TARGET_DAYS))
        expiry_days = (expiry - as_of).days
        calls = [o for r, o in by_exp[expiry] if r == "C"]
        puts = [o for r, o in by_exp[expiry] if r == "P"]
        c50, p50 = _nearest_delta(calls, 0.5), _nearest_delta(puts, -0.5)
        if c50 is not None and p50 is not None:
            atm_iv = (c50 + p50) / 2
        c25, p25 = _nearest_delta(calls, 0.25), _nearest_delta(puts, -0.25)
        if c25 is not None and p25 is not None:
            skew = p25 - c25
            rr = oiv.risk_reversal_25d(c25, p25)
            bf = oiv.butterfly_25d(c25, p25, atm_iv)
    term = None
    far = [e for e in by_exp if TERM_FAR_RANGE[0] <= (e - as_of).days <= TERM_FAR_RANGE[1]]
    if atm_iv is not None and far:
        far_expiry = min(far, key=lambda e: abs((e - as_of).days - TERM_FAR_DAYS))
        far_c = _nearest_delta([o for r, o in by_exp[far_expiry] if r == "C"], 0.5)
        far_p = _nearest_delta([o for r, o in by_exp[far_expiry] if r == "P"], -0.5)
        if far_c is not None and far_p is not None and expiry_days is not None and expiry_days < TERM_FAR_RANGE[0]:
            term = (far_c + far_p) / 2 - atm_iv
    otm_iv = oiv.weighted_iv(otm_calls)
    iv30 = _f((data or {}).get("iv30"))
    spot = _f((data or {}).get("current_price"))
    net = gx.net_gex(spot or 0.0, gamma_rows)
    flip = gx.gamma_flip(spot, gex_rows) if net is not None and spot else None
    vrp = oiv.variance_risk_premium(iv30 / 100.0 if iv30 else None, rv20)
    charm = oiv.net_charm(spot, gex_rows) if spot else None
    return {
        "day": as_of,
        "net_gex": round(net) if net is not None else None,
        "gamma_flip": round(flip, 2) if flip is not None else None,
        "call_volume": cv, "put_volume": pv, "call_oi": coi, "put_oi": poi,
        "pcr_volume": round(pv / cv, 4) if cv > 0 else None,
        "pcr_oi": round(poi / coi, 4) if coi > 0 else None,
        "iv30": round(iv30 / 100.0, 5) if iv30 is not None and iv30 > 0 else None,   # Cboe quotes percent
        "atm_iv": round(atm_iv, 5) if atm_iv is not None else None,
        "skew_25d": round(skew, 5) if skew is not None else None,
        # record-only: not stored, not read by any order path
        "risk_reversal_25d": round(rr, 5) if rr is not None else None,
        "butterfly_25d": round(bf, 5) if bf is not None else None,
        "net_charm": round(charm) if charm is not None else None,
        "vrp": round(vrp, 5) if vrp is not None else None,
        "expiry_days": expiry_days,
        # out-of-the-money calls (strike 1.05-1.20 x spot, 7-365 days, IV 0.01-5), IV weighted by open interest
        "otm_call_iv": round(otm_iv, 5) if otm_iv is not None else None,
        "otm_call_contracts": sum(1 for _, w in otm_calls if w > 0),
        "oi_delta": round(greek_sums["delta"][0] / greek_sums["delta"][1], 6) if greek_sums["delta"][1] > 0 else None,
        "oi_gamma": round(greek_sums["gamma"][0] / greek_sums["gamma"][1], 8) if greek_sums["gamma"][1] > 0 else None,
        "iv_term_30_60": round(term, 5) if term is not None else None,
        "net_vanna": (round(v) if (v := gx.net_vanna(spot_now or 0.0, gex_rows)) is not None else None),
        "contracts": len(options),
        "spot": _f((data or {}).get("current_price")),
    }


__all__ = ["parse_contract", "summarize"]
