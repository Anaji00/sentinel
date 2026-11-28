"""The per-fill inputs the registered cost calibrations need (C1 eta, C2 VPIN coefficient; reports/Upgrade pre-registrations - 12 Nov.md). Pure; no I/O; nothing here
fits anything or changes an order.

Point in time: every bar input is read from daily bars strictly before the fill day, and a quote spread only from quotes before the order was submitted.
  arrival_bps   the fill against the order's own reference price (positive is a cost)
  adv20_usd     mean close x volume over the last 20 such bars (at least 15)
  sigma_yz      Yang-Zhang daily volatility over the last 21 bars (at least 15), a fraction
  vpin          bulk-volume VPIN over the last 50 bars (shared.utils.microstructure.bvc_vpin; None under its minimum)
  spread_bps    the supplied live quote spread, else the Corwin-Schultz daily-bar spread, unscaled and labelled (it reads about 3x the IEX quote spread)
  y_bps         arrival_bps - spread_bps / 2        (C1's left side)
  x_impact_bps  sigma_yz x sqrt(notional / adv20) x 1e4      (C1's regressor)
  x_vpin_bps    max(0, vpin - 0.5) x sigma_yz x 1e4          (C2's added regressor)
A missing input stays None and the row is not complete; bars that ended more than 7 calendar days before the fill day are not used.
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils import microstructure as ms
from shared.utils.shortfall import bps

DayBar = Tuple[date, float, float, float, float, float]     # day, open, high, low, close, volume
ADV_BARS, SIGMA_BARS, VPIN_BARS, SPREAD_BARS = 20, 21, 50, 21
MIN_BARS = 15
MAX_STALE_DAYS = 7
C1_FILLS, C1_NAMES, C1_SESSIONS, C2_FILLS = 300, 60, 20, 100


def fill_row(fill: Mapping[str, Any], bars: Sequence[DayBar], quote_bps: Optional[float] = None) -> Dict[str, Any]:
    """One fill with its calibration inputs. `bars` oldest first (later bars are ignored)."""
    day = fill["day"]
    hist = [b for b in bars if b[0] < day]
    if hist and (day - hist[-1][0]).days > MAX_STALE_DAYS:
        hist = []
    price, qty = float(fill.get("fill_price") or 0), float(fill.get("filled_qty") or 0)
    notional = price * qty if price > 0 and qty > 0 else None
    arrival = bps(price, fill.get("ref_price"), fill.get("side"))

    adv_bars = hist[-ADV_BARS:]
    adv = sum(b[4] * b[5] for b in adv_bars) / len(adv_bars) if len(adv_bars) >= MIN_BARS else None
    s = hist[-SIGMA_BARS:]
    sigma = ms.yang_zhang([b[1] for b in s], [b[2] for b in s], [b[3] for b in s], [b[4] for b in s]) if len(s) >= MIN_BARS else None
    vpin = ms.bvc_vpin([b[1:] for b in hist[-VPIN_BARS:]])
    if quote_bps is not None and math.isfinite(quote_bps) and quote_bps >= 0:
        spread, source = float(quote_bps), "iex_quote"
    else:
        sp = hist[-SPREAD_BARS:]
        cs = ms.corwin_schultz([b[2] for b in sp], [b[3] for b in sp]) if len(sp) >= MIN_BARS else None
        spread, source = (None, "none") if cs is None else (cs * 1e4, "bars_unscaled")

    impact = sigma * math.sqrt(notional / adv) * 1e4 if sigma and adv and adv > 0 and notional else None
    y = arrival - spread / 2.0 if arrival is not None and spread is not None else None
    return {"day": day, "symbol": str(fill.get("symbol")), "side": fill.get("side"), "notional_usd": notional, "arrival_bps": arrival,
            "adv20_usd": adv, "sigma_yz": sigma, "vpin": vpin, "spread_bps": spread, "spread_source": source,
            "y_bps": y, "x_impact_bps": impact, "x_vpin_bps": max(0.0, vpin - 0.5) * sigma * 1e4 if vpin is not None and sigma else None,
            "complete": y is not None and impact is not None}


def sample_summary(rows: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    """Counts against the registered samples: C1 needs 300 complete fills over 60 names and 20 sessions; C2 also 100 with VPIN above 0.5."""
    done = [r for r in rows if r.get("complete")]
    names, sessions = len({r["symbol"] for r in done}), len({r["day"] for r in done})
    toxic = sum(1 for r in done if r.get("vpin") is not None and r["vpin"] > 0.5)
    sources: Dict[str, int] = {}
    for r in done:
        sources[r["spread_source"]] = sources.get(r["spread_source"], 0) + 1
    c1 = len(done) >= C1_FILLS and names >= C1_NAMES and sessions >= C1_SESSIONS
    return {"fills": len(rows), "complete": len(done), "names": names, "sessions": sessions, "vpin_above_half": toxic,
            "spread_sources": sources, "c1_ready": c1, "c2_ready": bool(c1 and toxic >= C2_FILLS)}


__all__: List[str] = ["fill_row", "sample_summary"]
