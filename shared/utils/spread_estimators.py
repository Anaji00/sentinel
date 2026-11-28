"""Daily-bar bid-ask spread estimators for test M-1 (Upgrade pre-registrations - 12 Nov, 28 Nov entry). Pure; no I/O. Nothing live reads them.

`edge` is a port of the authors' reference code for Ardia, Guidotti and Kroencke, "Efficient estimation of bid-ask spreads from open, high, low, and
close prices" (JFE 2024), https://github.com/eguidotti/bidask, MIT License, Copyright (c) 2024 Emanuele Guidotti.
"""
from __future__ import annotations

import math
import warnings
from typing import List, Optional, Sequence, Tuple

import numpy as np

from shared.utils.microstructure import corwin_schultz

Bar = Tuple[float, float, float, float]      # open, high, low, close; oldest first


def edge(bars: Sequence[Bar]) -> Optional[float]:
    """The EDGE spread as a fraction of price, or None when the bars cannot give one."""
    if len(bars) < 3:
        return None
    arr = np.log(np.asarray(bars, dtype=float))
    o, h, l, c = arr[:, 0], arr[:, 1], arr[:, 2], arr[:, 3]
    m = (h + l) / 2.0
    h1, l1, c1, m1 = h[:-1], l[:-1], c[:-1], m[:-1]
    o, h, l, c, m = o[1:], h[1:], l[1:], c[1:], m[1:]
    r1, r2, r3, r4, r5 = m - o, o - m1, m - c1, c1 - m1, o - c1
    tau = np.where(np.isnan(h) | np.isnan(l) | np.isnan(c1), np.nan, (h != l) | (l != c1))
    po1 = tau * np.where(np.isnan(o) | np.isnan(h), np.nan, o != h)
    po2 = tau * np.where(np.isnan(o) | np.isnan(l), np.nan, o != l)
    pc1 = tau * np.where(np.isnan(c1) | np.isnan(h1), np.nan, c1 != h1)
    pc2 = tau * np.where(np.isnan(c1) | np.isnan(l1), np.nan, c1 != l1)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)          # an all-NaN slice gives NaN, handled below
        pt = np.nanmean(tau)
        po = np.nanmean(po1) + np.nanmean(po2)
        pc = np.nanmean(pc1) + np.nanmean(pc2)
        if np.nansum(tau) < 2 or po == 0 or pc == 0:
            return None
        d1 = r1 - np.nanmean(r1) / pt * tau
        d3 = r3 - np.nanmean(r3) / pt * tau
        d5 = r5 - np.nanmean(r5) / pt * tau
        x1 = -4.0 / po * d1 * r2 + -4.0 / pc * d3 * r4
        x2 = -4.0 / po * d1 * r5 + -4.0 / pc * d5 * r4
        e1, e2 = np.nanmean(x1), np.nanmean(x2)
        v1 = np.nanmean(x1 ** 2) - e1 ** 2
        v2 = np.nanmean(x2 ** 2) - e2 ** 2
    total = v1 + v2
    s2 = (v2 * e1 + v1 * e2) / total if total > 0 else (e1 + e2) / 2.0
    s = math.sqrt(abs(float(s2)))
    return s if math.isfinite(s) else None


def corwin_schultz_gap(bars: Sequence[Bar]) -> Optional[float]:
    """Corwin-Schultz with the overnight adjustment: within each pair, a second day that gapped clear of the first day's close is moved back to it."""
    pairs: List[float] = []
    for (_, h0, l0, c0), (_, h1, l1, _) in zip(bars, bars[1:]):
        shift = max(0.0, l1 - c0) - max(0.0, c0 - h1)            # positive after a gap up, negative after a gap down
        est = corwin_schultz([h0, h1 - shift], [l0, l1 - shift])
        if est is not None:
            pairs.append(est)
    return sum(pairs) / len(pairs) if pairs else None


__all__ = ["Bar", "corwin_schultz_gap", "edge"]
