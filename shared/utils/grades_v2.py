"""Clustered, controlled grades for correlation rule families (grades v2): one unit per (family, ticker, detection date), each compared with the mean forward
move of random stocks on the same date, with the t taken over DATES.

The stored grades (shared/utils/producer_grades.py) treat every alert as independent and compare its forward move with 1.0. Alerts cluster on a few days (13 distinct days behind 2,939
peer-decoupling alerts) and a stock that fires an alert has often just moved, so those t values are far too large (research, 13 Nov 2026: of 19,749 units only peer cointegration survived
at one session; several families sit significantly BELOW the control). These numbers are additional keys only: nothing here retires or gates a rule (that needs its registered test).
Pure; no I/O. The caller supplies bars and units.
"""
from __future__ import annotations

import math
import random
from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from shared.utils.producer_grades import move_ratio

KS = (1, 5)
CONTROL = 120
MIN_DATES = 8
STRICT_MIN_DATES = 20
MAX_TOP3_DATE_SHARE = 0.50
FDR_ALPHA = 0.10
MIN_CONTROL = 30
ONE_SIDED_T = 1.65

Bars = Mapping[str, Tuple[Sequence[date], Sequence[float], Sequence[float]]]      # ticker -> (days, opens, closes)
Unit = Tuple[str, str, date]                                                      # (family, ticker, detection date)


def tstat(xs: Sequence[float]) -> Optional[float]:
    n = len(xs)
    if n < 3:
        return None
    m = sum(xs) / n
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / (n - 1))
    return None if sd == 0 else m / (sd / math.sqrt(n))


def newey_west_tstat(xs: Sequence[float], max_lag: Optional[int] = None) -> Optional[float]:
    """Newey-West HAC t-statistic for a time-ordered series `xs` using Bartlett kernel weights.

    For overlapping k-session forward windows (e.g. k=5), pass max_lag = k - 1 (4) so
    autocorrelation across overlapping return windows does not inflate the t-statistic.
    """
    n = len(xs)
    if n < 3:
        return None
    m = sum(xs) / n
    d = [x - m for x in xs]
    gamma0 = sum(v * v for v in d) / n
    if gamma0 <= 0.0:
        return None
    lag = 0 if max_lag is None else max(0, min(int(max_lag), n - 2))
    lrv = gamma0
    for ell in range(1, lag + 1):
        w = 1.0 - ell / (lag + 1.0)
        gamma_ell = sum(d[i] * d[i - ell] for i in range(ell, n)) / n
        lrv += 2.0 * w * gamma_ell
    # Guard against finite-sample negative long-run variance estimates by flooring at lag-0 variance.
    if lrv <= 0.0:
        lrv = gamma0
    # Finite-sample degrees-of-freedom adjustment n / (n - 1) matches sample variance at lag = 0.
    se = math.sqrt((lrv * (n / (n - 1.0))) / n)
    return None if se <= 0.0 else m / se


def one_sided_p_value(t: Optional[float], *, df: Optional[int] = None) -> Optional[float]:
    """Upper-tail Student-t (when df >= 1 and scipy is available) or normal p-value for H1: mean > 0."""
    if t is None or not math.isfinite(t):
        return None
    if df is not None:
        if df < 1:
            return None
        try:
            from scipy.stats import t as _student_t

            return max(0.0, min(1.0, float(_student_t.sf(t, df))))
        except Exception:
            pass
    return max(0.0, min(1.0, 0.5 * math.erfc(t / math.sqrt(2.0))))


def two_sided_p_value(t: Optional[float], *, df: Optional[int] = None) -> Optional[float]:
    """Two-sided Student-t (when df >= 1 and scipy is available) or normal p-value for H1: mean != 0."""
    if t is None or not math.isfinite(t):
        return None
    if df is not None:
        if df < 1:
            return None
        try:
            from scipy.stats import t as _student_t

            return max(0.0, min(1.0, float(2.0 * _student_t.sf(abs(t), df))))
        except Exception:
            pass
    return max(0.0, min(1.0, math.erfc(abs(t) / math.sqrt(2.0))))


def bh_fdr(p_values: Sequence[Optional[float]]) -> List[Optional[float]]:
    """Benjamini-Hochberg step-up adjusted q-values, preserving None entries."""
    indexed = [(i, float(p)) for i, p in enumerate(p_values) if p is not None and math.isfinite(p)]
    out: List[Optional[float]] = [None] * len(p_values)
    m = len(indexed)
    if m == 0:
        return out
    indexed.sort(key=lambda pair: pair[1])
    running = 1.0
    for rank_rev in range(m - 1, -1, -1):
        orig_idx, p = indexed[rank_rev]
        rank = rank_rev + 1
        q = min(running, (m / float(rank)) * max(0.0, min(1.0, p)))
        running = min(1.0, q)
        out[orig_idx] = round(running, 4)
    return out


def verdict(t: Optional[float], excess: float, n_dates: int) -> str:
    if n_dates < MIN_DATES or t is None:
        return "too few dates"
    if t >= ONE_SIDED_T and excess > 0:
        return "moves more than the same-day control"
    if t <= -ONE_SIDED_T and excess < 0:
        return "moves less than the same-day control"
    return "no difference from the same-day control"


def strict_verdict(
    t_hac: Optional[float],
    excess: float,
    n_dates: int,
    top3_date_share: float,
    q_value: Optional[float],
    *,
    min_dates: int = STRICT_MIN_DATES,
    max_top3_share: float = MAX_TOP3_DATE_SHARE,
    fdr_alpha: float = FDR_ALPHA,
) -> str:
    """Hardened verdict requiring >= 20 dates, <= 50% top-3 concentration, t_hac >= ONE_SIDED_T, and BH FDR q <= alpha."""
    if n_dates < min_dates or t_hac is None:
        return "too few dates"
    if top3_date_share > max_top3_share:
        return "concentrated in too few dates"
    if q_value is not None and q_value <= fdr_alpha and excess > 0 and t_hac >= ONE_SIDED_T:
        return "moves more than the same-day control"
    if t_hac <= -ONE_SIDED_T and excess < 0:
        return "moves less than the same-day control"
    return "no difference from the same-day control"


def verdict_flips(
    legacy_grades: Mapping[str, Mapping[str, Any]],
    v2_rows: Sequence[Mapping[str, Any]],
    *,
    horizon_k: int = 5,
) -> List[Dict[str, Any]]:
    """Compare legacy PRODUCER_GRADES_KEY verdicts against grades_v2 verdicts for staged reader migration.

    Returns one entry for each family whose positive/keep legacy verdict does not survive grades_v2
    `strict_verdict` (or whose direction flips). Pure; no I/O.
    """
    v2_by_fam = {str(r["family"]): r for r in v2_rows if int(r.get("k", 0)) == horizon_k}
    flips: List[Dict[str, Any]] = []
    for family, leg in sorted(legacy_grades.items()):
        v2 = v2_by_fam.get(family)
        leg_verdict = str(leg.get("verdict") or leg.get("grade") or "")
        leg_pos = bool(
            leg.get("informative")
            or leg_verdict.lower() in ("informative", "keep", "strong", "positive", "moves more than the same-day control")
        )
        v2_strict = str(v2.get("strict_verdict") or "ungraded") if v2 else "ungraded"
        v2_pos = v2_strict == "moves more than the same-day control"
        if leg_pos != v2_pos:
            flips.append(
                {
                    "family": family,
                    "horizon_k": horizon_k,
                    "legacy_verdict": leg_verdict or ("informative" if leg_pos else "not_informative"),
                    "legacy_positive": leg_pos,
                    "v2_verdict": str(v2.get("verdict")) if v2 else "ungraded",
                    "v2_strict_verdict": v2_strict,
                    "v2_positive": v2_pos,
                    "v2_dates": int(v2.get("dates", 0)) if v2 else 0,
                    "v2_q_value": v2.get("q_value") if v2 else None,
                    "v2_top3_date_share": v2.get("top3_date_share") if v2 else None,
                }
            )
    return flips


def grade_units(units: Mapping[Unit, datetime], bars: Bars, spy_by_day: Mapping[date, Tuple[float, float]], seed: int = 20261113,
                control: int = CONTROL, ks: Sequence[int] = KS, ratio: Callable[..., Any] = move_ratio) -> List[Dict[str, Any]]:
    """One row per (family, horizon k) with at least MIN_DATES detection dates. `units` maps (family, ticker, date) to the detection time."""
    rnd = random.Random(seed)
    pool = sorted(t for t in bars if t != "SPY" and len(bars[t][0]) > 90)

    def one(t: str, at: datetime, k: int) -> Optional[float]:
        b = bars.get(t)
        got = ratio(b[0], b[1], b[2], spy_by_day, at, k) if b else None
        return got[0] if got else None

    dates = sorted({u[2] for u in units})
    ctrl: Dict[Tuple[date, int], float] = {}
    for d in dates:
        at = datetime(d.year, d.month, d.day, 15, 0, tzinfo=timezone.utc)
        for k in ks:
            vals = [v for t in rnd.sample(pool, min(control, len(pool))) if (v := one(t, at, k)) is not None and v]
            if len(vals) >= MIN_CONTROL:
                ctrl[(d, k)] = sum(vals) / len(vals)
    diffs: Dict[Tuple[str, int], Dict[date, List[float]]] = defaultdict(lambda: defaultdict(list))
    raws: Dict[Tuple[str, int], Dict[date, List[float]]] = defaultdict(lambda: defaultdict(list))
    for (fam, t, d), at in units.items():
        for k in ks:
            v, c = one(t, at, k), ctrl.get((d, k))
            if v is not None and c is not None:           # a 0.0 move is a real observation (review L7)
                diffs[(fam, k)][d].append(v - c)
                raws[(fam, k)][d].append(v)
    out: List[Dict[str, Any]] = []
    raw_by_row: Dict[int, tuple[Optional[float], Optional[float], float]] = {}
    for (fam, k), by in diffs.items():
        if len(by) < MIN_DATES:
            continue
        ordered_days = sorted(by.keys())
        per_day = [sum(by[d]) / len(by[d]) for d in ordered_days]
        raw_day = [sum(raws[(fam, k)][d]) / len(raws[(fam, k)][d]) for d in ordered_days]
        n = sum(len(x) for x in by.values())
        top3 = sorted((len(x) for x in by.values()), reverse=True)[:3]
        top3_share = round(sum(top3) / n, 3)
        t_stat = tstat(per_day)
        t_hac = newey_west_tstat(per_day, max_lag=max(0, int(k) - 1))
        p_val = one_sided_p_value(t_hac, df=max(1, len(per_day) - 1))
        excess = sum(per_day) / len(per_day)
        row = {
            "family": fam,
            "k": k,
            "units": n,
            "dates": len(by),
            "mean_ratio_by_date": round(sum(raw_day) / len(raw_day), 3),
            "excess_over_control": round(excess, 3),
            "t_over_dates": None if t_stat is None else round(t_stat, 2),
            "t_hac": None if t_hac is None else round(t_hac, 2),
            "p_value": None if p_val is None else round(p_val, 4),
            "q_value": None,
            "top3_date_share": top3_share,
            "passes_concentration_gate": top3_share <= MAX_TOP3_DATE_SHARE,
            "passes_strict_dates": len(by) >= STRICT_MIN_DATES,
            "verdict": verdict(t_stat, excess, len(by)),
            "strict_verdict": "no difference from the same-day control",
        }
        raw_by_row[id(row)] = (p_val, t_hac, excess)
        out.append(row)

    # Apply Benjamini-Hochberg FDR across families within each horizon k using unrounded p-values.
    by_k: Dict[int, List[Dict[str, Any]]] = defaultdict(list)
    for row in out:
        by_k[int(row["k"])].append(row)
    for rows_k in by_k.values():
        qs = bh_fdr([raw_by_row[id(r)][0] for r in rows_k])
        for row, q in zip(rows_k, qs):
            _, raw_t_hac, raw_excess = raw_by_row[id(row)]
            row["q_value"] = q
            row["strict_verdict"] = strict_verdict(
                raw_t_hac,
                raw_excess,
                int(row["dates"]),
                float(row["top3_date_share"]),
                q,
            )

    return sorted(out, key=lambda r: (r["k"], -(r["t_over_dates"] if r["t_over_dates"] is not None else -99)))


__all__ = [
    "CONTROL",
    "FDR_ALPHA",
    "KS",
    "MAX_TOP3_DATE_SHARE",
    "MIN_DATES",
    "STRICT_MIN_DATES",
    "bh_fdr",
    "grade_units",
    "newey_west_tstat",
    "one_sided_p_value",
    "strict_verdict",
    "tstat",
    "two_sided_p_value",
    "verdict",
    "verdict_flips",
]

