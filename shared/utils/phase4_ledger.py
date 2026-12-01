"""
shared/utils/phase4_ledger.py

What each Phase 4 challenger would hold today, built from the stored B1 book, the day's model percentiles and daily closes, for the record-only rows
in book_shadow_ledger (services/agents/phase4_shadow.py). Pure; no I/O; nothing here is applied. The definitions are the replay's
(reports/Phase 4 pre-registration - 30 Nov.md), with one difference: the forward weights are targets, and their drift with prices between rows is
not tracked, so forward turnover is the change in target from one row to the next.
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

import numpy as np

from shared.utils import conformal_risk as cr
from shared.utils import crowding
from shared.utils import equity_regime as er
from shared.utils import robust_cov as rc
from shared.utils import turnover_control as tc
from shared.utils.auto_trade import target_weights

LEG = 0.5
BLOCK = 21
SESSIONS = 126
COST = 10.0 / 1e4
ROWS = ("T1", "T2", "T3", "T4", "T5")
Closes = Mapping[str, Mapping[date, float]]


def returns_window(names: Sequence[str], calendar: Sequence[date], closes: Closes, sessions: int = SESSIONS) -> Dict[str, np.ndarray]:
    """{name: its last `sessions` daily returns on the shared calendar}; NaN where either close is missing."""
    days = list(calendar)[-(sessions + 1):]
    out: Dict[str, np.ndarray] = {}
    for n in names:
        px = np.array([closes.get(n, {}).get(d, np.nan) for d in days], dtype=float)
        with np.errstate(all="ignore"):
            r = px[1:] / px[:-1] - 1.0
        out[n] = r if len(r) == sessions else np.full(sessions, np.nan)
    return out


def _book(percentiles: Mapping[str, float], borrowable: Set[str], allowed: Set[str], held: Mapping[str, float]) -> Dict[str, float]:
    longs, shorts = tc.buffered_book(percentiles, borrowable, {n for n, w in held.items() if w > 0}, {n for n, w in held.items() if w < 0})
    return target_weights([n for n in longs if n in allowed], [n for n in shorts if n in allowed], LEG)


def _buffers(current: Mapping[str, float], target: Mapping[str, float], windows: Mapping[str, np.ndarray], percentiles: Mapping[str, float],
             deadband: bool, te: bool) -> Dict[str, float]:
    """The replay's T4 then T3 on names with a full window; any other name trades in full."""
    names = sorted(set(current) | set(target))
    full = [n for n in names if n in windows and np.isfinite(windows[n]).all()]
    out = dict(target)
    if len(full) >= 5:
        cov = rc.mens_cov(np.column_stack([windows[n] for n in full]))
        if cov is not None:
            cur = np.array([current.get(n, 0.0) for n in full])
            tgt = np.array([target.get(n, 0.0) for n in full])
            if deadband:
                score = np.array([percentiles.get(n, np.nan) for n in full], dtype=float)
                horizon = cov * BLOCK
                kept = tc.kkt_deadband(cur, tgt, tc.expected_returns(score, np.sqrt(np.diag(horizon))), horizon, np.full(len(full), COST))
                tgt = np.where(np.isfinite(score), kept, tgt)
            if te:
                tgt = tc.tracking_error_buffer(cur, tgt, cov)
            out.update(dict(zip(full, (float(x) for x in tgt))))
    return {n: round(float(w), 8) for n, w in out.items() if abs(w) > 1e-9}


def turnover_record(session_number: int, book_changed: bool, previous: Optional[Mapping[str, Any]], b0: Mapping[str, float],
                    percentiles: Mapping[str, float], borrowable: Set[str], allowed: Set[str],
                    windows: Mapping[str, np.ndarray]) -> Dict[str, Any]:
    """Today's T1-T5 targets. `session_number` counts sessions since the ledger's first row (0 on it); cohort k is rebuilt when the number is
    its start modulo 21. T2-T4 act on the days the stored B1 book is rebuilt, as B1 does."""
    prior = dict((previous or {}).get("weights") or {})
    cohorts = {k: dict(v) for k, v in ((previous or {}).get("cohorts") or {}).items()}
    due = [str(k) for k, start in enumerate(tc.TRANCHE_STARTS) if session_number >= start and (session_number - start) % BLOCK == 0]
    for k in due:
        old = cohorts.get(k) or {"plain": {}, "buffered": {}}
        cohorts[k] = {"plain": {n: w for n, w in _book_plain(percentiles, borrowable, allowed).items()},
                      "buffered": _book(percentiles, borrowable, allowed, old["buffered"])}

    def combined(kind: str) -> Dict[str, float]:
        books = [(cohorts.get(str(k)) or {}).get(kind) or {} for k in range(len(tc.TRANCHE_STARTS))]
        return {n: round(w, 8) for n, w in tc.combine_tranches(books).items()}

    weights: Dict[str, Dict[str, float]] = {"T1": combined("plain")}
    first = previous is None
    if book_changed or first:
        weights["T2"] = _book(percentiles, borrowable, allowed, prior.get("T2") or {})
        weights["T3"] = _buffers(prior.get("T3") or {}, b0, windows, percentiles, False, True)
        weights["T4"] = _buffers(prior.get("T4") or {}, b0, windows, percentiles, True, False)
    else:
        weights.update({k: dict(prior.get(k) or {}) for k in ("T2", "T3", "T4")})
    weights["T5"] = _buffers(prior.get("T5") or {}, combined("buffered"), windows, percentiles, True, True) if due else dict(prior.get("T5") or {})
    traded = {k: round(sum(abs(weights[k].get(n, 0.0) - (prior.get(k) or {}).get(n, 0.0)) for n in set(weights[k]) | set(prior.get(k) or {})), 6)
              for k in ROWS}
    return {"applied": False, "session_number": session_number, "cohorts_rebuilt": due, "cohorts": cohorts, "weights": weights, "traded": traded,
            "gross": {k: round(sum(abs(w) for w in weights[k].values()), 4) for k in ROWS}}


def fair_record(session_number: int, previous: Optional[Mapping[str, Any]], live_b1: Mapping[str, float], percentiles: Mapping[str, float],
                borrowable: Set[str], allowed: Set[str], windows: Mapping[str, np.ndarray]) -> Dict[str, Any]:
    """Today's targets for F5, the combined trade-less version with B1's size and breadth enforced (reports/Phase 4 fair repeat
    pre-registration - 30 Nov.md): cohorts with the rank buffer, netted; the deadband then the tracking-error buffer; then the limits, measured
    against B1 as selected from today's scores. It trades only on a cohort's own session; on other sessions it keeps yesterday's targets.
    live_b1 is the stored book B1 actually holds, kept beside it for the forward comparison. Nothing here is applied."""
    prior = dict((previous or {}).get("weights") or {}).get("F5") or {}
    cohorts = {k: dict(v) for k, v in ((previous or {}).get("cohorts") or {}).items()}
    due = [str(k) for k, start in enumerate(tc.TRANCHE_STARTS) if session_number >= start and (session_number - start) % BLOCK == 0]
    for k in due:
        cohorts[k] = _book(percentiles, borrowable, allowed, cohorts.get(k) or {})
    weights = dict(prior)
    if due:
        netted = tc.combine_tranches([cohorts.get(str(k)) or {} for k in range(len(tc.TRANCHE_STARTS))])
        buffered = _buffers(prior, netted, windows, percentiles, True, True)
        reference = _book_plain(percentiles, borrowable, allowed)
        names = sorted(set(buffered) | set(reference))
        limited = tc.comparable_book(np.array([buffered.get(n, 0.0) for n in names]), np.array([reference.get(n, 0.0) for n in names]))
        weights = {n: round(float(w), 8) for n, w in zip(names, limited) if abs(w) > 1e-9}
    traded = sum(abs(weights.get(n, 0.0) - prior.get(n, 0.0)) for n in set(weights) | set(prior))

    def held(book: Mapping[str, float]) -> Dict[str, Any]:
        return {"long": round(sum(w for w in book.values() if w > 0), 4), "short": round(-sum(w for w in book.values() if w < 0), 4),
                "names_long": sum(1 for w in book.values() if w > 0), "names_short": sum(1 for w in book.values() if w < 0)}

    return {"applied": False, "session_number": session_number, "cohorts_rebuilt": due, "cohorts": cohorts,
            "weights": {"F5": weights, "B1": {n: round(float(w), 8) for n, w in live_b1.items()}}, "traded": round(traded, 6),
            "held": {"F5": held(weights), "B1": held(live_b1)}}


def _book_plain(percentiles: Mapping[str, float], borrowable: Set[str], allowed: Set[str]) -> Dict[str, float]:
    from shared.utils.auto_trade import b1_book

    longs, shorts = b1_book(percentiles, borrowable)
    return target_weights([n for n in longs if n in allowed], [n for n in shorts if n in allowed], LEG)


def nco_record(longs: Sequence[str], shorts: Sequence[str], windows: Mapping[str, np.ndarray], market: np.ndarray,
               sectors: Mapping[str, str]) -> Optional[Dict[str, Any]]:
    got = rc.leg_weights(longs, shorts, {n: windows.get(n, np.full(len(market), np.nan)) for n in list(longs) + list(shorts)},
                         np.nan_to_num(market), sectors, LEG)
    if got is None:
        return None
    weights, left = got
    equal = target_weights(longs, shorts, LEG)
    return {"applied": False, "weights": {n: [round(equal.get(n, 0.0), 6), round(weights.get(n, 0.0), 6)] for n in equal},
            "net_beta": round(left["net_beta"], 4), "max_sector_net": round(left["max_sector_net"], 4), "bounds_met": bool(left["met"]),
            "half_l1_distance": round(0.5 * sum(abs(weights.get(n, 0.0) - equal[n]) for n in equal), 6)}


def regime_record(book: Mapping[str, float], book_returns: np.ndarray, features: np.ndarray, states: np.ndarray,
                  days_to_cover: Mapping[str, float], universe_dtc: Mapping[str, float], month_excess: Mapping[str, float],
                  ic_history: Sequence[float], fee_velocity: Optional[Mapping[str, float]] = None,
                  percentiles: Optional[Mapping[str, float]] = None) -> Dict[str, Any]:
    """The regime, risk-certificate, out-of-distribution and crowding readings for today. `book_returns` is what today's book would have returned
    on each past session: an estimate of its present risk, not its record. Anything without the history it needs is None."""
    stressed = er.stressed_online(features)
    last = float(stressed[-1]) if len(stressed) and math.isfinite(float(stressed[-1])) else None
    aci = cr.StandardizedACI()
    series = [float(x) for x in book_returns if math.isfinite(float(x))]
    for k in range(cr.SPREAD_VOL_SESSIONS, len(series)):
        sigma = cr.trailing_vol(series[:k])
        if sigma:
            aci.update(series[k], 0.0, sigma)
    sigma_now = cr.trailing_vol(series)
    band = aci.interval(0.0, sigma_now) if sigma_now else None
    scale = cr.spread_vol_scale(series)
    di = cr.session_di(states, len(states) - 1) if len(states) else float("nan")
    crowded = crowding.crowded_shorts({n: days_to_cover.get(n) for n in book}, universe_dtc, fee_velocity)
    cut = crowding.asymmetric_cut(book, crowded)
    fade = crowding.hyperbolic_residual(ic_history)
    return {"applied": False,
            "jump_model_stressed": None if last is None else bool(last == 1.0),
            "next_session_band_90": None if band is None else [round(band[0], 5), round(band[1], 5)],
            "band_realised_coverage": None if aci.coverage() is None else round(aci.coverage(), 4),
            "spread_vol_scale": None if scale is None else round(scale, 4),
            "dissimilarity_index": None if not math.isfinite(di) else round(di, 3),
            "out_of_distribution": None if not math.isfinite(di) else bool(di > cr.DI_FLAG),
            "crowded_shorts": sorted(n for n in crowded if book.get(n, 0.0) < 0),
            "crowding_cut_gross": round(sum(abs(book[n]) - abs(cut[n]) for n in book), 4),
            "borrow_velocity_read": 0 if fee_velocity is None else len(fee_velocity),
            # held crowded shorts that the tighter exit would close today: already outside the entry cut
            "tight_exit_would_close": None if percentiles is None else sorted(
                n for n in crowded if book.get(n, 0.0) < 0 and percentiles.get(n, 0.0) > crowding.TIGHT_EXIT_HOLD_CEILING),
            "peer_congestion": crowding.peer_congestion({n: math.copysign(1.0, w) for n, w in book.items() if w}, month_excess),
            "factor_decay_residual": None if fade is None else round(fade[0], 4)}


def book_returns_series(book: Mapping[str, float], calendar: Sequence[date], closes: Closes) -> np.ndarray:
    """What the book would have returned on each session of the calendar (after the first), over the names priced that day."""
    names = sorted(book)
    px = np.array([[closes.get(n, {}).get(d, np.nan) for n in names] for d in calendar], dtype=float)
    with np.errstate(all="ignore"):
        r = px[1:] / px[:-1] - 1.0
    w = np.array([book[n] for n in names])
    return np.where(np.isfinite(r).any(axis=1), np.nansum(r * w, axis=1), np.nan)


def pairs_to_closes(rows: Sequence[Tuple[str, date, float]]) -> Dict[str, Dict[date, float]]:
    out: Dict[str, Dict[date, float]] = {}
    for ticker, day, close in rows:
        out.setdefault(ticker, {})[day] = close
    return out


__all__: List[str] = ["ROWS", "SESSIONS", "fair_record", "book_returns_series", "nco_record", "pairs_to_closes", "regime_record", "returns_window",
                      "turnover_record"]
