"""Record-only daily shock-diffusion catch-up signals, for the shadow ledger (requested 21 Nov 2026, from the quant-upgrade hand-off).

Pure, no I/O. Joins peer_of links (services/correlation/peer_graph.shock_links shape) and customer_links to the 5-session moves in daily_bars, and
records what shared.utils.shock_diffusion.catch_up_signals would say. Nothing here is emitted, scored, alerted or traded; the record exists so the
signal can be graded against later moves before any consumer is wired (CLAUDE.md: persist, grade, then use).

Defaults, fixed here before the first row is recorded (they are not calibrated and no gate reads them):
  window        5 sessions, simple return, last bar on or before `day` (daily_bars, adjusted)
  shocked name  |5-session return| >= 5% AND |return| / (sd of 1-session returns over the previous 60 sessions x sqrt(5)) >= 3
  at most       10 shocks (largest |z|), 25 signals (largest |gap|) recorded; the counts before the cut are recorded too
  gamma         shock_diffusion.DEFAULT_GAMMA (0.5), 3 hops
  links         peer_of, customer_link, and (from 30 Nov 2026) commodity_link: shared/utils/commodity_links.LINKS gives who makes or buys
                what, with a sign and no size, so each is weight +1 or -1 into the stock. A commodity group's move is the mean of its series'
                moves and z-scores under the same window and shock rule as a stock
Each signal carries same_direction (its own move has the implied move's sign) and overshoot_opposite (opposite sign, larger size); grading uses same-direction as its primary cell.
A name without enough history (fewer than 40 one-session returns), or whose last bar is stale (more than 3 sessions behind the latest session in the data, or more than
7 calendar days before `day`: a feed outage would otherwise read as a shock), is skipped, never zero; the stale count is recorded.
"""
from __future__ import annotations

import math
from datetime import date
from typing import Any, Dict, List, Mapping, Sequence, Tuple

from shared.utils import commodity_links as cmd
from shared.utils import shock_diffusion as sd

WINDOW = 5
SD_SESSIONS = 60
MIN_RETURNS = 40
MIN_ABS_MOVE = 0.05
MIN_Z = 3.0
MAX_SHOCKS = 10
MAX_SIGNALS = 25
MAX_STALE_SESSIONS = 3       # a name whose last bar is more than this many sessions behind the latest one is skipped and counted
MAX_STALE_DAYS = 7           # and none is read from bars more than this many calendar days before `day`


def window_move(closes: Sequence[Tuple[date, float]], day: date) -> Tuple[float, float] | None:
    """(5-session simple return, its z against the prior 60-session daily sd) from closes up to `day`; None when history is too short or flat."""
    rows = [(d, float(c)) for d, c in closes if d <= day and c and c > 0 and math.isfinite(c)]
    if not rows or (day - max(d for d, _ in rows)).days > MAX_STALE_DAYS:
        return None
    pts = [c for _, c in rows]
    if len(pts) < WINDOW + MIN_RETURNS + 1:
        return None
    ret = pts[-1] / pts[-1 - WINDOW] - 1.0
    daily = [pts[i] / pts[i - 1] - 1.0 for i in range(max(1, len(pts) - 1 - WINDOW - SD_SESSIONS), len(pts) - WINDOW)]
    if len(daily) < MIN_RETURNS:
        return None
    mean = sum(daily) / len(daily)
    sdv = math.sqrt(sum((x - mean) ** 2 for x in daily) / (len(daily) - 1))
    if not math.isfinite(sdv) or sdv <= 0:
        return None
    return ret, ret / (sdv * math.sqrt(WINDOW))


def sign_flags(implied: float, realized: float) -> Tuple[bool, bool]:
    """(same_direction, overshoot_opposite): the name's own move has the implied move's sign; or has the opposite sign and a larger size."""
    prod = implied * realized
    return prod > 0, prod < 0 and abs(realized) > abs(implied)


def _record(s: sd.CatchUp) -> Dict[str, Any]:
    same, over = sign_flags(s.implied, s.realized)
    return {**sd.provenance_record(s), "same_direction": same, "overshoot_opposite": over}


def commodity_inputs(series_closes: Mapping[str, Sequence[Tuple[date, float]]], day: date) -> Tuple[List[sd.Link], Dict[str, Tuple[float, float]]]:
    """(links from each commodity group to the stocks it feeds or is made by, {group node: (its move, its z)})."""
    by_group: Dict[str, List[Tuple[float, float]]] = {}
    for series, rows in series_closes.items():
        group = cmd.group_of(series)
        move = window_move(rows, day) if group else None
        if move is not None:
            by_group.setdefault(group, []).append(move)
    moves = {f"cmdty:{g}": (sum(m[0] for m in v) / len(v), sum(m[1] for m in v) / len(v)) for g, v in by_group.items()}
    exposures: Dict[str, List[Tuple[str, float]]] = {}
    for group in by_group:
        for ticker, sign in cmd.LINKS.get(group, {}).items():
            exposures.setdefault(ticker, []).append((group, float(sign)))
    return sd.commodity_links(exposures), moves


def build_payload(day: date, peer_rows: Sequence[Tuple[str, str, float, str]], customer_rows: Mapping[str, Sequence[Tuple[date, str, float]]],
                  closes: Mapping[str, Sequence[Tuple[date, float]]],
                  series_closes: Mapping[str, Sequence[Tuple[date, float]]] | None = None) -> Dict[str, Any]:
    """The record for one day. peer_rows are (source, target, correlation, window) from PEER_OF; customer_rows the {supplier: [(filed, customer, pct)]} of customer_links."""
    links = sd.peer_links(peer_rows) + sd.customer_links(customer_rows, day)
    sessions = sorted({d for c in closes.values() for d, _ in c if d <= day})
    cutoff = sessions[-1 - MAX_STALE_SESSIONS] if len(sessions) > MAX_STALE_SESSIONS else None
    stale = {t for t, c in closes.items() if cutoff is not None and (max((d for d, _ in c if d <= day), default=None) or date.min) < cutoff}
    moves = {t: m for t, m in ((t, window_move(c, day)) for t, c in closes.items() if t not in stale) if m is not None}
    realized = {t: m[0] for t, m in moves.items()}
    commodity, commodity_moves = commodity_inputs(series_closes or {}, day)
    links += commodity
    moves = {**moves, **commodity_moves}
    shocked = sorted(((t, m) for t, m in moves.items() if abs(m[0]) >= MIN_ABS_MOVE and abs(m[1]) >= MIN_Z), key=lambda kv: abs(kv[1][1]), reverse=True)
    shock = {t: m[0] for t, m in shocked[:MAX_SHOCKS]}
    signals = sd.catch_up_signals(links, shock, realized) if shock else []
    return {
        "as_of": day.isoformat(), "emitted": False, "gamma": sd.DEFAULT_GAMMA, "window_sessions": WINDOW,
        "links": {"peer_of": sum(1 for l in links if l.kind == "peer_of"), "customer_link": sum(1 for l in links if l.kind == "customer_link"), "commodity_link": sum(1 for l in links if l.kind == "commodity_link")},
        "names_with_move": len(moves), "skipped_stale": len(stale), "shocked_total": len(shocked),
        "shocks": [{"ticker": t, "ret": round(m[0], 6), "z": round(m[1], 3)} for t, m in shocked[:MAX_SHOCKS]],
        "signals_total": len(signals), "signals": [_record(s) for s in signals[:MAX_SIGNALS]],
    }


__all__: List[str] = ["build_payload", "sign_flags", "window_move"]
