"""The registered reading of test M-1: which daily-bar spread estimate is closest to the quoted spread. Pure; no I/O."""
from __future__ import annotations

import math
from typing import Any, Dict, List, Mapping, Optional, Sequence

FLOOR = 0.0001                       # 1 bp
CURRENT = "cs"
CANDIDATES = ("cs_gap", "edge")
NAMES = (CURRENT,) + CANDIDATES
MAX_MISSING_SHARE = 0.10
MIN_UNITS_PER_NAME = 5


def _median(xs: Sequence[float]) -> float:
    s = sorted(xs)
    n = len(s)
    return (s[n // 2] + s[(n - 1) // 2]) / 2.0


def _ranks(xs: Sequence[float]) -> List[float]:
    order = sorted(range(len(xs)), key=lambda i: xs[i])
    out = [0.0] * len(xs)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and xs[order[j + 1]] == xs[order[i]]:
            j += 1
        for k in range(i, j + 1):
            out[order[k]] = (i + j) / 2.0
        i = j + 1
    return out


def _correlation(a: Sequence[float], b: Sequence[float]) -> Optional[float]:
    ra, rb = _ranks(a), _ranks(b)
    ma, mb = sum(ra) / len(ra), sum(rb) / len(rb)
    num = sum((x - ma) * (y - mb) for x, y in zip(ra, rb))
    den = math.sqrt(sum((x - ma) ** 2 for x in ra) * sum((y - mb) ** 2 for y in rb))
    return num / den if den else None


def _errors(units: Sequence[Mapping[str, Any]], name: str, scale: float) -> List[float]:
    return [abs(math.log(u[name] * scale / u["quoted"])) for u in units]


def reading(units: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    """`units`: {"day", "ticker", "quoted" > 0, "cs", "cs_gap", "edge"}; an estimate may be None."""
    missing = {n: sum(u.get(n) is None for u in units) for n in NAMES}
    kept = [{**u, **{n: max(float(u[n]), FLOOR) for n in NAMES}} for u in units if all(u.get(n) is not None for n in NAMES)]
    out: Dict[str, Any] = {"units": len(units), "kept": len(kept), "names": len({u["ticker"] for u in kept}), "not_computable": missing}
    days = sorted(u["day"] for u in kept)
    if not days:
        return {**out, "state": "no units"}
    cut = days[len(days) // 2]
    halves = ([u for u in kept if u["day"] < cut], [u for u in kept if u["day"] >= cut])
    if not all(halves):
        return {**out, "state": "one half is empty"}
    scale = {n: [_median([u["quoted"] / u[n] for u in halves[1 - i]]) for i in (0, 1)] for n in NAMES}      # fitted on the other half
    rows: Dict[str, Any] = {}
    for n in NAMES:
        by_half = [_errors(halves[i], n, scale[n][i]) for i in (0, 1)]
        rows[n] = {"scaled_error_by_half": [_median(e) for e in by_half], "scaled_error": _median(by_half[0] + by_half[1]),
                   "unscaled_error": _median(_errors(kept, n, 1.0)), "scale_applied_by_half": scale[n],
                   "rank_correlation": _correlation([u[n] for u in kept], [u["quoted"] for u in kept])}
    names: Dict[str, List[int]] = {}
    for i in (0, 1):
        for u in halves[i]:
            names.setdefault(u["ticker"], []).append(i)
    judged_names = sorted(t for t, v in names.items() if len(v) >= MIN_UNITS_PER_NAME)
    for n in CANDIDATES:
        better = 0
        for t in judged_names:
            mine = [(i, u) for i in (0, 1) for u in halves[i] if u["ticker"] == t]
            a = _median([abs(math.log(u[n] * scale[n][i] / u["quoted"])) for i, u in mine])
            b = _median([abs(math.log(u[CURRENT] * scale[CURRENT][i] / u["quoted"])) for i, u in mine])
            better += a < b
        rows[n]["names_better_than_cs"] = [better, len(judged_names)]
        computable = missing[n] <= MAX_MISSING_SHARE * len(units)
        rows[n]["passed"] = computable and all(rows[n]["scaled_error_by_half"][i] < rows[CURRENT]["scaled_error_by_half"][i] for i in (0, 1))
    passed = [n for n in CANDIDATES if rows[n]["passed"]]
    return {**out, "state": "read", "split_day": str(cut), "half_units": [len(h) for h in halves], "estimators": rows,
            "winner": min(passed, key=lambda n: rows[n]["scaled_error"]) if passed else None}


__all__ = ["CANDIDATES", "CURRENT", "FLOOR", "NAMES", "reading"]
