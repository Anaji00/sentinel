"""Pure statistics for the 10-trading-day shortfall-shadow analysis (scripts/shortfall_shadow_report.py). No I/O."""
import math
from typing import Any, Dict, List, Mapping, Optional, Sequence


def _ranks(xs: Sequence[float]) -> List[float]:
    order = sorted(range(len(xs)), key=lambda i: xs[i])
    ranks = [0.0] * len(xs)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and xs[order[j + 1]] == xs[order[i]]:
            j += 1
        for k in range(i, j + 1):
            ranks[order[k]] = (i + j) / 2.0 + 1.0
        i = j + 1
    return ranks


def spearman(a: Sequence[float], b: Sequence[float]) -> Optional[float]:
    """Rank correlation with average ranks for ties; None under three pairs or when either side is constant."""
    if len(a) != len(b) or len(a) < 3:
        return None
    ra, rb = _ranks(a), _ranks(b)
    ma, mb = sum(ra) / len(ra), sum(rb) / len(rb)
    va, vb = sum((x - ma) ** 2 for x in ra), sum((y - mb) ** 2 for y in rb)
    if va <= 0 or vb <= 0:
        return None
    return sum((x - ma) * (y - mb) for x, y in zip(ra, rb)) / math.sqrt(va * vb)


def veto_share_by_source(days: Sequence[Mapping[str, Any]]) -> Dict[str, Dict[str, float]]:
    """Vetoed rows over recorded rows per spread source. The record keeps vetoed names first within a 300-row cap, so on a day with more
    orders than rows the share is an upper bound for that day."""
    out: Dict[str, Dict[str, float]] = {}
    for d in days:
        for r in d.get("rows") or []:
            s = out.setdefault(str(r.get("spread_source")), {"rows": 0, "vetoed": 0})
            s["rows"] += 1
            s["vetoed"] += 0 if r.get("would_pass") else 1
    for s in out.values():
        s["share"] = s["vetoed"] / s["rows"] if s["rows"] else 0.0
    return out


def binding_names(days: Sequence[Mapping[str, Any]], top: int = 20) -> List[Dict[str, Any]]:
    acc: Dict[str, List[float]] = {}
    for d in days:
        for r in d.get("rows") or []:
            if r.get("would_pass") or r.get("cost_bps") is None:
                continue
            acc.setdefault(str(r["symbol"]), []).append(float(r["cost_bps"]))
    rows = [{"symbol": s, "days_vetoed": len(v), "mean_cost_bps": sum(v) / len(v)} for s, v in acc.items()]
    return sorted(rows, key=lambda r: (-r["days_vetoed"], -r["mean_cost_bps"]))[:top]


def predicted_vs_realised(days: Sequence[Mapping[str, Any]], fills: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    """Pairs each filled order with the shadow's one-way cost for the same day and symbol. Realised slippage is side-signed against the
    order's reference price in bps (positive = worse than the reference): a buy filling above it or a sell filling below it."""
    cost = {(str(d.get("day")), str(r["symbol"])): r["cost_bps"] for d in days for r in d.get("rows") or [] if r.get("cost_bps") is not None}
    pred: List[float] = []
    real: List[float] = []
    for f in fills:
        ref, px = f.get("ref_price"), f.get("fill_price")
        c = cost.get((str(f.get("day")), str(f.get("symbol"))))
        if not ref or not px or c is None:
            continue
        sign = 1.0 if str(f.get("side")).lower() == "buy" else -1.0
        pred.append(float(c))
        real.append(sign * (float(px) - float(ref)) / float(ref) * 1e4)
    n = len(pred)
    return {"n": n, "mean_predicted_bps": sum(pred) / n if n else None, "mean_realised_bps": sum(real) / n if n else None,
            "spearman": spearman(pred, real)}
