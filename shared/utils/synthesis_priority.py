"""
shared/utils/synthesis_priority.py

Which alerts deserve one of the day's few model-written scenarios (30 Nov 2026). Any family graded to come before bigger moves
qualified, first come first served, so the family that fired most took the day: "peer link found", which carries no supporting event,
had 63 of 69 scenarios in a week, and the 24 measured peer divergences had none.

Two tests, both read from the alert itself, neither a prediction of what the price will do:
  something observed or measured stands behind it, beyond the claim that things are related; and
  one family takes at most a few of the day's scenarios.

Pure: an alert in, a count and its reasons out.
"""
from __future__ import annotations

import math
from typing import Any, List, Mapping, Optional, Tuple

MEASUREMENTS = ("z", "gap", "flashpoint_index")
# Rules whose cited lines are relationships on file, not things that happened.
_CITES_LINKS_ONLY = frozenset({"QUANT_PEER_DECOUPLING"})


def _safe_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def evidence(cluster: Any) -> Tuple[int, List[str]]:
    """(points, what they are for). Zero means the alert holds nothing but the claim."""
    metrics: Mapping[str, Any] = getattr(cluster, "metrics_summary", None) or {}
    points, why = 0, []
    if any((v := _safe_float(metrics.get(k))) is not None and v != 0.0 for k in MEASUREMENTS):
        points += 2
        why.append("a measured move or intensity")
    lag_passed = _safe_float(metrics.get("lag_test_passed")) or 0.0
    if lag_passed > 0:
        points += 2
        why.append("a link that passed its test")
    supporting = {str(e) for e in (getattr(cluster, "supporting_event_ids", None) or []) if e}
    if len(supporting) >= 2:
        points += 1
        why.append(f"{len(supporting)} supporting events")
    domains = {t.split(":", 1)[1] for t in (getattr(cluster, "tags", None) or []) if str(t).startswith("domain:")}
    dom_cnt = _safe_float(metrics.get("domain_count")) or 0.0
    if dom_cnt >= 2 or len(domains) >= 2:
        points += 1
        why.append("two or more kinds of source")
    cited = [s for s in (getattr(cluster, "supporting_headlines", None) or []) if str(s).strip()]
    if cited and supporting and str(getattr(cluster, "rule_id", "")) not in _CITES_LINKS_ONLY:
        points += 1
        why.append("a cited report")
    return points, why


__all__ = ["MEASUREMENTS", "evidence"]
