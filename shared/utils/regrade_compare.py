"""When does a stored agent grade need re-grading, and when can a scorecard be rebuilt exactly? (owner approval, 27 Nov 2026.) Pure; no I/O."""
from __future__ import annotations

from typing import Any, List, Mapping, Optional

RETURN_TOLERANCE = 1e-9             # returns are ratios of the same stored closes; anything larger means a bar the grade read is different now
BETA_TOLERANCE = 1e-6
CARD_COUNTS = ("predictions_made", "predictions_correct", "predictions_wrong")
CARD_FLOATS = ("brier_score", "mean_conviction_on_correct", "mean_conviction_on_wrong")
CARD_TOLERANCE = 1e-6


def differs(stored: Any, fresh: Optional[float], tolerance: float = RETURN_TOLERANCE) -> bool:
    """True when a freshly computed value disagrees with the stored one. A value that cannot be computed now (None) is not a disagreement: the grade is left alone."""
    if fresh is None:
        return False
    if stored is None:
        return True
    return abs(float(stored) - float(fresh)) > tolerance


def changed_fields(stored: Mapping[str, Any], fresh: Mapping[str, Optional[float]]) -> List[str]:
    """Names of the grade's fields that disagree: stock_return, spy_return, sector_return, beta_126d."""
    out = [f for f in ("stock_return", "spy_return", "sector_return") if differs(stored.get(f), fresh.get(f))]
    if stored.get("beta_126d") is not None and differs(stored.get("beta_126d"), fresh.get("beta_126d"), BETA_TOLERANCE):
        out.append("beta_126d")
    return out


def matching_rule(stored: Mapping[str, Any], candidates: Mapping[str, Mapping[str, Optional[float]]], order: tuple) -> tuple:
    """(rule, its fresh values, how it was chosen). Grades were written under two window rules, so a grade is only "changed" if no rule reproduces it. The rule that
    reproduces the stored returns wins ("agrees"). Otherwise the rule whose SPY return matches the stored one is the one the grade used, so the difference is the
    stock's or sector's bars ("spy_matches"); with no SPY match either, the current rule (first in `order`) is used ("current_rule")."""
    usable = [r for r in order if candidates.get(r)]
    for r in usable:
        if not changed_fields(stored, candidates[r]):
            return r, candidates[r], "agrees"
    for r in usable:
        if candidates[r].get("spy_return") is not None and not differs(stored.get("spy_return"), candidates[r].get("spy_return")):
            return r, candidates[r], "spy_matches"
    return (usable[0], candidates[usable[0]], "current_rule") if usable else (None, {}, "unplaced")


def card_mismatches(live: Mapping[str, Any], rebuilt: Mapping[str, Any]) -> List[str]:
    """Fields in which a scorecard rebuilt from the durable rows differs from the live one. Empty means the live card is reproduced exactly.
    Weight, standing and timestamps are derived from these (and the clock), so they are not compared."""
    out = [f for f in CARD_COUNTS if int(live.get(f) or 0) != int(rebuilt.get(f) or 0)]
    out += [f for f in CARD_FLOATS if abs(float(live.get(f) or 0.0) - float(rebuilt.get(f) or 0.0)) > CARD_TOLERANCE]
    return out


__all__ = ["BETA_TOLERANCE", "RETURN_TOLERANCE", "card_mismatches", "changed_fields", "differs", "matching_rule"]
