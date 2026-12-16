"""Whether a threshold calibration earned the right to replace the defaults.

Pre-registered in reports/Threshold calibration pre-registration - 16 Dec.md.
On 500 graded scenarios the harness's best cell scored F1 0.231 against 0.285
for calling every scenario confirmed, and the two halves of the data chose
different cells. A grid that cannot beat the trivial answer is not a
calibration, so its values must not loosen live thresholds.
"""

from typing import Any, Dict, Iterable, Optional, Tuple

MIN_LIFT = 0.05

Cell = Optional[Tuple[float, float]]


def always_yes_f1(outcomes: Iterable[Dict[str, Any]]) -> float:
    """F1 of flagging every scoreable outcome (one with a similarity) as confirmed."""
    n = pos = 0
    for item in outcomes:
        if item.get("similarity") is None:
            continue
        n += 1
        if str(item.get("status") or "").strip().upper() == "CONFIRMED":
            pos += 1
    if n == 0 or pos == 0:
        return 0.0
    precision = pos / n
    return 2 * precision / (1 + precision)


def verdict(best_f1: float, baseline_f1: float, cell_newest: Cell, cell_oldest: Cell,
            min_lift: float = MIN_LIFT) -> str:
    """'measured' only when the best cell beats the baseline and both halves agree."""
    if best_f1 < baseline_f1 + min_lift:
        return "no_lift_over_base_rate"
    if cell_newest is None or cell_newest != cell_oldest:
        return "unstable_across_halves"
    return "measured"
