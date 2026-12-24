"""Whether a correlation rule matches more than chance: its triggers against the evidence of their own time, and the same triggers against
the evidence of a week or more earlier. Pure.

A rule that joins a price move to a headline about the same stock will often match a stock that always has headlines. The earlier
evidence keeps the stock, the weekday and the hour and removes only the timing, which is what the rule claims to have found. This says
nothing about what the price does next; producer_grades does that."""
from __future__ import annotations

import math
from typing import Any, Dict, Iterable, List, Mapping

WEEK_HOURS = 168
MIN_DISAGREE = 20            # triggers matched on one side only, below which no verdict is given
ALPHA = 0.05


def shift_days(rule: Mapping[str, Any]) -> int:
    """Whole weeks, enough that the earlier window does not overlap the real one."""
    longest = max((float(c.get("hours") or 48) for c in rule.get("correlations") or []), default=0.0)
    return 7 * max(1, math.ceil(longest / WEEK_HOURS))


def one_sided_p(real_only: int, placebo_only: int) -> float:
    """Chance of at least `real_only` of the one-sided matches falling on the real side when timing does not matter (exact sign test)."""
    n = real_only + placebo_only
    if n == 0:
        return 1.0
    return min(1.0, sum(math.comb(n, k) for k in range(real_only, n + 1)) / 2 ** n)


def summary(rows: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    """Daily rows -> one line per rule: counts, how much more often it matches than on earlier evidence, and a verdict. Days are not
    independent (one market shock spans many stocks), so the p-value is a guide and not a test to retire a rule on."""
    totals: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        t = totals.setdefault(str(r["rule_id"]), {"rule_id": str(r["rule_id"]), "days": 0, "triggers": 0, "matched": 0,
                                                  "matched_placebo": 0, "matched_both": 0, "unread": 0})
        t["rule_name"] = str(r["rule_name"])
        t["days"] += 1
        for k in ("triggers", "matched", "matched_placebo", "matched_both", "unread"):
            t[k] += int(r[k] or 0)
    out = []
    for t in totals.values():
        real, placebo = t["matched"] - t["matched_both"], t["matched_placebo"] - t["matched_both"]
        p = one_sided_p(real, placebo)
        t["times_chance"] = round(t["matched"] / t["matched_placebo"], 2) if t["matched_placebo"] else None
        t["p"] = round(p, 4)
        t["verdict"] = "too few" if real + placebo < MIN_DISAGREE else "more than chance" if p <= ALPHA else "no more than chance"
        out.append(t)
    return sorted(out, key=lambda t: (-t["matched"], t["rule_id"]))


__all__ = ["ALPHA", "MIN_DISAGREE", "one_sided_p", "shift_days", "summary"]
