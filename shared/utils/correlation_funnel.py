"""What each correlation rule family produces: counts by alert tier, share of all correlations, and how many distinct rules and entities sit behind it, so the list of families
that only ever reach WATCH (and could stop feeding agents) is data, not memory. Rows are per (rule name, tier) from SQL; families are grouped with producer_grades.rule_family.
Report only: nothing here changes which correlations are produced or who reads them (registered change C1, reports/Upgrade pre-registrations - 12 Nov.md). Pure; no I/O.
"""
from __future__ import annotations

from collections import defaultdict
from typing import AbstractSet, Any, Dict, List, Mapping, Optional, Sequence

from shared.utils.producer_grades import is_uninformative, rule_family

# The database's integer alert_tier (shared/models/events.py ALERT_TIER_DB_VALUE): 1 is WATCH, which the alert manager stops (services/alert_manager/main.py:172-174).
TIER_NAMES = {"1": "WATCH", "2": "ALERT", "3": "ELEVATED", "4": "INTELLIGENCE", "5": "CRITICAL"}


def build(rows: Sequence[Mapping[str, Any]], retired: Optional[AbstractSet[str]] = None) -> Dict[str, Any]:
    """rows: {rule_name, alert_tier, n, entities, noise}. Returns {total, tier_totals, graded_noise, families:[{family, correlations, share, tier1 (WATCH),
    tier2 (ALERT), tier3 (ELEVATED), rules, entities_max_per_rule, graded_noise, noise_tagged}]}.

    `retired` is today's list of rules graded uninformative (producer_grades.uninformative_rules). A family is flagged when any of its rules is on it;
    `graded_noise_correlations` and the period's graded_noise.correlations count only the rules on the list, as the correlator tags them: counting a
    flagged family whole put alerts from its ungraded rules in the noise share (code review, 17 Dec 2026). `noise_tagged` counts stored alerts carrying
    the graded_noise tag, which only alerts written from 17 Dec 2026 can carry (N16). None when the grades could not be read, so a missing list is not
    shown as "no rule is noise"."""
    fam: Dict[str, Dict[str, Any]] = defaultdict(lambda: {"tiers": defaultdict(int), "rules": set(), "ents": 0, "noise": 0, "graded": 0, "flag": False})
    tier_totals: Dict[int, int] = defaultdict(int)
    total = tagged = graded = 0
    retired_set = set(retired) if retired is not None else None
    for r in rows:
        n, tier = int(r.get("n") or 0), int(r.get("alert_tier") or 0)
        rule = str(r.get("rule_name") or "")
        f = fam[rule_family(rule)]
        f["tiers"][tier] += n
        f["rules"].add(str(r.get("rule_name")))
        f["ents"] = max(f["ents"], int(r.get("entities") or 0))
        f["noise"] += int(r.get("noise") or 0)
        noisy = retired_set is not None and is_uninformative(rule, retired_set)
        f["flag"] = f["flag"] or noisy
        if noisy:
            f["graded"] += n
            graded += n
        tier_totals[tier] += n
        total += n
        tagged += int(r.get("noise") or 0)
    out: List[Dict[str, Any]] = []
    for name, f in fam.items():
        c = sum(f["tiers"].values())
        out.append({"family": name, "correlations": c, "share": round(c / total, 4) if total else None,
                    "tier1": f["tiers"].get(1, 0), "tier2": f["tiers"].get(2, 0), "tier3": f["tiers"].get(3, 0),
                    "rules": len(f["rules"]), "entities_max_per_rule": f["ents"],
                    "graded_noise": None if retired is None else f["flag"], "noise_tagged": f["noise"],
                    "graded_noise_correlations": None if retired is None else f["graded"]})
    out.sort(key=lambda x: -x["correlations"])
    noise = None if retired is None else {"families": sum(1 for x in out if x["graded_noise"]), "correlations": graded,
                                          "share": round(graded / total, 4) if total else None, "tagged": tagged}
    return {"total": total, "tier_names": TIER_NAMES, "tier_totals": {str(k): v for k, v in sorted(tier_totals.items())},
            "graded_noise": noise, "families": out}


__all__ = ["build"]
