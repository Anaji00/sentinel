"""
shared/utils/rule_scorecard.py

Where each correlation rule stands: how often it has fired, whether the price grader has judged it yet, and when it is due a look (1 Dec 2026).
Rules added without proof carry a review date; nothing showed it, so a promise to remove one depended on someone remembering.

A grade says whether the stock moved MORE after the alert than on its own headline days. It says nothing about direction, and none of these
statuses says a rule makes money.

Pure: stored rules, firing counts and the grader's report in; rows out.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Dict, Iterable, List, Mapping, Optional

from shared.models.correlation_rules import clause_event_types, trigger_event_types
from shared.models.events import event_domain
from shared.utils import producer_grades as pg

# Domains whose alerts name a listed stock, which is all the price grader can judge.
PRICED_DOMAINS = frozenset({"tradfi", "news"})
HORIZONS = (("next_day", "family_lift_1d"), ("five_days", "family_lift_5d"))


def kind(rule: Mapping[str, Any]) -> str:
    if rule.get("trial"):
        return "trial"
    if rule.get("standalone"):
        return "single event"
    if rule.get("probation"):
        return "written by the model"
    if rule.get("ungraded"):
        return "new"
    return "built in" if rule.get("seed") else "other"


def priceable(rule: Mapping[str, Any]) -> bool:
    types = list(trigger_event_types(rule))
    for clause in rule.get("correlations") or []:
        types += list(clause_event_types(clause))
    return any(event_domain(t) in PRICED_DOMAINS for t in types)


def _verdicts(grades: Mapping[str, Any], family: str) -> Dict[str, Optional[Dict[str, Any]]]:
    out: Dict[str, Optional[Dict[str, Any]]] = {}
    for label, key in HORIZONS:
        row = next((r for r in grades.get(key) or [] if isinstance(r, Mapping) and r.get("group") == family), None)
        out[label] = None if row is None else {"n": int(row.get("n") or 0), "lift": row.get("lift"), "verdict": row.get("verdict")}
    return out


def standing(rule: Mapping[str, Any], alerts: int, days: int, verdicts: Mapping[str, Optional[Mapping[str, Any]]]) -> str:
    """silent, no_stock, collecting, ahead or not_ahead. A verdict counts only on enough alerts over enough separate days."""
    if not priceable(rule):
        return "no_stock"
    judged = [v for v in verdicts.values() if v and v["n"] >= pg.RETIRE_MIN_N]
    if judged and days >= pg.MIN_ALERT_DAYS:
        return "ahead" if any(v["verdict"] == "beats a headline" for v in judged) else "not_ahead"
    return "silent" if alerts == 0 else "collecting"


def scorecard(rules: Iterable[Mapping[str, Any]], fired: Iterable[Mapping[str, Any]], grades: Optional[Mapping[str, Any]],
              today: date) -> List[Dict[str, Any]]:
    """One row per rule family. `fired` rows carry rule_name, n, days and names over the last 30 days."""
    grades = grades or {}
    totals: Dict[str, Dict[str, int]] = {}
    for r in fired:
        t = totals.setdefault(pg.rule_family(str(r["rule_name"])), {"n": 0, "days": 0, "names": 0})
        t["n"] += int(r["n"] or 0)
        t["days"] = max(t["days"], int(r["days"] or 0))           # variants share days, so the largest is the safe count
        t["names"] += int(r["names"] or 0)
    graded_days = grades.get("family_days") if isinstance(grades.get("family_days"), Mapping) else {}
    out: Dict[str, Dict[str, Any]] = {}
    for rule in rules:
        family = pg.rule_family(str(rule.get("rule_name") or rule.get("rule_id") or ""))
        if not family or family in out:
            continue
        got = totals.get(family, {"n": 0, "days": 0, "names": 0})
        days = max(got["days"], int(graded_days.get(family) or 0))
        verdicts = _verdicts(grades, family)
        review = rule.get("trial_review") or rule.get("review")
        out[family] = {"name": family, "kind": kind(rule), "alerts_30d": got["n"], "alert_days": days, "names_30d": got["names"],
                       "standing": standing(rule, got["n"], days, verdicts), **verdicts, "review": review,
                       "review_due": bool(review and str(review) <= today.isoformat())}
    # Due for review first, then the unproven before the long-standing, busiest first.
    return sorted(out.values(), key=lambda r: (not r["review_due"], r["kind"] == "built in", -r["alerts_30d"], r["name"]))


__all__ = ["PRICED_DOMAINS", "kind", "priceable", "scorecard", "standing"]
