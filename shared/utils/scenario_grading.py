"""P6 Phase 1 grading of a scenario's initial state (reports/P6 scenario probabilities design - 21 Nov.md). Pure; no I/O.

Rows are one per resolved scenario: {day, family, confirmed (bool), confidence (0 to 100, the generator's initial overall confidence), lead (0 to 100, its initial lead probability)}.
M1: AUC of initial confidence for confirmed against denied. M2: Brier of the initial lead probability as a forecast of confirmation, against the base rate and against a
Beta-shrunk family prior built only from earlier scenarios. All intervals come from a bootstrap over days (a day's scenarios are one draw), 2,000 resamples by default."""
from __future__ import annotations

import random
from collections import defaultdict
from datetime import timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence

MIN_RESOLVED = 200
MIN_DECIDED, MIN_DAYS = 200, 20      # grade_hypotheses: "reports/Scenario probabilities pre-registration - 24 Dec.md"
PRIOR_STRENGTH = 20.0
RESAMPLES = 2000


def auc(scores: Sequence[float], positive: Sequence[bool]) -> Optional[float]:
    """Probability a random confirmed scenario scores above a random denied one (ties count half); None when one class is empty."""
    pos = [s for s, p in zip(scores, positive) if p]
    neg = [s for s, p in zip(scores, positive) if not p]
    if not pos or not neg:
        return None
    wins = sum((1.0 if a > b else 0.5 if a == b else 0.0) for a in pos for b in neg)
    return wins / (len(pos) * len(neg))


def brier(forecasts: Sequence[float], outcomes: Sequence[bool]) -> Optional[float]:
    if not forecasts:
        return None
    return sum((f - (1.0 if o else 0.0)) ** 2 for f, o in zip(forecasts, outcomes)) / len(forecasts)


def family_priors(rows: Sequence[Mapping[str, Any]], strength: float = PRIOR_STRENGTH) -> List[float]:
    """For each row, the family's confirmation rate shrunk toward the base rate of every earlier scenario, using earlier days only (no look-ahead, not even to the same
    day's other rows). Before any history the prior is 0.5."""
    order = sorted(range(len(rows)), key=lambda i: str(rows[i]["day"]))
    out = [0.5] * len(rows)
    fam_k: Dict[str, float] = defaultdict(float)
    fam_n: Dict[str, float] = defaultdict(float)
    k_all = n_all = 0.0
    i = 0
    while i < len(order):
        day = str(rows[order[i]]["day"])
        j = i
        while j < len(order) and str(rows[order[j]]["day"]) == day:
            j += 1
        base = (k_all / n_all) if n_all else 0.5
        for idx in order[i:j]:
            f = str(rows[idx].get("family") or "")
            out[idx] = (fam_k[f] + strength * base) / (fam_n[f] + strength)
        for idx in order[i:j]:
            f = str(rows[idx].get("family") or "")
            y = 1.0 if rows[idx]["confirmed"] else 0.0
            fam_k[f] += y
            fam_n[f] += 1.0
            k_all += y
            n_all += 1.0
        i = j
    return out


def day_bootstrap(rows: Sequence[Mapping[str, Any]], stat: Callable[[Sequence[Mapping[str, Any]]], Optional[float]],
                  resamples: int = RESAMPLES, seed: int = 11) -> Dict[str, Optional[float]]:
    """{point, lo, hi}: the statistic on all rows and its 95% interval over days resampled with replacement."""
    by_day: Dict[str, List[Mapping[str, Any]]] = defaultdict(list)
    for r in rows:
        by_day[str(r["day"])].append(r)
    days = list(by_day)
    point = stat(rows)
    if not days or point is None:
        return {"point": point, "lo": None, "hi": None}
    rnd = random.Random(seed)
    draws: List[float] = []
    for _ in range(resamples):
        sample: List[Mapping[str, Any]] = []
        for d in [rnd.choice(days) for _ in days]:
            sample.extend(by_day[d])
        v = stat(sample)
        if v is not None:
            draws.append(v)
    draws.sort()
    if not draws:
        return {"point": point, "lo": None, "hi": None}
    return {"point": point, "lo": draws[int(0.025 * (len(draws) - 1))], "hi": draws[int(round(0.975 * (len(draws) - 1)))]}


def _m1(sample: Sequence[Mapping[str, Any]]) -> Optional[float]:
    return auc([float(r["confidence"]) for r in sample], [bool(r["confirmed"]) for r in sample])


def grade(rows: Sequence[Mapping[str, Any]], resamples: int = RESAMPLES) -> Dict[str, Any]:
    """M1 and M2 with day-bootstrap intervals. A row missing confidence or lead is left out of the measure that needs it."""
    base = (sum(1 for r in rows if r["confirmed"]) / len(rows)) if rows else None
    out: Dict[str, Any] = {"n": len(rows), "days": len({str(r["day"]) for r in rows}), "base_rate": base}
    out["M1_auc_confidence"] = day_bootstrap([r for r in rows if r.get("confidence") is not None], _m1, resamples)
    m2 = [dict(r, prior=p) for r, p in zip(rows, family_priors(rows)) if r.get("lead") is not None]

    def model_minus(other: Callable[[Mapping[str, Any]], float]) -> Callable[[Sequence[Mapping[str, Any]]], Optional[float]]:
        def stat(sample: Sequence[Mapping[str, Any]]) -> Optional[float]:
            ys = [bool(r["confirmed"]) for r in sample]
            m = brier([float(r["lead"]) / 100.0 for r in sample], ys)
            o = brier([other(r) for r in sample], ys)
            return None if m is None or o is None else m - o
        return stat

    ys = [bool(r["confirmed"]) for r in m2]
    out["M2_brier_model"] = brier([float(r["lead"]) / 100.0 for r in m2], ys)
    out["M2_brier_base_rate"] = brier([base or 0.0] * len(m2), ys)
    out["M2_brier_family_prior"] = brier([float(r["prior"]) for r in m2], ys)
    out["M2_model_minus_family_prior"] = day_bootstrap(m2, model_minus(lambda r: float(r["prior"])), resamples)
    out["M2_model_minus_base_rate"] = day_bootstrap(m2, model_minus(lambda r: base or 0.0), resamples)
    return out


def ordering_agreement(scenarios: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    """M3, reported only and circular (the tracker's update uses the same evidence): how often the hypothesis written first ends with the highest probability, among
    scenarios with a single clear top, against 1 / hypotheses by chance. Each item: {initial: [p..], final: [p..]}."""
    hits = total = 0
    chance = 0.0
    for s in scenarios:
        final = list(s.get("final") or [])
        known = [p for p in final if p is not None]
        if len(known) < 2 or final[0] is None or known.count(max(known)) != 1:
            continue
        total += 1
        chance += 1.0 / len(known)
        hits += 1 if final[0] == max(known) else 0
    return {"n": total, "first_is_top": (hits / total) if total else None, "chance": (chance / total) if total else None, "circular": True}


def decision(grades: Mapping[str, Any]) -> Dict[str, Any]:
    """The registered Phase 2 rule: switch to packet priors only if the family prior beats the model by at least 0.01 Brier with the interval excluding zero AND the
    model's confidence AUC is under 0.60 or its interval includes 0.5. AUC of 0.60 or more with the interval above 0.5 keeps the model's confidence (fix the order bias only).
    Otherwise no change."""
    d = grades.get("M2_model_minus_family_prior") or {}
    a = grades.get("M1_auc_confidence") or {}
    if d.get("point") is None or a.get("point") is None:
        return {"verdict": "not gradable", "reason": "a measure is missing"}
    prior_wins = d["point"] >= 0.01 and d["lo"] is not None and d["lo"] > 0.0
    model_weak = a["point"] < 0.60 or (a["lo"] is not None and a["lo"] <= 0.5)
    if prior_wins and model_weak:
        return {"verdict": "switch to packet prior", "reason": "family prior beats the model by Brier >= 0.01 and the model's confidence is weak"}
    if a["point"] >= 0.60 and a["lo"] is not None and a["lo"] > 0.5:
        return {"verdict": "keep model confidence; fix order bias only", "reason": "AUC >= 0.60 with the interval above 0.5"}
    return {"verdict": "no change", "reason": "neither registered condition is met"}


def projected_date(resolved: int, created_per_day: float, resolved_share: float, today: Any, needed: int = MIN_RESOLVED) -> Optional[Any]:
    """When `needed` resolved scenarios with state should exist, from the creation rate and the share that resolve; None when the rate is zero."""
    rate = created_per_day * resolved_share
    if rate <= 0:
        return None
    return today + timedelta(days=max(0.0, (needed - resolved) / rate))


def grade_hypotheses(rows: Sequence[Mapping[str, Any]], resamples: int = RESAMPLES) -> Dict[str, Any]:
    """P6 again, on hypotheses settled by stored prices instead of the tracker's labels. Each row is one hypothesis that ended confirmed or
    ruled_out: {day (written), probability (0 to 100, as first written), confirmed}. Counts only until there are enough."""
    usable = [r for r in rows if r.get("probability") is not None]
    days = len({str(r["day"]) for r in usable})
    out: Dict[str, Any] = {"decided_hypotheses": len(usable), "days": days, "needed": {"hypotheses": MIN_DECIDED, "days": MIN_DAYS}}
    if len(usable) < MIN_DECIDED or days < MIN_DAYS:
        return out
    base = sum(1 for r in usable if r["confirmed"]) / len(usable)

    def rank(sample: Sequence[Mapping[str, Any]]) -> Optional[float]:
        return auc([float(r["probability"]) for r in sample], [bool(r["confirmed"]) for r in sample])

    def gap(sample: Sequence[Mapping[str, Any]]) -> Optional[float]:
        ys = [bool(r["confirmed"]) for r in sample]
        model, flat = brier([float(r["probability"]) / 100.0 for r in sample], ys), brier([base] * len(sample), ys)
        return None if model is None or flat is None else model - flat

    ranked, error = day_bootstrap(usable, rank, resamples), day_bootstrap(usable, gap, resamples)
    orders = ranked["point"] is not None and ranked["point"] >= 0.55 and ranked["lo"] is not None and ranked["lo"] > 0.5
    sized = error["hi"] is not None and error["hi"] < 0.0
    return {**out, "base_rate": base, "auc": ranked, "brier_minus_base_rate": error,
            "verdict": "usable as chances" if orders and sized else "right order, wrong size" if orders else "no information shown"}


__all__ = ["MIN_DAYS", "MIN_DECIDED", "MIN_RESOLVED", "auc", "brier", "day_bootstrap", "decision", "family_priors", "grade", "grade_hypotheses", "ordering_agreement", "projected_date"]
