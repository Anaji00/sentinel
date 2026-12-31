"""
shared/utils/scenario_record.py

One scenario as a reader can check it (24 Dec 2026): each prediction with what has happened, how often that stock makes that move by
itself, the evidence each statement stands on, and later alerts on the same subject.

There is no total, no hit rate and no verdict on a hypothesis here, and none may be added until a person has read 60 compiled
predictions against their sentences (reports/Pack-fed writer and claims pre-registration - 30 Nov.md, section 1).

Pure: rows in, a dictionary out. services/api_gateway/routes/scenarios.py runs the queries.
"""
from __future__ import annotations

import json
from typing import Any, Dict, List, Mapping, Optional, Sequence

from shared.utils import scenario_claims as sc

SCENARIO_SQL = ("SELECT scenario_id::text AS scenario_id, headline, created_at, hypotheses FROM scenarios "
                "WHERE scenario_id = $1::uuid")
CLAIMS_SQL = ("SELECT n, hypothesis, polarity, ticker, text, kind, form, threshold, bound, negated, sessions, unmeasurable, base_day, status, observed, "
              "decided_on, move_chance, move_chance_plain, move_chance_windows, version FROM scenario_claims WHERE scenario_id = $1::uuid ORDER BY n")
TRAIL_SQL = "SELECT trail FROM scenario_trails WHERE scenario_id = $1::uuid"
LATER_SQL = ("SELECT c.correlation_id::text AS correlation_id, c.rule_name, c.alert_tier, c.detected_at FROM scenarios s "
             "JOIN correlations c ON c.primary_entity_id = s.primary_entity_id AND c.detected_at > s.created_at "
             "AND c.detected_at < s.created_at + INTERVAL '30 days' AND c.correlation_id IS DISTINCT FROM s.correlation_id "
             "WHERE s.scenario_id = $1::uuid ORDER BY c.detected_at LIMIT 20")

_SUBJECT = {sc.PRICE_UP: "closes at least {} higher", sc.PRICE_DOWN: "closes at least {} lower", sc.PRICE_EITHER: "closes at least {} away, either way"}

# The one-way ones exist from claims version 3 on.
_NEVER = {sc.PRICE_UP: "never closes {} higher", sc.PRICE_DOWN: "never closes {} lower"}


def measure(claim: Mapping[str, Any]) -> Optional[str]:
    """The stored rule in plain words, or None when nothing stored settles the sentence."""
    kind = claim.get("kind")
    if not kind:
        return None
    sessions = int(claim["sessions"])
    span = f"within {sessions} trading session{'' if sessions == 1 else 's'}"
    if kind == sc.FILING:
        words = f"files a {claim['form']} {span}" if claim["form"] != "8-K" else f"files an 8-K {span}"
    elif kind == sc.VOLUME:
        size = f"{float(claim['threshold']):.2g} times its 20-session average"
        words = f"trades at least {size} on one day {span}" if claim["bound"] == "reaches" else f"never trades {size} {span}"
    else:
        size = f"{float(claim['threshold']) * 100:.1f}%"
        words = f"{_SUBJECT[kind].format(size)} {span}" if claim["bound"] == "reaches" else _NEVER.get(kind, "stays within {} of its starting close").format(size) + f" {span}"
    return f"does not happen: {words}" if claim.get("negated") else words


def _chance(claim: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
    if claim.get("move_chance") is None:
        return None
    basis = "its daily volume over the past year" if claim["kind"] == sc.VOLUME else "its past year, at the size of move it has been making lately"
    return {"share": claim["move_chance"], "windows": claim["move_chance_windows"], "basis": basis}


def _iso(value: Any) -> Optional[str]:
    return None if value is None else value if isinstance(value, str) else value.isoformat()


def _decoded(value: Any) -> Any:
    return json.loads(value) if isinstance(value, (str, bytes)) else value


def build(scenario: Mapping[str, Any], claims: Sequence[Mapping[str, Any]], trail: Any, later: Sequence[Mapping[str, Any]]) -> Dict[str, Any]:
    by_hypothesis: Dict[int, List[Dict[str, Any]]] = {}
    for c in claims:
        by_hypothesis.setdefault(int(c["hypothesis"]), []).append({
            "n": c["n"], "side": "supports" if c["polarity"] == "confirm" else "against", "ticker": c["ticker"], "text": c["text"],
            "measure": measure(c), "sessions": c["sessions"], "starts": _iso(c["base_day"]), "status": c["status"], "reason": c["unmeasurable"],
            "observed": c["observed"], "decided_on": _iso(c["decided_on"]), "chance": _chance(c)})
    hypotheses = [{"index": i, "label": h.get("label"), "probability": h.get("probability"), "predictions": by_hypothesis.get(i, [])}
                  for i, h in enumerate(_decoded(scenario.get("hypotheses")) or [])]
    trail = _decoded(trail)
    notes = ["Each prediction is judged on daily closes, daily volume or SEC filings, starting from the first close after the scenario was written."]
    if any(p["chance"] for h in hypotheses for p in h["predictions"]):
        notes.append("A chance rate is how often that stock made that move over that many sessions in the past year. It is not a forecast.")
    if not claims:
        notes.append("No predictions are stored for this scenario.")
    elif any(int(c.get("version") or 0) < sc.VERSION for c in claims):
        notes.append("This scenario was judged under an earlier rule that could count the session already under way.")
    if trail:
        notes.append("A linked source shows where a figure or name came from, not that the conclusion is right.")
    else:
        notes.append("The evidence behind each statement was not recorded for this scenario.")
    return {"scenario_id": scenario["scenario_id"], "headline": scenario.get("headline"), "written_at": _iso(scenario.get("created_at")),
            "hypotheses": hypotheses,
            "evidence": {"statements": trail["statements"], "items": trail["items"]} if trail else None,
            "later_alerts": [{**dict(r), "detected_at": _iso(r["detected_at"])} for r in later], "notes": notes}


__all__ = ["CLAIMS_SQL", "LATER_SQL", "SCENARIO_SQL", "TRAIL_SQL", "build", "measure"]
