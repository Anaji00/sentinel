"""Deterministic checks on a generated scenario that need no inference: does the narrative's stated confidence agree with the stored field, are the hypothesis
probabilities a round template, and does the scenario call itself an artifact. They COUNT and describe; they never reject, rewrite or gate a scenario (research, 13 Nov
2026, of 63 scenarios: 22% state an overall confidence that differs from the field, 22% call themselves artifact or noise, round triples repeat: 60/30/10 x8, 65/25/10 x7).
Pure; no I/O.
"""
from __future__ import annotations

import math
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple

_CONFIDENCE = re.compile(r"overall\s+confidence[^0-9%]{0,16}(\d{1,3})\s*%", re.I)
_ARTIFACT = re.compile(r"\b(data artifact|artifact|spurious|noise|statistical fluke|coincidence|no real|likely an error)\b", re.I)
_CONFIDENCE_SENTENCE = re.compile(r"(Overall confidence )\d{1,3}\s*%")
MISMATCH_POINTS = 5


def stated_confidence(text: Any) -> Optional[int]:
    """The 'Overall confidence N%' a narrative states, or None."""
    m = _CONFIDENCE.search(str(text or ""))
    if not m:
        return None
    v = int(m.group(1))
    return v if 0 <= v <= 100 else None


def with_confidence(text: Any, confidence: int) -> str:
    """The narrative with its 'Overall confidence N%' sentence set to `confidence` (0-100); text without the sentence is returned unchanged."""
    value = max(0, min(100, int(confidence)))
    return _CONFIDENCE_SENTENCE.sub(lambda m: f"{m.group(1)}{value}%", str(text or ""), count=1)


def confidence_mismatch(text: Any, field: Any) -> Optional[Tuple[int, int]]:
    """(stated, field) when the narrative's stated confidence differs from the stored field by MISMATCH_POINTS or more; None when they agree or either is missing."""
    stated = stated_confidence(text)
    try:
        value = int(field)
    except (TypeError, ValueError):
        return None
    if stated is None or abs(stated - value) < MISMATCH_POINTS:
        return None
    return stated, value


def round_triple(probabilities: Sequence[Any]) -> Optional[str]:
    """'60/30/10' when there are exactly three hypotheses whose percent probabilities are all multiples of five (a template-looking split), else None.
    Probabilities in 0-1 are read as percent."""
    raw: List[float] = []
    for p in probabilities:
        try:
            x = float(p)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(x):
            return None
        raw.append(x)
    if len(raw) != 3:
        return None
    # Whole numbers are percentages already: [1, 1, 1] is three 1% values, not 100/100/100.
    all_unit = all(0.0 <= x <= 1.0 for x in raw) and (any(not x.is_integer() for x in raw) or sum(raw) <= 1.01)
    vals = [x * 100.0 for x in raw] if all_unit else raw
    if any(abs(v - round(v)) > 1e-6 or int(round(v)) % 5 for v in vals):
        return None
    return "/".join(str(int(round(v))) for v in sorted(vals, reverse=True))


# "Buying blocks increase sell pressure" (31 Dec 2026). A clause is judged only when it names one side, a verb that raises, and the other side's
# pressure. Options, shorts and hedges are left out: buying puts does add selling pressure.
_CLAUSE = re.compile(r"[.;,:\n]|\b(?:while|but|although|whereas|despite)\b", re.I)
_RAISES = r"\b(?:increas|add|creat|rais|driv|generat|fuel|build|caus|exert|produc|intensif|signal|indicat|suggest|mean)\w*"
_SIDES = {"buy": r"\b(?:buy|buys|buying|buyers?|bought|purchas\w*|accumulat\w*)\b", "sell": r"\b(?:sell|sells|selling|sellers?|sold|sales?|dump\w*|distribution)\b"}
_PRESSURE = {"buy": r"\b(?:buy(?:ing)?|upward) pressure\b", "sell": r"\b(?:sell(?:ing)?|downward) pressure\b"}
_REVERSED = [(re.compile(f"{_SIDES[a]}(?P<between>.*?{_RAISES}.*?){_PRESSURE[b]}", re.I), re.compile(_SIDES[b], re.I)) for a, b in (("buy", "sell"), ("sell", "buy"))]
_OTHER_LOGIC = re.compile(r"\b(?:puts?|calls?|options?|shorts?|hedg\w*|cover\w*|gamma|not|no|never|without|less|reduc\w*|eas\w*|absorb\w*|offset\w*|exhaust\w*)\b", re.I)


def reversed_sides(text: Any) -> List[str]:
    """The clauses that say buying adds to selling pressure, or selling to buying pressure."""
    out: List[str] = []
    for clause in _CLAUSE.split(str(text or "")):
        for pattern, other in _REVERSED:
            m = pattern.search(clause)
            if m and not other.search(clause[:m.start()] + m["between"]) and not _OTHER_LOGIC.search(clause):
                out.append(" ".join(clause.split())[:200])
    return out


_ORDINARY = re.compile(r"\b(?:routine\w*|ordinary|baseline|noise|normal\w*|coinciden(?:ce|tal)|unrelated|rebalanc\w*|hedging|liquidity provision)\b", re.I)


def title_hides_ordinary_lead(title: Any, hypotheses: Sequence[Tuple[Any, Any]]) -> Optional[str]:
    """The label of the most probable (label, probability) when it is the ordinary explanation and the title doesn't say so, else None. Words only, so
    it counts how often this happens and judges no single scenario: 23 of the 55 titles of 24 to 31 Dec 2026."""
    label = str(max(hypotheses, key=lambda h: h[1] or 0)[0] or "") if hypotheses else ""
    return label if _ORDINARY.search(label) and not _ORDINARY.search(str(title or "")) else None


def calls_itself_artifact(text: Any) -> bool:
    return bool(_ARTIFACT.search(str(text or "")))


# The scale each numeric field of an agent's answer is asked for. A conviction of 3.2 was accepted until this was counted (research, 13 Nov 2026).
RANGES = {"conviction": (0.0, 1.0), "confidence": (0.0, 1.0), "confidence_score": (0.0, 1.0), "probability": (0.0, 1.0), "p_beat": (0.0, 1.0),
          "cascade_failure_probability": (0.0, 1.0), "severity": (1.0, 5.0)}
MAX_PROBLEMS = 10


def output_problems(payload: Any) -> List[str]:
    """'field=value' for each number outside its field's range, and 'list.repeated=n' for a list holding n repeated structured entries, anywhere in a
    model's answer. At most MAX_PROBLEMS. Text and booleans are not numbers; a field with no stated range is not judged."""
    found: List[str] = []

    def walk(node: Any, name: str) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                walk(value, str(key))
        elif isinstance(node, list):
            structured = [repr(sorted(v.items(), key=str)) for v in node if isinstance(v, dict)]
            if len(structured) > len(set(structured)):
                found.append(f"{name}.repeated={len(structured) - len(set(structured))}")
            for value in node:
                walk(value, name)
        elif name in RANGES and isinstance(node, (int, float)) and not isinstance(node, bool):
            lo, hi = RANGES[name]
            if not lo <= node <= hi:           # also catches NaN
                found.append(f"{name}={node}")

    walk(payload, "")
    return found[:MAX_PROBLEMS]


def check_scenario(narrative: Any, field_confidence: Any, probabilities: Sequence[Any]) -> Dict[str, Any]:
    """The flags for one scenario: {"confidence_mismatch": (stated, field)|None, "round_triple": "60/30/10"|None, "artifact": bool,
    "reversed_sides": [clause]}."""
    return {"confidence_mismatch": confidence_mismatch(narrative, field_confidence), "round_triple": round_triple(probabilities),
            "artifact": calls_itself_artifact(narrative), "reversed_sides": reversed_sides(narrative)}


__all__ = ["MISMATCH_POINTS", "RANGES", "output_problems", "calls_itself_artifact", "check_scenario", "confidence_mismatch", "reversed_sides", "round_triple", "stated_confidence", "title_hides_ordinary_lead"]
