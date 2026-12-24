"""
shared/utils/alert_evidence.py

What the rule that raised an alert measured and cited, as lines the scenario writer can read (30 Nov 2026). Every alert carries a
headline, supporting lines and a dictionary of measurements, and the automatic prompt printed only its name and description: the gap of a
stock against its peers, their moves, which peers passed a test and which did not, all ended at the writer's door.

Pure: an alert in, lines out.
"""
from __future__ import annotations

from typing import Any, List, Mapping

from shared.utils.untrusted_text import sanitize_lines

MAX_CHARS = 1600
MAX_SUPPORTING = 8
LINE_CHARS = 220
# Figures about the pipeline itself, or ones that describe a strategy nobody ran: reading them as evidence would mislead.
_INTERNAL = frozenset({"calibration_samples", "confidence_calibrated", "effective_score", "raw_confidence", "centrality_multiplier",
                       "candidates_considered", "evidence_coverage", "sharpe_ratio", "max_drawdown", "what_happened", "reference",
                       "returns_known", "unnamed_subjects", "trader_halted_until_beat_resumes",
                       "plain_read"})                     # a model's reading is not a measurement for the next model


def _flat(value: Any, name: str, out: List[str]) -> None:
    if value is None or value == "" or value == [] or value == {}:
        return
    if isinstance(value, Mapping):
        for k, v in value.items():
            if k not in _INTERNAL:
                _flat(v, f"{name}.{k}" if name else str(k), out)
        return
    if isinstance(value, (list, tuple)):
        out.append(f"{name}: " + "; ".join(str(v) for v in value[:MAX_SUPPORTING]))
        return
    out.append(f"{name}: {value:.4g}" if isinstance(value, float) else f"{name}: {value}")


def lines(cluster: Any) -> List[str]:
    out: List[str] = []
    headline = str(getattr(cluster, "summary_headline", "") or "").strip()
    if headline:
        out.append(f"Alert headline: {headline}")
    for s in list(dict.fromkeys(str(x).strip() for x in (getattr(cluster, "supporting_headlines", None) or []) if str(x).strip()))[:MAX_SUPPORTING]:
        out.append(f"Cited: {s}")
    measured: List[str] = []
    metrics = dict(getattr(cluster, "metrics_summary", None) or {})
    if isinstance(metrics.get("evidence"), Mapping):
        # The correlation layer's record of what a match rests on (24 Dec 2026). Not in the prompt while two comparisons of it are running.
        metrics.pop("evidence")
    _flat(metrics, "", measured)
    out += [f"Measured {m}" for m in measured]
    return [sanitize_lines(line[:LINE_CHARS]) for line in out]


def block(cluster: Any, limit: int = MAX_CHARS) -> str:
    kept: List[str] = []
    used = 0
    for line in lines(cluster):
        if used + len(line) + 3 > limit:
            break
        kept.append(f"- {line}")
        used += len(line) + 3
    return "\n".join(kept) or "None recorded"


__all__ = ["MAX_CHARS", "block", "lines"]
