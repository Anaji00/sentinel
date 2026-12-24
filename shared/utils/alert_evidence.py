"""
shared/utils/alert_evidence.py

What the rule that raised an alert measured and cited, as lines the scenario writer can read (30 Nov 2026). Every alert carries a
headline, supporting lines and a dictionary of measurements, and the automatic prompt printed only its name and description: the gap of a
stock against its peers, their moves, which peers passed a test and which did not, all ended at the writer's door.

Pure: an alert in, lines out.
"""
from __future__ import annotations

from typing import Any, List, Mapping

from shared.utils import alert_citations
from shared.utils.untrusted_text import sanitize_lines

MAX_CHARS = 1600
MAX_SUPPORTING = 8
LINE_CHARS = 220
_ORDER_WORDS = {"evidence_first": "The supporting events came before the trigger", "trigger_first": "The trigger came before the supporting events",
                "mixed": "Some supporting events came before the trigger and some after"}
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
        # The correlation layer's record of what a match rests on (24 Dec 2026). Not in the prompt while two comparisons of it are running;
        # match_record() words it for when they are done.
        metrics.pop("evidence")
    _flat(metrics, "", measured)
    out += [f"Measured {m}" for m in measured]
    return [sanitize_lines(line[:LINE_CHARS]) for line in out]


def match_record(metrics: Any) -> List[str]:
    """What the correlation layer recorded about a match (metrics_summary["evidence"]), for the writer when SCENARIO_MATCH_RECORD is on. Counts
    only: none of these has been tested against what happened next, and what was not recorded is not mentioned."""
    support, rarity = alert_citations.support(metrics), alert_citations.rarity(metrics)
    out: List[str] = []
    if support["distinct_events"]:
        sources = f", from {support['sources']} source(s)" if support["sources"] else ""
        out.append(f"{support['distinct_events']} separate event(s) stand behind the trigger once repeats of one story are counted once{sources}.")
    order = _ORDER_WORDS.get(support["order"] or "")
    if order:
        nearest = f"; the nearest was {support['gap_minutes']} minutes apart" if support["gap_minutes"] is not None else ""
        out.append(f"{order}{nearest}. Which came first does not show that one caused the other.")
    if rarity:
        out.append(f"In {rarity['weeks_matched']} of the {rarity['weeks_checked']} earlier weeks checked, this rule would have matched this subject too.")
    return out


def block(cluster: Any, limit: int = MAX_CHARS) -> str:
    kept: List[str] = []
    used = 0
    for line in lines(cluster):
        if used + len(line) + 3 > limit:
            break
        kept.append(f"- {line}")
        used += len(line) + 3
    return "\n".join(kept) or "None recorded"


__all__ = ["MAX_CHARS", "block", "lines", "match_record"]
