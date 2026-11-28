"""Whether a producer's anomaly scores can still be trusted to rank. Pure; scripts/check_score_health.py feeds it.

A score that is constant, piled on one value or tied at the top says nothing, and nothing failed loudly when it happened: each case
found so far was found by someone reading rows. Producers whose pile-up is a known design choice are listed with the reason, so a new
one stands out and a known one is not forgotten.
"""
from __future__ import annotations

from typing import Dict, List, Mapping, Optional, Sequence, Tuple

MIN_EVENTS = 150
PILE_SHARE = 0.25            # one value holding this much of a producer's events
CEILING_VALUE = 0.99
CEILING_SHARE = 0.03         # this much tied at one value at or above 0.99
CONSTANT_DISTINCT = 3

# (event type, source) -> why its pile-up is expected today. Each needs a registered change to remove.
KNOWN: Mapping[Tuple[str, str], str] = {
    ("headline", "alpaca_news"): "fixed at 0.5 until a news score passes its replay (SCORE_RESOLUTION_V2)",
    ("prediction_market_trade", "kalshi"): "quiet trades capped at 0.3 (kalshi_floor)",
    ("equity_block", "finnhub_equities"): "uninformative-producer cap at 0.5",
    ("filing", "sec_13d"): "a 13D amendment with no earlier stake on file scores 0.45 (score_schedule)",
}


def check_producer(counts: Mapping[float, int]) -> List[str]:
    """counts: stored score (rounded to 3 places) -> events. The problems found; empty when healthy or too few events to say."""
    n = sum(counts.values())
    if n < MIN_EVENTS:
        return []
    problems: List[str] = []
    bad = [v for v in counts if not 0.0 <= v <= 1.0]
    if bad:
        problems.append(f"{sum(counts[v] for v in bad)} scores outside 0 to 1")
    value, k = max(counts.items(), key=lambda kv: kv[1])
    if len(counts) <= CONSTANT_DISTINCT:
        problems.append(f"only {len(counts)} distinct values over {n} events")
    elif k / n >= PILE_SHARE:
        problems.append(f"{k / n:.0%} of events on one value, {value:.3f}")
    top = max(((v, c) for v, c in counts.items() if v >= CEILING_VALUE), key=lambda kv: kv[1], default=None)
    if top and top[1] / n >= CEILING_SHARE:
        problems.append(f"{top[1] / n:.1%} tied at {top[0]:.3f}")
    return problems


def check_all(rows: Sequence[Tuple[str, str, float, int]]) -> List[Dict[str, object]]:
    """rows = (type, source, score, events). One entry per unhealthy producer, new problems first."""
    by: Dict[Tuple[str, str], Dict[float, int]] = {}
    for typ, src, score, k in rows:
        d = by.setdefault((typ, src), {})
        d[float(score)] = d.get(float(score), 0) + int(k)
    out: List[Dict[str, object]] = []
    for (typ, src), counts in by.items():
        problems = check_producer(counts)
        if problems:
            reason: Optional[str] = KNOWN.get((typ, src))
            out.append({"type": typ, "source": src, "events": sum(counts.values()), "problems": problems, "known": reason})
    return sorted(out, key=lambda e: (e["known"] is not None, -int(e["events"])))
