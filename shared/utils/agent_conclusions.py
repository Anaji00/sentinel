"""Keys holding what the agent tier has concluded, named once.

Each of these was written by exactly one service and read by nothing -- they
appeared a single time in the repository, at the line that wrote them. Giving
them a reader (`/agents/conclusions`) immediately created the defect the
key-convention ratchet exists to catch: the same literal typed out in two
files, which is how this platform previously lost a watchlist lookup.

So the reader and the writer import the same name. That is the whole point of
the convention, and adding a reader is exactly the moment it starts to matter.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

# The macro engine's persisted conclusions.
MACRO_RATES_REGIME_KEY = "sentinel:macro:latest_rates_regime"

# Every agent's recorded predictions, as a scan pattern.
PREDICTIONS_KEY_PATTERN = "sentinel:predictions:*"
MACRO_SPREAD_2Y10Y_KEY = "sentinel:macro:spread_2y10y"
# The last HYG/LQD ratio, so credit widening is judged by its change.
MACRO_CREDIT_RATIO_KEY = "sentinel:macro:credit_ratio:last"
MACRO_INVERSE_CORRELATION_PREFIX = "sentinel:macro:inverse_correlation:"

# The cross-domain excitation matrix the correlation service learns.
HAWKES_BRANCHING_RATIOS_KEY = "sentinel:hawkes:branching_ratios"

# What the historical backfill last fetched, and how much of it.
TRADFI_BACKFILL_REPORT_KEY = "sentinel:backfill:tradfi:last"

# Per-agent correlation analysis written by the reasoning service.
AGENT_CORRELATION_ANALYSIS_PREFIX = "sentinel:agents:correlation_analysis:"

__all__ = [
    "PREDICTIONS_KEY_PATTERN",
    "MACRO_CREDIT_RATIO_KEY",
    "MACRO_RATES_REGIME_KEY",
    "MACRO_SPREAD_2Y10Y_KEY",
    "MACRO_INVERSE_CORRELATION_PREFIX",
    "HAWKES_BRANCHING_RATIOS_KEY",
    "TRADFI_BACKFILL_REPORT_KEY",
    "AGENT_CORRELATION_ANALYSIS_PREFIX",
]


def is_prediction_key(key: Any) -> bool:
    """sentinel:predictions:{agent}:{id}. Claim keys sit deeper under the same pattern."""
    return (key.decode() if isinstance(key, bytes) else str(key)).count(":") == 3


def is_open_prediction(blob: Any, now: datetime) -> bool:
    """Whether a stored value is a prediction still inside its horizon and unjudged. Anything else under the pattern (an index, a marker,
    a judged call, one waiting to be judged after its horizon) is not an open call."""
    if not blob:
        return False
    try:
        p = json.loads(blob.decode() if isinstance(blob, bytes) else blob)
        if not isinstance(p, dict) or p.get("verified"):
            return False
        created = datetime.fromisoformat(str(p.get("created_at")).replace("Z", "+00:00"))
        if created.tzinfo is None:
            created = created.replace(tzinfo=timezone.utc)
        return now < created + timedelta(hours=float(p.get("time_horizon_hours") or 24))
    except (ValueError, TypeError):
        return False


def scorecard_scope(key: str) -> str:
    """What a scorecard key covers: "" overall, else "strategy / regime".

    sentinel:agents:scorecard:{agent}:{strategy}:{regime}, either part "any". The
    panel listed each of these under the agent's name alone, so one analyst read
    as many identical rows.
    """
    parts = str(key).split(":")[4:]
    return " / ".join(p for p in parts if p and p != "any")
