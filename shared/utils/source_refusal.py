"""A source that refuses us, made visible in source health (layer-audit R10, 27 Nov 2026). The Cboe pass closed a refused day with only a log line,
so source health showed nothing. Recording and showing only: nothing here retries, rotates or disguises a request."""
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping

from shared.utils.quiet_failures import swallowed
from shared.utils.source_health import RETIRED

logger = logging.getLogger("shared.source_refusal")

REFUSAL_KEY = "sentinel:source_refusals"

# Jobs and feeds stopped on purpose that source health would otherwise not mention, because they never wrote events or their events have aged out of
# the report's window: {source: (switch that brings it back, or "" when only a code change does, reason)}.
RETIRED_JOBS = {
    "cboe_chains": ("CBOE_CHAINS", "retired 4 Dec 2026: Cboe answers 403. option_chain_daily ends 19 Nov and is kept; its dealer-gamma and "
                    "whole-chain totals are missing from then. option_surface_indicative (Alpaca, about 190 book names, expiries to 45 days) "
                    "is a different measure, not a replacement."),
    "reddit": ("REDDIT_ENABLED", RETIRED["reddit"]),
    "un_news": ("", RETIRED["un_news"]),
}


def retired_jobs() -> List[Dict[str, Any]]:
    return [{"source": job, "status": "retired", "why": why} for job, (switch, why) in RETIRED_JOBS.items()
            if not switch or os.getenv(switch, "0").strip() != "1"]


async def record_refusal(raw: Any, source: str, *, day: str, status: int, written: int, total: int) -> None:
    try:
        await raw.hset(REFUSAL_KEY, source, json.dumps({"source": source, "day": day, "status": status, "written": written, "total": total,
                                                        "at": datetime.now(timezone.utc).isoformat()}))
    except Exception as exc:
        swallowed("utils.source_refusal.write", exc, logger, detail=source)


async def clear_refusal(raw: Any, source: str) -> None:
    try:
        await raw.hdel(REFUSAL_KEY, source)
    except Exception as exc:
        swallowed("utils.source_refusal.clear", exc, logger, detail=source)


async def refusals(raw: Any) -> List[Dict[str, Any]]:
    if raw is None:
        return []
    try:
        stored = await raw.hgetall(REFUSAL_KEY) or {}
        return sorted((json.loads(v.decode() if isinstance(v, bytes) else v) for v in stored.values()), key=lambda r: r["source"])
    except Exception as exc:
        swallowed("utils.source_refusal.read", exc, logger)
        return []


def merge_into_report(report: Mapping[str, Any], current: List[Mapping[str, Any]]) -> Dict[str, Any]:
    """The source-health report with each current refusal listed first as status "refused". Pure."""
    out = {**report, "counts": dict(report.get("counts") or {}), "sources": list(report.get("sources") or [])}
    if report.get("generated_at"):             # a real health report also lists what is stopped on purpose
        # A source the report already lists keeps its own row, with its figures; adding a second would count it twice.
        listed = {r["source"] for r in current} | {s.get("source") for s in out["sources"]}
        stopped = [r for r in retired_jobs() if r["source"] not in listed]
        out["sources"] = out["sources"] + stopped
        out["counts"]["retired"] = int(out["counts"].get("retired") or 0) + len(stopped)
    if not current:
        return out
    named = {r["source"] for r in current}
    rows = [{"source": r["source"], "status": "refused", "last_refused_at": r.get("at"),
             "reason": f"the source answered {r.get('status')}: {r.get('written')} of {r.get('total')} names written for {r.get('day')}; "
                       "the day is closed and is not retried"} for r in current]
    out["sources"] = rows + [s for s in out["sources"] if s.get("source") not in named]
    out["counts"]["refused"] = len(rows)
    return out
