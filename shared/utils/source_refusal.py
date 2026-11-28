"""A source that refuses us, made visible in source health (layer-audit R10, 27 Nov 2026). The Cboe pass closed a refused day with only a log line,
so source health showed nothing. Recording and showing only: nothing here retries, rotates or disguises a request."""
import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping

from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("shared.source_refusal")

REFUSAL_KEY = "sentinel:source_refusals"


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
    if not current:
        return out
    named = {r["source"] for r in current}
    rows = [{"source": r["source"], "status": "refused", "last_refused_at": r.get("at"),
             "reason": f"the source answered {r.get('status')}: {r.get('written')} of {r.get('total')} names written for {r.get('day')}; "
                       "the day is closed and is not retried"} for r in current]
    out["sources"] = rows + [s for s in out["sources"] if s.get("source") not in named]
    out["counts"]["refused"] = len(rows)
    return out
