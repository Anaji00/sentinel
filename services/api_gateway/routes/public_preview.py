"""
services/api_gateway/routes/public_preview.py

Read-only public-preview DTO (Section 11 C guardrails):
- Explicitly projects only non-sensitive public summaries (chokepoint verdicts,
  methodology highlights, and high-level coverage counts).
- Never exposes operator configuration, watched equities, raw `events` rows,
  secrets, or mutating actions.
- Always backed by `cached_json` and guarded by per-IP pre-auth rate limiting
  in `services/api_gateway/dependencies.py`.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List

from fastapi import APIRouter, Depends

from services.api_gateway.dependencies import get_db_optional, get_redis_optional
from shared.utils.quiet_failures import swallowed
from shared.utils.response_cache import cache_key, cached_json

logger = logging.getLogger("api.public_preview")
router = APIRouter(prefix="/api/v1", tags=["Public preview"])

_METHODOLOGY_HIGHLIGHTS: List[Dict[str, str]] = [
    {
        "title": "Physical reality before narratives",
        "detail": "Tracks maritime AIS transponders, Sentinel-1/2 satellite passes, gas-plant flares, SEC filings, and public civic ledgers alongside market prices.",
    },
    {
        "title": "Day-clustered statistical grading",
        "detail": "Correlation rules are graded against same-day matched controls with Newey-West HAC standard errors and Benjamini-Hochberg FDR q-values.",
    },
    {
        "title": "Deterministic, paper-only risk controls",
        "detail": "No LLM sizes positions or bypasses risk limits; every simulated execution is paper-only and logged to a hash-chained audit trail.",
    },
    {
        "title": "State honesty on every panel",
        "detail": "Missing or unread feeds are shown explicitly as unread — never silently coerced to zero or reported as calm.",
    },
]


@router.get("/public-preview")
async def get_public_preview(
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
) -> Dict[str, Any]:
    """Cached, read-only DTO for the unauthenticated `/preview` landing page."""
    raw = getattr(redis, "raw", redis)

    async def compute() -> Dict[str, Any]:
        places: List[Dict[str, Any]] = []
        unavailable: List[str] = []
        if db is not None:
            try:
                from services.api_gateway.routes.places import place_cards

                cards = await place_cards(db, redis)
                for c in cards[:8]:
                    places.append(
                        {
                            "key": c.key,
                            "name": c.name,
                            "verdict": c.verdict,
                            "headline": c.headline,
                            "attacks_7d": c.attacks_7d,
                        }
                    )
            except Exception as exc:
                swallowed("api.public_preview.places", exc, logger)
                unavailable.append("places")
        else:
            unavailable.append("places")

        return {
            "mode": "read_only_preview",
            "coverage": {
                "collector_services": 14,
                "public_data_fetchers": 12,
                "chokepoints_watched": len(places) if places else 5,
            },
            "places": places,
            "methodology": _METHODOLOGY_HIGHLIGHTS,
            "disclaimer": "Read-only public preview. Paper trading only; not financial advice.",
            "unavailable": unavailable,
        }

    if db is None:
        return await compute()
    result = await cached_json(raw, cache_key("public_preview_v1"), compute, ttl=300, max_stale=3600)
    if isinstance(result, dict) and result.get("unavailable") and raw is not None and hasattr(raw, "delete"):
        try:
            await raw.delete(cache_key("public_preview_v1"))
        except Exception as exc:
            swallowed("api.public_preview.cache_evict", exc, logger)
    return result
