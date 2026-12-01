"""
services/api_gateway/routes/attribution.py

Which signals earn their weight, and which entities are the same subject.

Two capabilities the platform lacked, exposed where a person can act on them:

  - Signal attribution. There are 57 hand-set weights in the tree and nothing
    ever checked one against an outcome. This reports each signal's lift over
    the base rate so a reader can see which are carrying the system, which are
    indifferent, and which point the wrong way.

  - Entity merge review. Structural name folding is automatic and safe; fuzzy
    matches are not, so they are proposed here for a person to confirm or
    refuse. A wrong merge propagates into the graph, the consensus fusion and
    every stored correlation, and is not recoverable; a missed merge only costs
    a smaller graph.
"""

import logging
from typing import Any, Dict

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from services.api_gateway.dependencies import get_db_optional, get_redis_optional
from shared.utils.rbac import require_role, Role
from services.api_gateway.audit_actions import record_admin_action
from shared.utils.response_cache import cache_key, cached_json
from shared.utils.entity_resolution import (
    canonical_key,
    record_alias,
    reject_merge,
    resolve_entity,
    suggest_merges,
)

logger = logging.getLogger("api-gateway.attribution")
router = APIRouter(prefix="/api/v1/attribution", tags=["Signal Attribution & Entity Resolution"])


@router.get("/signals")
async def get_signal_attribution(
    lookback_days: int = Query(90, ge=7, le=365),
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
):
    """Each signal's measured lift over the base rate.

    `lift` is the difference in confirmation rate between outcomes where the
    signal was present and where it was absent. Near zero means the signal is
    not distinguishing anything, whatever weight it carries in the code.
    Negative means it points the wrong way.

    `support` is reported beside every figure because a lift of 0.4 on nine
    samples and 0.04 on nine thousand are opposite findings that look alike in
    a table. When there is too little history the response says so rather than
    returning zeros, which would be indistinguishable from a measured null.

    Cached an hour, and served stale for up to two days while it refreshes:
    computing it walks 90 days of outcomes and took 13.2 s on every visit to
    Performance.
    """
    from services.reasoning.signal_attribution import attribute_signals
    return await cached_json(
        getattr(redis, "raw", None),
        cache_key("attribution_signals", lookback_days=lookback_days),
        lambda: attribute_signals(db, lookback_days=lookback_days),
        ttl=3600, max_stale=2 * 86400,
    )


class AliasRequest(BaseModel):
    alias: str = Field(..., min_length=1, description="The spelling to record")
    canonical: str = Field(..., min_length=1, description="The subject it names")


@router.get("/entities/resolve")
async def resolve_one(
    name: str = Query(..., min_length=1),
    redis=Depends(get_redis_optional),
):
    """What a given spelling resolves to, and what it folds to without the store."""
    return {
        "input": name,
        "canonical": await resolve_entity(redis, name),
        "structural_fold": canonical_key(name),
    }


# Subjects whose name is a *name*, and not an identifier.
#
# This scanned every primary_entity_name in a 30-day window, and the window is
# overwhelmingly identifiers: measured on the live table, 65,435 distinct
# wallets, 48,088 aircraft, 14,347 vessels, 2,670 autonomous systems and 2,116
# instruments against 6,877 companies. For all of those a one-character
# difference is a *different subject* -- AS1 and AS10 are unrelated networks,
# AAL and AAAU are unrelated securities -- so similarity is not evidence of a
# shared identity, it is the opposite.
#
# It showed. The five candidates this endpoint proposed on the live deployment
# were 00000000 ~ 200000000, AAR713 ~ AAR7613, AAR761 ~ AAR7613, AAR761 ~
# AAR761D and AAR762 ~ AAR7623: five aircraft callsigns, offered to an operator
# as pairs to merge into one identity. A confirmed merge sits at the top of the
# resolution order and is a wrong link in every correlation that follows.
#
# `company` is the type the function was written for -- its own docstring
# reaches for "Delta Air Lines" and "Delta Apparel" -- and media_source is the
# other place the same spelling problem occurs (bbc_world vs BBC World).
MERGEABLE_ENTITY_TYPES = ("company", "media_source")


@router.get("/entities/merge-candidates")
async def get_merge_candidates(
    limit: int = Query(25, ge=1, le=100),
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
):
    """Pairs that look like one subject, for a person to confirm.

    Never applied automatically. "Delta Air Lines" and "Delta Apparel" are four
    characters apart, and the platform would rather hold two nodes for one
    company than one node for two.
    """
    if not db:
        return {"candidates": [], "reason": "no database client"}
    try:
        rows = await db.query(
            """
            SELECT DISTINCT primary_entity_name AS name
            FROM events
            WHERE primary_entity_name IS NOT NULL
              AND primary_entity_name <> ''
              AND primary_entity_type = ANY($1::text[])
              AND occurred_at > NOW() - INTERVAL '30 days'
            LIMIT 2000
            """,
            list(MERGEABLE_ENTITY_TYPES),
        )
    except Exception as e:
        logger.debug("Merge candidate scan failed: %s", e)
        raise HTTPException(status_code=503, detail="entity scan unavailable")

    names = [r["name"] for r in (rows or []) if r.get("name")]
    return {
        "scanned": len(names),
        "candidates": await suggest_merges(redis, names, limit=limit),
    }


@router.post("/entities/alias")
async def post_alias(
    req: AliasRequest,
    request: Request,
    redis=Depends(get_redis_optional),
    db=Depends(get_db_optional),
    user: Dict[str, Any] = Depends(require_role(Role.ANALYST)),
):
    """Records that two spellings name the same subject.

    Explicit and permanent, and the top of the resolution order: being told
    beats being inferred.

    ANALYST, and it had no guard at all.
    ---------------------------------
    This route declared no dependency, the router declares none, and
    `app.include_router(attribution.router)` adds none -- so an unauthenticated
    caller could permanently merge two identities. A merge sits at the top of
    the resolution order and is a wrong link in every correlation that follows
    it; this audit has already catalogued four that went wrong by accident.
    Comparable writes elsewhere in the gateway require ANALYST, and creating a
    case is a smaller commitment than merging two subjects forever.

    Found because attributing the merge to its author referenced a `user` this
    signature did not have, and the undefined-name check refused it.
    """
    # Attributed to the person who asserted it.
    #
    # A merge is permanent and sits at the top of the resolution order, so a
    # wrong one is a wrong link in every correlation that follows. Recording who
    # made it is what makes that traceable rather than inexplicable.
    ok = await record_alias(
        redis, req.alias, req.canonical,
        source=f"human:{getattr(request.state, 'identity', None) or 'unknown'}",
        confidence=1.0,
    )
    if not ok:
        raise HTTPException(
            status_code=400,
            detail="alias not recorded: empty, unavailable, or identical to the canonical form",
        )
    # An alias sits at the top of the resolution order and is a wrong link in
    # every correlation that follows it. The Redis provenance hash above records
    # who asserted it; the ledger is what makes that record tamper-evident.
    await record_admin_action(
        redis=redis, db=db, user=user, request=request,
        action="MERGE_ENTITY_ALIAS",
        resource_type="ENTITY",
        resource_id=canonical_key(req.canonical) or req.canonical,
        details={"alias": req.alias, "canonical": req.canonical},
    )
    return {"alias": req.alias, "canonical": canonical_key(req.canonical), "recorded": True}


class RejectRequest(BaseModel):
    pair_id: str = Field(..., min_length=1, description="pair_id from merge-candidates")


@router.post(
    "/entities/reject-merge",
    # A write that permanently records an identity decision, and it carried no
    # role guard while POST /entities/alias beside it required ANALYST.
    dependencies=[Depends(require_role(Role.ANALYST))],
)
async def post_reject_merge(req: RejectRequest, redis=Depends(get_redis_optional)):
    """Records that a person looked at a candidate pair and said no.

    A refusal is as much a fact as a confirmation. Without storing it the same
    pair is proposed on every sweep, which trains the reader to ignore the list.
    """
    ok = await reject_merge(redis, req.pair_id)
    if not ok:
        raise HTTPException(status_code=400, detail="rejection not recorded")
    return {"pair_id": req.pair_id, "rejected": True}
