"""
services/api_gateway/routes/signals.py

Trading signals, and the evidence that earned or refused them.

/signals         active signals with their evidence, the platform's own scored
                 track record of expired signals, and whether signals are halted.
/signals/study   every signal family and horizon the reaction study graded --
                 proven, unproven, contradicted -- with its numbers and the
                 reason, so nothing about a signal is asserted without its working.
/signals/convergence   instruments where independent families agree, weighted by
                 each family's own study record (shared.utils.evidence_fusion).
/signals/dossier/{ticker}   every factor seen for one instrument, with its record.

Read from what services/agents/signal_engine.py writes.
"""

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

from fastapi import APIRouter, Depends, HTTPException, Query

from services.api_gateway.dependencies import get_db, get_redis_client
from shared.utils.evidence_fusion import (
    EVIDENCE_EVENT_TYPES, EVIDENCE_EVENTS_SQL, build_dossiers, convergence, family_record,
)
from shared.utils.signal_families import FAMILY_DESCRIPTIONS, observations
from shared.utils.held_back import for_ticker as held_back_for
from shared.utils.feature_flags import FeatureFlagManager
from shared.utils.collection_gaps import MIN_GAP_MINUTES, gaps
from shared.utils.quiet_failures import swallowed
from shared.utils.response_cache import cache_key, cached_json
from shared.utils.rbac import Role, require_role
from shared.utils.signal_store import ACTIVE_KEY, EVIDENCE_CACHE_PREFIX, OUTCOMES_KEY, SHADOW_KEY, STUDY_KEY, SIGNAL_BOARD_UNITS, SIGNAL_MATRIX_INDEX_KEY, SIGNAL_MATRIX_KEY

logger = logging.getLogger("api.signals")

router = APIRouter(prefix="/api/v1/signals", tags=["Trading Signals"])


VERDICT_ORDER = {
    "proven": 0, "unconfirmed": 1, "below_costs": 2, "low_hit_rate": 3,
    "contradicts_prior": 4, "no_edge": 5, "insufficient_data": 6, "unmeasurable": 7,
}


def _decode(v: Any) -> str:
    return v.decode("utf-8", "replace") if isinstance(v, (bytes, bytearray)) else str(v)


def track_record(outcomes: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Hits, misses and mean return over scored signals, overall and per family."""
    scored = [o for o in outcomes if o.get("hit") is not None]
    by_family: Dict[str, Dict[str, Any]] = {}
    for o in scored:
        for fam in o.get("families") or []:
            row = by_family.setdefault(fam, {"signals": 0, "hits": 0, "return_bps": 0.0})
            row["signals"] += 1
            row["hits"] += int(bool(o["hit"]))
            row["return_bps"] += float(o.get("return_bps") or 0.0)
    for row in by_family.values():
        row["hit_rate"] = round(row["hits"] / row["signals"], 3)
        row["mean_return_bps"] = round(row.pop("return_bps") / row["signals"], 1)
    hits = sum(1 for o in scored if o["hit"])
    return {
        "closed": len(outcomes),
        "scored": len(scored),
        "hits": hits,
        "hit_rate": round(hits / len(scored), 3) if scored else None,
        "mean_return_bps": round(sum(float(o.get("return_bps") or 0) for o in scored) / len(scored), 1) if scored else None,
        "by_family": by_family,
    }


@router.get("")
async def signals(
    redis_client=Depends(get_redis_client),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    raw = getattr(redis_client, "raw", redis_client)
    active: List[Dict[str, Any]] = []
    outcomes: List[Dict[str, Any]] = []
    study_meta: Dict[str, Any] = {}
    try:
        for _sid, blob in (await raw.hgetall(ACTIVE_KEY) or {}).items():
            active.append(json.loads(_decode(blob)))
        outcomes = [json.loads(_decode(b)) for b in (await raw.lrange(OUTCOMES_KEY, 0, 499) or [])]
        study = await raw.get(STUDY_KEY)
        if study:
            parsed = json.loads(_decode(study))
            study_meta = {k: parsed.get(k) for k in ("generated_at", "episodes", "instruments", "verdicts", "lookback_days")}
    except Exception as exc:
        swallowed("api.signals.read", exc, logger)
    active.sort(key=lambda s: -float(s.get("probability") or 0))
    enabled = await FeatureFlagManager(redis_client).is_enabled("trade_signals")
    return {
        "enabled": enabled,
        "active": active,
        "track_record": track_record(outcomes),
        "recent_outcomes": outcomes[:25],
        "study": study_meta,
    }


@router.get("/study")
async def study(
    redis_client=Depends(get_redis_client),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    raw = getattr(redis_client, "raw", redis_client)
    try:
        blob = await raw.get(STUDY_KEY)
    except Exception as exc:
        swallowed("api.signals.study", exc, logger)
        blob = None
    if not blob:
        return {"generated_at": None, "cells": [], "note": "The first study runs within a minute of the engine starting."}
    data = json.loads(_decode(blob))
    data["cells"] = sorted(
        data.get("cells", []),
        key=lambda c: (VERDICT_ORDER.get(c.get("verdict"), 9), c.get("family"), c.get("horizon")),
    )
    return data


EVIDENCE_CACHE_SEC = 120


def _event_row(r: Any) -> Dict[str, Any]:
    d = dict(r)
    fd = d.get("financial_data")
    if isinstance(fd, str):
        try:
            d["financial_data"] = json.loads(fd)
        except ValueError:
            d["financial_data"] = {}
    return d


async def _dossiers(db: Any, redis_client: Any, hours: int) -> Dict[str, Any]:
    """Every instrument's dossier over the window, cached briefly."""
    raw = getattr(redis_client, "raw", redis_client)
    key = f"{EVIDENCE_CACHE_PREFIX}{hours}"
    try:
        cached = await raw.get(key)
        if cached:
            return json.loads(_decode(cached))
    except Exception as exc:
        swallowed("api.signals.evidence_cache_read", exc, logger)

    now = datetime.now(timezone.utc)
    rows = await db.query(EVIDENCE_EVENTS_SQL, now - timedelta(hours=hours), now, EVIDENCE_EVENT_TYPES)
    cells: List[Dict[str, Any]] = []
    try:
        blob = await raw.get(STUDY_KEY)
        if blob:
            cells = json.loads(_decode(blob)).get("cells", [])
    except Exception as exc:
        swallowed("api.signals.evidence_study_read", exc, logger)

    def _compute() -> Dict[str, Any]:
        obs = [o for r in rows or [] for o in observations(_event_row(r))]
        built = build_dossiers(obs, family_record(cells))
        return {
            "generated_at": now.isoformat(),
            "window_hours": hours,
            "events": len(rows or []),
            "dossiers": {k: d.as_dict() for k, d in built.items()},
            "ranked": [d.instrument for d in convergence(built, limit=50)],
        }

    # Headline mapping over a day of events is CPU work; keep it off the loop.
    result = await asyncio.to_thread(_compute)
    try:
        await raw.set(key, json.dumps(result, default=str), ex=EVIDENCE_CACHE_SEC)
    except Exception as exc:
        swallowed("api.signals.evidence_cache_write", exc, logger)
    return result


@router.get("/convergence")
async def evidence_convergence(
    hours: int = Query(24, ge=1, le=168),
    limit: int = Query(25, ge=1, le=50),
    db=Depends(get_db),
    redis_client=Depends(get_redis_client),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Instruments where two or more independent families agree on a side.

    Ranked by proven factors first, then weighted score. A stance resting only
    on unstudied families is labelled so; this is a ranking of evidence, and
    the signal engine alone may turn evidence into a trade signal."""
    data = await _dossiers(db, redis_client, hours)
    ranked = [data["dossiers"][t] for t in data["ranked"][:limit] if t in data["dossiers"]]
    return {
        "generated_at": data["generated_at"],
        "window_hours": hours,
        "events": data["events"],
        "instruments_seen": len(data["dossiers"]),
        "converging": ranked,
    }


@router.get("/dossier/{ticker}")
async def evidence_dossier(
    ticker: str,
    hours: int = Query(72, ge=1, le=168),
    db=Depends(get_db),
    redis_client=Depends(get_redis_client),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Every factor seen for one instrument over the window, with its study record."""
    data = await _dossiers(db, redis_client, hours)
    d = data["dossiers"].get(ticker.strip().upper())
    return {
        "generated_at": data["generated_at"],
        "window_hours": hours,
        "instrument": ticker.strip().upper(),
        "dossier": d,
    }


@router.get("/matrix")
async def signal_matrix_board(
    redis_client=Depends(get_redis_client),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Every anomalous ticker of the last three days with its signal tally:
    proven, supported and published votes counted separately, execution cost,
    and the headline measures (services/agents/dossier_engine.py). `units` gives
    the unit of each number: ret_1d and ret_5d are ratios (0.049 = 4.9%)."""
    raw = getattr(redis_client, "raw", redis_client)
    blob = await raw.get(SIGNAL_MATRIX_INDEX_KEY)
    if not blob:
        return {"board": [], "note": "The signal matrix is built every few minutes; none yet."}
    return {**json.loads(_decode(blob)), "units": SIGNAL_BOARD_UNITS}


@router.get("/matrix/{ticker}")
async def signal_matrix_ticker(
    ticker: str,
    redis_client=Depends(get_redis_client),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Every signal for one anomalous ticker, each with its evidence status,
    source, citation and as-of time."""
    raw = getattr(redis_client, "raw", redis_client)
    t = ticker.strip().upper()
    blob = await raw.hget(SIGNAL_MATRIX_KEY, t)
    if not blob:
        return {"ticker": t, "signals": [], "note": "Not anomalous in the last three days, or not yet built."}
    return json.loads(_decode(blob))


@router.get("/held-back/{ticker}")
async def held_back(
    ticker: str,
    limit: int = Query(20, ge=1, le=100),
    redis_client=Depends(get_redis_client),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Signals that were not raised on this stock, and which test held each one back, with the numbers where measured.
    Newest first, from the last 45 days. An empty list means nothing was held back, not that the stock is clear."""
    raw = getattr(redis_client, "raw", redis_client)
    t = ticker.strip().upper()
    try:
        items = await raw.zrevrange(SHADOW_KEY, 0, -1)
    except Exception as exc:
        swallowed("api.signals.held_back", exc, logger)
        return {"ticker": t, "count": 0, "held_back": [], "note": "The held-back record could not be read just now."}
    rows = held_back_for(items, t, FAMILY_DESCRIPTIONS, limit)
    note = None if rows else "Nothing recorded as held back for this stock in the last 45 days."
    return {"ticker": t, "count": len(rows), "held_back": rows, "note": note}


# Source -> (SQL for its newest record, seconds after which it is stale in a session).
_FRESHNESS_SQL = {
    "live bars": ("SELECT max(time) FROM tradfi_bars WHERE time > NOW() - INTERVAL '7 days'", 300),
    "daily history": ("SELECT max(day)::timestamptz FROM daily_bars WHERE day > CURRENT_DATE - 14", 3 * 86400),
    "option chains": ("SELECT max(updated_at) FROM option_daily WHERE day > CURRENT_DATE - 7", 3600),
    "large option prints": ("SELECT max(created_at) FROM events WHERE type = 'options_flow' AND occurred_at > NOW() - INTERVAL '8 days' AND created_at > NOW() - INTERVAL '7 days'", 3600),
    "short interest": ("SELECT max(settlement_date)::timestamptz FROM short_interest", 30 * 86400),
    "filings": ("SELECT max(created_at) FROM events WHERE type = 'filing' AND occurred_at > NOW() - INTERVAL '8 days' AND created_at > NOW() - INTERVAL '7 days'", 6 * 3600),
    "insider trades": ("SELECT max(created_at) FROM events WHERE type = 'insider_trade' AND occurred_at > NOW() - INTERVAL '8 days' AND created_at > NOW() - INTERVAL '7 days'", 24 * 3600),
    "news": ("SELECT max(created_at) FROM events WHERE type = 'headline' AND occurred_at > NOW() - INTERVAL '8 days' AND created_at > NOW() - INTERVAL '7 days'", 1800),
}


_GAP_SQL = """
    SELECT DISTINCT date_trunc('minute', created_at) AS m FROM events
    WHERE occurred_at > NOW() - INTERVAL '36 hours' AND created_at > NOW() - INTERVAL '24 hours'
"""


@router.get("/gaps")
async def collection_gaps(
    db=Depends(get_db),
    redis_client=Depends(get_redis_client),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Stretches in the last 24 hours in which nothing at all was stored."""

    async def compute() -> Dict[str, Any]:
        end = datetime.now(timezone.utc)
        start = end - timedelta(hours=24)
        rows = await db.query(_GAP_SQL)
        found = gaps([r["m"] for r in rows], start, end)
        return {"from": start.isoformat(), "to": end.isoformat(), "min_minutes": MIN_GAP_MINUTES,
                "gaps": [{"from": a.isoformat(), "to": b.isoformat(), "minutes": int((b - a).total_seconds() // 60)} for a, b in found]}

    raw = getattr(redis_client, "raw", redis_client)
    try:
        return await cached_json(raw, cache_key("collection_gaps"), compute, ttl=300, max_stale=900)
    except Exception as exc:
        swallowed("api.signals.gaps", exc, logger)
        raise HTTPException(status_code=503, detail="Collection gaps could not be read.")


@router.get("/freshness")
async def data_freshness(
    db=Depends(get_db),
    redis_client=Depends(get_redis_client),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """How old each input is, against how often it should arrive."""
    import asyncio

    from shared.utils.market_session import Session, current_session
    from shared.utils.signal_store import FACTOR_REPORT_KEY, RECOMMENDATIONS_KEY

    raw = getattr(redis_client, "raw", redis_client)

    async def compute() -> Dict[str, Any]:
        now = datetime.now(timezone.utc)
        in_session = current_session() == Session.REGULAR

        def entry(name: str, ts: Any, stale_after: int) -> Dict[str, Any]:
            if isinstance(ts, str):
                try:
                    ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                except ValueError:
                    ts = None
            if isinstance(ts, datetime) and ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            age = (now - ts).total_seconds() if isinstance(ts, datetime) else None
            return {"source": name, "newest": ts.isoformat() if isinstance(ts, datetime) else None,
                    "age_sec": round(age) if age is not None else None, "stale_after_sec": stale_after,
                    "stale": age is None or (age > stale_after and (in_session or stale_after >= 86400))}

        async def _query_one_ts(sql: str) -> Any:
            try:
                rows = await db.query(sql)
                return next(iter(rows[0].values())) if rows else None
            except Exception as exc:
                swallowed("api.signals.freshness", exc, logger)
                return None

        async def _read_one_ts(key: str, field_: str) -> Any:
            try:
                blob = await raw.get(key)
                return json.loads(_decode(blob)).get(field_) if blob else None
            except Exception as exc:
                swallowed("api.signals.freshness_redis", exc, logger)
                return None

        db_items = list(_FRESHNESS_SQL.items())
        redis_items = (
            ("model", FACTOR_REPORT_KEY, "generated_at", 36 * 3600),
            ("reaction study", STUDY_KEY, "generated_at", 12 * 3600),
            ("signal board", SIGNAL_MATRIX_INDEX_KEY, "generated_at", 900),
            ("trade ideas", RECOMMENDATIONS_KEY, "generated_at", 7200),
        )
        results = await asyncio.gather(
            *(_query_one_ts(sql) for _, (sql, _) in db_items),
            *(_read_one_ts(key, field_) for _, key, field_, _ in redis_items),
        )
        db_ts = results[:len(db_items)]
        redis_ts = results[len(db_items):]
        out: List[Dict[str, Any]] = [
            entry(name, ts, stale) for (name, (_, stale)), ts in zip(db_items, db_ts)
        ] + [
            entry(name, ts, stale) for (name, _, _, stale), ts in zip(redis_items, redis_ts)
        ]
        return {"generated_at": now.isoformat(), "in_session": in_session, "sources": out,
                "stale": [s["source"] for s in out if s["stale"]]}

    if raw is not None and hasattr(raw, "set"):
        return await cached_json(raw, cache_key("signals_freshness"), compute, ttl=60, max_stale=300)
    return await compute()
