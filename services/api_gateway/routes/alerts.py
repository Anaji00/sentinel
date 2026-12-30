"""
services/api_gateway/routes/alerts.py

A viewer's price alerts, delivered in the app and, from the page, as browser notifications (shared/utils/price_alerts.py).
Evaluated on read from stored minute bars (high and low since the alert was last checked, with a 20-minute overlap for the free feed's
lag), so a crossing between two polls is not missed. Only tickers with minute bars can fire. The browser side polls GET /triggered.
"""
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from services.api_gateway.dependencies import get_db_optional
from shared.utils import price_alerts as pa
from shared.utils.quiet_failures import swallowed
from shared.utils.rbac import Role, require_role
from shared.utils.stock_peers import clean_ticker

logger = logging.getLogger("api.alerts")
router = APIRouter(prefix="/api/v1/alerts", tags=["Price alerts"])

_COLUMNS = "id, ticker, direction, level, note, created_at, triggered_at, triggered_price, seen_at"
_BATCH_EXTREMES_SQL = """
    SELECT a.id, max(b.high) AS high, min(b.low) AS low, max(b.time) AS at
    FROM UNNEST($1::bigint[], $2::text[], $3::timestamptz[]) AS a(id, ticker, since)
    LEFT JOIN tradfi_bars b ON b.ticker = a.ticker AND b.time > a.since
    GROUP BY a.id
"""


class NewAlert(BaseModel):
    ticker: str = Field(..., min_length=1, max_length=12)
    direction: str = Field(..., description="'above' or 'below'")
    level: float = Field(..., description="Price in the instrument's currency")
    note: Optional[str] = Field(None, max_length=pa.MAX_NOTE)


def _owner(request: Request) -> str:
    from services.api_gateway.dependencies import strip_session_prefix

    raw = str(getattr(request.state, "identity", None) or "anonymous")
    return strip_session_prefix(raw, lower=True)


def _owner_variants(request: Request) -> List[str]:
    """Both normalized owner and legacy 'session:<owner>' format (lowercased) so pre-existing session/mixed-case alerts remain accessible."""
    raw = str(getattr(request.state, "identity", None) or "anonymous")
    owner = _owner(request).lower()
    variants = [owner]
    if not owner.startswith("session:"):
        variants.append(f"session:{owner}")
    if raw.lower() not in variants:
        variants.append(raw.lower())
    return variants


def _iso(v: Any) -> Optional[str]:
    return None if v is None else (v.isoformat() if hasattr(v, "isoformat") else str(v))


def _shape(r: Dict[str, Any]) -> Dict[str, Any]:
    return {"id": r["id"], "ticker": r["ticker"], "direction": r["direction"], "level": r["level"], "note": r.get("note"),
            "status": "triggered" if r.get("triggered_at") else "active", "created_at": _iso(r.get("created_at")),
            "triggered_at": _iso(r.get("triggered_at")), "triggered_price": r.get("triggered_price"), "seen_at": _iso(r.get("seen_at"))}


def _need_db(db: Any) -> Any:
    if db is None:
        raise HTTPException(status_code=503, detail="Alerts are temporarily unavailable.")
    return db


async def _evaluate(db: Any, owners: List[str], canonical_owner: str) -> None:
    """Check this owner's active alerts against the bars since each was last checked and record the ones that fired."""
    active = await db.query("SELECT id, ticker, direction, level, note, created_at, checked_at FROM price_alerts "
                            "WHERE LOWER(owner) = ANY($1::text[]) AND triggered_at IS NULL", owners) or []
    if not active:
        return
    started = datetime.now(timezone.utc)
    candidates: List[Dict[str, Any]] = []
    ids: List[int] = []
    tickers: List[str] = []
    sinces: List[datetime] = []
    for a in active:
        checked, created = pa.as_dt(a["checked_at"]), pa.as_dt(a["created_at"])
        if checked is None or created is None:
            swallowed("api_gateway.alerts.timestamps", ValueError(f"alert {a['id']} has no usable timestamps"), logger)
            continue
        candidates.append(a)
        ids.append(a["id"])
        tickers.append(a["ticker"])
        sinces.append(max(checked - timedelta(minutes=20), created - timedelta(minutes=1)))
    if not candidates:
        return
    try:
        rows = await db.query(_BATCH_EXTREMES_SQL, ids, tickers, sinces) or []
    except Exception as exc:
        # Leave checked_at untouched so crossings are re-checked on the next poll.
        swallowed("api_gateway.alerts.extremes", exc, logger)
        return
    by_id: Dict[Any, Dict[str, Any]] = {}
    for r in rows:
        d = dict(r)
        by_id[d["id"]] = d
    fired_ids: List[int] = []
    read_ids = [a["id"] for a in candidates]
    for a in candidates:
        row = by_id.get(a["id"])
        got = pa.evaluate([a], {a["ticker"]: (row.get("high"), row.get("low"), row.get("at"))} if row else {})
        if got:
            price = got[0]["price"]
            await db.execute("UPDATE price_alerts SET triggered_at = NOW(), triggered_price = $2, checked_at = $3 "
                             "WHERE id = $1 AND triggered_at IS NULL", a["id"], price, started)
            fired_ids.append(a["id"])
            # Mirror into notifications table idempotently so open-tab alerts still reach inbox & daily digest
            try:
                title = f"{a['ticker']} crossed {a['direction']} ${float(a['level']):,.2f}"
                body = f"Triggered at ${float(price):,.2f}." + (f" Note: {a['note']}" if a.get("note") else "")
                await db.execute(
                    "INSERT INTO notifications (owner, kind, ticker, title, body, url, dedupe_key) "
                    "VALUES ($1, 'price_alert', $2, $3, $4, $5, $6) ON CONFLICT (owner, dedupe_key) DO NOTHING",
                    canonical_owner, a["ticker"], title, body, f"/stock/{a['ticker']}", f"price_alert:{a['id']}",
                )
            except Exception as exc:
                swallowed("api_gateway.alerts.notify_mirror", exc, logger)
    quiet = [i for i in read_ids if i not in fired_ids]
    if quiet:
        await db.execute("UPDATE price_alerts SET checked_at = $2 WHERE id = ANY($1::bigint[])", quiet, started)


@router.post("")
async def create_alert(body: NewAlert, request: Request, db=Depends(get_db_optional),
                       user: Dict[str, Any] = Depends(require_role(Role.VIEWER))) -> Dict[str, Any]:
    """Create an alert: {ticker, direction: above|below, level, note?}. Up to 50 active per viewer. Returns the alert."""
    db = _need_db(db)
    try:
        v = pa.validate_new(clean_ticker(body.ticker), body.direction, body.level, body.note)
    except pa.AlertInvalid as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    owner = _owner(request)
    owners = _owner_variants(request)
    try:
        n = await db.query_one("SELECT count(*) AS n FROM price_alerts WHERE LOWER(owner) = ANY($1::text[]) AND triggered_at IS NULL", owners)
        if n and int(n["n"]) >= pa.MAX_ACTIVE_PER_OWNER:
            raise HTTPException(status_code=409, detail=f"You have {pa.MAX_ACTIVE_PER_OWNER} active alerts; remove one first.")
        row = await db.query_one(f"INSERT INTO price_alerts (owner, ticker, direction, level, note) VALUES ($1, $2, $3, $4, $5) "
                                 f"RETURNING {_COLUMNS}", owner, v["ticker"], v["direction"], v["level"], v["note"])
    except HTTPException:
        raise
    except Exception as exc:
        swallowed("api_gateway.alerts.create", exc, logger)
        raise HTTPException(status_code=503, detail="Alerts are temporarily unavailable.")
    return _shape(dict(row))


@router.get("")
async def list_alerts(request: Request, db=Depends(get_db_optional),
                      user: Dict[str, Any] = Depends(require_role(Role.VIEWER))) -> Dict[str, Any]:
    """The viewer's alerts, newest first (active and triggered, up to 200), after checking the active ones."""
    db = _need_db(db)
    owner = _owner(request)
    owners = _owner_variants(request)
    try:
        await _evaluate(db, owners, owner)
        rows = await db.query(f"SELECT {_COLUMNS} FROM price_alerts WHERE LOWER(owner) = ANY($1::text[]) ORDER BY created_at DESC LIMIT 200", owners) or []
    except Exception as exc:
        swallowed("api_gateway.alerts.list", exc, logger)
        raise HTTPException(status_code=503, detail="Alerts are temporarily unavailable.")
    return {"alerts": [_shape(dict(r)) for r in rows]}


@router.get("/triggered")
async def triggered_alerts(request: Request, db=Depends(get_db_optional),
                           user: Dict[str, Any] = Depends(require_role(Role.VIEWER))) -> Dict[str, Any]:
    """Alerts that have fired and not been acknowledged, after checking the active ones. Poll about once a minute; show each (and use
    the browser's Notification API on the page), then POST /api/v1/alerts/{id}/ack so it is not shown again."""
    db = _need_db(db)
    owner = _owner(request)
    owners = _owner_variants(request)
    try:
        await _evaluate(db, owners, owner)
        rows = await db.query(f"SELECT {_COLUMNS} FROM price_alerts WHERE LOWER(owner) = ANY($1::text[]) AND triggered_at IS NOT NULL AND seen_at IS NULL "
                              "ORDER BY triggered_at", owners) or []
    except Exception as exc:
        swallowed("api_gateway.alerts.triggered", exc, logger)
        raise HTTPException(status_code=503, detail="Alerts are temporarily unavailable.")
    return {"triggered": [_shape(dict(r)) for r in rows]}


@router.post("/{alert_id}/ack")
async def ack_alert(alert_id: int, request: Request, db=Depends(get_db_optional),
                    user: Dict[str, Any] = Depends(require_role(Role.VIEWER))) -> Dict[str, Any]:
    """Mark a fired alert as seen."""
    db = _need_db(db)
    row = await db.query_one("UPDATE price_alerts SET seen_at = NOW() WHERE id = $1 AND LOWER(owner) = ANY($2::text[]) AND triggered_at IS NOT NULL "
                             "RETURNING id", alert_id, _owner_variants(request))
    if not row:
        raise HTTPException(status_code=404, detail="No such fired alert.")
    return {"id": alert_id, "acknowledged": True}


@router.delete("/{alert_id}")
async def delete_alert(alert_id: int, request: Request, db=Depends(get_db_optional),
                       user: Dict[str, Any] = Depends(require_role(Role.VIEWER))) -> Dict[str, Any]:
    """Remove one of the viewer's alerts, fired or not."""
    db = _need_db(db)
    row = await db.query_one("DELETE FROM price_alerts WHERE id = $1 AND LOWER(owner) = ANY($2::text[]) RETURNING id", alert_id, _owner_variants(request))
    if not row:
        raise HTTPException(status_code=404, detail="No such alert.")
    return {"id": alert_id, "deleted": True}
