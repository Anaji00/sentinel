"""Lowers an alert on a stock's trades to WATCH when nothing it cites is strong (STOCK_ALERTS_NEED_STRONG). The alert is still stored under its
own name, so its grades, the paper trader and the alert-drift feature read what they read today."""
from __future__ import annotations

import json
import logging
from datetime import date, datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional

from shared.models import AlertTier, CorrelationCluster
from shared.utils import stock_trades as st, switches
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("correlation.stock_strength")

_EVENTS_SQL = """
    SELECT event_id::text AS event_id, type, occurred_at, tags, financial_data, source_details FROM events
    WHERE upper(primary_entity_id) = $1 AND type = ANY($2::text[]) AND occurred_at >= $3 ORDER BY occurred_at DESC LIMIT 3000
"""
_BARS_SQL = "SELECT day, close, volume FROM daily_bars WHERE ticker = $1 AND day < $2 ORDER BY day DESC LIMIT 21"


def _map(value: Any) -> Mapping[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    return value if isinstance(value, Mapping) else {}


def _num(value: Any) -> Optional[float]:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _when(value: Any) -> datetime:
    """The database client returns a timestamp as ISO text."""
    at = datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
    return at if at.tzinfo else at.replace(tzinfo=timezone.utc)


def item_of(row: Mapping[str, Any]) -> st.Item:
    """One stored event, or the trigger in the same shape."""
    fin, tags = _map(row.get("financial_data")), set(row.get("tags") or ())
    source = _map(_map(row.get("source_details")).get("source"))
    kind = str(row["type"])
    option = kind == st.OPTION
    bar, day = _num(fin.get("change_pct_bar")), _num(fin.get("change_pct_day"))
    return st.Item(
        event_id=str(row["event_id"]), kind=kind, at=_when(row["occurred_at"]), usd=_num(fin.get("premium_usd" if option else "notional_usd")) or 0.0,
        price=_num(fin.get("close_price")), size=_num(fin.get("volume")) or 0.0,
        contract=f"{fin.get('option_type')}|{fin.get('strike')}|{fin.get('expiry')}" if option else "",
        side_known=fin.get("option_type") in ("CALL", "PUT") and bool(tags & {"buyer_initiated", "seller_initiated"}),
        larger_order=bool(source.get("larger_order")), at_close=source.get("at_official_close"),
        move_pct=max((m for m in (bar, day) if m is not None), key=abs, default=None))


async def has_strong(db: Any, ticker: str, trigger: Any, cited: Iterable[str]) -> Optional[bool]:
    """Whether the trigger or an event the alert cites is strong; None when that cannot be told."""
    at = trigger.occurred_at or datetime.now(timezone.utc)
    rows = await db.query(_EVENTS_SQL, ticker, [st.BLOCK, st.OPTION, st.MOVE], at - st.STRONG_WINDOW) or []
    items: Dict[str, st.Item] = {i.event_id: i for i in map(item_of, rows)}
    kind = str(getattr(trigger.type, "value", trigger.type))
    if str(trigger.event_id) not in items and kind in (st.BLOCK, st.OPTION, st.MOVE) and trigger.financial_data is not None:
        items[str(trigger.event_id)] = item_of({        # the trigger may not be stored yet
            "event_id": trigger.event_id, "type": kind, "occurred_at": at, "tags": trigger.tags, "financial_data": trigger.financial_data.model_dump(),
            "source_details": {"source": getattr(trigger, "source_fields", None) or {}}})
    day = st.ny_day(at)
    bars: List[tuple] = []
    for b in await db.query(_BARS_SQL, ticker, day) or []:
        d = b["day"] if isinstance(b["day"], date) else date.fromisoformat(str(b["day"])[:10])
        bars.append((d, _num(b["close"]) or 0.0, _num(b["volume"]) or 0.0))
    return st.has_strong(items.values(), st.normal_of(bars, day), {str(trigger.event_id), *map(str, cited)})


async def lower_if_weak(cluster: CorrelationCluster, trigger: Any, db: Any) -> None:
    """Before the alert claims its stock and session, so a strong one later that day is not refused as its repeat. Unreadable or missing data leaves
    the level as it was, and is counted."""
    if not switches.set_on(switches.STOCK_ALERTS_NEED_STRONG) or cluster.alert_tier == AlertTier.WATCH:
        return
    ticker = str(cluster.primary_entity_id or "").upper()
    if not st.on_stock_trades(cluster.rule_id, cluster.rule_name, ticker):
        return
    try:
        strong = await has_strong(db, ticker, trigger, cluster.supporting_event_ids)
    except Exception as exc:
        swallowed("correlation.stock_strength", exc, logger, detail=ticker)
        return
    if strong is None:
        dropped("correlation.stock_strength_unknown", "no normal day or official close to measure against; the alert keeps its level", logger, detail=ticker)
    elif not strong:
        logger.info("No strong trade or move behind %s on %s: stored at WATCH.", cluster.rule_id, ticker)
        cluster.alert_tier = AlertTier.WATCH
