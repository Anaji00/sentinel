"""
services/alert_manager/notifications_job.py

Fills each person's inbox with what changed on the stocks they follow, and
sends the optional daily email. The decisions are in shared/utils/notifications.py;
this is the I/O around them. No model is called.

Every few minutes: compare the validated calls, the higher-confidence verdicts
and the latest 13F flows with the last run's, read new filings, and address what
changed to each follower.

The first run for each source only records where things stand, and an empty
source is left alone (a restart empties them while they rebuild). So neither a
fresh start nor a restart can tell anyone that everything changed. Rows are
unique per person and event, so a repeated run tells nobody twice, and one
person's failure is counted without stopping the next person's.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional

from shared.utils import mailer
from shared.utils import notifications as nt
from shared.utils import price_alerts as pa
from shared.utils.ownership import CHANGES_KEY
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.signal_store import RECOMMENDATIONS_KEY, SIGNAL_MATRIX_INDEX_KEY

logger = logging.getLogger("alert-manager.notifications")

INTERVAL_SEC = 300
STATE_KEY = "sentinel:notifications:state"
DIGEST_HOUR_UTC = 13  # about 9 am US Eastern, before the open
# Filings are read again this far back: a row's created_at is its transaction's start, so a slow insert can commit after a
# run has moved past it. The ids seen last run keep the overlap from being addressed twice (16 Dec 2026).
FILINGS_OVERLAP = timedelta(minutes=10)
# A person whose delivery failed gets the run's notices again next run, this many times, then they are parked.
DELIVERY_ATTEMPTS = 3

_FOLLOWERS_SQL = "SELECT owner, prefs FROM user_preferences"
_FILINGS_SQL = """
    SELECT event_id, type, primary_entity_id, summary, created_at FROM events
    WHERE type = ANY($1::text[]) AND primary_entity_id = ANY($2::text[])
      AND occurred_at > $3::timestamptz - INTERVAL '7 days' AND created_at > $3::timestamptz
    ORDER BY created_at
"""
_TODAY_SQL = "SELECT count(*) AS n FROM notifications WHERE owner = $1 AND created_at::date = CURRENT_DATE"
_INSERT_SQL = """
    INSERT INTO notifications (owner, kind, ticker, title, body, url, dedupe_key)
    VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (owner, dedupe_key) DO NOTHING RETURNING id
"""
_UNSENT_SQL = """
    SELECT id, kind, ticker, title, body, url FROM notifications
    WHERE owner = $1 AND emailed_at IS NULL AND read_at IS NULL AND created_at > NOW() - INTERVAL '2 days'
    ORDER BY created_at
"""
_MARK_SENT_SQL = "UPDATE notifications SET emailed_at = NOW() WHERE owner = $1 AND id = ANY($2::bigint[])"
_ACTIVE_PRICE_ALERTS_SQL = """
    SELECT id, owner, ticker, direction, level, note, created_at, checked_at
    FROM price_alerts
    WHERE triggered_at IS NULL
"""
_PRICE_EXTREMES_SQL = """
    SELECT a.id, max(b.high) AS high, min(b.low) AS low, max(b.time) AS at
    FROM UNNEST($1::bigint[], $2::text[], $3::timestamptz[]) AS a(id, ticker, since)
    LEFT JOIN tradfi_bars b ON b.ticker = a.ticker AND b.time > a.since
    GROUP BY a.id
"""
_TRIGGER_PRICE_ALERT_SQL = """
    UPDATE price_alerts
    SET triggered_at = $2, triggered_price = $3, checked_at = $4
    WHERE id = $1 AND triggered_at IS NULL
    RETURNING id
"""
_TOUCH_PRICE_ALERTS_SQL = """
    UPDATE price_alerts
    SET checked_at = $2
    WHERE id = ANY($1::bigint[]) AND triggered_at IS NULL
"""


async def _json(raw: Any, key: str) -> Any:
    blob = await raw.get(key)
    return json.loads(blob) if blob else None


async def _latest_flows(raw: Any) -> Dict[str, Dict[str, Any]]:
    """Institutional flows in the most recent quarter with any 13F changes."""
    periods: List[str] = []
    async for key in raw.scan_iter(CHANGES_KEY.format(period="*"), count=100):
        k = key.decode() if isinstance(key, bytes) else key
        periods.append(k.rsplit(":", 1)[1])
    if not periods:
        return {}
    period = max(periods)
    blob = await raw.hgetall(CHANGES_KEY.format(period=period)) or {}
    per_filer = {(f.decode() if isinstance(f, bytes) else f): json.loads(v) for f, v in blob.items()}
    return nt.holder_flows(per_filer, period)


def _followers(rows: List[Mapping[str, Any]]) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        prefs = r["prefs"]
        prefs = json.loads(prefs) if isinstance(prefs, str) else dict(prefs or {})
        out[r["owner"]] = {
            "tickers": prefs.get("tickers") or [],
            "notify": prefs.get("notify") or {},
            "town": prefs.get("town"),
        }
    return out


_EARNINGS_48H_SQL = """
    SELECT DISTINCT ON (ticker, report_date) ticker, report_date, hour
    FROM earnings_estimates
    WHERE ticker = ANY($1::text[])
      AND report_date BETWEEN $2::date AND ($2::date + INTERVAL '2 days')::date
    ORDER BY ticker, report_date, snap_day DESC
"""


def _congress_sql() -> str:
    from shared.utils.house_ptr import live_rows_sql

    return f"""
        SELECT doc_id AS id, ticker, member, side AS tx_type, amount_range, filed_date
        FROM congress_trades
        WHERE ticker = ANY($1::text[])
          AND {live_rows_sql()}
          AND filed_date >= ($2::date - INTERVAL '2 days')::date
        ORDER BY filed_date DESC
        LIMIT 100
    """


_FDA_SQL = """
    SELECT nct_id, ticker, title, phase, primary_completion_date
    FROM clinical_trial_catalysts
    WHERE ticker = ANY($1::text[])
      AND primary_completion_date BETWEEN $2::date AND ($2::date + INTERVAL '14 days')::date
      AND (phase ILIKE '%3%' OR phase ILIKE '%pivotal%')
    ORDER BY primary_completion_date ASC
    LIMIT 100
"""
_MARITIME_SQL = """
    SELECT incident_id AS id, place, kind, vessel_type, lat, lon, report, occurred_at
    FROM ship_incidents
    WHERE occurred_at > $1::timestamptz - INTERVAL '24 hours'
    ORDER BY occurred_at DESC
    LIMIT 40
"""
_LOCAL_HAZARD_SQL = """
    SELECT (slug || ':' || code) AS id, UPPER(state) AS state, title, severity, detail AS details
    FROM civic_findings
    WHERE first_seen >= $1::timestamptz - INTERVAL '2 days'
      AND UPPER(state) = ANY($2::text[])
    ORDER BY first_seen DESC
    LIMIT 60
"""


async def collect_opt_in_rules(
    db: Any,
    followers: Mapping[str, Mapping[str, Any]],
    tickers: List[str],
    now: datetime,
) -> List[nt.Notice]:
    """Collect opt-in non-price alert notices only for kinds at least one follower enabled."""
    opted: set[str] = set()
    states: set[str] = set()
    for who in followers.values():
        kinds = nt.wanted_kinds(who.get("notify"))
        opted |= kinds & set(nt.EXTRA_KINDS)
        if "local" in kinds and isinstance(who.get("town"), Mapping):
            st = str(who["town"].get("state") or "").strip().upper()
            if len(st) == 2:
                states.add(st)
    if not opted:
        return []

    today = now.date()
    notices: List[nt.Notice] = []
    if "earnings" in opted and tickers:
        try:
            notices += nt.earnings_48h_notices(await db.query(_EARNINGS_48H_SQL, tickers, today) or [], today)
        except Exception as e:
            swallowed("alert_manager.notifications.earnings_48h", e, logger)
    if "congress" in opted and tickers:
        try:
            notices += nt.congress_trade_notices(await db.query(_congress_sql(), tickers, today) or [])
        except Exception as e:
            swallowed("alert_manager.notifications.congress", e, logger)
    if "fda" in opted and tickers:
        try:
            notices += nt.fda_catalyst_notices(await db.query(_FDA_SQL, tickers, today) or [], today)
        except Exception as e:
            swallowed("alert_manager.notifications.fda", e, logger)
    if "maritime" in opted:
        try:
            notices += nt.dark_ship_notices(await db.query(_MARITIME_SQL, now) or [])
        except Exception as e:
            swallowed("alert_manager.notifications.maritime", e, logger)
    if "local" in opted and states:
        try:
            notices += nt.local_town_notices(await db.query(_LOCAL_HAZARD_SQL, now, sorted(states)) or [])
        except Exception as e:
            swallowed("alert_manager.notifications.local", e, logger)
    return notices


async def collect(raw: Any, db: Any, state: Dict[str, Any], tickers: List[str], now: datetime) -> List[nt.Notice]:
    """Everything new since the last run, updating `state` as it goes."""
    day = now.date().isoformat()
    notices: List[nt.Notice] = []

    calls = nt.call_snapshot(await _json(raw, RECOMMENDATIONS_KEY))
    if calls:
        if "calls" in state:
            notices += nt.call_notices(state["calls"], calls, day)
        state["calls"] = calls

    index = await _json(raw, SIGNAL_MATRIX_INDEX_KEY)
    verdicts = nt.verdict_snapshot((index or {}).get("board"))
    if verdicts:
        if "verdicts" in state:
            notices += nt.verdict_notices(state["verdicts"], verdicts, day)
        state["verdicts"] = verdicts

    flows = await _latest_flows(raw)
    if flows:
        if "flows" in state:
            notices += nt.holder_notices(state["flows"], flows)
        # Kept for the two newest quarters seen, so an old flow cannot come back as new and the state stays small.
        merged = {**state.get("flows", {}), **{k: v["flow"] for k, v in flows.items()}}
        keep = set(sorted({k.split(":", 1)[0] for k in merged})[-2:])
        state["flows"] = {k: v for k, v in merged.items() if k.split(":", 1)[0] in keep}

    since = state.get("filings_since")
    if since and tickers:
        rows = await db.query(_FILINGS_SQL, list(nt.FILING_TYPES), tickers,
                              datetime.fromisoformat(since) - FILINGS_OVERLAP)
        seen = set(state.get("filings_seen") or [])
        notices += [n for n in (nt.event_notice(r) for r in rows or [] if str(r.get("event_id")) not in seen) if n]
        state["filings_seen"] = sorted({str(r.get("event_id")) for r in rows or [] if r.get("event_id")})
    state["filings_since"] = now.isoformat()
    return notices


async def deliver(
    db: Any,
    followers: Mapping[str, Mapping[str, Any]],
    notices: List[nt.Notice],
    day: str,
    retry: Optional[Mapping[str, List[nt.Notice]]] = None,
    failed: Optional[Dict[str, List[nt.Notice]]] = None,
) -> int:
    """Commits each person's rows. Returns how many were written. `retry` holds an owner's notices from a run whose
    delivery failed; an owner that fails now is put in `failed` with what they were owed, for the next run."""
    written = 0
    for owner, who in followers.items():
        owed = list(notices)
        keys = {n.dedupe_key for n in owed}
        owed += [n for n in (retry or {}).get(owner, []) if n.dedupe_key not in keys]
        try:
            today = await db.query_one(_TODAY_SQL, owner)
            mine = nt.address(
                owed,
                who["tickers"],
                who["notify"],
                int((today or {}).get("n") or 0),
                day,
                town=who.get("town"),
            )
            for n in mine:
                # A row only comes back if it was new: a repeat is not "written".
                if await db.query_one(_INSERT_SQL, owner, n.kind, n.ticker or None, n.title, n.body, n.url, n.dedupe_key):
                    written += 1
        except Exception as e:
            swallowed("alert_manager.notifications.deliver", e, logger)
            if failed is not None:
                follows = {str(t).upper() for t in who["tickers"]}
                wanted = nt.wanted_kinds(who["notify"])
                town_state = str((who.get("town") or {}).get("state") or "").strip().upper()
                failed[owner] = [
                    n
                    for n in owed
                    if n.kind in wanted
                    and (
                        n.kind == "maritime"
                        or (n.kind == "local" and town_state and n.ticker == town_state)
                        or (n.kind not in ("maritime", "local") and n.ticker in follows)
                    )
                ]
    return written


async def send_digests(db: Any, followers: Mapping[str, Mapping[str, Any]]) -> int:
    """One email per person who asked for it. A failed send stays unsent, for
    tomorrow's attempt, and the caller runs this once a day."""
    site = (os.getenv("PUBLIC_BASE_URL") or "").rstrip("/")
    sent = 0
    for owner, who in followers.items():
        # An API-key or development identity is not an address.
        if not who["notify"].get("email_digest") or "@" not in owner:
            continue
        try:
            rows = await db.query(_UNSENT_SQL, owner)
            if not rows:
                continue
            subject, body = nt.digest(rows, site)
            html_body = nt.digest_html(rows, site)
            if await mailer.send_email(owner, subject, body, body_html=html_body):
                await db.execute(_MARK_SENT_SQL, owner, [r["id"] for r in rows])
                sent += 1
        except Exception as e:
            swallowed("alert_manager.notifications.digest", e, logger)
    return sent


def _normalize_owner(raw_owner: Any) -> str:
    s = str(raw_owner or "").strip()
    if s.lower().startswith("session:"):
        s = s.split(":", 1)[1].strip()
    return s.lower() if "@" in s or s.lower() != s else s


async def evaluate_price_alerts(db: Any, now: datetime) -> int:
    """Evaluate active price alerts server-side so closed-tab crossings land in notifications and email digests."""
    active = await db.query(_ACTIVE_PRICE_ALERTS_SQL) or []
    if not active:
        return 0
    candidates: List[Dict[str, Any]] = []
    ids: List[int] = []
    tickers: List[str] = []
    sinces: List[datetime] = []
    for raw_alert in active:
        a = dict(raw_alert)
        checked = pa.as_dt(a.get("checked_at")) or pa.as_dt(a.get("created_at"))
        created = pa.as_dt(a.get("created_at"))
        if checked is None or created is None:
            swallowed(
                "alert_manager.notifications.price_alert_timestamps",
                ValueError(f"price_alert {a.get('id')} has no usable timestamps"),
                logger,
            )
            continue
        candidates.append(a)
        ids.append(int(a["id"]))
        tickers.append(str(a["ticker"]))
        sinces.append(max(checked - timedelta(minutes=20), created - timedelta(minutes=1)))
    if not candidates:
        return 0
    rows = await db.query(_PRICE_EXTREMES_SQL, ids, tickers, sinces) or []
    by_id: Dict[Any, Dict[str, Any]] = {dict(r)["id"]: dict(r) for r in rows}
    fired_ids: List[int] = []
    written = 0
    for a in candidates:
        row = by_id.get(a["id"])
        got = pa.evaluate([a], {a["ticker"]: (row.get("high"), row.get("low"), row.get("at"))} if row else {})
        if not got:
            continue
        price = float(got[0]["price"])
        updated = await db.query_one(_TRIGGER_PRICE_ALERT_SQL, a["id"], now, price, now)
        fired_ids.append(int(a["id"]))
        if not updated:
            continue
        owner = _normalize_owner(a.get("owner"))
        if not owner or owner == "anonymous":
            continue
        ticker = str(a["ticker"]).upper()
        verb = "rose above" if a["direction"] == "above" else "fell below"
        level = float(a["level"])
        title = f"{ticker} {verb} ${level:.2f}"
        note = str(a.get("note") or "").strip()
        body = f"Reached ${price:.2f}." + (f" Note: {note}" if note else "")
        url = f"/stock/{ticker}"
        if await db.query_one(_INSERT_SQL, owner, "price_alert", ticker, title, body, url, f"price_alert:{a['id']}"):
            written += 1
    quiet = [i for i in ids if i not in set(fired_ids)]
    if quiet:
        await db.execute(_TOUCH_PRICE_ALERTS_SQL, quiet, now)
    return written


async def run_once(raw: Any, db: Any, now: Optional[datetime] = None) -> int:
    now = now or datetime.now(timezone.utc)
    state: Dict[str, Any] = await _json(raw, STATE_KEY) or {}
    followers = _followers(await db.query(_FOLLOWERS_SQL) or [])
    tickers = sorted({str(t).upper() for f in followers.values() for t in f["tickers"]})
    notices = await collect(raw, db, state, tickers, now)
    notices += await collect_opt_in_rules(db, followers, tickers, now)
    pending: Dict[str, Any] = state.get("pending") or {}
    retry = {o: [nt.Notice(**d) for d in p.get("notices", [])] for o, p in pending.items()}
    failed: Dict[str, List[nt.Notice]] = {}
    written = await deliver(db, followers, notices, now.date().isoformat(), retry, failed)
    try:
        written += await evaluate_price_alerts(db, now)
    except Exception as e:
        swallowed("alert_manager.notifications.price_alerts", e, logger)
    state["pending"] = {}
    for owner, owed in failed.items():
        attempts = int((pending.get(owner) or {}).get("attempts") or 0) + 1
        if not owed:
            continue
        if attempts >= DELIVERY_ATTEMPTS:
            dropped("alert_manager.notifications.parked", f"delivery failed {attempts} times", logger, detail=owner[:80])
            continue
        state["pending"][owner] = {"attempts": attempts, "notices": [asdict(n) for n in owed]}
    day = now.date().isoformat()
    if now.hour >= DIGEST_HOUR_UTC and state.get("digest_day") != day:
        state["digest_day"] = day
        await send_digests(db, followers)
    # Saved after delivery: a crash before this repeats the run, and the unique
    # key keeps that from telling anyone twice.
    await raw.set(STATE_KEY, json.dumps(state))
    if written:
        logger.info("Notifications: %d written from %d change(s)", written, len(notices))
    return written


async def run_forever(redis_client: Any, db: Any) -> None:
    raw = getattr(redis_client, "raw", redis_client)
    while True:
        try:
            await run_once(raw, db)
        except Exception as e:
            swallowed("alert_manager.notifications.run", e, logger)
        await asyncio.sleep(INTERVAL_SEC)
