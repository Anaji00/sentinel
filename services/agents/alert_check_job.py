"""
services/agents/alert_check_job.py

Once a day, for the UTC day that has ended: a sample of its alerts against the stored events and daily prices they rest on
(shared/utils/alert_check.py). Writes alert_check_flags and alert_check_daily and nothing else: no alert, score, prompt, grade or trade reads them.

Small on purpose, because the host is short of memory: BATCH alerts at a time, and their events one day at a time, newest first, never a range of
days at once. An event older than EVENT_DAYS is counted as not read. Database and Redis only: no outside request and no model.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from shared.utils import alert_check as ac
from shared.utils.alert_citations import cited_ids, cites_alerts
from shared.utils.development_calls import as_time
from shared.utils.discovery import company_names
from shared.utils.entity_resolution import load_aliases
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("agent.alert_check")

FIRST_DELAY_SEC = 25 * 60
POLL_SEC = 3600
FROM_HOUR_UTC = 11                  # the day's closing prices are stored by then, and the US market is still shut
DAYS_BACK = 3                       # a day missed while the host was off is caught up, one a pass
ATTEMPTS = 3
SENT, WATCHED, PER_RULE = 200, 100, 3       # alerts of tier 2 and up; tier 1; and how many of one rule come first
BATCH = 50
EVENT_DAYS = 4                      # the day itself and the three before it
BAR_DAYS = 16                       # five sessions back, over a holiday week
PAUSE_SEC = 0.2

_DONE_SQL = "SELECT day FROM alert_check_daily WHERE day >= $1"
# Some of every rule first, so a rule that floods does not fill the sample; then the rest by chance, the same alerts if the day is read twice.
_PICK_SQL = """
    WITH day AS (
        SELECT correlation_id, alert_tier >= 2 AS sent, md5(correlation_id::text) AS lot,
               row_number() OVER (PARTITION BY rule_id, alert_tier >= 2 ORDER BY md5(correlation_id::text)) AS of_rule
        FROM correlations WHERE detected_at >= $1 AND detected_at < $2),
    ranked AS (SELECT *, row_number() OVER (PARTITION BY sent ORDER BY of_rule > $3::bigint, lot) AS place, count(*) OVER () AS total FROM day)
    SELECT correlation_id::text AS correlation_id, total FROM ranked WHERE place <= CASE WHEN sent THEN $4::bigint ELSE $5::bigint END
"""
_ALERT_SQL = """
    SELECT correlation_id::text AS correlation_id, rule_id, rule_name, alert_tier, detected_at, trigger_event_id::text AS trigger_event_id,
           supporting_event_ids::text[] AS supporting_event_ids, primary_entity_id, primary_entity_name, entity_ids, description, summary_headline,
           supporting_headlines, metrics_summary
    FROM correlations WHERE correlation_id = ANY($1::uuid[])
"""
_EVENT_SQL = """
    SELECT event_id::text AS event_id, type, source, occurred_at, primary_entity_id, primary_entity_type, primary_entity_name, headline,
           left(summary, 1000) AS summary, tags, financial_data, prediction_market_data, crypto_data, vessel_data,
           primary_entity_flags, region, COALESCE(latitude, ST_Y(coordinates::geometry)) AS latitude, COALESCE(longitude, ST_X(coordinates::geometry)) AS longitude
    FROM events WHERE event_id = ANY($1::uuid[]) AND occurred_at >= $2 AND occurred_at < $3
"""
_BAR_SQL = "SELECT ticker, day, low, high, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > $2::date AND day <= $3::date AND close > 0"
_CLEAR_SQL = "DELETE FROM alert_check_flags WHERE day = $1"
_FLAG_SQL = """
    INSERT INTO alert_check_flags (day, correlation_id, position, rule_name, alert_tier, detected_at, kind, code, says, source, event_id)
    VALUES ($1, $2::uuid, $3, $4, $5, $6, $7, $8, $9, $10, $11::uuid) ON CONFLICT (correlation_id, position) DO NOTHING
"""
_DAY_SQL = """
    INSERT INTO alert_check_daily (day, alerts_raised, alerts_read, alerts_settled, alerts_flagged, events_not_read, kinds, unread)
    VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb) ON CONFLICT (day) DO UPDATE SET alerts_raised = EXCLUDED.alerts_raised, alerts_read = EXCLUDED.alerts_read,
        alerts_settled = EXCLUDED.alerts_settled, alerts_flagged = EXCLUDED.alerts_flagged, events_not_read = EXCLUDED.events_not_read,
        kinds = EXCLUDED.kinds, unread = EXCLUDED.unread, checked_at = NOW()
"""


def day_due(done: Sequence[date], now: datetime) -> Optional[date]:
    """The newest finished day without a check, once its prices are in; None when there is none."""
    last = now.date() - timedelta(days=1 if now.hour >= FROM_HOUR_UTC else 2)
    return next((d for d in (last - timedelta(days=i) for i in range(DAYS_BACK)) if d not in set(done)), None)


class AlertCheckJob:
    def __init__(self, db: Any, redis_client: Any = None):
        self.db = db
        self.redis = redis_client
        self.failed: Dict[date, int] = {}

    async def run(self) -> None:
        await asyncio.sleep(FIRST_DELAY_SEC)
        while True:
            try:
                await self.step(datetime.now(timezone.utc))
            except Exception as e:
                swallowed("agents.alert_check.pass", e, logger)
            await asyncio.sleep(POLL_SEC)

    async def step(self, now: datetime) -> Optional[date]:
        """Checks the day that is due, if any. A day that fails is tried ATTEMPTS times and then left without a row."""
        done = [r["day"] for r in await self.db.query(_DONE_SQL, now.date() - timedelta(days=DAYS_BACK + 2)) or []]
        day = day_due([*done, *(d for d, n in self.failed.items() if n >= ATTEMPTS)], now)
        if day is None:
            return None
        try:
            told = await self.check(day)
        except Exception:
            self.failed[day] = self.failed.get(day, 0) + 1
            raise
        logger.info("Alert check %s: %s of %s alerts read, %s could be settled, %s flagged", day, told["alerts"], told["raised"], told["settled"],
                    told["flagged"])
        if told["reworded"]:
            logger.warning("Alert check %s: %s alerts hold lines whose wording the check no longer reads: %s", day, told["reworded"],
                           "; ".join(f"{u['kind']}, such as {u['example']}" for u in told["unread"] if u["reworded"]))
        return day

    async def check(self, day: date) -> Dict[str, Any]:
        start = datetime.combine(day, time(), timezone.utc)
        picked = await self.db.query(_PICK_SQL, start, start + timedelta(days=1), PER_RULE, SENT, WATCHED) or []
        ids = [r["correlation_id"] for r in picked]
        aliases = await load_aliases(getattr(self.redis, "raw", self.redis)) if ids else {}
        results: List[ac.Result] = []
        rows: List[Tuple[Any, ...]] = []
        for i in range(0, len(ids), BATCH):
            alerts = await self.db.query(_ALERT_SQL, ids[i:i + BATCH]) or []
            events = await self._events({e for a in alerts if not cites_alerts(a) for e in cited_ids(a)}, start)
            wanted = sorted({t for a in alerts for t in ac.tickers_of(a, events)})
            bars = await self._bars(wanted, day)
            found = await asyncio.to_thread(self._compare, alerts, events, bars, aliases, wanted)
            results += found
            for a, r in zip(alerts, found):
                rows += [(day, a["correlation_id"], n, a["rule_name"] or a["rule_id"], a["alert_tier"], as_time(a["detected_at"]), f.kind, f.code, f.says,
                          f.source, f.event_id) for n, f in enumerate(r.flags)]
            await asyncio.sleep(PAUSE_SEC)
        told = {**ac.summary(results), "raised": int(picked[0]["total"]) if picked else 0}
        # One transaction: the day's row marks it as checked, so it is never there without its flags.
        await self.db.execute_together([(_CLEAR_SQL, [(day,)]), (_FLAG_SQL, rows), (_DAY_SQL, [(
            day, told["raised"], told["alerts"], told["settled"], told["flagged"], told["events_not_read"], told["kinds"], told["unread"])])])
        return told

    @staticmethod
    def _compare(alerts: Sequence[Dict[str, Any]], events: Dict[str, Dict[str, Any]], bars: Dict[str, Dict[date, ac.Bar]], aliases: Dict[str, str],
                 wanted: Sequence[str]) -> List[ac.Result]:
        names = company_names(aliases, wanted)
        out = []
        for a in alerts:
            try:
                out.append(ac.check(a, events, bars, names))
            except Exception as e:                      # one alert of a shape not foreseen leaves itself out, not the day; it counts as unsettled
                dropped("agents.alert_check.alert", f"{type(e).__name__}: {e}", logger, detail=str(a.get("correlation_id")))
                out.append(ac.Result())
        return out

    async def _events(self, ids: Set[str], start: datetime) -> Dict[str, Dict[str, Any]]:
        """The cited events by id, asked for one day at a time and only for what is still missing."""
        out: Dict[str, Dict[str, Any]] = {}
        for back in range(EVENT_DAYS):
            left = sorted(ids - set(out))
            if not left:
                break
            since = start - timedelta(days=back)
            # An event can be dated a little after its alert, so the newest slice runs past midnight.
            until = since + timedelta(days=1, hours=6 if back == 0 else 0)
            out.update({r["event_id"]: r for r in await self.db.query(_EVENT_SQL, left, since, until) or []})
        return out

    async def _bars(self, tickers: Sequence[str], day: date) -> Dict[str, Dict[date, ac.Bar]]:
        out: Dict[str, Dict[date, ac.Bar]] = {}
        for r in await self.db.query(_BAR_SQL, sorted({*tickers, "SPY"}), day - timedelta(days=BAR_DAYS), day) or []:
            close = float(r["close"])
            out.setdefault(r["ticker"], {})[r["day"]] = (float(r["low"] or close), float(r["high"] or close), close)
        return out


__all__ = ["AlertCheckJob", "day_due"]
