"""Runs the patterns in shared/patterns and follows up what they, and every stock alert, found. No model calls.

Built 5 December 2026 (owner: "build all"). Kept apart from correlation, which has run close to its memory limit. Each pass:
  1. enrols new stock alerts for a look after 1 and 5 sessions;
  2. judges whatever has come due, from stored daily closes;
  3. runs the patterns that are due, stores each new finding at WATCH (persist first; nothing below an alert is sent on the topic);
  4. once per stored session, sends one digest of what was found and what held, and refreshes the "what usually followed" lines alerts carry.
One failing step or pattern is counted and the rest still run. A failing pattern gets the next passes, three tries in all, then waits its usual
interval. A check that cannot be judged is parked after three sessions' tries; one whose pattern's rows cannot be read spends none.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
import time
import uuid
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from shared.db import get_redis, get_timescale
from shared.kafka import SentinelProducer, Topics
from shared.models.events import AlertTier, CorrelationCluster
from shared.patterns import Check, Finding, Inputs, Pattern, discover
from shared.patterns.base import MAX_CHECKS, spec_of
from shared.utils import code_version
from shared.utils import pattern_followup as pf
from shared.utils import switches
from shared.utils import themes as th
from shared.utils.asset_universe import load_asset_meta
from shared.utils.heartbeat import start_heartbeat_task
from shared.utils.producer_grades import rule_family
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.tasks import safe_create_task
from services.correlation.event_store import EventStore
from services.correlation.theme_watch import load_history

logger = logging.getLogger("pattern.runner")
CODE = code_version.of_file(__file__)          # stamped on every alert built here
NY = ZoneInfo("America/New_York")

INTERVAL_SEC = 900
ENROL_DAYS, ENROL_MAX, JUDGE_MAX = 30, 5000, 6000
PARK_AFTER = 3
NAMED_MAX = 1000                 # extra stocks a pattern's rows may add to the price read in one go
LATE_SESSIONS = 2                # sessions past due before a missing price counts as a try
USUAL_DAYS = 180
SEEN_KEY = "sentinel:patterns:seen:{id}:{subject}:{session}"
SEEN_DAYS, SEEN_ABOUT_DAYS = 40, 130                   # the second outlasts the longest window a pattern with `about` reads (120 days)
CAP_KEY = "sentinel:patterns:count:{id}:{day}"
DIGEST_KEY = "sentinel:patterns:digest:{session}"
_TICKER = re.compile(r"^[A-Z]{1,5}([.][A-Z])?$")
CheckRow = Tuple[str, int, str, str, str, date, int, Dict[str, Any]]

_ENROL_SQL = """
    SELECT c.correlation_id::text AS id, c.rule_name, c.primary_entity_id AS t, c.detected_at AS at FROM correlations c
    WHERE c.detected_at > $1 AND c.alert_tier >= 2 AND c.primary_entity_id ~ '^[A-Z]{1,5}([.][A-Z])?$'
      AND c.rule_id NOT LIKE 'THEME\\_%' AND c.rule_id NOT LIKE 'PATTERN\\_%'
      AND NOT EXISTS (SELECT 1 FROM pattern_followups f WHERE f.correlation_id = c.correlation_id)
    ORDER BY c.detected_at LIMIT $2
"""
_INSERT_SQL = """
    INSERT INTO pattern_followups (correlation_id, check_no, pattern_id, family, subject, from_day, sessions, spec)
    SELECT * FROM unnest($1::uuid[], $2::int[], $3::text[], $4::text[], $5::text[], $6::date[], $7::int[], $8::jsonb[])
    ON CONFLICT DO NOTHING
"""
_DUE_SQL = """
    SELECT correlation_id::text AS id, check_no, pattern_id, family, subject, from_day, sessions, spec::text AS spec, attempts FROM pattern_followups
    WHERE checked_at IS NULL AND NOT parked AND from_day <= $1::date - sessions AND (attempted_on IS NULL OR attempted_on < $2::date)
    ORDER BY from_day LIMIT $3
"""
_DONE_SQL = "UPDATE pattern_followups SET checked_at = NOW(), held = $3, result = $4::jsonb WHERE correlation_id = $1::uuid AND check_no = $2"
_TRIED_SQL = """
    UPDATE pattern_followups SET attempts = attempts + 1, attempted_on = $3::date, parked = attempts + 1 >= $4
    WHERE correlation_id = $1::uuid AND check_no = $2
"""
_HISTORY_SQL = """
    SELECT family, sessions, subject, from_day, held FROM pattern_followups
    WHERE pattern_id = 'held' AND checked_at IS NOT NULL AND held IS NOT NULL AND from_day >= $1::date
"""
_FOUND_SQL = """
    SELECT rule_name, summary_headline FROM correlations WHERE detected_at > $1 AND rule_id LIKE 'PATTERN\\_%' AND rule_id <> 'PATTERN_DIGEST'
    ORDER BY detected_at DESC LIMIT 200
"""
_JUDGED_SQL = """
    SELECT family, sessions, count(*) AS n, count(*) FILTER (WHERE held) AS held FROM pattern_followups
    WHERE checked_at > $1 AND held IS NOT NULL GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 10
"""


def _day(x: Any) -> date:
    if isinstance(x, datetime):
        return x.astimezone(NY).date()
    return x if isinstance(x, date) else date.fromisoformat(str(x)[:10])


def _alert_day(x: Any) -> date:
    at = x if isinstance(x, datetime) else datetime.fromisoformat(str(x).replace("Z", "+00:00"))
    return (at if at.tzinfo else at.replace(tzinfo=timezone.utc)).astimezone(NY).date()


def _json_ready(value: Any) -> Any:
    """For a jsonb parameter: the pool's codec does the encoding, so hand it an object (never a JSON string), with dates already text."""
    return json.loads(json.dumps(value, default=str))


def cluster_for(p: Pattern, f: Finding) -> CorrelationCluster:
    cause = list(f.cause) or ["No cause found in what is stored."]
    checks = [f"Will check after {c.sessions} session{'s' if c.sessions != 1 else ''}: {c.what}" for c in list(f.checks)[:MAX_CHECKS]]
    stocks = [s for s in f.stocks if s]
    return CorrelationCluster(
        code_version=CODE,
        rule_id=f"PATTERN_{p.id.upper()}", rule_name=f"Pattern: {p.title}", alert_tier=AlertTier.WATCH, primary_domain="tradfi",
        confidence_score=0.0, summary_headline=f.headline[:240], trigger_event_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"{p.id}:{f.subject}:{f.session}")),
        supporting_event_ids=list(f.evidence_ids)[:50], entity_ids=stocks or [f.subject], entity_names=stocks or [f.subject],
        primary_entity_id=stocks[0] if stocks else f.subject, description="\n".join([*cause, *checks]),
        tags=["pattern", p.id, p.claim], metrics_summary={**dict(f.numbers), "pattern": p.id, "version": p.version, "session": f.session.isoformat()},
    )


class Runner:
    def __init__(self, db: Any, redis: Any, store: Any, producer: Any):
        self.db, self.store, self.producer = db, store, producer
        self.raw = getattr(redis, "raw", redis)
        self.patterns, wrong = discover()
        for w in wrong:
            dropped("pattern.runner.unloadable", f"{w}", logger)
        self.ran: Dict[str, datetime] = {}
        self.failed: Dict[str, int] = {}          # failed runs in a row, by pattern
        self._kinds: Tuple[Optional[date], Dict[str, str]] = (None, {})
        self._closes: Tuple[Optional[date], Dict[str, Dict[date, float]]] = (None, {})
        self._asked: set = set()          # every name the last read asked for, priced or not: some alert subjects have no bars at all
        self._universe: List[str] = []    # the liquid names of the last read; a family's record is compared with these on the same days
        self._ordinary: Dict[Tuple[date, int], Optional[float]] = {}
        self._unfiled: List[Tuple[List[CheckRow], int]] = []          # checks of stored findings that could not be written yet
        self._unsent: Optional[Tuple[CorrelationCluster, int]] = None # a stored digest that could not be sent yet

    async def closes(self, now: datetime) -> th.Closes:
        """Stored daily closes for the liquid universe and every stock a check is waiting on; read once a day, extended when new names wait."""
        waiting = await self.db.query("SELECT DISTINCT subject FROM pattern_followups WHERE checked_at IS NULL AND NOT parked") or []
        names = {r["subject"] for r in waiting if _TICKER.match(str(r["subject"]))}
        today = now.astimezone(NY).date()
        if self._closes[0] != today or not names <= self._asked:
            universe = await self.db.query(
                "SELECT ticker FROM daily_bars WHERE day = (SELECT max(day) FROM daily_bars WHERE ticker = 'SPY') AND close * volume > $1 "
                "ORDER BY close * volume DESC LIMIT $2", 5e7, 1500) or []
            wanted = names | {r["ticker"] for r in universe}
            self._closes = (today, await load_history(self.db, sorted(wanted)))
            self._asked = wanted
            self._universe = [r["ticker"] for r in universe]
            self._ordinary = {}
        return self._closes[1]

    async def _insert(self, rows: Sequence[CheckRow]) -> None:
        if rows:
            await self.db.execute(_INSERT_SQL, *[list(column) for column in zip(*rows)])

    async def enrol(self, now: datetime) -> int:
        found = await self.db.query(_ENROL_SQL, now - timedelta(days=ENROL_DAYS), ENROL_MAX) or []
        await self._insert([(r["id"], i, pf.HELD_ID, rule_family(r["rule_name"]), r["t"], _alert_day(r["at"]), h, {})
                            for r in found for i, h in enumerate(pf.HORIZONS)])
        return len(found)

    async def _with_named(self, closes: th.Closes, rows: Mapping[str, Sequence[Mapping[str, Any]]]) -> th.Closes:
        """Adds closes for stocks a pattern's rows name (as `t` or `ticker`) beyond the liquid universe, each asked for once a day."""
        named = Counter(str(r.get("t") or r.get("ticker") or "") for group in rows.values() for r in group)
        # most-named first: under the cap, an alphabetical order priced the same early letters and never reached the rest that day
        more = sorted((n for n in set(named) - self._asked if _TICKER.match(n)), key=lambda n: (-named[n], n))
        if not more:
            return closes
        if len(more) > NAMED_MAX:
            dropped("pattern.runner.named_cap", f"{len(more) - NAMED_MAX} named stocks left unpriced this pass", logger)
            more = more[:NAMED_MAX]
        added = await load_history(self.db, more)
        self._asked.update(more)
        for ticker, series in added.items():
            self._closes[1].setdefault(ticker, series)
        return {**added, **closes}

    async def kinds(self, now: datetime) -> Dict[str, str]:
        """ticker -> stock, fund or other, from the cached asset list; read once a day. Empty when there is no list to read."""
        today = now.astimezone(NY).date()
        if self._kinds[0] != today:
            meta = await load_asset_meta(self.raw)
            if not meta:
                dropped("pattern.runner.no_asset_list", "no asset list; patterns were told no stock's kind", logger)
                return {}
            self._kinds = (today, {symbol: str(row[0]) for symbol, row in meta.items()})
        return self._kinds[1]

    async def _inputs(self, p: Pattern, now: datetime, closes: th.Closes) -> Inputs:
        rows = {q.name: [dict(r) for r in await self.db.query(q.sql, now - timedelta(days=q.days)) or []] for q in p.queries}
        if p.needs_closes:
            closes = await self._with_named(closes, rows)
        return Inputs(now=now, closes=closes if p.needs_closes else {}, rows=rows, kinds=await self.kinds(now) if p.needs_kinds else {})

    async def judge(self, now: datetime, closes: th.Closes) -> Dict[str, int]:
        out = {"judged": 0, "waiting": 0}
        days = th.sessions_of(closes)
        if not days:
            dropped("pattern.runner.no_benchmark", "no S&P 500 closes; nothing judged", logger)
            return out
        latest = days[-1]                 # a try is spent per stored session, never per calendar day: a weekend brings no new price
        by_id = {p.id: p for p in self.patterns}
        shared: Dict[str, Optional[Inputs]] = {}          # None: this pattern's rows could not be read this pass
        for r in await self.db.query(_DUE_SQL, latest, latest, JUDGE_MAX) or []:
            start = pf.start_index(days, _day(r["from_day"]))
            if start is None or start + int(r["sessions"]) >= len(days):
                continue                                         # not due yet by sessions: no try is spent
            try:
                if r["pattern_id"] == pf.HELD_ID:
                    got = pf.size_after(r["subject"], _day(r["from_day"]), int(r["sessions"]), closes)
                    verdict = None if got is None else (got["larger"], got)
                else:
                    p = by_id.get(r["pattern_id"])
                    verdict = None
                    if p is not None and p.judge is not None:
                        if p.id not in shared:
                            try:
                                shared[p.id] = await self._inputs(p, now, closes)
                            except Exception as e:                       # not the row's fault: read once a pass, spend no row's try
                                swallowed("pattern.runner.judge_inputs", e, logger, detail=p.id)
                                shared[p.id] = None
                        inputs = shared[p.id]
                        if inputs is None:
                            out["waiting"] += 1
                            continue
                        spec = pf.stored_spec(r["spec"])
                        check = Check(int(r["sessions"]), str(spec.get("what", "")), spec.get("check") or {})
                        finding = Finding(subject=r["subject"], session=_day(r["from_day"]), headline=str(spec.get("headline", "")),
                                          numbers=spec.get("numbers") or {}, stocks=spec.get("stocks") or [])
                        got_v = await asyncio.to_thread(p.judge, check, finding, inputs)
                        verdict = None if got_v is None else (got_v.held, {"text": got_v.result})
                if verdict is None:
                    if start + int(r["sessions"]) + LATE_SESSIONS < len(days):
                        await self.db.execute(_TRIED_SQL, r["id"], r["check_no"], latest, PARK_AFTER)
                    out["waiting"] += 1
                    continue
                await self.db.execute(_DONE_SQL, r["id"], r["check_no"], verdict[0], _json_ready(verdict[1]))
                out["judged"] += 1
            except Exception as e:
                swallowed("pattern.runner.judge", e, logger, detail=f"{r['pattern_id']} {r['subject']}")
                await self.db.execute(_TRIED_SQL, r["id"], r["check_no"], latest, PARK_AFTER)
        return out

    async def record(self, p: Pattern, f: Finding, now: datetime) -> bool:
        """One new finding: not seen before, inside the day's cap, stored, then its checks."""
        once = switches.set_on(switches.MARKET_WATCH_FIXES)
        seen = SEEN_KEY.format(id=p.id, subject=f.subject, session=(once and f.about) or f.session.isoformat())
        if await self.raw.get(seen):
            return False
        cap = CAP_KEY.format(id=p.id, day=now.date().isoformat())
        if int(await self.raw.get(cap) or 0) >= p.daily_cap:
            dropped("pattern.runner.daily_cap", f"{p.id}: its {p.daily_cap} for today are used", logger, variant=p.id)
            return False
        c = cluster_for(p, f)
        if not await self.store.save_correlation(c):
            dropped("pattern.runner.unpersisted", "a finding was not stored", logger, variant=p.id)
            return False
        await self.raw.set(seen, "1", ex=(SEEN_ABOUT_DAYS if once and f.about else SEEN_DAYS) * 86400)       # the row exists: it is never stored twice, and the cap counts it
        await self.raw.incr(cap)
        await self.raw.expire(cap, 2 * 86400)
        await self._file([(c.correlation_id, i, p.id, c.rule_name, f.subject, f.session, k.sessions,
                           _json_ready({**spec_of(f), "what": k.what, "check": dict(k.spec)}))
                          for i, k in enumerate(list(f.checks)[:MAX_CHECKS])])
        return True

    async def _file(self, rows: List[CheckRow], tries: int = 0) -> None:
        """Writes a stored finding's checks, keeping them for the next passes if the write fails."""
        try:
            await self._insert(rows)
        except Exception as e:
            swallowed("pattern.runner.checks", e, logger, detail=rows[0][2])
            if tries + 1 < PARK_AFTER:
                self._unfiled.append((rows, tries + 1))
            else:
                dropped("pattern.runner.checks_lost", "a stored finding's checks could not be written", logger, variant=rows[0][2])

    async def _send(self, c: CorrelationCluster, tries: int = 0) -> bool:
        try:
            await self.producer.send(Topics.CORRELATIONS, c.model_dump(), key=c.correlation_id)
            return True
        except Exception as e:
            swallowed("pattern.runner.digest_send", e, logger)
            if tries + 1 < PARK_AFTER:
                self._unsent = (c, tries + 1)
            else:
                dropped("pattern.runner.digest_unsent", "the digest is stored but could not be sent", logger)
            return False

    async def retry(self) -> None:
        """What was stored on an earlier pass and could not be finished."""
        waiting, self._unfiled = self._unfiled, []
        for rows, tries in waiting:
            await self._file(rows, tries)
        if self._unsent:
            (c, tries), self._unsent = self._unsent, None
            await self._send(c, tries)

    async def run_patterns(self, now: datetime, closes: th.Closes) -> int:
        stored = 0
        for p in self.patterns:
            last = self.ran.get(p.id)
            if last and now - last < timedelta(minutes=p.every_minutes):
                continue
            try:
                inputs = await self._inputs(p, now, closes)
                for f in await asyncio.to_thread(p.detect, inputs):
                    try:
                        stored += await self.record(p, f, now)
                    except Exception as e:
                        swallowed("pattern.runner.record", e, logger, detail=f"{p.id} {f.subject}")
                self.ran[p.id] = now
                self.failed.pop(p.id, None)
            except Exception as e:
                swallowed("pattern.runner.pattern", e, logger, detail=p.id)
                self.failed[p.id] = self.failed.get(p.id, 0) + 1
                if self.failed[p.id] >= PARK_AFTER:               # retried on the following passes, never at once; then it rests
                    dropped("pattern.runner.pattern_rests", "a pattern failed its tries and waits its usual interval", logger, variant=p.id)
                    self.ran[p.id] = now
                    del self.failed[p.id]
        return stored

    async def publish_usual(self, now: datetime, closes: th.Closes) -> Dict[str, str]:
        rows = await self.db.query(_HISTORY_SQL, now.date() - timedelta(days=USUAL_DAYS)) or []

        def build() -> Dict[str, str]:
            counts = pf.counted(rows)
            enough = {k for k, c in counts.items() if pf.usual_line(k[0], k[1], *c)}      # only these families need the comparison
            wanted = [r for r in rows if (str(r["family"]), int(r["sessions"])) in enough]
            return pf.usual_lines(counts, pf.same_days(wanted, closes, self._universe, self._ordinary))

        lines = await asyncio.to_thread(build)
        if lines:
            if hasattr(self.raw, "rename"):
                tmp_key = f"{pf.USUAL_KEY}:tmp:{uuid.uuid4().hex[:8]}"
                await self.raw.hset(tmp_key, mapping=lines)
                await self.raw.expire(tmp_key, pf.USUAL_TTL_SEC)
                await self.raw.rename(tmp_key, pf.USUAL_KEY)
            else:
                await self.raw.delete(pf.USUAL_KEY)
                await self.raw.hset(pf.USUAL_KEY, mapping=lines)
                await self.raw.expire(pf.USUAL_KEY, pf.USUAL_TTL_SEC)
        else:
            await self.raw.delete(pf.USUAL_KEY)
        return lines

    async def digest(self, now: datetime, closes: th.Closes) -> bool:
        days = th.sessions_of(closes)
        if not days:
            return False
        key = DIGEST_KEY.format(session=days[-1])
        if await self.raw.get(key):
            return False
        found = await self.db.query(_FOUND_SQL, now - timedelta(hours=24)) or []
        judged = await self.db.query(_JUDGED_SQL, now - timedelta(hours=24)) or []
        if not found and not judged:
            return False
        count = f"{len(found)} or more" if len(found) >= 200 else str(len(found))
        lines = [f"New pattern findings in 24 hours: {count} (recorded, not pushed one by one)."]
        lines += [f"- {r['summary_headline']}" for r in found[:10]]
        if judged:
            lines.append("Checks that came due (\"held\": for ordinary alerts, the stock moved more than its own usual):")
            lines += [f"- {r['family']}, after {r['sessions']}: {r['held']} of {r['n']} held" for r in judged]
        c = CorrelationCluster(
            code_version=CODE,
            rule_id="PATTERN_DIGEST", rule_name="Pattern Digest", alert_tier=AlertTier.ALERT, primary_domain="tradfi", confidence_score=0.0,
            summary_headline=f"Patterns found and checked, to {days[-1]}", trigger_event_id=str(uuid.uuid4()), supporting_event_ids=[],
            entity_ids=[], entity_names=[], description="\n".join(lines), tags=["pattern_digest"],
            metrics_summary={"session": str(days[-1]), "found": len(found), "families_checked": len(judged)},
        )
        if not await self.store.save_correlation(c):
            dropped("pattern.runner.digest_unsent", "the digest was not stored", logger)
            return False
        await self.raw.set(key, "1", ex=7 * 86400)          # the row is the record: a failed send must not store a second digest
        return await self._send(c)

    async def run_once(self, now: datetime) -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        try:
            await self.retry()
        except Exception as e:
            swallowed("pattern.runner.step.retry", e, logger)
        try:
            out["enrolled"] = await self.enrol(now)
        except Exception as e:
            swallowed("pattern.runner.step.enrol", e, logger)
            out["enrolled"] = 0
        closes: th.Closes = {}
        try:
            closes = await self.closes(now)
        except Exception as e:
            swallowed("pattern.runner.step.closes", e, logger)
        try:
            out.update(await self.judge(now, closes))
        except Exception as e:
            swallowed("pattern.runner.step.judge", e, logger)
        try:
            out["found"] = await self.run_patterns(now, closes)
        except Exception as e:
            swallowed("pattern.runner.step.run_patterns", e, logger)
            out["found"] = 0
        try:
            out["usual"] = len(await self.publish_usual(now, closes))
        except Exception as e:
            swallowed("pattern.runner.step.publish_usual", e, logger)
            out["usual"] = 0
        try:
            out["digest"] = await self.digest(now, closes)
        except Exception as e:
            swallowed("pattern.runner.step.digest", e, logger)
            out["digest"] = False
        return out


async def main() -> None:
    producer = SentinelProducer(service_name="pattern-runner")
    await producer.start()
    db = await get_timescale()
    redis = await get_redis()
    state: Dict[str, Any] = {}
    heartbeat = safe_create_task(start_heartbeat_task(redis, "pattern-runner", metadata=lambda: state))
    runner = Runner(db, redis, EventStore(redis, db), producer)
    logger.info("Pattern runner: %s patterns loaded: %s", len(runner.patterns), ", ".join(p.id for p in runner.patterns))
    try:
        worked = time.monotonic()
        while True:
            try:
                state.update(await runner.run_once(datetime.now(timezone.utc)), at=datetime.now(timezone.utc).isoformat())
                worked = time.monotonic()
                state.update(stalled_seconds=0, failed_passes=0)
                logger.info("Pattern pass: %s", state)
            except Exception as e:
                swallowed("pattern.runner.pass", e, logger)
                # A pass that keeps failing must turn the health check red, not leave the last good state beating.
                state.update(stalled_seconds=int(time.monotonic() - worked), failed_passes=int(state.get("failed_passes", 0)) + 1)
            await asyncio.sleep(INTERVAL_SEC)
    finally:
        heartbeat.cancel()
        await producer.close()


if __name__ == "__main__":
    from shared.utils.shutdown import run_service
    run_service(main())
