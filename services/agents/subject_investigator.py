"""The subject investigator (13 December 2026): a hosted model looks up stored records about a board subject and says what ties
them together.

Trigger: a stock on the subject board. Cap: DAILY_CAP a day, once per subject per day. Admission: hosted quota with
QUOTA_LEFT_FOR_OTHERS spare, never the local model. Consumers: subject_investigations (served with the board at
/api/v1/health/subjects) and the direction grade below. It runs beside the scenario writer and replaces nothing.
Past STOP_AFTER it asks nothing more unless its direction calls have passed (reports/Subject board pre-registration - 13 Dec.md).
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional

from services.agents.figure_log import record_figures
from services.agents.subject_board import BOARD_KEY
from shared.utils import development_calls as calls
from shared.utils import hosted_llm
from shared.utils import investigation as inv
from shared.utils.quiet_failures import dropped, swallowed

logger = logging.getLogger("agent.investigator")

INTERVAL_SEC = 3 * 3600
FIRST_RUN_DELAY_SEC = 600
DAILY_CAP = 4
STOP_AFTER = date(2027, 4, 15)
PASS_CALLS, PASS_HIT_RATE = 100, 0.55
CALL_TOKENS = 5000
QUOTA_LEFT_FOR_OTHERS = 0.4
MAX_RECORDS = 40
MODELS = [m for m in (os.getenv("INVESTIGATOR_MODEL", "groq/openai/gpt-oss-120b"),
                      os.getenv("INVESTIGATOR_BACKUP_MODEL", "gemini/gemini-3.5-flash-lite")) if m]
CALLS_KEY = "sentinel:subjects:investigations:{day}"
DONE_KEY = "sentinel:subjects:investigated:{day}"
# A subject whose calls failed twice in a day is left until the next day, so a failing route is not retried every pass.
FAILED_KEY = "sentinel:subjects:investigation_failures:{day}"
MAX_FAILURES = 2

_EVENTS = """
    SELECT type, occurred_at, headline FROM events
    WHERE occurred_at > $1 AND occurred_at <= now() AND (tags @> ARRAY[$2]::text[] OR primary_entity_id = $3)
      AND ($4::text IS NULL OR type = $4) AND headline IS NOT NULL
    ORDER BY anomaly_score DESC NULLS LAST, occurred_at DESC LIMIT 12
"""
_HISTORY = """
    SELECT day, kind, events, surprise FROM subject_readings
    WHERE subject = $1 AND surprise >= 2 AND day >= $2 ORDER BY day DESC LIMIT 15
"""
_PRICE = "SELECT day, close FROM daily_bars WHERE ticker = $1 ORDER BY day DESC LIMIT 10"
# The ORCL finding of 14 Dec called a report "upcoming" six days after it: the model is told the dates.
_REPORTS = "SELECT DISTINCT report_date FROM earnings_estimates WHERE ticker = $1 AND report_date BETWEEN $2 AND $3 ORDER BY 1"
# A lead-lag link with no corrected test behind it is left out, as everywhere the map is read.
_LINKED = """
    MATCH (a)-[r]-(b) WHERE (a.id = $id OR a.name = $id) AND NOT (type(r) = 'GRANGER_CAUSES' AND r.q_value IS NULL)
    RETURN DISTINCT coalesce(b.id, b.name) AS name, type(r) AS link LIMIT 12
"""
_SAVE = """
    INSERT INTO subject_investigations (subject, asked_at, claims, direction, records, model)
    VALUES ($1, $2, $3, $4, $5, $6)
"""
_UNGRADED = """
    SELECT id, subject, asked_at FROM subject_investigations
    WHERE move_5 IS NULL AND direction <> 'none' AND asked_at > now() - interval '30 days'
"""
_CLOSES = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2"
_GRADE = "UPDATE subject_investigations SET move_5 = $2 WHERE id = $1"
_GRADED = "SELECT direction, move_5 FROM subject_investigations WHERE move_5 IS NOT NULL"
_TICKER = re.compile(r"^[A-Z]{1,5}$")


class SubjectInvestigator:
    def __init__(self, db: Any, redis: Any, graph: Any):
        self.db = db
        self.redis = redis
        self.raw = getattr(redis, "raw", redis)
        self.graph = graph

    async def run(self) -> None:
        import aiohttp

        from shared.utils.ollama import OllamaClient

        await asyncio.sleep(FIRST_RUN_DELAY_SEC)
        async with aiohttp.ClientSession() as session:
            llm = OllamaClient(session, model=MODELS[0], redis_client=self.redis, service_name="investigator")
            while True:
                for name, step in (("grade", self.grade), ("pass", lambda now: self.run_once(llm, now))):
                    try:
                        await step(datetime.now(timezone.utc))
                    except Exception as exc:
                        swallowed(f"agents.investigator.{name}", exc, logger)
                await asyncio.sleep(INTERVAL_SEC)

    async def _model(self) -> Optional[str]:
        for model in MODELS:
            if hosted_llm.is_hosted(model) and await hosted_llm.has_capacity(
                    self.raw, model, tokens=CALL_TOKENS, reserve=QUOTA_LEFT_FOR_OTHERS):
                return model
        dropped("agents.investigator.no_quota", "no hosted model has spare quota; the subject waits", logger)
        return None

    async def _pick(self, today: str) -> Optional[Dict[str, Any]]:
        """The first board stock not yet looked at today, if the day's cap allows one. Nothing is spent here: the subject
        and the call are counted once the model has answered."""
        blob = await self.raw.get(BOARD_KEY)
        if not blob:
            return None
        if int(await self.raw.get(CALLS_KEY.format(day=today)) or 0) >= DAILY_CAP:
            return None
        for entry in json.loads(blob)["subjects"]:
            subject = entry["subject"]
            if (subject.startswith("stock:") and not await self.raw.sismember(DONE_KEY.format(day=today), subject)
                    and int(await self.raw.hget(FAILED_KEY.format(day=today), subject) or 0) < MAX_FAILURES):
                return entry
        return None

    async def _spend(self, today: str, subject: str) -> None:
        calls_key, done_key = CALLS_KEY.format(day=today), DONE_KEY.format(day=today)
        await self.raw.incr(calls_key)
        await self.raw.sadd(done_key, subject)
        for key in (calls_key, done_key):
            await self.raw.expire(key, 3 * 86400)

    async def _failed(self, today: str, subject: str) -> None:
        key = FAILED_KEY.format(day=today)
        await self.raw.hincrby(key, subject, 1)
        await self.raw.expire(key, 3 * 86400)

    async def _reports(self, ticker: str, now: datetime) -> List[str]:
        rows = await self.db.query(_REPORTS, ticker, (now - timedelta(days=45)).date(), (now + timedelta(days=45)).date()) or []
        return [f"Earnings report {'was' if r['report_date'] <= now.date() else 'is due'} on {r['report_date']:%d %b %Y}"
                for r in rows]

    async def _passed(self) -> bool:
        graded = await self.db.query(_GRADED) or []
        got = calls.record([(str(g["direction"]), g["move_5"]) for g in graded])
        return got.get("calls", 0) >= PASS_CALLS and (got.get("hit_rate") or 0) > PASS_HIT_RATE

    async def _lookup(self, req: inv.Lookup, now: datetime) -> List[str]:
        name = req.subject.split(":", 1)[1]
        since = now - timedelta(days=req.days)
        if req.query == "events":
            rows = await self.db.query(_EVENTS, since, f"subject:{req.subject}", name, req.kind) or []
            return [f"{calls.as_time(r['occurred_at']):%d %b %H:%M} {r['type']}: {r['headline']}" for r in rows]
        if req.query == "history":
            rows = await self.db.query(_HISTORY, req.subject, (now - timedelta(days=90)).date()) or []
            return [f"{r['day']:%d %b}: {r['kind']} unusual, {r['events']} events" for r in rows]
        if req.query == "price":
            rows = await self.db.query(_PRICE, name) or []
            return [f"{r['day']:%d %b} close {float(r['close']):.2f}" for r in reversed(rows)]
        rows = await self.graph.query(_LINKED, {"id": name}) or []
        return [f"{name} {r['link']} {r['name']}" for r in rows if r.get("name")]

    async def run_once(self, llm: Any, now: datetime) -> Optional[int]:
        """Claims kept for one subject, or None when nothing was asked."""
        if now.date() > STOP_AFTER and not await self._passed():
            return None
        today = now.date().isoformat()
        model = await self._model()
        entry = await self._pick(today) if model else None
        if not entry or not model:
            return None
        records: Dict[str, str] = {}
        for reading in entry["readings"]:
            for e in reading["events"]:
                if e["headline"]:
                    records[f"R{len(records) + 1}"] = f"last 24h {reading['kind']}: {e['headline']}"
        for line in await self._reports(entry["subject"].split(":", 1)[1], now):
            records[f"R{len(records) + 1}"] = line
        known = {entry["subject"]}
        step = inv.Step()
        for round_ in range(inv.MAX_ROUNDS):
            last = round_ == inv.MAX_ROUNDS - 1
            # infer() hands an open circuit to a local model; this job is hosted only.
            if llm.is_circuit_open(model):
                dropped("agents.investigator.circuit_open", "the hosted model is failing; the subject waits", logger)
                return None
            try:
                asked = inv.prompt(entry, records, last, now.date())
                step = await llm.infer(inv.SYSTEM, asked, inv.Step, temperature=0.2,
                                       model=model, max_retries=1, num_predict=1500, fallback_model=None)
            except Exception:
                if round_ == 0:
                    await self._failed(today, entry["subject"])
                raise
            if round_ == 0:
                # Spent only once the model has answered: a refused or failed call leaves the subject for the next pass.
                await self._spend(today, entry["subject"])
            await record_figures(self.db, "subject_investigator", step, asked, f"{entry['subject']}:{today}:{round_ + 1}")
            wanted = inv.allowed(step.requests, known)
            if not wanted or last:
                break
            for req in wanted:
                for line in await self._lookup(req, now):
                    if len(records) < MAX_RECORDS and line not in records.values():
                        records[f"R{len(records) + 1}"] = line
                        linked = line.split(" ", 2)[-1]
                        if req.query == "linked" and _TICKER.match(linked):
                            known.add(f"stock:{linked}")
        claims = inv.supported(step.claims, records)
        if len(claims) < len(step.claims):
            dropped("agents.investigator.uncited", "a sentence citing no record shown was left out", logger)
        direction = step.direction if claims else "none"
        # The pool's codec encodes jsonb: strings passed here were stored as JSON strings, which SQL cannot open.
        await self.db.execute(_SAVE, entry["subject"], now, claims, direction, records, model)
        logger.info("Investigated %s: %d claim(s), direction %s", entry["subject"], len(claims), direction)
        return len(claims)

    async def grade(self, now: datetime) -> int:
        """What the price did, against the market, over the five sessions after each call with a direction."""
        rows: List[Mapping[str, Any]] = await self.db.query(_UNGRADED) or []
        if not rows:
            return 0
        symbols = sorted({str(r["subject"]).split(":", 1)[1] for r in rows} | {calls.MARKET})
        since = min(calls.as_time(r["asked_at"]) for r in rows).date() - timedelta(days=7)
        closes: Dict[str, Dict[str, float]] = {}
        for r in await self.db.query(_CLOSES, symbols, since) or []:
            closes.setdefault(str(r["ticker"]), {})[r["day"].isoformat()] = float(r["close"])
        filled = 0
        for r in rows:
            symbol = str(r["subject"]).split(":", 1)[1]
            move = calls.move(symbol, calls.as_time(r["asked_at"]), 5, closes.get(symbol, {}), closes.get(calls.MARKET, {}))
            if move is not None:
                await self.db.execute(_GRADE, r["id"], move)
                filled += 1
        if filled:
            graded = await self.db.query(_GRADED) or []
            logger.info("Investigator direction calls, 5 sessions: %s",
                        calls.record([(str(g["direction"]), g["move_5"]) for g in graded]))
        return filled


__all__ = ["DAILY_CAP", "SubjectInvestigator"]
