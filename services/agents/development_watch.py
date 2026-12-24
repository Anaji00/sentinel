"""
services/agents/development_watch.py

Keeps the register of developments (shared/utils/developments.py) and publishes each change as a headline.

  trigger    every INTERVAL_SEC, when at least MIN_HEADLINES arrived since the last reading
  model      one hosted model, one call a reading, DAILY_CAP a day, only with spare quota; never local, never retried
  consumers  the change goes to events.raw.news, so it is stored, scored and correlated like any headline; the register in Redis
             is read by the news enricher, the brief writer, the scenario writer and the rule writer
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set

import aiohttp

from services.agents.figure_log import record_figures
from shared.kafka import Topics
from shared.models import RawEvent
from shared.utils import cross_asset
from shared.utils import development_calls as calls
from shared.utils import developments as dv
from shared.utils import hosted_llm
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.signal_store import factor_scores_key
from shared.utils.untrusted_text import sanitize_untrusted

logger = logging.getLogger("agent.developments")

COIN_PRICES_URL = "https://community-api.coinmetrics.io/v4/timeseries/asset-metrics"
_INSERT_CALL = """
    INSERT INTO development_calls (development_key, kind, symbol, direction, effect, called_at, evidence)
    VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING
"""
_UNGRADED = """
    SELECT id, symbol, called_at, move_1 FROM development_calls
    WHERE move_5 IS NULL AND called_at > now() - interval '30 days' ORDER BY called_at
"""
_CLOSES = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2"
_GRADE = "UPDATE development_calls SET move_1 = $2, move_5 = $3 WHERE id = $1"
_GRADED = "SELECT direction, move_1, move_5 FROM development_calls WHERE move_1 IS NOT NULL"

INTERVAL_SEC = 3 * 3600
FIRST_RUN_DELAY_SEC = 180
DAILY_CAP = 8
MIN_HEADLINES = 5
CRYPTO_HEADLINES = 25
OTHER_HEADLINES = 35
MODELS = [m for m in (os.getenv("DEVELOPMENTS_MODEL", "groq/openai/gpt-oss-120b"),
                      os.getenv("DEVELOPMENTS_BACKUP_MODEL", "gemini/gemini-3.5-flash-lite")) if m]
CALL_TOKENS = 6000
QUOTA_LEFT_FOR_OTHERS = 0.2
CALLS_KEY = "sentinel:developments:calls:{day}"
READ_KEY = "sentinel:developments:read_to"

_NEWS_SQL = """
    (SELECT headline, created_at FROM events WHERE type = 'headline' AND created_at > $1 AND source <> $2 AND source <> 'exchange_flows'
       AND headline IS NOT NULL AND tags && ARRAY['crypto_news'] ORDER BY anomaly_score DESC NULLS LAST LIMIT $3)
    UNION
    (SELECT headline, created_at FROM events WHERE type = 'headline' AND created_at > $1 AND source <> $2 AND source <> 'exchange_flows'
       AND headline IS NOT NULL AND NOT (tags && ARRAY['crypto_news']) ORDER BY anomaly_score DESC NULLS LAST LIMIT $4)
"""
_STORED_RANKED_SQL = """
    SELECT ticker FROM factor_scores_daily WHERE horizon = 'monthly'
      AND as_of = (SELECT max(as_of) FROM factor_scores_daily WHERE horizon = 'monthly')
"""


class DevelopmentWatch:
    def __init__(self, db: Any, redis: Any, producer: Any):
        self.db = db
        self.raw = getattr(redis, "raw", redis)
        self.redis = redis
        self.producer = producer

    async def run(self) -> None:
        await asyncio.sleep(FIRST_RUN_DELAY_SEC)
        await self.producer.start()
        async with aiohttp.ClientSession() as session:
            from shared.utils.ollama import OllamaClient

            llm = OllamaClient(session, model=MODELS[0], redis_client=self.redis, service_name="developments")
            while True:
                try:
                    await self.grade(session, datetime.now(timezone.utc))
                except Exception as exc:
                    swallowed("agents.developments.grade", exc, logger)
                try:
                    changes = await self.run_once(llm, datetime.now(timezone.utc))
                    if changes is not None:
                        logger.info("Developments: %d change(s)", changes)
                except Exception as exc:
                    swallowed("agents.developments.pass", exc, logger)
                await asyncio.sleep(INTERVAL_SEC)

    async def _listed(self) -> Set[str]:
        blob = await self.raw.get(factor_scores_key("monthly"))
        try:
            live = set(json.loads(blob)) if blob else set()
        except (ValueError, TypeError):
            live = set()
        return live or {str(r["ticker"]) for r in await self.db.query(_STORED_RANKED_SQL) or []}

    async def _admitted(self, today: str, llm: Any = None) -> Optional[str]:
        """The model to ask, or None."""
        key = CALLS_KEY.format(day=today)
        if hasattr(self.raw, "get"):
            cur = await self.raw.get(key)
            if cur is not None and int(cur) >= DAILY_CAP:
                dropped("agents.developments.over_daily_cap", "the day's readings are spent", logger)
                return None
        saw_open_circuit = False
        for model in MODELS:
            if not hosted_llm.is_hosted(model) or not await hosted_llm.has_capacity(
                    self.raw, model, tokens=CALL_TOKENS, reserve=QUOTA_LEFT_FOR_OTHERS):
                continue
            if llm is not None and llm.is_circuit_open(model):
                saw_open_circuit = True
                dropped("agents.developments.circuit_open", "the hosted model is failing; the headlines wait", logger)
                continue
            used = int(await self.raw.incr(key))
            await self.raw.expire(key, 3 * 86400)
            if used > DAILY_CAP:
                if hasattr(self.raw, "decr"):
                    try:
                        await self.raw.decr(key)
                    except Exception as exc:
                        swallowed("agents.developments.cap_refund", exc, logger)
                dropped("agents.developments.over_daily_cap", "the day's readings are spent", logger)
                return None
            return model
        if not saw_open_circuit:
            dropped("agents.developments.no_quota", "no hosted model has spare quota; the headlines wait for the next reading", logger)
        return None

    async def run_once(self, llm: Any, now: datetime) -> Optional[int]:
        """Changes published, or None when there was no reading."""
        stored = await self.raw.get(READ_KEY)
        try:
            since = datetime.fromisoformat(stored.decode() if isinstance(stored, bytes) else str(stored))
        except (ValueError, TypeError):
            since = now - timedelta(hours=48)
        since = max(since, now - timedelta(hours=48))
        rows = await self.db.query(_NEWS_SQL, since, dv.SOURCE, CRYPTO_HEADLINES, OTHER_HEADLINES) or []
        headlines: List[str] = list(dict.fromkeys(sanitize_untrusted(str(r["headline"]), max_chars=150) for r in rows))
        if len(headlines) < MIN_HEADLINES:
            return None
        model = await self._admitted(now.date().isoformat(), llm)
        if not model:
            return None
        # infer() hands an open circuit to a local model; this reading is hosted only.
        if llm.is_circuit_open(model):
            dropped("agents.developments.circuit_open", "the hosted model is failing; the headlines wait", logger)
            return None
        register = dv.parse(await self.raw.get(dv.REGISTER_KEY))
        # One attempt: a refusal or a timeout means the route is busy, and these headlines are read again next time.
        asked = dv.prompt(register, headlines)
        answer = await llm.infer(dv.SYSTEM, asked, dv.Update, temperature=0.2, model=model,
                                 max_retries=1, num_predict=2500, fallback_model=None)
        await record_figures(self.db, "development_watch", answer, asked, now.isoformat(timespec="minutes"))
        register, changes = dv.apply(register, answer, headlines, await self._listed() | set(cross_asset.FUNDS) | {"SPY", "QQQ", "TLT"}, now)
        for change in changes:
            await self._publish(change, now)
            await self._note_calls(change, now)
        # Saved after publishing: a crash between the two repeats a headline, which is better than losing a change.
        await self.raw.set(dv.REGISTER_KEY, json.dumps(register))
        await self.raw.set(READ_KEY, now.isoformat(), ex=7 * 86400)
        return len(changes)

    async def _note_calls(self, change: Dict[str, Any], now: datetime) -> None:
        """The directions the model expects, kept so they can be checked against prices."""
        for symbol, direction in (change.get("moves") or {}).items():
            try:
                await self.db.execute(_INSERT_CALL, change["id"], change["kind"], symbol, direction, change["effect"], now,
                                      str(change["evidence"])[:300])
            except Exception as exc:
                swallowed("agents.developments.note_call", exc, logger)

    async def grade(self, session: Any, now: datetime) -> int:
        """Fills in what each open call's price did 1 and 5 sessions on; returns the rows that gained a figure."""
        rows = await self.db.query(_UNGRADED) or []
        if not rows:
            return 0
        since = min(calls.as_time(r["called_at"]) for r in rows).date() - timedelta(days=7)
        symbols = sorted({str(r["symbol"]) for r in rows} | {calls.MARKET})
        closes: Dict[str, Dict[str, float]] = {}
        for r in await self.db.query(_CLOSES, [s for s in symbols if s not in calls.COINS], since) or []:
            closes.setdefault(str(r["ticker"]), {})[r["day"].isoformat()] = float(r["close"])
        coins = [s for s in symbols if s in calls.COINS]
        if coins:
            query = {"assets": ",".join(c.lower() for c in coins), "metrics": "PriceUSD", "frequency": "1d",
                     "page_size": "1000", "start_time": since.isoformat()}
            async with session.get(COIN_PRICES_URL, params=query, timeout=aiohttp.ClientTimeout(total=60)) as resp:
                resp.raise_for_status()
                for r in (await resp.json()).get("data") or []:
                    if r.get("PriceUSD"):
                        closes.setdefault(str(r["asset"]).upper(), {})[str(r["time"])[:10]] = float(r["PriceUSD"])
        filled = 0
        for r in rows:
            one, five = (calls.move(str(r["symbol"]), calls.as_time(r["called_at"]), h, closes.get(str(r["symbol"]), {}), closes.get(calls.MARKET, {}))
                         for h in calls.HORIZONS)
            if five is not None or (one is not None and r["move_1"] is None):
                await self.db.execute(_GRADE, r["id"], one, five)
                filled += 1
        if filled:
            graded = await self.db.query(_GRADED) or []
            logger.info("Direction calls, 1 session: %s | 5 sessions: %s (no verdict under %d calls)",
                        calls.record([(str(g["direction"]), g["move_1"]) for g in graded]),
                        calls.record([(str(g["direction"]), g["move_5"]) for g in graded]), calls.MIN_CALLS)
        return filled

    async def _publish(self, change: Dict[str, Any], now: datetime) -> None:
        payload = {
            "title": dv.headline_of(change), "summary": f"{change['summary']} Seen in: {change['evidence']}",
            "tags": dv.tags_of(change), "category": "development", "source_type": "analysis",
        }
        event = RawEvent(source=dv.SOURCE, occurred_at=now, raw_payload=payload)
        await self.producer.send(Topics.RAW_NEWS, event.model_dump(), key=change["id"])
        logger.info("%s", payload["title"])


__all__ = ["DevelopmentWatch"]
