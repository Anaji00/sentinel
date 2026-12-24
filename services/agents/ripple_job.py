"""
services/agents/ripple_job.py

News-first alerts (shared/utils/ripple.py): a name suddenly in the news, listed or private, and the listed stocks it reaches. Registered before it first ran
(reports/Ripple alerts pre-registration - 5 Dec.md; owner, 5 December 2026: "Yes, merge and build, rules and model calls").

  trigger    every INTERVAL_SEC on the day's headlines; links learned only from the days before
  stores     one alert per name per UTC day, in Redis, before anything reads it or any model is asked
  model      for a new alert, further links proposed by one hosted model: one call per name per day, DAILY_CAP a day, only with spare quota; never local,
             never retried. Each proposal is vetted in code and starts on probation
  effect     descriptive only: no forecast row, no size, no order
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

import aiohttp

from services.agents.figure_log import record_figures
from shared.utils import hosted_llm
from shared.utils import ripple as rp
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.signal_store import factor_scores_key

logger = logging.getLogger("agent.ripple")

INTERVAL_SEC = 900
FIRST_RUN_DELAY_SEC = 420
ALERTS_KEY = "sentinel:ripple:alerts"                      # list, newest first, no expiry: the registered record
PROPOSED_KEY = "sentinel:ripple:proposed"                  # hash "<day>:<anchor>" -> accepted and refused proposals
SENT_KEY = "sentinel:ripple:sent:{day}:{anchor}"
CALLS_KEY = "sentinel:ripple:model_calls:{day}"
KEPT = 5000
DAILY_CAP = 5
MODEL = os.getenv("RIPPLE_MODEL", "groq/openai/gpt-oss-120b")
CALL_TOKENS = 3500
QUOTA_LEFT_FOR_OTHERS = 0.3
RETURN_SESSIONS = 60

_NEWS_SQL = """
    SELECT headline, coalesce(primary_entity_id, '') AS entity, tags, coalesce(anomaly_score, 0) AS score FROM events
    WHERE type = 'headline' AND occurred_at >= $1 AND occurred_at < $2 AND created_at <= $3 AND headline IS NOT NULL
"""
_STORED_RANKED_SQL = """
    SELECT ticker FROM factor_scores_daily WHERE horizon = 'monthly'
      AND as_of = (SELECT max(as_of) FROM factor_scores_daily WHERE horizon = 'monthly')
"""
_CUSTOMERS_SQL = "SELECT supplier, customer_name, customer_ticker, pct FROM customer_links"
_CLOSES_SQL = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day < $2 AND day > $2 - 100 AND close > 0 ORDER BY ticker, day"


def excess_history(rows: Sequence[Dict[str, Any]], sessions_wanted: int = RETURN_SESSIONS) -> Dict[str, List[float]]:
    """{ticker: daily returns less SPY's} over the last `sessions_wanted` sessions, for stocks priced on every one of them. Pure."""
    closes: Dict[str, Dict[str, float]] = defaultdict(dict)
    for r in rows:
        closes[str(r["ticker"])][str(r["day"])[:10]] = float(r["close"])
    spy = closes.get("SPY", {})
    sessions = sorted(spy)[-(sessions_wanted + 1):]
    if len(sessions) < 2:
        return {}
    return {t: [(c[b] / c[a] - 1) - (spy[b] / spy[a] - 1) for a, b in zip(sessions, sessions[1:])]
            for t, c in closes.items() if t != "SPY" and all(s in c for s in sessions)}


def headlines_of(day: date, rows: Sequence[Dict[str, Any]]) -> List[rp.Headline]:
    """Stored rows as headlines. Pure."""
    return [rp.Headline(day=day, text=str(r["headline"]), entity=str(r["entity"]), tags=[str(t) for t in r["tags"] or []], score=float(r["score"]))
            for r in rows]


class RippleJob:
    def __init__(self, db: Any, redis: Any):
        self.db = db
        self.redis = redis
        self.raw = getattr(redis, "raw", redis)
        self._past: Dict[date, List[rp.Headline]] = {}           # complete days, read once
        self._returns: Tuple[Optional[date], Dict[str, List[float]]] = (None, {})

    async def run(self) -> None:
        await asyncio.sleep(FIRST_RUN_DELAY_SEC)
        async with aiohttp.ClientSession() as session:
            from shared.utils.ollama import OllamaClient

            llm = OllamaClient(session, model=MODEL, redis_client=self.redis, service_name="ripple")
            while True:
                try:
                    out = await self.run_once(llm, datetime.now(timezone.utc))
                    if out["new"]:
                        logger.info("Ripple: %s", out)
                except Exception as exc:
                    swallowed("agents.ripple.pass", exc, logger)
                await asyncio.sleep(INTERVAL_SEC)

    async def _listed(self) -> Set[str]:
        blob = await self.raw.get(factor_scores_key("monthly"))
        try:
            live = set(json.loads(blob)) if blob else set()
        except (ValueError, TypeError):
            live = set()
        # The stored ranking when the live key is absent: an empty set must not read as "no stock qualifies" silently, nor as "every stock does".
        return live or {str(r["ticker"]) for r in await self.db.query(_STORED_RANKED_SQL) or []}

    async def _day(self, day: date, as_of: datetime) -> List[rp.Headline]:
        """The day's headlines that were stored by `as_of`: a pass replayed later sees what the live one would have."""
        start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
        rows = await self.db.query(_NEWS_SQL, start, start + timedelta(days=1), as_of) or []
        return await asyncio.to_thread(headlines_of, day, rows)          # a first pass builds some 30,000: off the event loop

    async def _headlines(self, now: datetime) -> List[rp.Headline]:
        today = now.date()
        wanted = [today - timedelta(days=k) for k in range(rp.LOOKBACK_DAYS, 0, -1)]
        for d in wanted:
            if d not in self._past:
                self._past[d] = await self._day(d, now)
        for d in [d for d in self._past if d not in wanted]:
            del self._past[d]
        return [h for d in wanted for h in self._past[d]] + await self._day(today, now)

    async def _history(self, today: date, listed: Set[str]) -> Dict[str, List[float]]:
        if self._returns[0] != today:
            rows = await self.db.query(_CLOSES_SQL, sorted(listed | {"SPY"}), today) or []
            self._returns = (today, await asyncio.to_thread(excess_history, rows))
        return self._returns[1]

    async def run_once(self, llm: Any, now: datetime) -> Dict[str, int]:
        out = {"found": 0, "new": 0, "model_calls": 0, "accepted": 0}
        listed = await self._listed()
        if not listed:
            dropped("agents.ripple.no_ranked_stocks", "no ranked stocks stored; no ripple alerts this pass", logger)
            return out
        today = now.date()
        items = await self._headlines(now)
        customers: Dict[str, List[Tuple[str, float]]] = defaultdict(list)
        for r in await self.db.query(_CUSTOMERS_SQL) or []:
            for key in {str(r["customer_ticker"] or "").upper(), str(r["customer_name"] or "").upper()} - {""}:
                customers[key].append((str(r["supplier"]).upper(), float(r["pct"] or 0)))
        history = await self._history(today, listed)
        alerts = await asyncio.to_thread(rp.alerts_for, today, items, listed, customers, rp.LOOKBACK_DAYS, history)
        out["found"] = len(alerts)
        for alert in alerts:
            key = SENT_KEY.format(day=today.isoformat(), anchor=alert["anchor"])
            if not await self.raw.set(key, "1", nx=True, ex=3 * 86400):
                continue
            record = {**alert, "made_at": now.isoformat()}
            # Stored before any model is asked: the alert and its time stand whatever the model does.
            await self.raw.lpush(ALERTS_KEY, json.dumps(record))
            await self.raw.ltrim(ALERTS_KEY, 0, KEPT - 1)
            out["new"] += 1
            logger.info("%s", rp.describe(alert))
            headlines = [i.text for i in sorted(rp.mentions(alert["anchor"], [i for i in items if i.day == today]), key=lambda i: -i.score)]
            accepted = await self._propose(llm, alert, list(dict.fromkeys(headlines))[: rp.PROMPT_HEADLINES], listed, history, today, out)
            out["accepted"] += accepted
        return out

    async def _admitted(self, today: date) -> bool:
        if not hosted_llm.is_hosted(MODEL):
            dropped("agents.ripple.model_not_hosted", "the proposal model is not a hosted one; the local model is never used here", logger)
            return False
        if not await hosted_llm.has_capacity(self.raw, MODEL, tokens=CALL_TOKENS, reserve=QUOTA_LEFT_FOR_OTHERS):
            dropped("agents.ripple.no_quota", "no spare hosted quota; the alert goes out without proposed links", logger)
            return False
        key = CALLS_KEY.format(day=today.isoformat())
        used = int(await self.raw.incr(key))
        await self.raw.expire(key, 3 * 86400)
        if used > DAILY_CAP:
            dropped("agents.ripple.over_daily_cap", "the day's proposal calls are spent", logger)
            return False
        return True

    async def _propose(self, llm: Any, alert: Dict[str, Any], headlines: List[str], listed: Set[str], history: Dict[str, List[float]], today: date,
                       out: Dict[str, int]) -> int:
        try:
            if not headlines or not await self._admitted(today):
                return 0
            out["model_calls"] += 1
            # One attempt: a timeout or refusal means the route is busy, and asking again only adds to it.
            asked = rp.propose_prompt(alert, headlines)
            answer = await llm.infer(rp.PROPOSE_SYSTEM, asked, rp.Proposals, temperature=0.2, model=MODEL, max_retries=1,
                                     num_predict=2200, fallback_model=None)
            await record_figures(self.db, "ripple_job", answer, asked, f"{today.isoformat()}:{alert['anchor']}")
            kept, refused = rp.vet(answer.links, headlines, alert, listed, history)
            await self.raw.hset(PROPOSED_KEY, f"{today.isoformat()}:{alert['anchor']}",
                                json.dumps({"model": MODEL, "at": datetime.now(timezone.utc).isoformat(), "accepted": kept, "refused": refused}))
            return len(kept)
        except Exception as exc:
            swallowed("agents.ripple.propose", exc, logger)
            return 0


__all__ = ["ALERTS_KEY", "DAILY_CAP", "MODEL", "PROPOSED_KEY", "RippleJob", "excess_history"]
