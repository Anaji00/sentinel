"""Chooses which big movers the analyst studies, in rounds through the session (18 Dec 2026).

The arithmetic, the prompt and the reasons are in shared/utils/shock_select.py; this reads the pool, the figures and the quotes, asks the
analyst's own hosted model, and records every waiting stock (shock_selections) so the choice can be judged later. In test mode that record is
all it does. It is what is read after 28 December against the marks in reports/Big-mover selection, second design - 18 Dec.md.

Model call: one a round at most, 12 a day; none when no slot is open, nothing waits, or the last round held and nothing new has come. It
goes through the agent's usual admission, and its answer decides which stocks get an analyst view. When it is refused, fails or names
nothing on the list, the score's own order fills the open slots.
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from services.agents.base import InferenceShed
from shared.utils import shock_select as ss
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.quote_cache import parse_quote, quote_key
from shared.utils.untrusted_text import sanitize_lines

POOL_KEY = "sentinel:analyst:shock_pool:{agent}:{session}"         # hash ticker -> the first alert, for one session
ROUND_KEY = "sentinel:analyst:shock_round:{agent}:{session}:{n}"   # claimed once, so a restart does not run a round twice
TEST_KEY = "sentinel:analyst:shock_test:{agent}:{session}"         # test mode: the stocks it would have chosen
HELD_KEY = "sentinel:analyst:shock_held:{agent}:{session}"         # the stocks the last round looked at and held on
NEW_KEY = "sentinel:analyst:shock_new:{agent}:{session}"           # when the last new-arrivals round ran (UTC, ISO)
TEST_THROUGH = date(2026, 12, 31)                                  # test mode stops here by itself, so it cannot spend calls unread
ROUND_KEEP_SEC = 15 * 86400                                        # shows which rounds ran when the test is read
KEEP_SEC = 6 * 86400                                               # a Friday evening alert waits over a long weekend
LOOP_SEC = 60.0
CAUSES = {"rule_trial_shock_after_news": "moved after its own news", "rule_trial_shock_after_filing": "moved after its own filing",
          "rule_trial_news_after_shock": "news on a stock already moving"}
# What the analysis needs from an alert. Its confidence is left out on purpose: the model budget would rank a chosen stock again by it, and
# a trial rule's is low by construction (0.21 to 0.37 on 18 Dec, where refused alerts averaged 0.36).
MESSAGE_FIELDS = ("correlation_id", "trigger_event_id", "rule_id", "rule_name", "primary_entity_id", "summary_headline")

_NUMBERS_SQL = """
    SELECT DISTINCT ON (ticker) ticker, sector, (score->>'quality')::float AS quality, (score->>'balance_sheet')::float AS balance_sheet,
           (score->>'growth')::float AS growth, (score->>'momentum')::float AS momentum, (card->'price'->>'atr_pct')::float AS atr_pct
    FROM stock_numbers_daily WHERE ticker = ANY($1::text[]) AND day > $2::date - 14 AND day < $2::date ORDER BY ticker, day DESC
"""
_PRIOR_CLOSE_SQL = """
    SELECT DISTINCT ON (ticker) ticker, close FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day > $2::date - 10 AND day < $2::date AND close > 0 ORDER BY ticker, day DESC
"""
_HEADLINE_SQL = """
    SELECT DISTINCT ON (s) s AS ticker, headline FROM stock_news, unnest(symbols) AS s
    WHERE created_at > $2::timestamptz - INTERVAL '2 days' AND created_at <= $2::timestamptz AND s = ANY($1::text[]) ORDER BY s, created_at DESC
"""
_RECORD_SQL = """
    INSERT INTO shock_selections (session, round_no, agent, ticker, round_at, slots_open, first_seen, cause, sector, quality, balance_sheet,
                                  move_pct, move_atrs, price, peers_moving, score, chosen, chosen_by, score_would, reason, new_only,
                                  eligible)
    VALUES ($1, $2, $3, $4, $5, $6, $7::timestamptz, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
    ON CONFLICT (session, round_no, agent, ticker) DO NOTHING
"""


async def build_candidates(db: Any, pool: Mapping[str, Mapping[str, Any]], prices: Mapping[str, Optional[float]], day: date,
                           at: datetime) -> List[ss.Candidate]:
    """The waiting stocks with their figures as of `at`. A figure that is missing stays missing; it is never filled in."""
    tickers = sorted(pool)
    numbers = {r["ticker"]: r for r in await db.query(_NUMBERS_SQL, tickers, day) or []}
    closes = {r["ticker"]: float(r["close"]) for r in await db.query(_PRIOR_CLOSE_SQL, tickers, day) or []}
    news = {r["ticker"]: sanitize_lines(str(r["headline"])[:160]) for r in await db.query(_HEADLINE_SQL, tickers, at) or []}
    out = []
    for t in tickers:
        n, price, before = numbers.get(t) or {}, prices.get(t), closes.get(t)
        sector = n.get("sector")
        out.append(ss.Candidate(
            ticker=t, first_seen=str(pool[t].get("first_seen") or ""), cause=CAUSES.get(str(pool[t].get("rule_id")), ""), headline=news.get(t, ""),
            sector=None if sector in (None, "", "Other") else sector, quality=n.get("quality"), balance_sheet=n.get("balance_sheet"),
            growth=n.get("growth"), momentum=n.get("momentum"), atr_pct=n.get("atr_pct"), price=price,
            move_pct=round(100.0 * (price / before - 1.0), 2) if price and before else None))
    return out


class ShockSelectorMixin:
    """For AnalystAgent: expects name, redis, db, logger, model and the analyst's _rank, _reserve and _view."""

    name: str
    redis: Any
    db: Any
    logger: logging.Logger

    @property
    def shock_test(self) -> bool:
        """True: choices are recorded and nothing else; the real slots go first come, first served."""
        return False

    async def _pool_shock(self, message: Mapping[str, Any], ticker: str, now: Optional[datetime] = None) -> Dict[str, Any]:
        """Puts a big mover in its session's pool; the first alert of a stock is the one kept."""
        now = now or datetime.now(timezone.utc)
        raw, session = self.redis.raw, ss.session_for(now).isoformat()
        key = POOL_KEY.format(agent=self.name, session=session)
        entry = {k: message.get(k) for k in MESSAGE_FIELDS if message.get(k) is not None}
        await raw.hsetnx(key, ticker, json.dumps({**entry, "first_seen": now.isoformat()}, default=str))
        await raw.expire(key, KEEP_SEC)
        return {"pooled": ticker, "session": session}

    async def _members(self, key: str) -> Set[str]:
        return {t.decode() if isinstance(t, bytes) else str(t) for t in await self.redis.raw.smembers(key) or ()}

    async def _read_pool(self, session: date) -> Dict[str, Dict[str, Any]]:
        out: Dict[str, Dict[str, Any]] = {}
        for t, v in (await self.redis.raw.hgetall(POOL_KEY.format(agent=self.name, session=session.isoformat())) or {}).items():
            try:
                out[t.decode() if isinstance(t, bytes) else str(t)] = json.loads(v)
            except (TypeError, ValueError) as e:
                swallowed("agents.shock_selector.pool_entry", e, self.logger)
        return out

    async def select_loop(self) -> None:
        """Runs each round once, for as long as the agent lives. One failed pass is counted and the next minute tries again."""
        while True:
            try:
                await self.run_round()
            except Exception as e:
                swallowed("agents.shock_selector.round", e, self.logger)
            await asyncio.sleep(LOOP_SEC)

    async def run_round(self, now: Optional[datetime] = None) -> Optional[Dict[str, Any]]:
        """The current round, if it has not run: chooses, records, then analyses the chosen. None when there was nothing to do."""
        now = now or datetime.now(timezone.utc)
        at = ss.round_at(now)
        if at is None:
            return None
        session, n = at
        if self.shock_test and session > TEST_THROUGH:
            return None
        raw, day = self.redis.raw, session.isoformat()
        if not await raw.set(ROUND_KEY.format(agent=self.name, session=day, n=n), now.isoformat(), nx=True, ex=ROUND_KEEP_SEC):
            return None
        pool = await self._read_pool(session)
        done, chosen_today = await self._members(self._day_key(day)), await self._members(f"{self._day_key(day)}:shock")
        room = max(0, self.daily_cap - len(done))
        test_key = TEST_KEY.format(agent=self.name, session=day)
        if self.shock_test:                    # as if it ran: its own choices count, not those of the first-come slots
            tried = await self._members(test_key)
            done, chosen_today, room = (done - chosen_today) | tried, tried, self.shock_slots
        slots = min(ss.open_slots(self.shock_slots, n, ss.rounds_in(session), len(chosen_today)), room)
        waiting = {t: m for t, m in pool.items() if t not in done}
        if slots <= 0 or not waiting:
            return None
        held_key, new_key = (k.format(agent=self.name, session=day) for k in (HELD_KEY, NEW_KEY))
        held = await raw.get(held_key)
        if held and set(json.loads(held)) >= set(waiting):
            return None                        # held on exactly these; asking again would spend a call on the same question
        since = await raw.get(new_key) or ss.first_round_at(session).astimezone(timezone.utc).isoformat()
        since = since.decode() if isinstance(since, bytes) else str(since)

        prices: Dict[str, Optional[float]] = {}
        for t in {*waiting, *chosen_today}:
            prices[t] = parse_quote(await raw.get(quote_key(t)))
        everyone = {**waiting, **{t: pool.get(t, {}) for t in chosen_today}}
        cards = {c.ticker: c for c in await build_candidates(self.db, everyone, prices, session, now)}
        sectors: Dict[str, int] = {}
        for t in chosen_today:
            s = cards[t].sector
            if s:
                sectors[s] = sectors.get(s, 0) + 1
        floor = ss.quality_floor(list(cards.values()))
        eligible = [cards[t] for t in waiting if ss.is_eligible(cards[t], floor)]
        offered, new_only = ss.turn(eligible, len(chosen_today) + 1, since)
        everything = ss.ranked([cards[t] for t in waiting], sectors)
        if not offered:
            await self._record_round(session, n, now, slots, False, everything, set(), {}, "none", [])
            return {"round": n, "slots": slots, "waiting": len(waiting), "by": "none", "picks": [], "score_would": []}
        if new_only:
            await raw.set(new_key, now.isoformat(), ex=KEEP_SEC)
        names = {c.ticker for c in offered}
        shortlist = [c for c in everything if c.ticker in names][:ss.SHORTLIST]      # from `everything`, so peers are counted over all waiting
        by_score = ss.score_picks(shortlist, slots, sectors)
        picks = await self._ask_model(shortlist, slots, ss.rounds_in(session) - n, sorted(chosen_today), f"shock-select-{day}-{n}")
        by = "model"
        if picks is None:
            by, picks = "score", {t: "the model gave no usable answer; best by score" for t in by_score}
        await self._record_round(session, n, now, slots, new_only, everything, {c.ticker for c in eligible}, picks, by, by_score)
        if picks:
            await raw.delete(held_key)
        else:
            await raw.set(held_key, json.dumps(sorted(waiting)), ex=KEEP_SEC)
        self.logger.info(f"Big movers{' (test)' if self.shock_test else ''}, round {n}: {len(waiting)} waiting, {len(eligible)} eligible, "
                         f"{slots} slots open{', new arrivals only' if new_only else ''}, "
                         f"{by} chose {list(picks) or 'to hold'}")
        if self.shock_test:
            if picks:
                await raw.sadd(test_key, *picks)
                await raw.expire(test_key, KEEP_SEC)
        else:
            # Together, so that they share one hosted call.
            await asyncio.gather(*(self._study(waiting[t], t) for t in picks))
        return {"round": n, "slots": slots, "waiting": len(waiting), "by": by, "picks": list(picks), "score_would": by_score}

    async def _study(self, message: Mapping[str, Any], ticker: str) -> None:
        """One chosen stock's analysis. A stock that fails here is counted and does not stop the others."""
        try:
            rank = await self._rank(self.redis.raw, ticker)
            if rank is None or not await self._reserve(ticker, shock=True):
                dropped("agents.shock_selector.not_studied", "a chosen big mover lost its model rank or its slot before the analysis", self.logger,
                        detail=ticker)
            elif await self._view({**message, "selected": True}, ticker, rank, shock=True) is None:
                dropped("agents.shock_selector.no_view", "a chosen big mover got no grounded answer", self.logger, detail=ticker)
        except Exception as e:
            swallowed("agents.shock_selector.study", e, self.logger, detail=ticker)

    async def _ask_model(self, shortlist: Sequence[ss.Candidate], slots: int, rounds_left: int, chosen: Sequence[str],
                         run_id: str) -> Optional[Dict[str, str]]:
        """{ticker: reason}, {} to hold, or None when there is no usable answer."""
        system, user = ss.prompt(shortlist, slots, rounds_left, chosen)
        try:
            answer = await self._execute_with_telemetry({"event_id": run_id}, system, user, schema=ss.Selection, temperature=0.0,
                                                        model=self.model, num_predict=120 + 90 * slots, cache_ttl=0)
        except InferenceShed:
            dropped("agents.shock_selector.refused", "the model budget refused the selection call; chosen by score", self.logger)
            return None
        except Exception as e:
            swallowed("agents.shock_selector.model", e, self.logger)
            return None
        if answer is None:
            return None
        try:
            picks = ss.read_picks(answer if isinstance(answer, ss.Selection) else ss.Selection.model_validate(answer), shortlist, slots)
        except ValueError as e:
            swallowed("agents.shock_selector.answer", e, self.logger)
            return None
        if picks is None:
            dropped("agents.shock_selector.off_list", "the model named only stocks that were not offered; chosen by score", self.logger)
        return picks

    async def _record_round(self, session: date, n: int, at: datetime, slots: int, new_only: bool, waiting: Sequence[ss.Candidate],
                            eligible: Set[str], picks: Mapping[str, str], by: str, by_score: Sequence[str]) -> None:
        """Every waiting stock, eligible or not: the test compares the picks with all of them."""
        for c in waiting:
            row: Tuple[Any, ...] = (
                session, n, f"{self.name}.test" if self.shock_test else self.name, c.ticker, at, slots,
                datetime.fromisoformat(c.first_seen) if c.first_seen else None, c.cause, c.sector,
                c.quality, c.balance_sheet, c.move_pct, c.move_atrs, c.price, c.peers_moving, c.score, c.ticker in picks, by, c.ticker in by_score,
                picks.get(c.ticker), new_only,
                c.ticker in eligible)
            try:
                await self.db.execute(_RECORD_SQL, *row)
            except Exception as e:
                swallowed("agents.shock_selector.record", e, self.logger)
