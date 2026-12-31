"""
services/agents/analyst_agent.py

An analyst for the day's strongest stock alerts (shared/utils/analyst.py holds
the arithmetic). For a correlation that names a stock the model ranks, it
gathers numbered facts -- the model's rank, the stock's recent moves, its
recent headlines with their tone, and the most similar past events from the
event memory (Qdrant, by the alert's own trigger event) -- asks the judgment
model several times, keeps only answers that cite facts they were given,
averages them with the model's rank as a prior, and records the result as a
forecast graded on prices like every other agent's.

Budgeted: at most ANALYST_DAILY_CAP alerts a day, each stock once a day, and
every model call goes through the agent's inference budget.
"""
from __future__ import annotations

import json
import os
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import aiohttp

from services.agents.base import InferenceBatcher, InferenceShed, SentinelAgent
from services.agents.shock_selector import ShockSelectorMixin
from shared.kafka import Topics
from shared.utils.agent_standing import influences
from shared.utils import analyst as an
from shared.utils import case_file as cf
from shared.utils import country_risk
from shared.utils import gpr
from shared.utils import hosted_llm
from shared.utils.market_cap import DEFAULT_MIN_MARKET_CAP_USD, is_large_cap
from shared.utils.kalshi_consensus import KALSHI_CONSENSUS_KEY
from shared.utils import producer_grades as pg
from shared.utils.quote_cache import parse_quote, quote_key
from shared.utils.signal_store import PRODUCER_GRADES_KEY, SIGNAL_MATRIX_KEY
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.untrusted_text import sanitize_lines

_TICKER = re.compile(r"^[A-Z]{1,5}(\.[A-Z])?$")
DAILY_CAP = int(os.getenv("ANALYST_DAILY_CAP", "24"))
# A stock's sharp move with its own news (16 Dec 2026, A1): of the 41 movers that day the agents called two. For the three
# stock-shock trial rules the floor is $1B, inside the same daily cap; these calls are graded apart as strategy "analyst_shock"
# (stored as "<agent>.shock", prediction_scoring.SIDE_STRATEGIES) and the admission is withdrawn if they miss their pass mark (reports/Everyday coverage pre-registration - 16 Dec.md).
SHOCK_RULES = frozenset({"rule_trial_shock_after_news", "rule_trial_shock_after_filing", "rule_trial_news_after_shock"})
SHOCK_MIN_CAP_USD = float(os.getenv("ANALYST_SHOCK_MIN_CAP_USD", "1e9"))
# Of DAILY_CAP, the slots kept for those alerts (owner, 18 Dec 2026): ordinary alerts filled all 24 within minutes of the open, before most
# sharp moves arrive. Each kind stays inside its own share; none is set aside when the $1B admission is off. They go to the first to arrive.
# Choosing them in rounds through the session (services/agents/shock_selector.py) failed its 18 Dec test; a second design runs in test mode, which
# records what it would choose and uses no slot. ANALYST_SHOCK_SELECT: "test", "1" to use its choices (needs the owner's yes), "0" for off.
SHOCK_SLOTS = min(int(os.getenv("ANALYST_SHOCK_SLOTS", "8")), DAILY_CAP) if SHOCK_MIN_CAP_USD > 0 else 0
SHOCK_SELECT = os.getenv("ANALYST_SHOCK_SELECT", "test").strip().lower()
SAMPLES = int(os.getenv("ANALYST_SAMPLES", "3"))
# The hosted trial had no end. About 126 sessions after its one-sample series began, the length of the other registered agent tests, it stops asking
# unless AGENT_PROVEN names it; its record stays. ANALYST_SHADOW_UNTIL (YYYY-MM-DD) moves the date.
SHADOW_UNTIL = date.fromisoformat(os.getenv("ANALYST_SHADOW_UNTIL") or "2027-06-01")
SHADOW_SAMPLES = int(os.getenv("ANALYST_SHADOW_SAMPLES", "1"))


def samples_for(agent: str) -> int:
    """How many answers this analyst asks for: the hosted shadow its own number, every other one SAMPLES."""
    return max(1, SHADOW_SAMPLES if agent == an.ONE_SAMPLE_AGENT else SAMPLES)
QDRANT_URL = os.getenv("QDRANT_URL", "http://qdrant:6333")
QDRANT_COLLECTION = "sentinel_events_v2"
VIEWS_KEY = "sentinel:analyst:views"           # the latest views, newest first, for the dashboard
DAY_KEY = "sentinel:analyst:day:{day}"         # a set of tickers analysed today
CASE_FACTS_MAX = 10                            # case-file facts added to the prompt
MATRIX_FACTS_MAX = 12                          # signal-matrix facts added to the prompt
BATCH_SIZE = 6                                 # stocks per hosted call
BATCH_WAIT_SEC = 60.0

_CLOSES_SQL = "SELECT close FROM daily_bars WHERE ticker = $1 ORDER BY day DESC LIMIT 22"
_STORED_RANK_SQL = """
    SELECT percentile FROM factor_scores_daily WHERE horizon = 'monthly' AND ticker = $1
      AND as_of > CURRENT_DATE - 14 ORDER BY as_of DESC LIMIT 1
"""
_NEWS_SQL = """
    SELECT created_at, headline, positive, negative FROM stock_news
    WHERE $1 = ANY(symbols) AND created_at > NOW() - INTERVAL '3 days' ORDER BY created_at DESC LIMIT 5
"""


class AnalystAgent(ShockSelectorMixin, SentinelAgent):
    _batcher: Optional[InferenceBatcher] = None       # set for a hosted model; None samples one stock at a time

    def __init__(self, agent_name: str = "analyst_agent", input_topics: Optional[List[str]] = None, **kwargs: Any):
        super().__init__(agent_name=agent_name, input_topics=input_topics or [Topics.CORRELATIONS], **kwargs)
        # Stocks arriving together share each sample's call on a hosted model
        # (the shadow): its views came in clusters, 15 between 10:12 and 10:57
        # on 30 Oct. Not on the local model, which batches worse.
        self._batcher = (
            InferenceBatcher(name=f"{agent_name}_views", flush_fn=self._sample_batch, max_items=BATCH_SIZE,
                             max_wait_sec=BATCH_WAIT_SEC, logger=self.logger)
            if hosted_llm.is_hosted(self.model) else None)

    @property
    def output_topic(self) -> str:
        return Topics.FINANCIAL_ADVICE

    @property
    def shock_slots(self) -> int:
        return SHOCK_SLOTS

    @property
    def daily_cap(self) -> int:
        return DAILY_CAP

    def _selects(self) -> bool:
        """Whether big movers wait to be chosen. Only with a hosted model: the local one has no room for a selection call."""
        return SHOCK_SELECT == "1" and SHOCK_SLOTS > 0 and self._batcher is not None

    @property
    def shock_test(self) -> bool:
        return SHOCK_SELECT == "test" and SHOCK_SLOTS > 0 and self._batcher is not None

    async def on_start(self) -> None:
        if self._selects() or self.shock_test:
            await self.select_loop()

    def _day_key(self, day: str) -> str:
        """The set of stocks analysed that day. The hosted shadow keeps its own, or it would find every ticker already taken by the analyst
        it is being compared with."""
        return DAY_KEY.format(day=day) + ("" if self.name == "analyst_agent" else f":{self.name}")

    async def handle(self, message: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        # Nothing is published: the advice topic's readers expect a quant
        # engine's play, not this. The view lives in the predictions table
        # (graded) and in VIEWS_KEY (shown).
        if await self.analyse(message) is None:
            dropped("agents.analyst_agent.handle", "not analysed: under $10bn, no ranked stock, seen today, over the "
                    "daily cap, or no grounded answer", self.logger)

    def _trial_over(self, today: date) -> bool:
        return self.name == an.ONE_SAMPLE_AGENT and today > SHADOW_UNTIL and not influences(self.name)

    async def analyse(self, message: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if self._trial_over(datetime.now(timezone.utc).date()):
            dropped("agents.analyst_agent.trial_over", "the hosted trial has passed its end date; nothing is asked", self.logger)
            return None
        ticker = str(message.get("primary_entity_id") or "").upper()
        if not _TICKER.match(ticker):
            return None
        shock = str(message.get("rule_id") or "") in SHOCK_RULES and SHOCK_MIN_CAP_USD > 0
        if not await is_large_cap(self.redis, ticker) and not (shock and await is_large_cap(self.redis, ticker, SHOCK_MIN_CAP_USD)):
            return None                       # $10bn and up (market_cap.is_large_cap); $1B for a stock-shock trial alert
        raw = self.redis.raw
        # The daily cap went to the first alerts to arrive, whatever their
        # family; most families are graded uninformative against prices, so
        # those are skipped and the budget goes to families that carry signal.
        if pg.is_uninformative(pg.graded_name(message.get("rule_id"), message.get("rule_name")), await self._retired(raw)):
            return None
        # A rule not yet graded (rule_probation). The stock-shock rules are trial rules too, admitted by name: until 18 Dec 2026 this
        # check dropped every one of their alerts (122 of 122), so the admission above never reached the model.
        if (message.get("metrics_summary") or {}).get("probation") and not shock:
            return None
        rank = await self._rank(raw, ticker)
        if rank is None:
            return None                       # not a stock the model ranks: nothing to anchor on
        if shock and self._selects():
            return await self._pool_shock(message, ticker)
        if shock and self.shock_test:
            try:
                await self._pool_shock(message, ticker)
            except Exception as e:                     # the test must not cost the real analysis
                swallowed("agents.analyst_agent.test_pool", e, self.logger)
        if (corr_id := message.get("correlation_id")) and hasattr(getattr(self, "db", None), "query_one"):
            try:
                exists = await self.db.query_one("SELECT 1 FROM correlations WHERE correlation_id = $1::uuid", str(corr_id))
            except Exception as exc:
                swallowed("agents.analyst_agent.check_correlation", exc, self.logger)
                return None
            if exists is None:
                dropped("agents.analyst_agent.missing_correlation", "referenced correlation row not found", self.logger, detail=str(corr_id))
                return None
        if not await self._reserve(ticker, shock):
            return None
        try:
            res = await self._view(message, ticker, rank, shock)
        except InferenceShed:
            await self._release_slot(ticker, shock)
            raise
        if res is None:
            await self._release_slot(ticker, shock)
        return res

    async def _release_slot(self, ticker: str, shock: bool) -> None:
        """Releases a reserved daily slot on failed/shed view when srem is supported."""
        raw = self.redis.raw
        if not hasattr(raw, "srem"):
            return
        key = self._day_key(datetime.now(timezone.utc).date().isoformat())
        keys = (key, f"{key}:shock") if shock else (key,)
        for k in keys:
            try:
                await raw.srem(k, ticker)
            except Exception as exc:
                swallowed("agents.analyst_agent.release_slot", exc, self.logger)

    async def _reserve(self, ticker: str, shock: bool) -> bool:
        """Takes one of the day's slots for this stock; False when it was analysed today or its share is full."""
        raw = self.redis.raw
        key = self._day_key(datetime.now(timezone.utc).date().isoformat())
        shock_key = f"{key}:shock"
        taken, shock_taken = int(await raw.scard(key) or 0), int(await raw.scard(shock_key) or 0)
        share_full = shock_taken >= SHOCK_SLOTS if shock else taken - shock_taken >= DAILY_CAP - SHOCK_SLOTS
        if await raw.sismember(key, ticker) or taken >= DAILY_CAP or share_full:
            return False
        for k in (key, shock_key) if shock else (key,):
            await raw.sadd(k, ticker)
            await raw.expire(k, 3 * 86400)
        return True

    async def _view(self, message: Dict[str, Any], ticker: str, rank: float, shock: bool) -> Optional[Dict[str, Any]]:
        """One stock's facts, the model's answer, and the recorded call. The slot is already taken."""
        raw = self.redis.raw
        closes = [float(r["close"]) for r in await self.db.query(_CLOSES_SQL, ticker) or []]
        if len(closes) < 6:
            return None
        moves = {"last session": closes[0] / closes[1] - 1, "last 5 sessions": closes[0] / closes[5] - 1,
                 "last 21 sessions": closes[0] / closes[21] - 1 if len(closes) > 21 else None}
        news = [(str(r["created_at"])[:16], sanitize_lines(str(r["headline"])[:200]),
                 (float(r["positive"]) - float(r["negative"])) if r["positive"] is not None else None)
                for r in await self.db.query(_NEWS_SQL, ticker) or []]
        similar = await self._similar(str(message.get("trigger_event_id") or ""))
        alert = str(message.get("summary_headline") or message.get("rule_name") or "an alert")[:200]
        # The rank is not a fact here: it is the prior an.combine applies to the
        # answer. Shown as well, it led most rationales and was counted twice;
        # telling the model not to count it again did not stop that (30 Oct 2026).
        fact_lines = an.facts(ticker, None, "monthly", moves, news, similar, alert,
                              await self._context(raw) + await self._case_facts(raw, ticker) + await self._matrix_facts(raw, ticker))
        if self.name == an.ONE_SAMPLE_AGENT and samples_for(self.name) == 1:
            await self._mark_one_sample_series(raw)
        if self._batcher is not None:
            samples = await self._batcher.submit(ticker, {"message": message, "facts": fact_lines}) or []
        else:
            samples = await self._samples(message, ticker, fact_lines)
        got = an.combine(samples, an.prior_from_percentile(rank))
        if got is None:
            return None
        direction, conviction, p = got
        # A stock that has already jumped today is priced now: from yesterday's close the recorder refuses a move over 15%, and the live
        # verdict would count the move that prompted the call.
        entry = (await self._quote(raw, ticker) if shock else None) or closes[0]
        await self.record_prediction(ticker=ticker, direction=direction, conviction=conviction,
                                     entry_price=entry, time_horizon_hours=an.HORIZON_HOURS,
                                     strategy="analyst_shock" if shock else "analyst",
                                     min_cap_usd=SHOCK_MIN_CAP_USD if shock else DEFAULT_MIN_MARKET_CAP_USD)
        out = {"agent": self.name, "ticker": ticker, "direction": direction, "conviction": conviction, "p_beat_market": p,
               "samples": len(samples), "prior": round(an.prior_from_percentile(rank), 4), "rank": rank,
               # 2 from 29 Nov 2026: each sample is its own model call. Before, samples 2 and 3 came from the 5-minute answer cache, so
               # views and grades across that date are not one series.
               "sample_version": 2,
               "rationale": an.shown_reason(samples, an.prior_from_percentile(rank), p),
               "alert": alert, "at": datetime.now(timezone.utc).isoformat()}
        try:
            await raw.lpush(VIEWS_KEY, json.dumps(out))
            await raw.ltrim(VIEWS_KEY, 0, 199)
        except Exception as e:
            swallowed("agents.analyst.views", e, self.logger)
        return out

    async def _quote(self, raw: Any, ticker: str) -> Optional[float]:
        """The stock's latest cached price, or None."""
        try:
            return parse_quote(await raw.get(quote_key(ticker)))
        except Exception as e:
            swallowed("agents.analyst.quote", e, self.logger)
            return None

    async def _mark_one_sample_series(self, raw: Any) -> None:
        """When the one-sample series began, written once, before its first call is asked. A failed write is counted and retried on the next call."""
        try:
            await raw.set(an.ONE_SAMPLE_SINCE_KEY, datetime.now(timezone.utc).isoformat(), nx=True)
        except Exception as e:
            swallowed("agents.analyst.mark_series", e, self.logger)

    async def _samples(self, message: Dict[str, Any], ticker: str, fact_lines: List[str]) -> List[Dict[str, Any]]:
        """SAMPLES answers for one stock, each kept only if it cites facts it was given."""
        system, user = an.prompt(ticker, fact_lines)
        samples: List[Dict[str, Any]] = []
        for _ in range(samples_for(self.name)):
            try:
                view = await self._execute_with_telemetry(message, system, user, schema=an.AnalystView,
                                                          temperature=0.7, model=self.model, num_predict=300, cache_ttl=0)
            except InferenceShed:
                break
            except Exception as e:
                swallowed("agents.analyst.sample", e, self.logger)
                continue
            v = view.model_dump() if hasattr(view, "model_dump") else dict(view or {})
            if an.verified(v, len(fact_lines)):
                samples.append(v)
        return samples

    async def _sample_batch(self, items: List[Tuple[str, Dict[str, Any]]]) -> Dict[str, List[Dict[str, Any]]]:
        """SAMPLES answers for each queued stock, one call per sample for all of
        them; {ticker: verified samples}. One stock alone is asked as before."""
        if not items:
            return {}
        if len(items) == 1:
            ticker, item = items[0]
            return {ticker: await self._samples(item["message"], ticker, item["facts"])}
        facts = {t: item["facts"] for t, item in items}
        system, user = an.batch_prompt(list(facts.items()))
        # A chosen big mover leads the batch: the budget ranks a call by its message, and that stock has been ranked already.
        lead = next((i["message"] for _, i in items if i["message"].get("selected")), items[0][1]["message"])
        out: Dict[str, List[Dict[str, Any]]] = {t: [] for t in facts}
        for _ in range(samples_for(self.name)):
            try:
                batch = await self._execute_with_telemetry(lead, system, user, schema=an.AnalystBatch,
                                                           temperature=0.7, model=self.model,
                                                           num_predict=200 + 220 * len(items), cache_ttl=0)
            except InferenceShed:
                break
            except Exception as e:
                swallowed("agents.analyst.batch_sample", e, self.logger)
                continue
            seen = set()
            for view in (batch.views if batch else []):
                t = str(view.ticker).upper()
                v = view.model_dump()
                if t in facts and t not in seen and an.verified(v, len(facts[t])):
                    seen.add(t)
                    out[t].append(v)
        return out

    async def _case_facts(self, raw: Any, ticker: str) -> List[str]:
        """The stock's case file (shared/utils/case_file.py), the kinds this
        agent does not already gather: alerts with their family's grade,
        features, customers and the hosted headline read. Absent when no
        file has been built for the stock."""
        try:
            case = json.loads(await raw.get(cf.CASE_KEY.format(ticker=ticker)) or "null")
        except (TypeError, ValueError):
            return []
        if not isinstance(case, dict):
            return []
        keep = [f for f in cf.readable(case)["facts"] if f.get("kind") in ("alert", "feature", "customer", "osint", "subject")
                or (f.get("kind") == "news" and str(f.get("text", "")).startswith("Hosted model read"))]
        return [f"{f['text']} (as of {f['as_of']})" for f in keep][:CASE_FACTS_MAX]

    async def _matrix_facts(self, raw: Any, ticker: str) -> List[str]:
        """The stock's options, short-interest, insider, filing-reaction and trading-cost readings from the dossier engine's signal matrix
        (added 28 Nov 2026: forecasts made before and after saw different facts). The model rank is left out, as elsewhere: it is the prior."""
        try:
            doc = json.loads(await raw.hget(SIGNAL_MATRIX_KEY, ticker) or "null")
        except Exception as e:
            swallowed("agents.analyst.matrix", e, self.logger)
            return []
        return an.matrix_facts(doc if isinstance(doc, dict) else {}, MATRIX_FACTS_MAX)

    async def _context(self, raw: Any) -> List[str]:
        """Market-wide facts worth the tokens: geopolitical risk & corroborated Country Risk Index, when elevated."""
        out: List[str] = []
        try:
            s = json.loads(await raw.get(gpr.LATEST_KEY) or "null")
            line = gpr.fact(s) if isinstance(s, dict) and s.get("elevated") else None
            if line:
                out.append(line)
        except (TypeError, ValueError) as e:
            swallowed("agents.analyst.context_gpr", e, self.logger)
        try:
            cr = json.loads(await raw.get(country_risk.COUNTRY_RISK_KEY) or "null")
            cr_line = gpr.country_risk_fact(cr) if isinstance(cr, dict) else None
            if cr_line:
                out.append(cr_line)
        except (TypeError, ValueError) as e:
            swallowed("agents.analyst.context_country_risk", e, self.logger)
        return out + await self._market_consensus(raw)

    async def _retired(self, raw: Any) -> set:
        """Rule families graded uninformative (producer_grades), cached 10 minutes."""
        now = datetime.now(timezone.utc).timestamp()
        cached = getattr(self, "_retired_cache", None)
        if cached and now - cached[0] < 600:
            return cached[1]
        try:
            blob = await raw.get(PRODUCER_GRADES_KEY)
            retired = pg.uninformative_rules(json.loads(blob)) if blob else set()
        except Exception as e:
            swallowed("agents.analyst.retired", e, self.logger)
            retired = set()
        self._retired_cache = (now, retired)
        return retired

    async def _market_consensus(self, raw: Any) -> List[str]:
        """Prediction-market medians for macro releases due within the analyst's
        horizon. The markets collected are macro (Fed, CPI, payrolls, claims,
        oil), not per-stock, so they are context, not a prior for the stock."""
        try:
            snaps = await raw.hgetall(KALSHI_CONSENSUS_KEY) or {}
        except Exception as e:
            swallowed("agents.analyst.consensus", e, self.logger)
            return []
        now = datetime.now(timezone.utc)
        out: List[str] = []
        for v in snaps.values():
            try:
                s = json.loads(v.decode() if isinstance(v, bytes) else v)
                close = datetime.fromisoformat(str(s["close_time"]).replace("Z", "+00:00"))
            except (ValueError, KeyError, TypeError):
                continue
            if now <= close <= now + timedelta(hours=an.HORIZON_HOURS):
                out.append(f"Prediction markets price the {s['indicator'].replace('_', ' ').lower()} release due "
                           f"{close:%d %b} at a median of {s['median']}.")
        return sorted(out)[:3]

    async def _rank(self, raw: Any, ticker: str) -> Optional[float]:
        from shared.utils.signal_store import factor_scores_key

        try:
            scores = json.loads(await raw.get(factor_scores_key("monthly")) or "{}")
        except (TypeError, ValueError):
            return None
        pct = (scores.get(ticker) or {}).get("percentile")
        if pct is None and not scores:
            # The live ranks lapse when a model run is late; the last stored ones stand in.
            rows = await self.db.query(_STORED_RANK_SQL, ticker) or []
            pct = rows[0]["percentile"] if rows else None
        return float(pct) if pct is not None else None

    async def _similar(self, event_id: str, k: int = 4) -> List[Tuple[str, str, str]]:
        """The past events nearest the alert's trigger in the event memory."""
        if not event_id:
            return []
        body = {"positive": [event_id], "limit": k + 4, "with_payload": True}
        try:
            session = getattr(self, "_session", None)
            if session is None or session.closed:          # dispatched outside run(): open the agent's own once and keep it
                session = self._session = aiohttp.ClientSession()
            async with session.post(f"{QDRANT_URL}/collections/{QDRANT_COLLECTION}/points/recommend", json=body,
                                    timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status != 200:
                    return []
                pts = (await resp.json()).get("result") or []
        except Exception as e:
            swallowed("agents.analyst.similar", e, self.logger)
            return []
        out = []
        for p in pts:
            pl = p.get("payload") or {}
            if pl.get("headline"):
                out.append((str(pl.get("occurred_at") or "")[:10], str(pl.get("entity_name") or pl.get("entity_id") or ""),
                            str(pl["headline"])[:160]))
        return out[:k]


__all__ = ["AnalystAgent", "DAILY_CAP", "SAMPLES"]
