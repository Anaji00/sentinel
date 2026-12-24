"""Asks the stock agent's question again with a fuller evidence card, beside the live answer (shared/utils/fuller_card.py; table agent_fuller_answers).

  trigger     a live answer of the stock agent, at most once a stock a day and STOCK_CORR_FULLER_PER_DAY stocks a day (default 8)
  starts      only when AGENT_DECEMBER_READ_DONE=1, so it cannot take quota from the calls the late-December read is judged on
  admission   the hosted model that gave the live answer, with HOSTED_RESERVE of every limit left for others; never a local model, one attempt, no retry
  reads       correlations, filing extracts, 8-K text of filings the live feed published, the subject board, headlines, daily closes
  consumer    the daily agent report (services/agents/call_horizons_job.py). No bulletin, prediction, graph edge, alert or prompt reads it
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import datetime
from typing import Any, Callable, Dict, List, Mapping, NamedTuple, Optional, Sequence

from services.agents.figure_log import record_figures
from shared.utils import fact_check, hosted_llm
from shared.utils import fuller_card as fc
from shared.utils import stock_evidence as se
from shared.utils.alert_citations import moment
from shared.utils.call_horizons import december_read_done
from shared.utils.filing_extract import EXTRACT_SOURCE
from shared.utils.inference_budget import InferenceShed
from shared.utils.market_session import eastern_now
from shared.utils.ollama import before_local_inference, last_answered_by
from shared.utils.quant_patterns import day_of
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.subject_readings import BOARD_KEY

logger = logging.getLogger("agents.fuller_answer")

PER_DAY = int(os.getenv("STOCK_CORR_FULLER_PER_DAY") or "8")
HOSTED_RESERVE = 0.5
CALL_TOKENS = 4000
DAY_KEY = "sentinel:stock_corr:fuller:{day}"           # the stocks asked that day
_CLOSES_SQL = "SELECT ticker, day, close FROM daily_bars WHERE ticker = ANY($1::text[]) AND day > CURRENT_DATE - 140 AND close > 0"
_ALERTS_SQL = """
    SELECT rule_name, detected_at AS at, metrics_summary->'evidence' AS evidence FROM correlations
    WHERE primary_entity_id = $1 AND detected_at > NOW() - INTERVAL '3 days'
      AND rule_id IS DISTINCT FROM 'USER_SCENARIO_REQUEST' AND coalesce(rule_id, '') NOT LIKE 'PATTERN\\_%'
    ORDER BY alert_tier DESC, detected_at DESC LIMIT 3
"""
_GUIDANCE_SQL = """
    SELECT created_at AS at, summary, financial_data->>'direction' AS direction FROM events
    WHERE type = 'filing' AND source = $2 AND primary_entity_id = $1 AND created_at > NOW() - INTERVAL '90 days'
      AND financial_data->>'kind' = 'guidance' AND financial_data->>'direction' IN ('raised', 'lowered', 'maintained', 'initiated', 'stated')
    ORDER BY created_at DESC LIMIT 1
"""
_FILINGS_SQL = """
    SELECT coalesce(filed_at, first_seen_at) AS at, item_text, release_text FROM eight_k_filings
    WHERE ticker = ANY($1::text[]) AND text_status = 'stored' AND live_ticker IS NOT NULL AND coalesce(filed_at, first_seen_at) > NOW() - INTERVAL '10 days'
    ORDER BY 1 DESC LIMIT 2
"""
_NEWS_SQL = """
    SELECT headline, created_at AS at FROM stock_news
    WHERE $1 = ANY(symbols) AND created_at > NOW() - INTERVAL '3 days' ORDER BY created_at DESC LIMIT 3
"""
_INSERT_SQL = """
    INSERT INTO agent_fuller_answers (made_at, ticker, macro, arm, live_direction, live_conviction, live_answered_by, direction, conviction, answered_by,
                                      cited, added, rationale)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::text[], $12::text[], $13)
"""


class Asked(NamedTuple):
    """What the live call was asked and what it answered, after its own checks."""
    ticker: str
    macro: str
    system: str
    prompt: str
    card: Sequence[Mapping[str, str]]
    direction: str
    conviction: float
    answered_by: Optional[str]
    at: datetime


async def _no_local() -> None:
    raise InferenceShed("fuller_answer", "local")


async def _open(raw: Any, key: str, ticker: str) -> bool:
    return int(await raw.scard(key) or 0) < PER_DAY and not await raw.sismember(key, ticker)


async def _claim(raw: Any, key: str, ticker: str) -> bool:
    """One of the day's places for this stock. A failed call keeps it: the quota was spent."""
    if not await raw.sadd(key, ticker):
        return False
    await raw.expire(key, 2 * 86400)
    return True


async def _full_card(read: Callable[..., Any], raw: Any, asked: Asked) -> List[Dict[str, str]]:
    closes, alerts, guidance, filings, news, blob = await asyncio.gather(
        read("fuller_closes", _CLOSES_SQL, [asked.ticker, "SPY"]), read("fuller_alerts", _ALERTS_SQL, asked.ticker),
        read("fuller_guidance", _GUIDANCE_SQL, asked.ticker, EXTRACT_SOURCE), read("fuller_filings", _FILINGS_SQL, _filing_symbols(asked.ticker)),
        read("fuller_news", _NEWS_SQL, asked.ticker), raw.get(BOARD_KEY))

    def dated(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
        return [{**r, "at": at} for r in rows if (at := moment(r["at"])) is not None]

    def series(ticker: str) -> Dict[Any, float]:
        return fc.closes_of((day_of(r["day"]), r["close"]) for r in closes if r["ticker"] == ticker)

    board = next((s for s in json.loads(blob or "{}").get("subjects") or [] if s.get("subject") == f"stock:{asked.ticker.upper()}"), None)
    return fc.extend(asked.card, series(asked.ticker), series("SPY"), alerts=[{**a, "evidence": as_map(a["evidence"])} for a in dated(alerts)],
                     guidance=next(iter(dated(guidance)), None), filings=[{**f, "item_text": as_map(f["item_text"])} for f in dated(filings)],
                     board=board, headlines=dated(news))


def as_map(value: Any) -> Dict[str, Any]:
    value = json.loads(value) if isinstance(value, (str, bytes)) and value else value
    return dict(value) if isinstance(value, Mapping) else {}


def _filing_symbols(ticker: str) -> List[str]:
    """The filings table writes a share class as BRK-B and the price tables as BRK.B."""
    return sorted({ticker, ticker.replace(".", "-")})


async def ask(agent: Any, asked: Asked, schema: Any, num_predict: int) -> Optional[str]:
    """Asks once and stores the answer. The arm that ran, or None when nothing was asked or stored."""
    raw, llm, model = agent.redis.raw, agent._llm, asked.answered_by or ""
    if PER_DAY <= 0 or not december_read_done() or llm is None or not hosted_llm.is_hosted(model) or llm.is_circuit_open(model):
        return None
    today = eastern_now(asked.at).date()
    key = DAY_KEY.format(day=today.isoformat())
    if not await _open(raw, key, asked.ticker):
        return None
    # Both arms need something to add, so that they are asked about the same sort of stock; the control then keeps the live card.
    arm, card = fc.arm_for(asked.ticker, today), await _full_card(agent._read, raw, asked)
    if not fc.added(card):
        dropped("agents.fuller_answer.nothing_to_add", "no other layer knows more about the stock; the second question is not asked", logger)
        return None
    if arm == fc.REPEAT:
        card = list(asked.card)
    shown = se.card_lines(asked.card)
    if not shown or asked.prompt.count(shown) != 1:
        dropped("agents.fuller_answer.no_card", "the live question holds no evidence card to replace", logger)
        return None
    if not await hosted_llm.has_capacity(raw, model, tokens=CALL_TOKENS, reserve=HOSTED_RESERVE):
        dropped("agents.fuller_answer.no_spare_quota", "no spare hosted quota for the shadow question", logger)
        return None
    if not await _claim(raw, key, asked.ticker):
        return None
    prompt = asked.prompt.replace(shown, se.card_lines(card))
    gate = before_local_inference.set(_no_local)
    try:
        got = await llm.infer(system_prompt=asked.system, user_prompt=prompt, schema=schema, temperature=0.2, model=model, fallback_model=None,
                              max_retries=1, num_predict=num_predict, cache_ttl=0)
    finally:
        before_local_inference.reset(gate)
    await record_figures(agent.db, "fuller_answer", got, prompt, f"{asked.ticker}:{today}")
    # The live answer's own rules: a direction needs evidence on the card and figures that are in the question.
    cited = se.known_citations(got.evidence_for, card)
    direction = got.expected_direction if cited else "neutral"
    text = f"{got.agentic_rationale} {got.transmission_channel} {got.key_risk} {got.invalidation}"
    if direction != "neutral" and not fact_check.check(text, prompt, []).numbers_ok:
        direction = "neutral"
    await agent.db.execute(_INSERT_SQL, asked.at, asked.ticker, asked.macro, arm, asked.direction, asked.conviction, asked.answered_by, direction,
                           se.capped_conviction(got.conviction), last_answered_by.get(), se.cited_kinds(cited, card), fc.added(card),
                           got.agentic_rationale[:2000])
    return arm


async def ask_beside(agent: Any, asked: Asked, schema: Any, num_predict: int) -> None:
    """`ask` as a detached task: whatever happens to it, the live answer is already out."""
    try:
        arm = await ask(agent, asked, schema, num_predict)
        if arm:
            logger.info("Shadow question (%s card) answered for %s", arm, asked.ticker)
    except InferenceShed:
        dropped("agents.fuller_answer.hosted_refused", "the hosted model did not take the shadow question; the local one is never used", logger)
    except Exception as exc:
        swallowed("agents.fuller_answer.ask", exc, logger, detail=asked.ticker)


__all__ = ["Asked", "PER_DAY", "ask", "ask_beside"]
