"""
services/reasoning/research_pack_builder.py

Reads what shared/utils/research_pack.py needs for one scenario. Each source is read on its own under a time limit: one that fails is
named in the pack as unread. No model call. services/reasoning/scenario_research.py calls it after a scenario is saved and sent.
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple

from services.agents import regime_annotation
from shared.utils import evidence_bundle as eb
from shared.utils import reasoning_switches
from shared.utils import research_pack as rpk
from shared.utils.instrument_reach import EXPOSES_PREFIX, exposure_tags
from shared.utils.quiet_failures import swallowed
from shared.utils.signal_store import FACTOR_REPORT_KEY, FACTOR_SCORES_KEY, PRODUCER_GRADES_KEY
from shared.utils.stock_peers import clean_ticker

logger = logging.getLogger("reasoning.research_pack")

WRITER_INPUT_VERSION = 4        # 4 (24 Dec 2026): 18,000 characters, longer headlines, and no precedents drawn from the tracker's labels
SECTION_TIMEOUT_SEC = 10.0
BAR_DAYS = 420                  # enough for a 52-week range
MAX_EVENTS = 60
EVENT_DAYS = 10                 # events are looked up by id inside this window, so the search stays in recent chunks

_BARS_SQL = ("SELECT ticker, day, close, volume FROM daily_bars WHERE ticker = ANY($1::text[]) AND day >= $2::date AND close > 0 "
             "ORDER BY ticker, day")
_EARNINGS_SQL = ("SELECT DISTINCT ON (ticker) ticker, report_date, hour, eps_estimate FROM earnings_estimates "
                 "WHERE ticker = ANY($1::text[]) AND report_date >= $2::date AND eps_actual IS NULL ORDER BY ticker, report_date, snap_day DESC")
_NEWS_SQL = ("SELECT ticker, count(*) AS n, avg(score) AS mean FROM stock_news_llm "
             "WHERE ticker = ANY($1::text[]) AND created_at > $2::timestamptz GROUP BY ticker")
_EVENTS_SQL = ("SELECT event_id, type, headline, region, anomaly_score, occurred_at FROM events "
               "WHERE event_id = ANY($1::uuid[]) AND occurred_at > $2::timestamptz LIMIT $3")


def subjects(entity_ids: Sequence[str], primary: Optional[str]) -> List[str]:
    """The cluster's entities that are written like stock symbols, the primary first."""
    ordered = ([primary] if primary else []) + list(entity_ids or [])
    return list(dict.fromkeys(t for t in (clean_ticker(str(e)) for e in ordered) if t))[:rpk.MAX_TICKERS]


def _event_ids(cluster: Any) -> List[str]:
    out = []
    for e in [cluster.trigger_event_id, *(cluster.supporting_event_ids or [])]:
        try:
            out.append(str(uuid.UUID(str(e))))
        except (TypeError, ValueError):
            continue
    return list(dict.fromkeys(out))[:MAX_EVENTS]


def _json(blob: Any) -> Any:
    if not blob:
        return None
    return json.loads(blob.decode() if isinstance(blob, bytes) else blob)


async def build_for(db: Any, redis: Any, cluster: Any, scenario: Any, now: Optional[datetime] = None) -> Dict[str, Any]:
    now = now or datetime.now(timezone.utc)
    raw = getattr(redis, "raw", redis)
    unread: List[str] = []

    async def read(name: str, make: Callable[[], Awaitable[Any]], empty: Any) -> Any:
        try:
            return await asyncio.wait_for(make(), SECTION_TIMEOUT_SEC)
        except Exception as exc:
            swallowed(f"reasoning.research_pack.{name}", exc, logger)
            unread.append(name)
            return empty

    # A stock symbol is only tried for a cluster about markets: "LA" or "SA" in a shipping cluster is a place, not a company.
    domain = str(getattr(cluster, "primary_domain", "") or "").lower()
    own = (
        subjects(cluster.entity_ids, cluster.primary_entity_id)
        if domain in ("financial", "tradfi", "equity", "cross_asset", "macro", "cross_domain")
        else []
    )
    exposed = [t for t in (clean_ticker(tag[len(EXPOSES_PREFIX):]) for tag in exposure_tags(cluster.tags)) if t]
    wanted = list(dict.fromkeys([*own, *exposed[:rpk.MAX_TICKERS]]))

    bars: Dict[str, List[Tuple[Any, float, Optional[float]]]] = {}
    contexts: Dict[str, Dict[str, Any]] = {t: {} for t in wanted}
    if wanted:
        async def read_bars() -> None:
            rows = await db.query(_BARS_SQL, [*wanted, rpk.MARKET], (now - timedelta(days=BAR_DAYS)).date()) or []
            for r in rows:
                day = r["day"] if not isinstance(r["day"], str) else datetime.fromisoformat(r["day"]).date()
                bars.setdefault(r["ticker"], []).append((day, float(r["close"]), None if r["volume"] is None else float(r["volume"])))

        async def read_earnings() -> None:
            for r in await db.query(_EARNINGS_SQL, wanted, now.date()) or []:
                contexts[r["ticker"]]["next_earnings"] = {"date": str(r["report_date"])[:10], "when": r.get("hour") or None,
                                                          "eps_estimate": r.get("eps_estimate")}

        async def read_news() -> None:
            for r in await db.query(_NEWS_SQL, wanted, now - timedelta(days=30)) or []:
                contexts[r["ticker"]]["news_30d"] = {"headlines": int(r["n"]), "mean_read": round(float(r["mean"] or 0.0), 2)}

        async def read_model() -> None:
            scores, report = _json(await raw.get(FACTOR_SCORES_KEY)), _json(await raw.get(FACTOR_REPORT_KEY)) or {}
            for t in wanted:
                row = eb.model_row(scores, t, report.get("as_of"))
                if row:
                    contexts[t]["model_rank"] = row

        async def read_filings_and_positions() -> None:
            for t in wanted:
                pk = await regime_annotation.build_packet(db, t, now, 0.0, None)
                if pk.adverse_8k_items or pk.catalyst_8k_items:
                    contexts[t]["filings_8k"] = {"adverse": pk.adverse_8k_items, "other_catalysts": pk.catalyst_8k_items, "days": 5}
                if pk.insider_net is not None:
                    contexts[t]["insider_cluster_14d"] = {1.0: "buying", -1.0: "selling"}.get(pk.insider_net, "mixed")
                if pk.days_to_cover is not None:
                    contexts[t]["short_days_to_cover"] = round(pk.days_to_cover, 1)

        await read("prices", read_bars, None)
        await read("earnings dates", read_earnings, None)
        await read("news reads", read_news, None)
        await read("model ranks", read_model, None)
        await read("filings, insiders and short interest", read_filings_and_positions, None)

    async def read_track() -> List[Dict[str, Any]]:
        return eb.grades_for([cluster.rule_name], _json(await raw.get(PRODUCER_GRADES_KEY)), _family)

    async def read_events() -> List[Dict[str, Any]]:
        ids = _event_ids(cluster)
        return list(await db.query(_EVENTS_SQL, ids, now - timedelta(days=EVENT_DAYS), MAX_EVENTS) or []) if ids else []

    track = await read("track record", read_track, [])
    events = await read("events", read_events, [])
    provenance = {"scenario_id": str(scenario.scenario_id), "correlation_id": str(cluster.correlation_id),
                  "trace_id": str(scenario.trace_id), "same_trace_as_correlation": str(scenario.trace_id) == str(cluster.trace_id),
                  "rule": cluster.rule_name, "rule_id": cluster.rule_id, "trigger_event_id": str(cluster.trigger_event_id or ""),
                  "supporting_events": len(cluster.supporting_event_ids or []),
                  # 2 since 30 Nov 2026: the writer is given the alert's headline, cited lines and measurements.
                  # 3 since 23 Dec 2026: stock facts, and a hosted writer's evidence is no longer cut to 512 characters.
                  "writer_input_version": WRITER_INPUT_VERSION,
                  # Prompt changes switched on by the owner: such scenarios are a series of their own in both prompt comparisons.
                  **({"writer_switches": switched} if (switched := reasoning_switches.in_prompt()) else {})}
    return rpk.build(now=now, provenance=provenance, tickers=own, exposed=exposed, bars=bars, contexts=contexts, track=track,
                     events=events, unread=unread)


def _family(name: str) -> str:
    from shared.utils.producer_grades import rule_family

    return rule_family(name)


__all__ = ["build_for", "clean_ticker", "subjects"]
