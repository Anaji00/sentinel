"""
services/reasoning/context_builder.py
 
Assembles the full context package sent to Claude for scenario generation.
 
Takes a CorrelationCluster and fetches everything needed:
  - The trigger event and all supporting events (from TimescaleDB)
  - Entity ownership chains (from Neo4j)
  - Historical pattern matches (from pattern_library)
  - Recent relevant headlines
 
Output is a structured dict that scenario_generator.py passes to Claude.
"""

import json
import time
import uuid
import math
import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Any, Optional, Tuple
 
from shared.db import get_neo4j, get_redis
from shared.models import CorrelationCluster
from shared.models.events import UNRATED_EDGE_CONFIDENCE
from shared.utils.instrument_reach import (
    exposed_commodities, exposed_equities, exposure_chain, exposure_lines,
)
from shared.utils.graph_lookup import edge_epoch_seconds, prefer_instruments
from shared.utils import market_expiry, reasoning_switches, stock_brief, stock_section_trial
from shared.utils.ownership import SPLIT_DATES_KEY, current_holders, holders_line
from shared.utils.producer_grades import graded_name, is_uninformative, rule_family, uninformative_rules
from services.reasoning import subject_evidence
from shared.utils.entity_resolution import load_aliases
from shared.utils.context_picks import LINK_PRIORITY, brief_is_about, bulletin_is_about, name_pattern
from shared.utils.discovery import company_names
from shared.utils.quiet_failures import swallowed
from shared.utils.signal_store import PRODUCER_GRADES_KEY
from shared.utils.score_rescale import adv_usd
from shared.utils.scenario_sources import BREAKING_RULE_ID
from shared.utils.untrusted_text import sanitize_untrusted

# Edges one entity may contribute to the graph context: the strongest and most recently updated, so a hub (NVDA has 197) cannot crowd out the other entities in the 100-row cap.
GRAPH_EDGES_PER_ENTITY = 25
 
logger = logging.getLogger("reasoning.context")

def _money(value) -> str:
    """A dollar figure at a unit that shows it."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return ""
    if not math.isfinite(v):
        return ""
    if v >= 1e9:
        return f"${v / 1e9:.1f}B"
    if v >= 1e6:
        return f"${v / 1e6:.1f}M"
    if v >= 1e3:
        return f"${v / 1e3:.0f}k"
    return f"${v:.0f}"


# Events that say how much of a stock changed hands, and so need the usual day beside them.
_TRADED_TYPES = frozenset({"equity_block", "market_anomaly"})
_USUAL_DAY_SQL = """
    SELECT ticker, close, volume FROM daily_bars
    WHERE ticker = ANY($1::text[]) AND day < CURRENT_DATE AND day > CURRENT_DATE - 35 ORDER BY ticker, day
"""


def _traded_ticker(evt: object) -> str:
    """The stock whose trading an event reports; empty for any other event."""
    fin = evt.get("financial_data") if isinstance(evt, dict) and evt.get("type") in _TRADED_TYPES else None
    return str(fin.get("ticker") or "").upper() if isinstance(fin, dict) else ""


def _financial_facts(evt: dict, usual_day: Optional[Dict[str, float]] = None) -> str:
    """The structured facts a headline does not carry.

    Deliberately terse. This is appended to every financial row in a prompt
    already cut to a character budget, so it earns its space by carrying only
    what the prose cannot: sector, because contagion runs along it; notional,
    because premium is what a position cost and notional is what it controls,
    and on a live sweep the two differed by 34x; and strike and expiry, because
    a directional bet is not readable without them.
    """
    fin = evt.get("financial_data") or {}
    if not isinstance(fin, dict):
        return ""

    parts = []
    sector = fin.get("sector")
    if sector:
        parts.append(str(sector)[:18])

    # Appended only if it formats. A truthy-but-unparseable value such as the
    # string "abc" otherwise yields a bare "notional " that tells the model
    # less than nothing.
    notional = _money(fin.get("notional_usd"))
    if notional:
        parts.append(f"notional {notional}")

    # Only under SCENARIO_TRADE_SIZE, which is what passes `usual_day`: "$0.23M" alone was read as the day's trading.
    if usual_day is not None:
        if evt.get("type") == "equity_block":
            parts.append("one trade, not the day's volume")
        usual = _money(usual_day.get(_traded_ticker(evt)))
        if usual:
            parts.append(f"usually trades {usual} a day")

    strike, expiry = fin.get("strike"), fin.get("expiry")
    try:
        if strike is not None and expiry:
            parts.append(f"K{float(strike):g}@{str(expiry)[:10]}")
    except (TypeError, ValueError) as _exc:
        swallowed("reasoning.context_builder._financial_facts", _exc, logger)

    iv = fin.get("implied_volatility")
    if iv:
        try:
            parts.append(f"IV{float(iv) * 100:.0f}%")
        except (TypeError, ValueError) as _exc:
            swallowed("reasoning.context_builder._financial_facts", _exc, logger)

    # Who initiated the trade, inferred at enrichment. Without it a sale at the bid
    # and a purchase at the offer read the same; absent when no side could be read.
    tags = evt.get("tags") or []
    if "buyer_initiated" in tags or "aggressor_buy" in tags:
        parts.append("buyer-initiated (inferred)")
    elif "seller_initiated" in tags or "aggressor_sell" in tags:
        parts.append("seller-initiated (inferred)")

    return f" [{'; '.join(parts)}]" if parts else ""


# Below this an agent's hit rate is noise.
MIN_GRADED_CALLS = 20


# Kinds of event tagged with the subject in the last day (the shadow count above).
_SAME_SUBJECT_SQL = """
    SELECT DISTINCT type FROM events WHERE occurred_at > now() - interval '24 hours' AND tags && $1::text[]
"""


_MARKET_DOMAINS = frozenset({"financial", "tradfi", "equity", "cross_asset", "macro", "cross_domain"})
_CARDS_SQL = """
    SELECT DISTINCT ON (ticker) ticker, day, card FROM stock_numbers_daily
    WHERE ticker = ANY($1::text[]) AND day >= CURRENT_DATE - $2::int ORDER BY ticker, day DESC
"""


class ContextBuilder:
    def __init__(self, db_client):
        # Timescale is a thread-pooled async client now
        self._db = db_client

    async def _same_subject_shadow(self, cluster: CorrelationCluster, events: List[Dict[str, Any]]) -> None:
        """Shadow only (15 Dec 2026): how many kinds of event tagged with this subject in the last 24 hours the writer is not
        shown. Counted per day, never put in the prompt; promoted only as registered in
        reports/Downstream proposals pre-registration - 15 Dec.md (item 2)."""
        subject = str(cluster.primary_entity_id or "").strip().upper()
        if not subject:
            return
        try:
            rows = await self._db.query(_SAME_SUBJECT_SQL, [f"subject:stock:{subject}", f"subject:market:{subject}"]) or []
            shown = {str(e.get("type") or "") for e in events if isinstance(e, dict)}
            extra = sorted({str(r["type"]) for r in rows} - shown)
            from shared.db import get_redis
            raw = getattr(await get_redis(), "raw", None)
            if raw is None:
                return
            key = f"sentinel:reasoning:same_subject_shadow:{datetime.now(timezone.utc).date().isoformat()}"
            await raw.hincrby(key, "built", 1)
            if extra:
                await raw.hincrby(key, "with_extra", 1)
                await raw.hincrby(key, "extra_kinds", len(extra))
            await raw.expire(key, 30 * 86400)
        except Exception as exc:
            swallowed("reasoning.same_subject_shadow", exc, logger)

    # Converted core build orchestrator to async
    async def build(self, cluster: CorrelationCluster) -> Dict[str, Any]:
        """Build the full context dict for a correlation cluster."""
        # Await async database calls directly
        trigger, supporting, recent_news = await asyncio.gather(
            self._fetch_event(cluster.trigger_event_id),
            self._fetch_events(cluster.supporting_event_ids),
            self._fetch_recent_news(cluster)
        )
        if reasoning_switches.on(reasoning_switches.NO_EXPIRED_BETS):
            # The trigger stays: the generator refuses the scenario when that one is over.
            supporting = [e for e in supporting or [] if not market_expiry.event_expired(e, datetime.now(timezone.utc))]
        
        # Natively await asynchronous Redis/Neo4j graph calls
        entity_graph = await self._fetch_entity_graph(cluster.entity_ids)
        agent_intel = await self._fetch_agent_intel(cluster)
        active_bulletins = await self._fetch_active_bulletins(cluster.entity_ids)
        consensus_report = await self._fetch_consensus_report()
        instrument_exposure, exposed_tickers = await self._fetch_instrument_exposure(cluster)
        # Direct equity clusters (insider/options/earnings/theme alerts) place tickers
        # in primary_entity_id / entity_ids rather than exposes:* tags; union them so
        # the stored facts below cover every equity cluster.
        from shared.utils.equities import asset_class
        direct_equities = [
            str(t).strip().upper()
            for t in ([getattr(cluster, "primary_entity_id", None)] + list(cluster.entity_ids or []))
            if t and asset_class(str(t).strip().upper()) == "equity"
        ]
        stock_tickers = list(dict.fromkeys(list(exposed_tickers or []) + direct_equities))

        # The alert's own companies first. Outside the markets a one or two letter subject ("LA", "SA") is a place, not a ticker.
        market = str(cluster.primary_domain or "").lower() in _MARKET_DOMAINS
        stock_facts = await self._fetch_stock_facts(
            [t for t in dict.fromkeys(direct_equities + list(exposed_tickers or [])) if market or len(t) >= 3 or t in (exposed_tickers or [])])

        related_alerts = await self._fetch_related_alerts(cluster)
        evidence = await subject_evidence.lines_for(
            self._db, list(dict.fromkeys([cluster.primary_entity_id] + list(cluster.entity_ids or []) + stock_tickers)),
            " ".join([str(cluster.description or "")] + [str(n) for n in cluster.entity_names or []] + list(cluster.tags or [])))

        all_events = ([trigger] if trigger else []) + (supporting or [])
        usual_day = await self._fetch_usual_day(all_events)
        compressed_events_table = self._compress_event_sequence(all_events, usual_day)
        await self._same_subject_shadow(cluster, all_events)
        
        return {
            "correlation": {
                "id": cluster.correlation_id,
                "rule": cluster.rule_name,
                "tier": cluster.alert_tier.value,
                "detected_at": cluster.detected_at.isoformat(),
                # Rule text can carry a feed's words (an alert description quotes the headline that fired it).
                "description": sanitize_untrusted(cluster.description, max_chars=600),
                # Tags carry names taken from feeds (an owner, a ship, a company).
                "tags": [sanitize_untrusted(t, max_chars=80) for t in cluster.tags or []],
            },
            "trigger_event": trigger,
            "supporting_events": supporting,
            "compressed_events_table": compressed_events_table,
            # Each row of that table with its event's id, for the evidence trail (shared/utils/evidence_trail.py). Not in the prompt.
            "event_rows": {self._compress_event_sequence([e], usual_day).split("\n")[-1]: str(e["event_id"])
                           for e in all_events if isinstance(e, dict) and e.get("event_id")},
            "entity_graph": entity_graph,
            # `historical_patterns` is gone from this dict.
            #
            # It was filled by a stub that returned [] and read by nobody: the
            # scenario generator never looked the key up, because the real
            # patterns reach it as a separate argument from
            # PatternLibrary.find_similar() in reasoning/main.py. Two dead ends
            # pointed at each other, and the key read as a populated one -- so a
            # future prompt rendering it would have told the model there are no
            # precedents while the precedents sat in the next argument.
            "recent_headlines": recent_news,
            "analysis_timestamp": datetime.now(timezone.utc).isoformat(),
            "agent_intel_briefs": agent_intel,
            "active_bulletins": active_bulletins,
            "consensus_analysis": consensus_report,
            "instrument_exposure": instrument_exposure,
            "exposed_tickers": exposed_tickers,
            "stock_facts": stock_facts,
            "related_alerts": related_alerts,
            "subject_evidence": evidence,
        }

    async def _with_records(self, bulletins: List[Dict]) -> List[Dict]:
        """Each bulletin with its agent's graded record of the last 30 days, so a poor caller is not read as a good one."""
        agents = sorted({str(b.get("agent_name")) for b in bulletins if b.get("agent_name")})
        if not agents:
            return bulletins
        try:
            rows = await self._db.query("""
                SELECT CASE WHEN agent_name LIKE '%.disagree' THEN split_part(agent_name, '.', 1) ELSE agent_name END AS agent, count(*) AS graded, avg(outcome_correct::int) AS hit_rate
                FROM agent_predictions
                -- An agent's own calls only. Its other side series (sympathy, evidence, baseline, shock) are other forecasters: pooled, they lent
                -- it a record it had not earned (24 Dec 2026). ".disagree" is its own calls on chosen pairs.
                WHERE (agent_name = ANY($1::text[]) OR (agent_name LIKE '%.disagree' AND split_part(agent_name, '.', 1) = ANY($1::text[])))
                  AND outcome_correct IS NOT NULL AND occurred_at > NOW() - INTERVAL '30 days'
                GROUP BY 1
            """, agents)
        except Exception as exc:
            swallowed("reasoning.context.agent_records", exc, logger)
            return bulletins
        records = {r["agent"]: f"right {float(r['hit_rate']):.0%} of {int(r['graded'])} graded calls in 30 days"
                   for r in rows or [] if int(r["graded"]) >= MIN_GRADED_CALLS}
        return [{**b, "agent_record": records.get(str(b.get("agent_name")), "not enough graded calls to say")} for b in bulletins]

    async def _retired_rules(self) -> set:
        try:
            redis = await get_redis()
            blob = await getattr(redis, "raw", redis).get(PRODUCER_GRADES_KEY)
            return uninformative_rules(json.loads(blob)) if blob else set()
        except Exception as exc:
            swallowed("reasoning.context.retired_rules", exc, logger)
            return set()

    async def _fetch_related_alerts(self, cluster: CorrelationCluster) -> List[str]:
        """What else alerted on this subject in two days, one line per kind of alert. The scenario saw only the one
        rule that fired, so it could not weigh it against the others (13 Dec 2026)."""
        subject = getattr(cluster, "primary_entity_id", None)
        if not subject:
            return []
        try:
            rows = await self._db.query("""
                SELECT rule_id, rule_name, summary_headline, detected_at, trigger_event_id::text AS trigger_event_id,
                       supporting_event_ids::text[] AS supporting_event_ids FROM correlations
                WHERE primary_entity_id = $1 AND correlation_id <> $2::uuid AND detected_at > NOW() - INTERVAL '48 hours'
                  AND rule_id IS DISTINCT FROM 'USER_SCENARIO_REQUEST' AND NOT starts_with(coalesce(rule_id, ''), 'PATTERN_')
                ORDER BY alert_tier DESC, detected_at DESC LIMIT 40
            """, str(subject), cluster.correlation_id)
        except Exception as exc:
            swallowed("reasoning.context.related_alerts", exc, logger)
            return []
        if cluster.rule_id == BREAKING_RULE_ID:
            # A headline alert on the story's own articles is that story again, and the prompt calls these lines separate detectors.
            told = {str(e) for e in (cluster.trigger_event_id, *cluster.supporting_event_ids)}
            rows = [r for r in rows or [] if told.isdisjoint([r.get("trigger_event_id"), *(r.get("supporting_event_ids") or ())])]
        retired = await self._retired_rules()
        lines: Dict[str, str] = {}
        for r in rows or []:
            family = rule_family(r["rule_name"])
            if is_uninformative(graded_name(r.get("rule_id"), r["rule_name"]), retired):
                continue
            if family != rule_family(cluster.rule_name) and family not in lines:
                text = sanitize_untrusted(r["summary_headline"] or r["rule_name"], max_chars=110)
                # The pool returns rows with times as ISO text.
                when = str(r["detected_at"]).replace("T", " ")[:16]
                lines[family] = f"- {when} {family}: {text}"
        return list(lines.values())[:6]

    async def _fetch_usual_day(self, events: List[Dict]) -> Optional[Dict[str, float]]:
        """Mean daily dollar volume of the stocks whose trades these events report; None while SCENARIO_TRADE_SIZE is off."""
        if not reasoning_switches.on(reasoning_switches.TRADE_SIZE):
            return None
        tickers = sorted({t for t in map(_traded_ticker, events) if t})
        if not tickers:
            return {}
        bars: Dict[str, List[Dict]] = {}
        try:
            for r in await self._db.query(_USUAL_DAY_SQL, tickers) or []:
                bars.setdefault(str(r["ticker"]).upper(), []).append(r)
        except Exception as exc:
            swallowed("reasoning.context_builder.usual_day", exc, logger)
            return {}
        means = {t: adv_usd([float(b["close"] or 0.0) for b in rows], [float(b["volume"] or 0.0) for b in rows]) for t, rows in bars.items()}
        return {t: mean for t, mean in means.items() if mean}

    def _compress_event_sequence(self, events: List[Dict], usual_day: Optional[Dict[str, float]] = None) -> str:
        """
        Hierarchical Context Compression:
        Summarizes prior event states into structured tables before prompt assembly
        to reduce context consumption while preserving situational facts.
        """
        if not events:
            return "No event sequence available."

        rows = [
            "| Timestamp (UTC) | Type | Source | Entity | Region | Core Detail | Anomaly Score |",
            "| --- | --- | --- | --- | --- | --- | --- |"
        ]

        for evt in events:
            if not isinstance(evt, dict):
                continue
            ts = str(evt.get("occurred_at") or evt.get("collected_at") or "Unknown")[:19]
            etype = str(evt.get("type") or "event")
            source = str(evt.get("source") or "unknown")
            # A ship or aircraft broadcasts its own name, so it is ingested text like a headline.
            entity = sanitize_untrusted(evt.get("primary_entity_name") or evt.get("primary_entity_id") or "N/A",
                                        max_chars=60).replace("|", "/")
            region = str(evt.get("region") or "GLOBAL")
            try:
                raw_score = float(evt.get("anomaly_score") or 0.0)
                score = f"{raw_score:.2f}" if math.isfinite(raw_score) else "0.00"
            except (TypeError, ValueError):
                score = "0.00"

            headline = evt.get("headline") or evt.get("summary")
            if headline:
                # 60 characters cut a headline before its number or its verb.
                detail = sanitize_untrusted(headline, max_chars=120)       # ingested text: injection forms stripped
                # The headline is prose and carries none of the structured
                # fields the enrichment layer works to attach. A financial
                # event always has one, so this branch made the financial
                # detail below unreachable and the model never saw a sector or
                # a notional -- the two facts that let it reason about which
                # other issuers a move should touch, and how large the position
                # actually is as opposed to what it cost.
                detail += _financial_facts(evt, usual_day)
            elif evt.get("financial_data"):
                fin = evt["financial_data"]
                ticker = fin.get("ticker", "")
                prem = fin.get("premium_usd")
                prem_txt = _money(prem)
                detail = f"{ticker} Prem: {prem_txt}" if prem_txt else f"Financial {ticker}"
                detail += _financial_facts(evt, usual_day)
            elif evt.get("vessel_data"):
                vessel = evt["vessel_data"]
                mmsi = vessel.get("mmsi", "")
                spd = vessel.get("speed_knots")
                detail = f"Vessel MMSI {mmsi} Spd: {spd}kts" if spd is not None else f"Vessel {mmsi}"
            elif evt.get("flight_data"):
                flight = evt["flight_data"]
                callsign = flight.get("callsign") or flight.get("icao24", "")
                detail = f"Flight {callsign}"
            elif evt.get("cyber_data"):
                cyb = evt["cyber_data"]
                cve = cyb.get("cve_id") or cyb.get("breach_type", "Cyber incident")
                detail = f"Cyber {cve}"
            else:
                detail = f"{etype} signal"

            detail = detail.replace("|", "/")
            entity = entity.replace("|", "/")
            
            rows.append(f"| {ts} | {etype} | {source} | {entity} | {region} | {detail} | {score} |")

        return "\n".join(rows)


    async def _fetch_event(self, event_id: str) -> Optional[Dict]:
        try:
            # CRITICAL THINKING: Parameterized Queries.
            # We use `$1` for asyncpg parameterized SQL queries to prevent SQL Injection 
            # attacks, even though these event_ids are generated internally.
            row = await self._db.query_one(
                """SELECT event_id, type, occurred_at, source, region,
                          primary_entity_id, primary_entity_name, primary_entity_flags,
                          headline, summary, anomaly_score,
                          vessel_data, flight_data, financial_data, prediction_market_data, crypto_data, cyber_data, tags
                   FROM events WHERE event_id = $1""",
                event_id
            )
            return self._serialize_row(row) if row else None
        except Exception as e:
            logger.error(f"Error fetching event {event_id}: {e}")
            return None
        
    async def _fetch_events(self, event_ids: List[str]) -> List[Dict]:
        if not event_ids:
            return []
        # Typed as uuid, not compared as text.
        #
        # `event_id::text = ANY($1::text[])` cast the indexed column, so every
        # lookup scanned all of a 5.8 GB hypertable: 34.9s for three ids against
        # 2.2s uncast, past the client's timeout. The error carried no message
        # ("Error fetching events [...]: "), every scenario was built without
        # its supporting events, and the entity pruning that reads them then
        # stripped the hypotheses bare -- 7 of 8 drafts discarded after a
        # 7-minute generation on 1 October, 0 saved.
        ids = []
        for raw in event_ids:
            try:
                ids.append(uuid.UUID(str(raw)))
            except (TypeError, ValueError):
                continue
        if not ids:
            return []
        try:
            # CRITICAL THINKING: Batch DB Queries.
            # Instead of looping and running `_fetch_event` N times (which creates an N+1 
            # query bottleneck), we use PostgreSQL's `ANY($1)` array operator. 
            # This fetches all supporting events in a single, fast database round-trip.
            rows = await self._db.query(
                """SELECT event_id, type, occurred_at, source, region,
                          primary_entity_id, primary_entity_name, primary_entity_flags,
                          headline, summary, anomaly_score,
                          vessel_data, flight_data, financial_data, prediction_market_data, crypto_data, cyber_data, tags
                   FROM events
                   WHERE event_id = ANY($1::uuid[])
                   ORDER BY occurred_at DESC""",
                ids
            )
            return [self._serialize_row(r) for r in rows]
        except Exception as e:
            # The type as well as the text: a timeout's str() is empty.
            logger.error(f"Error fetching events {event_ids}: {type(e).__name__}: {e}")
            return []

    async def _fetch_entity_graph(self, entity_ids: List[str]) -> List[Dict]:
        """
        Batches and parallelizes Neo4j graph lookup for entities.
        Fetches up to 3 hops of relationships and active flags in just 2 parallel database round-trips.
        Applies edge staleness decay weighting (§3.6) to prioritize recent statistical and verified edges.
        """
        if not entity_ids:
            return []
        
        targets = list(dict.fromkeys(entity_ids))[:5]
        now_ts = time.time()
        
        try:
            neo4j_client = await get_neo4j()
            # Direct relationships, described by the edge that actually
            # connects the two nodes.
            #
            # This was `MATCH (v)-[r*1..3]-(n)` returning `type(r[0])`,
            # `r[0].weight` and `r[0].confidence` -- a variable-length path, so
            # r[0] is the *first* hop while n is up to three hops away. Every
            # row paired a distant node with a relationship type and a
            # confidence belonging to a different edge. Measured against a real
            # high-degree entity, of the 100 rows the LIMIT kept, 1 was direct,
            # 6 were two-hop and 93 were three-hop -- so 93% of the graph
            # context handed to the reasoning layer asserted a relationship that
            # does not exist, and `decayed_weight` then ranked them.
            #
            # A single hop is the claim this query can actually support. The
            # path length also made it enumerate paths across 544,022
            # RELATED_TO edges before the limit applied.
            rel_task = neo4j_client.query(f"""
                MATCH (v) WHERE v.name IN $ids OR v.mmsi IN $ids OR v.id IN $ids
                {prefer_instruments('v')}
                MATCH (v)-[r]-(n)
                WHERE NOT (type(r) = 'GRANGER_CAUSES' AND r.q_value IS NULL)
                WITH v, r, n
                ORDER BY CASE WHEN type(r) IN $first THEN 0 ELSE 1 END, coalesce(r.weight, 1.0) DESC, coalesce(r.last_updated, r.updated_at, 0) DESC
                WITH v, collect({{r: r, n: n}})[0..$per_entity] AS picked
                UNWIND picked AS pick
                WITH v, pick.r AS r, pick.n AS n
                RETURN coalesce(v.name, v.mmsi, v.id) as entity_id,
                       type(r) as rel,
                       coalesce(n.name, n.mmsi, n.id) as connected,
                       labels(n) as labels,
                       coalesce(r.weight, 1.0) as weight,
                       coalesce(r.confidence, $unrated) as confidence,
                       coalesce(r.last_updated, r.updated_at, 0) as last_updated
                LIMIT 100
            """, {"ids": targets, "unrated": UNRATED_EDGE_CONFIDENCE, "per_entity": GRAPH_EDGES_PER_ENTITY,
                  "first": [rel for rel, rank in LINK_PRIORITY.items() if rank <= 2]})

            flag_task = neo4j_client.query(f"""
                MATCH (v) WHERE v.name IN $ids OR v.mmsi IN $ids OR v.id IN $ids
                {prefer_instruments('v')}
                MATCH (v)-[:FLAGGED_BY]->(f:Flag)
                RETURN coalesce(v.name, v.mmsi, v.id) as entity_id, f.type as flag
                LIMIT 50
            """, {"ids": targets})

            rel_rows, flag_rows = await asyncio.gather(rel_task, flag_task)
            
            results = []
            
            rel_by_entity = {}
            for r in (rel_rows or []):
                ent = r["entity_id"]
                updated_s = edge_epoch_seconds(r.get("last_updated"))
                
                # Exponential decay: 30-day half-life decay factor
                age_days = max(0.0, (now_ts - updated_s) / 86400.0) if updated_s > 0 else 60.0
                decay_factor = math.exp(-0.693 * age_days / 30.0) if age_days < 365.0 else 0.05
                base_weight = float(r.get("weight", 1.0)) * float(r.get("confidence", UNRATED_EDGE_CONFIDENCE))
                decayed_weight = round(base_weight * decay_factor, 4)
                
                r_enriched = dict(r)
                r_enriched["decayed_weight"] = decayed_weight
                rel_by_entity.setdefault(ent, []).append(r_enriched)
                
            for ent, relationships in rel_by_entity.items():
                # Sort relationships by decayed weight descending
                sorted_rels = sorted(relationships, key=lambda x: x.get("decayed_weight", 0.0), reverse=True)
                results.append({"entity_id": ent, "relationships": sorted_rels})
                
            flags_by_entity = {}
            for r in (flag_rows or []):
                ent = r["entity_id"]
                flags_by_entity.setdefault(ent, []).append(r["flag"])
                
            for ent, flags in flags_by_entity.items():
                results.append({"entity_id": ent, "flags": flags})
                
            return results
        except Exception as e:
            logger.debug(f"Error fetching batch graph for entities {targets}: {e}")
            return []
    
    async def _fetch_instrument_exposure(self, cluster: CorrelationCluster) -> Tuple[str, List[str]]:
        """The companies a cluster's commodity exposure reaches: prompt lines,
        and every ticker those lines name.

        A bridge tags a tanker in Hormuz `exposes:CL=F`; the graph already
        holds which companies rise and fall with crude. Nothing joined the two,
        so a scenario about that tanker could name the commodity but no stock.
        """
        commodities = exposed_commodities(cluster.tags)[:4]
        direct = exposed_equities(cluster.tags)[:8]
        if not commodities:
            lines = exposure_lines([], direct)
            return await self._with_holders(lines, direct), direct
        try:
            neo4j_client = await get_neo4j()
            rows = await neo4j_client.query("""
                MATCH (c:Company)-[r:POSITIVE_EXPOSURE_TO|INVERSE_EXPOSURE_TO]->(m:Commodity)
                WHERE m.id IN $ids
                RETURN m.id AS commodity, type(r) AS rel, coalesce(c.id, c.name) AS ticker
            """, {"ids": commodities})
            tickers = sorted({str(r["ticker"]).upper() for r in rows if r.get("ticker")})
            volume: Dict[str, float] = {}
            if tickers:
                bars = await self._db.query(
                    """SELECT ticker, sum(close * volume) AS dv
                       FROM tradfi_bars
                       WHERE ticker = ANY($1::text[]) AND time > NOW() - INTERVAL '7 days'
                       GROUP BY ticker""",
                    tickers,
                )
                volume = {str(b["ticker"]).upper(): float(b["dv"] or 0.0) for b in bars}
            chain = exposure_chain(rows, volume)
            named = [t for c in chain for t in c["rises"] + c["falls"]]
            tickers = list(dict.fromkeys(named + direct))
            return await self._with_holders(exposure_lines(chain, direct), direct + named), tickers
        except Exception as e:
            swallowed("reasoning.context.instrument_exposure", e, logger)
            return exposure_lines([], direct), direct

    async def _with_holders(self, lines: str, tickers: List[str]) -> str:
        """Who holds the exposed companies, from 13F: following the money one
        step past the instrument. The first four that have reported holders."""
        if not lines or not tickers:
            return lines
        try:
            redis_client = await get_redis()
            raw = getattr(redis_client, "raw", redis_client)
            held = []
            for t in dict.fromkeys(tickers):
                line = holders_line(t, await current_holders(raw, t))
                if line:
                    held.append(f"  {line}")
                if len(held) == 4:
                    break
        except Exception as e:
            swallowed("reasoning.context.holders", e, logger)
            return lines
        if not held:
            return lines
        nl = chr(10)
        return lines + nl + "• Largest reported holders (13F, % of shares):" + nl + nl.join(held)

    async def _fetch_recent_news(self, cluster: CorrelationCluster) -> List[str]:
        """Fetch recent high-anomaly headlines related to the correlation."""
        try:
            # CRITICAL THINKING: Time-Bounding.
            # We only want news from 72 hours *before* the cluster was detected. 
            # Anything older is likely irrelevant noise to the LLM.
            cutoff = cluster.detected_at - timedelta(hours=72)
            # Only headlines about the alert's subjects (13 Dec 2026): the loudest of the week had gone into every scenario.
            subjects = list(dict.fromkeys([str(s) for s in [cluster.primary_entity_id] + list(cluster.entity_ids or []) if s]))[:8]
            if not subjects:
                return []
            # One and two letter tickers are everyday abbreviations: "PM" was read as prime minister (13 Dec 2026). Those go by name.
            tickers = [s.upper() for s in subjects if len(s) >= 3]
            names = [s for s in subjects if len(s) >= 4 and not s.isdigit()]
            redis = await get_redis()
            aliases = await load_aliases(getattr(redis, "raw", redis))
            names += [n for found in company_names(aliases, [t.upper() for t in subjects]).values() for n in found]
            rows = await self._db.query(
                """SELECT headline FROM events
                   WHERE type = 'headline'
                     AND anomaly_score >= 0.4
                     AND occurred_at BETWEEN $1 AND $2
                     AND (upper(primary_entity_id) = ANY($3::text[]) OR named_entities && $4::text[] OR headline ~* $5)
                   ORDER BY anomaly_score DESC
                   LIMIT 10""",
                cutoff, cluster.detected_at, tickers, tickers + names, name_pattern(names) or r"a^"
            )
            return [sanitize_untrusted(r["headline"]) for r in rows if r.get("headline")]
        except Exception as e:
            logger.error(f"Error fetching recent news: {e}")
            return []
        

    def _serialize_row(self, row: Dict) -> Dict:
        """
        Make a DB row JSON-safe (convert datetime, parse JSONB).
        
        CODING CONVICTION: Data Normalization at the Edge.
        Python standard `json.dumps()` cannot handle raw `datetime` objects. 
        Since this data is destined for an LLM API (which requires JSON), we must 
        proactively stringify dates using ISO-8601 format to avoid runtime crashes 
        in the `scenario_generator.py` API call.
        """
        out = {}
        for k, v in row.items():
            if isinstance(v, datetime):
                out[k] = v.isoformat()
            elif isinstance(v, (dict, list)):
                out[k] = v
            else:
                out[k] = v
        return out

    async def _fetch_agent_intel(self, cluster: CorrelationCluster) -> list:
        """
        Fetch recent agent-generated intel briefs from Redis.
        These are richer than raw news — already structured by the Intel Agent.
        """
        try:
            from shared.db import get_redis
            redis = await get_redis()
            
            # Fetch recent high-severity briefs
            raw = await redis.raw.get("sentinel:intel:briefs:latest")
            if raw:
                brief = json.loads(raw)
                # By the region it covers, or by naming a subject (13 Dec 2026).
                subjects = [cluster.primary_entity_id] + list(cluster.entity_ids or []) + list(cluster.entity_names or [])
                if isinstance(brief, dict) and (not cluster.tags or brief_is_about(brief, subjects, cluster.tags)):
                    return [brief]
        except Exception as e:
            logger.debug(f"Agent intel fetch failed: {e}")
        return []

    async def _fetch_active_bulletins(self, entity_ids: List[str]) -> List[Dict]:
        """Fetch active agent bulletins relevant to cluster entities from Redis."""
        try:
            from shared.db import get_redis
            redis = await get_redis()
            bulletins = []
            cursor = 0
            search_ids = set(e.upper() for e in (entity_ids or []) if e)
            while True:
                cursor, keys = await redis.raw.scan(cursor=cursor, match="sentinel:bulletins:*", count=1000)      # SCAN walks the whole keyspace
                if keys:
                    values = await redis.raw.mget(keys)
                    for val in values:
                        if val:
                            try:
                                data = json.loads(val if isinstance(val, str) else val.decode("utf-8"))
                                if not search_ids or bulletin_is_about(data, search_ids):
                                    bulletins.append(data)
                            except Exception as e:
                                logger.debug(f"Bulletin parse warning: {e}")
                if cursor == 0:
                    break
            return await self._with_records(bulletins[:10])
        except Exception as e:
            logger.debug(f"Bulletin fetch failed: {e}")
            return []

    async def _fetch_consensus_report(self) -> Optional[Dict]:
        """Fetch the latest consensus and contradiction analysis from Redis."""
        try:
            from shared.db import get_redis
            redis = await get_redis()
            raw = await redis.raw.get("sentinel:consensus:latest")
            if raw:
                return json.loads(raw if isinstance(raw, str) else raw.decode("utf-8"))
        except Exception as e:
            swallowed("reasoning.context_builder._fetch_consensus_report", e, logger)
        return None

    async def _fetch_stock_facts(self, tickers: List[str]) -> List[Dict[str, Any]]:
        """Dated facts about the first few stocks, from their nightly cards (shared/utils/stock_brief.py)."""
        wanted = tickers[:stock_brief.MAX_STOCKS]
        if not wanted or stock_section_trial.mode() == "off":
            return []
        try:
            rows = await self._db.query(_CARDS_SQL, wanted, stock_brief.CARD_MAX_AGE_DAYS) or []
            if not rows:
                return []
            return stock_brief.stocks(rows, wanted, datetime.now(timezone.utc).date(), await self._split_dates(wanted))
        except Exception as e:
            swallowed("reasoning.context_builder._fetch_stock_facts", e, logger)
            return []

    async def _split_dates(self, tickers: List[str]) -> Optional[Dict[str, List[str]]]:
        """Each stock's split dates, or None when the store is missing or unreadable, which is not the same as "no splits"."""
        try:
            raw = (await get_redis()).raw
            if not await raw.exists(SPLIT_DATES_KEY):
                return None
            stored = await raw.hmget(SPLIT_DATES_KEY, tickers)
            return {t: json.loads(v) if v else [] for t, v in zip(tickers, stored)}
        except Exception as e:
            swallowed("reasoning.context_builder._split_dates", e, logger)
            return None

    async def _fetch_stock_domain_context(self, exposed_tickers: List[str], limit: int = 3) -> Dict[str, Any]:
        """Attach live Stock-Domain conviction, squeeze/skew risk, trend regime, and cross-domain
        contradictions for the top exposed equities.

        Not part of build() since 23 Dec 2026: a score that was never tested. The prompt has _fetch_stock_facts instead."""
        if not exposed_tickers or not self._db:
            return {}
        from shared.utils import stock_signals as ss
        from shared.utils.corporate_dossier import compute_corporate_pressure

        def _f(val: Any) -> Optional[float]:
            try:
                v = float(val)
                return v if math.isfinite(v) else None
            except (TypeError, ValueError):
                return None

        out: Dict[str, Any] = {}
        for raw_sym in exposed_tickers[:limit]:
            sym = str(raw_sym or "").strip().upper()
            if not sym or len(sym) > 12:
                continue
            try:
                sr_rows = await self._db.query(
                    "SELECT days_to_cover FROM short_interest WHERE ticker = $1 ORDER BY settlement_date DESC LIMIT 1",
                    sym,
                ) or []
                br_rows = await self._db.query(
                    "SELECT fee_rate FROM borrow_rates WHERE ticker = $1 ORDER BY day DESC, taken_at DESC LIMIT 1",
                    sym,
                ) or []
                opt_rows = await self._db.query(
                    "SELECT atm_iv, iv30, skew_25d FROM option_surface_indicative WHERE ticker = $1 ORDER BY day DESC LIMIT 1",
                    sym,
                ) or []
                bar_rows = await self._db.query(
                    "SELECT close, volume FROM daily_bars WHERE ticker = $1 ORDER BY day DESC LIMIT 65",
                    sym,
                ) or []
                sub_rows = await self._db.query(
                    "SELECT subsidiary_name, relationship, ownership_pct, sanction_tier FROM entity_subsidiary_links WHERE parent_ticker = $1 LIMIT 50",
                    sym,
                ) or []
                sr = sr_rows[0] if sr_rows else {}
                br = br_rows[0] if br_rows else {}
                op = opt_rows[0] if opt_rows else {}
                raw_atm = _f(op.get("atm_iv"))
                raw_skew = _f(op.get("skew_25d"))
                put_25d = (raw_atm + 0.5 * raw_skew) if (raw_atm is not None and raw_skew is not None) else None
                call_25d = (raw_atm - 0.5 * raw_skew) if (raw_atm is not None and raw_skew is not None) else None

                bars_asc = list(reversed(bar_rows))
                trend = ss.detect_stock_trend_and_regime(
                    sym,
                    closes=[r.get("close") for r in bars_asc],
                    volumes=[r.get("volume") for r in bars_asc],
                )
                squeeze = ss.compute_squeeze_stress_score(
                    sym,
                    days_to_cover=_f(sr.get("days_to_cover")),
                    borrow_fee_pct=_f(br.get("fee_rate")),
                )
                skew = ss.compute_options_skew_regime(
                    sym,
                    put_25d_iv=put_25d,
                    call_25d_iv=call_25d,
                    front_atm_iv=raw_atm,
                    back_atm_iv=_f(op.get("iv30")),
                )
                corp = compute_corporate_pressure(sym, subsidiaries=sub_rows)
                conv = ss.synthesize_stock_conviction(
                    sym,
                    trend=trend,
                    squeeze=squeeze,
                    options_skew=skew,
                    corporate_profile=corp,
                )
                from shared.utils import user_intel as ui
                brief = ui.build_causal_intelligence_brief(
                    sym,
                    conviction=conv,
                    trend_regime=trend,
                )
                out[sym] = {
                    "conviction": conv,
                    "causal_brief": brief,
                    "trend_regime": trend["regime"],
                    "squeeze_regime": squeeze["regime"],
                    "options_skew_regime": skew["regime"],
                }
            except Exception as e:
                swallowed("reasoning.context_builder._fetch_stock_domain_context", e, logger)
        return out