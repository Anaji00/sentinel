"""
services/collector-civic/corporate_osint.py

Phase 5 High-Alpha Civic, Legal & Regulatory OSINT passes (I/O shell over pure
parsers in shared/utils/{courts,federal_register,lobbying,procurement,entity_resolution}.py):

  - AsyncCourtListener: CourtListener API v4 federal docket monitoring for $1B+
    companies & subsidiaries filtered by high-materiality NOS codes + federal
    enforcement actions, plus `/citation-lookup/` verification for reasoning agents.
  - federal_register_pass: Keyless pre-publication polling of Federal Register
    Public Inspection (`public-inspection-documents/current.json`).
  - corporate_lobbying_pass: Quarterly LDA spend-spike (>2x trailing 4Q avg) &
    new-issue-code detection with subsidiary-to-parent resolution.
  - corporate_procurement_pass: USASpending.gov + optional SAM.gov material
    contract detection normalized against trailing annual revenue (>=0.5% floor).
  - entity_graph_pass: Loads datapatch overrides + optional Exhibit 21 / GLEIF /
    OpenSanctions records into Postgres and emits Neo4j Topics.ONTOLOGY_PROPOSALS.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple
from urllib.parse import urlsplit

import aiohttp

from shared.kafka import Topics
from shared.utils import courts as ct
from shared.utils import entity_resolution as er
from shared.utils import federal_register as fr
from shared.utils import lobbying as lb
from shared.utils import procurement as pr
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.company_registry import REGISTRY_URL, Company, registry_companies, rotation
from shared.utils.market_cap import market_cap_key, parse_market_cap
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.sec_rate import sec_slot
from shared.utils.stock_snapshot import REVENUE_CONCEPTS

logger = logging.getLogger("collector.civic.corporate_osint")

CORPORATE_COURTS_PASS_SEC = 24 * 3600
FEDERAL_REGISTER_PASS_SEC = 3600
CORPORATE_LOBBYING_PASS_SEC = 24 * 3600
CORPORATE_PROCUREMENT_PASS_SEC = 24 * 3600
ENTITY_GRAPH_PASS_SEC = 7 * 24 * 3600

CL_PAUSE_SEC = 13.0
# The courts and holdings passes in main.py spend 115 of the free 125 requests a day; the corporate docket pass gets what is left.
CL_CORP_BUDGET = 10
CL_BUDGET_KEY = ct.CL_BUDGET_KEY

REGISTRY_REFRESH_SEC = 24 * 3600
COURT_TARGET_POOL = 25                     # the largest companies the daily court budget rotates through
COURT_MIN_MARKET_CAP_USD = 1_000_000_000
COURT_CANDIDATES = 400                     # registry order is largest first; only these are priced
COURT_CURSOR_KEY = "sentinel:civic:corporate_courts:cursor"
_registry: Tuple[float, List[Company]] = (0.0, [])

_REVENUE_SQL = """
    SELECT DISTINCT ON (t.ticker) t.ticker, f.value AS revenue
    FROM issuer_ticker t JOIN fundamental_facts f ON f.cik = t.cik
    WHERE f.concept = ANY($1::text[]) AND f.unit = 'USD' AND f.value > 0
      AND f.period_end >= CURRENT_DATE - 550 AND f.period_end - f.period_start BETWEEN 340 AND 380
    ORDER BY t.ticker, f.period_end DESC, f.filed DESC
"""

_ENTITY_UPSERT_SQL = """
    INSERT INTO entity_canonical_registry (
        canonical_id, name, entity_type, cik, lei, imo, icao24, uei, duns,
        ticker, parent_ticker, sanctioned, sanction_programs, source, metadata, updated_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15::jsonb, NOW())
    ON CONFLICT (canonical_id, entity_type) DO UPDATE SET
        name = EXCLUDED.name,
        cik = COALESCE(EXCLUDED.cik, entity_canonical_registry.cik),
        lei = COALESCE(EXCLUDED.lei, entity_canonical_registry.lei),
        imo = COALESCE(EXCLUDED.imo, entity_canonical_registry.imo),
        icao24 = COALESCE(EXCLUDED.icao24, entity_canonical_registry.icao24),
        uei = COALESCE(EXCLUDED.uei, entity_canonical_registry.uei),
        duns = COALESCE(EXCLUDED.duns, entity_canonical_registry.duns),
        ticker = COALESCE(EXCLUDED.ticker, entity_canonical_registry.ticker),
        parent_ticker = COALESCE(EXCLUDED.parent_ticker, entity_canonical_registry.parent_ticker),
        sanctioned = EXCLUDED.sanctioned OR entity_canonical_registry.sanctioned,
        sanction_programs = EXCLUDED.sanction_programs,
        source = EXCLUDED.source,
        metadata = EXCLUDED.metadata,
        updated_at = NOW()
"""

_SUBSIDIARY_UPSERT_SQL = """
    INSERT INTO entity_subsidiary_links (
        subsidiary_norm, subsidiary_name, parent_ticker, parent_cik, jurisdiction,
        relationship, child_lei, parent_lei, source, confidence, ownership_pct, sanction_tier, updated_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NOW())
    ON CONFLICT (subsidiary_norm, parent_ticker, relationship) DO UPDATE SET
        subsidiary_name = EXCLUDED.subsidiary_name,
        jurisdiction = COALESCE(EXCLUDED.jurisdiction, entity_subsidiary_links.jurisdiction),
        child_lei = COALESCE(EXCLUDED.child_lei, entity_subsidiary_links.child_lei),
        parent_lei = COALESCE(EXCLUDED.parent_lei, entity_subsidiary_links.parent_lei),
        confidence = GREATEST(entity_subsidiary_links.confidence, EXCLUDED.confidence),
        ownership_pct = COALESCE(EXCLUDED.ownership_pct, entity_subsidiary_links.ownership_pct),
        sanction_tier = CASE
            WHEN EXCLUDED.sanction_tier = 'direct' THEN 'direct'
            WHEN entity_subsidiary_links.sanction_tier = 'direct' THEN 'direct'
            WHEN EXCLUDED.sanction_tier = 'control_50pct' THEN 'control_50pct'
            WHEN entity_subsidiary_links.sanction_tier = 'control_50pct' THEN 'control_50pct'
            WHEN EXCLUDED.sanction_tier = 'linked' THEN 'linked'
            ELSE entity_subsidiary_links.sanction_tier
        END,
        updated_at = NOW()
"""

_CORP_DOCKET_UPSERT_SQL = """
    INSERT INTO corporate_court_dockets (
        docket_id, case_name, court_id, date_filed, nos_code, category,
        is_enforcement, enforcement_agency, matched_entity, parent_ticker,
        materiality_score, url, reason, updated_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW())
    ON CONFLICT (docket_id) DO UPDATE SET
        case_name = EXCLUDED.case_name,
        nos_code = COALESCE(EXCLUDED.nos_code, corporate_court_dockets.nos_code),
        category = EXCLUDED.category,
        is_enforcement = EXCLUDED.is_enforcement,
        enforcement_agency = COALESCE(EXCLUDED.enforcement_agency, corporate_court_dockets.enforcement_agency),
        parent_ticker = COALESCE(EXCLUDED.parent_ticker, corporate_court_dockets.parent_ticker),
        materiality_score = GREATEST(corporate_court_dockets.materiality_score, EXCLUDED.materiality_score),
        reason = EXCLUDED.reason,
        updated_at = NOW()
"""

_FR_INSPECTION_UPSERT_SQL = """
    INSERT INTO federal_register_inspection (
        document_number, doc_type, title, agencies, agency_slugs, category,
        publication_date, filed_at, pdf_url, html_url, naics_codes, sic_codes,
        affected_tickers, materiality_score, is_material, updated_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, NOW())
    ON CONFLICT (document_number) DO UPDATE SET
        title = EXCLUDED.title,
        category = EXCLUDED.category,
        affected_tickers = EXCLUDED.affected_tickers,
        materiality_score = EXCLUDED.materiality_score,
        is_material = EXCLUDED.is_material,
        updated_at = NOW()
"""

_LOBBY_SHOCK_UPSERT_SQL = """
    INSERT INTO lobbying_shocks (
        entity, parent_ticker, year, quarter, current_spend_usd, trailing_4q_avg_usd,
        spike_ratio, is_spend_spike, new_issues, government_entities, shock_score, updated_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NOW())
    ON CONFLICT (entity, year, quarter) DO UPDATE SET
        parent_ticker = COALESCE(EXCLUDED.parent_ticker, lobbying_shocks.parent_ticker),
        current_spend_usd = EXCLUDED.current_spend_usd,
        trailing_4q_avg_usd = EXCLUDED.trailing_4q_avg_usd,
        spike_ratio = EXCLUDED.spike_ratio,
        is_spend_spike = EXCLUDED.is_spend_spike,
        new_issues = EXCLUDED.new_issues,
        government_entities = EXCLUDED.government_entities,
        shock_score = EXCLUDED.shock_score,
        updated_at = NOW()
"""

# A quarter stored as a shock that the filings no longer show as one (an amendment restated it).
_LOBBY_QUIET_SQL = """
    UPDATE lobbying_shocks SET current_spend_usd = $4, trailing_4q_avg_usd = $5, spike_ratio = $6, is_spend_spike = FALSE,
        new_issues = ARRAY[]::TEXT[], shock_score = 0, updated_at = NOW()
    WHERE entity = $1 AND year = $2 AND quarter = $3 AND shock_score > 0
"""

_CONTRACT_SHOCK_UPSERT_SQL = """
    INSERT INTO material_federal_contracts (
        award_id, recipient_name, parent_ticker, awarding_agency, sub_agency,
        award_usd, annual_revenue_usd, revenue_ratio, revenue_pct, tier,
        shock_score, start_date, description, source, updated_at
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, NOW())
    ON CONFLICT (award_id) DO UPDATE SET
        parent_ticker = COALESCE(EXCLUDED.parent_ticker, material_federal_contracts.parent_ticker),
        award_usd = EXCLUDED.award_usd,
        annual_revenue_usd = EXCLUDED.annual_revenue_usd,
        revenue_ratio = EXCLUDED.revenue_ratio,
        revenue_pct = EXCLUDED.revenue_pct,
        tier = EXCLUDED.tier,
        shock_score = EXCLUDED.shock_score,
        updated_at = NOW()
"""


class AsyncCourtListener:
    """Async CourtListener API v4 client with daily Redis budget & citation verification."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        raw_redis: Any,
        token: str,
        *,
        bucket: str = "corporate_courts",
        daily_limit: int = CL_CORP_BUDGET,
        pause_sec: float = CL_PAUSE_SEC,
    ) -> None:
        self.session = session
        self.raw_redis = raw_redis
        self.bucket = bucket
        self.limit = daily_limit
        self.pause_sec = pause_sec
        self.headers = {"Authorization": f"Token {token}"} if token else {}

    async def _consume_budget(self) -> bool:
        if not self.raw_redis:
            return True
        key = CL_BUDGET_KEY.format(bucket=self.bucket, day=datetime.now(timezone.utc).date().isoformat())
        used = int(await self.raw_redis.incr(key))
        if used == 1:
            await self.raw_redis.expire(key, 2 * 24 * 3600)
        return used <= self.limit

    async def search_dockets(
        self,
        query: str,
        *,
        nos_codes: Optional[Sequence[str]] = None,
        order_by: str = "dateFiled desc",
    ) -> Optional[Dict[str, Any]]:
        if not await self._consume_budget():
            return None
        q = query
        if nos_codes:
            nos_clause = " OR ".join(f'suitNature:"{c}"' for c in nos_codes)
            q = f"({query}) AND ({nos_clause})"
        url = f"{ct.API}/search/"
        want, got = urlsplit(ct.API), urlsplit(url)
        if (got.scheme, got.hostname) != (want.scheme, want.hostname):
            return None
        try:
            async with self.session.get(
                url,
                params={"q": q, "type": "r", "order_by": order_by},
                headers=self.headers,
                timeout=aiohttp.ClientTimeout(total=90),
            ) as resp:
                if resp.status != 200:
                    dropped("collector.civic.async_courtlistener.http", f"CourtListener search HTTP {resp.status}", logger, detail=query[:60])
                    _collector_metrics("collector-civic").rejected("courtlistener_http")
                    return None
                return await resp.json(content_type=None)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            swallowed("collector.civic.async_courtlistener.search", e, logger)
            return None
        finally:
            if self.pause_sec > 0:
                await asyncio.sleep(self.pause_sec)

    async def verify_citations(self, text: str) -> Dict[str, Any]:
        """Validate legal citations generated by reasoning agents via `/citation-lookup/`."""
        if not text or not text.strip():
            return ct.parse_citation_verification([])
        if not await self._consume_budget():
            return {"total": 0, "verified_count": 0, "unverified_count": 0, "all_verified": False,
                    "verified": [], "unverified": [], "budget_exhausted": True}
        try:
            async with self.session.post(
                ct.CITATION_LOOKUP_URL,
                data={"text": text[:64_000]},
                headers=self.headers,
                timeout=aiohttp.ClientTimeout(total=60),
            ) as resp:
                if resp.status != 200:
                    return ct.parse_citation_verification([])
                body = await resp.json(content_type=None)
                return ct.parse_citation_verification(body)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            swallowed("collector.civic.async_courtlistener.citation_lookup", e, logger)
            return ct.parse_citation_verification([])


async def _emit_proposals(producer: Any, proposals: Sequence[Dict[str, Any]]) -> int:
    if not producer or not proposals:
        return 0
    sent = 0
    for p in proposals:
        try:
            await producer.send(Topics.ONTOLOGY_PROPOSALS, p, key=str(p.get("entity_id") or ""))
            sent += 1
        except Exception as e:
            swallowed("collector.civic.emit_proposals", e, logger)
    return sent


async def sec_companies(session: Optional[aiohttp.ClientSession]) -> List[Company]:
    """The SEC's symbol and name list, refreshed daily; the last good copy when a refresh fails."""
    global _registry
    read_at, companies = _registry
    if session is None or (companies and time.monotonic() - read_at < REGISTRY_REFRESH_SEC):
        return companies
    agent = os.getenv("SEC_USER_AGENT", "").strip()
    if not agent:
        dropped("collector.civic.company_registry", "SEC_USER_AGENT is not set", logger)
        _collector_metrics("collector-civic").rejected("no_sec_user_agent")
        return companies
    try:
        await sec_slot()
        async with session.get(REGISTRY_URL, headers={"User-Agent": agent}, timeout=aiohttp.ClientTimeout(total=45)) as resp:
            resp.raise_for_status()
            fresh = registry_companies(await resp.json(content_type=None))
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
        swallowed("collector.civic.company_registry", e, logger)
        return companies
    if fresh:
        _registry = (time.monotonic(), fresh)
        return fresh
    return companies


async def court_targets(companies: Sequence[Company], raw_redis: Any, count: int) -> List[Tuple[str, str]]:
    """The next `count` of the largest companies by stored market value, as (symbol, name)."""
    pool = list(companies[:COURT_CANDIDATES])
    if not pool or raw_redis is None:
        return []
    caps = await raw_redis.mget([market_cap_key(c.ticker) for c in pool])
    priced = [(cap, c) for c, value in zip(pool, caps)
              if (cap := parse_market_cap(value)) is not None and cap >= COURT_MIN_MARKET_CAP_USD]
    largest = [c for _, c in sorted(priced, key=lambda x: -x[0])[:COURT_TARGET_POOL]]
    if not largest:
        return []
    start = int(await raw_redis.incrby(COURT_CURSOR_KEY, count)) - count
    return [(c.ticker, c.name) for c in rotation(largest, start, count)]


async def load_resolver_from_db(db: Any, session: Optional[aiohttp.ClientSession] = None) -> er.CorporateGraphIndex:
    """Build a CorporateGraphIndex combining datapatch overrides and persisted subsidiary/company rows."""
    idx = er.CorporateGraphIndex(load_default_overrides=True)
    if not db:
        return idx
    taken: set = set()
    for company in await sec_companies(session):
        # The list runs largest first and thirteen names are shared ("Target Corporation"): the larger issuer keeps the name.
        name = er.normalize_name(company.name)
        if name in taken:
            continue
        taken.add(name)
        idx.register_entity(er.CanonicalEntityRecord(
            canonical_id=company.ticker,
            name=company.name,
            entity_type="Company",
            identifiers={"ticker": company.ticker, "CIK": er.normalize_identifier("CIK", company.cik) or company.cik},
            parent_ticker=company.ticker,
            source="sec_company_tickers",
        ))

    try:
        try:
            subs = await db.query(
                "SELECT subsidiary_name, parent_ticker, parent_cik, jurisdiction, relationship, "
                "child_lei, parent_lei, source, confidence, ownership_pct, sanction_tier "
                "FROM entity_subsidiary_links LIMIT 20000"
            ) or []
        except Exception:
            subs = await db.query(
                "SELECT subsidiary_name, parent_ticker, parent_cik, jurisdiction, relationship, "
                "child_lei, parent_lei, source, confidence "
                "FROM entity_subsidiary_links LIMIT 20000"
            ) or []
        idx.add_subsidiary_links([
            er.SubsidiaryLink(
                subsidiary_name=r["subsidiary_name"],
                parent_ticker=r["parent_ticker"],
                parent_cik=r.get("parent_cik"),
                jurisdiction=r.get("jurisdiction"),
                relationship=r.get("relationship") or "SUBSIDIARY_OF",
                child_lei=r.get("child_lei"),
                parent_lei=r.get("parent_lei"),
                source=r.get("source") or "db",
                confidence=float(r.get("confidence") or 0.95),
                ownership_pct=(float(r["ownership_pct"]) if r.get("ownership_pct") is not None else None),
            )
            for r in subs
        ])
        for r in subs:
            tier = str(r.get("sanction_tier") or "none")
            if tier != "none":
                snorm = er.normalize_name(r["subsidiary_name"])
                if snorm:
                    idx._set_tier(snorm, tier)
    except Exception as e:
        swallowed("collector.civic.load_resolver.subsidiaries", e, logger)
    return idx


async def entity_graph_pass(
    db: Any,
    session: aiohttp.ClientSession,
    *,
    producer: Any = None,
    resolver: Optional[er.CorporateGraphIndex] = None,
) -> Tuple[int, int]:
    """Persist datapatch overrides + optional bulk OpenSanctions/GLEIF feeds and emit Neo4j proposals."""
    idx = resolver or await load_resolver_from_db(db, session)
    stored_links = 0

    # Optional bulk OpenSanctions JSONL file when configured via OPENSANCTIONS_BULK_PATH.
    os_path = os.getenv("OPENSANCTIONS_BULK_PATH")
    if os_path and Path(os_path).exists():
        def _load_opensanctions_streaming(path_str: str, batch_size: int = 500) -> None:
            batch: List[Dict[str, Any]] = []
            with Path(path_str).open("r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except ValueError as e:
                        swallowed("collector.civic.entity_graph.opensanctions_line", e, logger)
                        continue
                    if isinstance(rec, dict):
                        batch.append(rec)
                        if len(batch) >= batch_size:
                            idx.add_opensanctions(batch)
                            batch.clear()
            if batch:
                idx.add_opensanctions(batch)

        try:
            await asyncio.to_thread(_load_opensanctions_streaming, os_path)
        except Exception as e:
            swallowed("collector.civic.entity_graph.opensanctions", e, logger)

    # Optional bulk U.S. Trade.gov Consolidated Screening List (BIS Entity List, MEU, ITAR)
    bis_path = os.getenv("BIS_CSL_PATH")
    if bis_path and Path(bis_path).exists():
        def _load_bis_csl(path_str: str) -> None:
            payload = json.loads(Path(path_str).read_text(encoding="utf-8"))
            results = payload.get("results", payload) if isinstance(payload, dict) else payload
            idx.add_bis_csl(results)

        try:
            await asyncio.to_thread(_load_bis_csl, bis_path)
        except Exception as e:
            swallowed("collector.civic.entity_graph.bis_csl", e, logger)

    # Optional GLEIF Level 2 relationship JSON file when configured via GLEIF_RELATIONSHIPS_PATH.
    gleif_path = os.getenv("GLEIF_RELATIONSHIPS_PATH")
    if gleif_path and Path(gleif_path).exists():
        def _build_lei_to_ticker() -> Dict[str, str]:
            mapping: Dict[str, str] = {}
            for link in idx._subsidiary_links:
                if link.parent_lei and link.parent_ticker and er.looks_like_ticker(link.parent_ticker):
                    norm_lei = er.normalize_identifier("LEI", link.parent_lei) or link.parent_lei
                    mapping[norm_lei] = link.parent_ticker.upper()
            for (kind, val), target_norm in idx._by_identifier.items():
                if kind != "LEI" or val in mapping:
                    continue
                if target_norm in idx._known_tickers:
                    mapping[val] = target_norm.upper()
                else:
                    parent_ticker, _chain, _conf = idx._walk_to_parent(target_norm)
                    if parent_ticker:
                        mapping[val] = parent_ticker.upper()
            return mapping

        def _load_gleif(path_str: str) -> None:
            payload = json.loads(Path(path_str).read_text(encoding="utf-8"))
            rels = payload.get("data", payload) if isinstance(payload, dict) else payload
            entities_by_lei: Dict[str, Dict[str, Any]] = {}
            if isinstance(payload, dict):
                raw_entities = payload.get("entities")
                if isinstance(raw_entities, dict):
                    entities_by_lei = {
                        (er.normalize_identifier("LEI", k) or str(k)): v
                        for k, v in raw_entities.items()
                        if isinstance(v, dict)
                    }
                else:
                    for inc in payload.get("included") or ():
                        if isinstance(inc, dict) and inc.get("id"):
                            lei = er.normalize_identifier("LEI", inc["id"]) or str(inc["id"])
                            attrs = inc.get("attributes") if isinstance(inc.get("attributes"), dict) else inc
                            ent_meta = attrs.get("entity") if isinstance(attrs.get("entity"), dict) else attrs
                            legal = ent_meta.get("legalName") if isinstance(ent_meta.get("legalName"), dict) else {}
                            entities_by_lei[lei] = {
                                "legal_name": legal.get("name") or ent_meta.get("legal_name") or ent_meta.get("name"),
                                "jurisdiction": ent_meta.get("jurisdiction"),
                            }
            lei_to_ticker = _build_lei_to_ticker()
            idx.add_subsidiary_links(
                er.parse_gleif_relationships(rels, entities_by_lei=entities_by_lei, lei_to_ticker=lei_to_ticker)
            )

        try:
            await asyncio.to_thread(_load_gleif, gleif_path)
        except Exception as e:
            swallowed("collector.civic.entity_graph.gleif", e, logger)

    if db and idx._subsidiary_links:
        rows = []
        for l in idx._subsidiary_links:
            hit = idx.resolve_to_parent(l.subsidiary_name)
            tier = hit.sanction_tier if hit else "none"
            rows.append((
                er.normalize_name(l.subsidiary_name) or l.subsidiary_name.upper(),
                l.subsidiary_name,
                l.parent_ticker.upper(),
                l.parent_cik,
                l.jurisdiction,
                l.relationship,
                l.child_lei,
                l.parent_lei,
                l.source,
                l.confidence,
                l.ownership_pct,
                tier,
            ))
        try:
            await db.execute_many(_SUBSIDIARY_UPSERT_SQL, rows)
            stored_links = len(rows)
        except Exception as e:
            swallowed("collector.civic.entity_graph.upsert_subs", e, logger)

    proposals = idx.build_graph_proposals()
    emitted = await _emit_proposals(producer, proposals)
    return stored_links, emitted


async def corporate_courts_pass(
    db: Any,
    session: aiohttp.ClientSession,
    *,
    raw_redis: Any = None,
    producer: Any = None,
    resolver: Optional[er.CorporateGraphIndex] = None,
) -> Tuple[int, int]:
    """Monitor CourtListener v4 PACER/RECAP dockets for $1B+ companies & subsidiaries."""
    token = os.getenv("COURTLISTENER_API_TOKEN") or ""
    if not token:
        return 0, 0
    idx = resolver or await load_resolver_from_db(db, session)
    client = AsyncCourtListener(session, raw_redis, token, bucket="corporate_courts")

    targets = await court_targets(await sec_companies(session), raw_redis, CL_CORP_BUDGET)
    if not targets:
        dropped("collector.civic.corporate_courts.targets", "no company names with a stored market value", logger)
        _collector_metrics("collector-civic").rejected("no_court_targets")

    nos_codes = tuple(ct.MATERIAL_NOS_CODES.keys())
    stored_dockets: List[ct.MaterialDocket] = []
    calls = 0
    for ticker, company_name in targets:
        body = await client.search_dockets(f'"{company_name}"', nos_codes=nos_codes)
        calls += 1
        if not body:
            continue
        for case in ct.parse_search(body, topic="corporate_litigation"):
            # A search hit only mentions the name somewhere. A case is credited to a company when its caption names it (5 Dec 2026:
            # crediting the searched company put Visa's and the SEC's cases on Microsoft).
            md = ct.classify_docket_materiality(case, resolver=idx)
            if md.is_material:
                stored_dockets.append(md)

    if db and stored_dockets:
        await db.execute_many(_CORP_DOCKET_UPSERT_SQL, [
            (
                d.docket_id, d.case_name, d.court_id, d.date_filed, d.nos_code, d.category,
                d.is_enforcement, d.enforcement_agency, d.matched_entity, d.parent_ticker,
                d.materiality_score, d.url, d.reason,
            )
            for d in stored_dockets
        ])
    await _emit_proposals(producer, ct.build_docket_graph_proposals(stored_dockets))
    return len(stored_dockets), calls


async def federal_register_pass(
    db: Any,
    session: aiohttp.ClientSession,
    *,
    producer: Any = None,
    resolver: Optional[er.CorporateGraphIndex] = None,
) -> Tuple[int, int]:
    """Poll keyless Federal Register Public Inspection API for pre-publication rules."""
    idx = resolver or await load_resolver_from_db(db, session)
    sic_to_tickers: Dict[str, List[str]] = {}
    if db:
        try:
            rows = await db.query(
                "SELECT ticker, sic FROM company_profile WHERE sic IS NOT NULL AND ticker IS NOT NULL LIMIT 5000"
            ) or []
            for r in rows:
                sic_to_tickers.setdefault(str(r["sic"]).strip(), []).append(str(r["ticker"]).upper())
        except Exception as e:
            swallowed("collector.civic.federal_register.sic_map", e, logger)

    async with session.get(fr.PUBLIC_INSPECTION_URL, timeout=aiohttp.ClientTimeout(total=60)) as resp:
        resp.raise_for_status()
        body = await resp.json(content_type=None)

    # Only companies a rule names are kept: a sector's usual names under every notice from an agency is not evidence about any of them.
    docs = [replace(d, affected_tickers=d.named_tickers)
            for d in fr.parse_public_inspection(body, resolver=idx, sic_to_tickers=sic_to_tickers)]
    material = [d for d in docs if d.is_material]
    if db and docs:
        await db.execute_many(_FR_INSPECTION_UPSERT_SQL, [
            (
                d.document_number, d.doc_type, d.title, list(d.agencies), list(d.agency_slugs),
                d.category, d.publication_date, d.filed_at, d.pdf_url, d.html_url,
                list(d.naics_codes), list(d.sic_codes), list(d.affected_tickers),
                d.materiality_score, d.is_material,
            )
            for d in docs
        ])
    await _emit_proposals(producer, fr.build_regulatory_graph_proposals(material))
    return len(docs), len(material)


async def corporate_lobbying_pass(
    db: Any,
    session: aiohttp.ClientSession,
    *,
    producer: Any = None,
    resolver: Optional[er.CorporateGraphIndex] = None,
) -> Tuple[int, int]:
    """Detect quarterly LDA spend jumps (>2x trailing 4Q avg) and new issue codes."""
    if not db:
        return 0, 0
    idx = resolver or await load_resolver_from_db(db, session)
    rows = await db.query(
        "SELECT vendor, client_name, registrant, in_house, posted, year, period, filing_type, amount, issues, entities "
        "FROM lobbying_filings WHERE year >= EXTRACT(YEAR FROM NOW()) - 2"
    ) or []
    quarterly = lb.aggregate_quarterly_lobbying(rows, resolver=idx)
    judged = lb.detect_lobbying_shocks(quarterly, include_quiet=True)
    shocks = [s for s in judged if s.is_spend_spike or s.new_issues]
    quiet = [s for s in judged if not (s.is_spend_spike or s.new_issues)]
    if quiet:
        await db.execute_many(_LOBBY_QUIET_SQL, [
            (s.entity, s.year, s.quarter, s.current_spend_usd, s.trailing_4q_avg_usd, s.spike_ratio) for s in quiet
        ])
    if shocks:
        await db.execute_many(_LOBBY_SHOCK_UPSERT_SQL, [
            (
                s.entity, s.parent_ticker, s.year, s.quarter, s.current_spend_usd,
                s.trailing_4q_avg_usd, s.spike_ratio, s.is_spend_spike,
                list(s.new_issues), list(s.government_entities), s.shock_score,
            )
            for s in shocks
        ])
    await _emit_proposals(producer, lb.build_lobbying_graph_proposals(shocks))
    return len(shocks), len(quarterly)


async def corporate_procurement_pass(
    db: Any,
    session: aiohttp.ClientSession,
    *,
    producer: Any = None,
    resolver: Optional[er.CorporateGraphIndex] = None,
) -> Tuple[int, int]:
    """Score USASpending/SAM awards against trailing annual revenue (>=0.5% floor)."""
    if not db:
        return 0, 0
    idx = resolver or await load_resolver_from_db(db, session)

    revenue_by_ticker: Dict[str, float] = {}
    try:
        rev_rows = await db.query(_REVENUE_SQL, list(REVENUE_CONCEPTS)) or []
        revenue_by_ticker = {str(r["ticker"]).upper(): float(r["revenue"]) for r in rev_rows}
    except Exception as e:
        swallowed("collector.civic.procurement.revenues", e, logger)

    awards: List[pr.ProcurementAward] = []
    try:
        stored_awards = await db.query(
            "SELECT award_id, recipient, amount, agency, sub_agency, start_date, description "
            "FROM federal_awards WHERE kind = 'contract' AND amount > 0 "
            "AND (start_date IS NULL OR start_date >= CURRENT_DATE - INTERVAL '365 days')"
        ) or []
        for r in stored_awards:
            awards.append(pr.ProcurementAward(
                award_id=str(r["award_id"]),
                recipient_name=str(r["recipient"] or ""),
                award_usd=float(r["amount"]),
                awarding_agency=str(r["agency"] or "Federal Agency"),
                sub_agency=r.get("sub_agency"),
                start_date=r.get("start_date"),
                description=r.get("description"),
                source="usaspending",
            ))
    except Exception as e:
        swallowed("collector.civic.procurement.stored_awards", e, logger)

    sam_key = os.getenv("SAM_GOV_API_KEY")
    if sam_key:
        try:
            async with session.get(
                pr.SAM_GOV_OPPORTUNITIES_URL,
                params={"api_key": sam_key, "ptype": "a", "limit": 50},
                timeout=aiohttp.ClientTimeout(total=45),
            ) as resp:
                if resp.status == 200:
                    awards.extend(pr.parse_sam_awards(await resp.json(content_type=None)))
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
            swallowed("collector.civic.procurement.sam_gov", e, logger)

    shocks = pr.evaluate_procurement_awards(awards, revenue_by_ticker, resolver=idx)
    if shocks:
        await db.execute_many(_CONTRACT_SHOCK_UPSERT_SQL, [
            (
                c.award_id, c.recipient_name, c.parent_ticker, c.awarding_agency, c.sub_agency,
                c.award_usd, c.annual_revenue_usd, c.revenue_ratio, c.revenue_pct, c.tier,
                c.shock_score, c.start_date, c.description, c.source,
            )
            for c in shocks
        ])
    await _emit_proposals(producer, pr.build_contract_graph_proposals(shocks))
    return len(shocks), len(awards)
