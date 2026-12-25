"""
services/agents/osint_evidence_job.py

Every six hours: stored court dockets, federal contracts and pre-publication rules become
  - today's osint_* trial features in stock_features_daily (nothing live reads them), and
  - graded evidence packets in OSINT_EVIDENCE_KEY, which the dossier and case file show for a ticker.

Only today's row is written, from what is stored now, so no earlier day is rewritten with later knowledge. No model calls.
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict

from shared.utils import osint_evidence as oe
from shared.utils.house_ptr import live_rows_sql
from shared.utils.osint_features import OSINT_EVIDENCE_KEY, build_high_grade_osint_packets, build_osint_feature_rows
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("agent.osint_evidence")

INTERVAL_SEC = 6 * 3600
EVIDENCE_TTL_SEC = 2 * 86400            # a stopped job must not leave old evidence on show
SOURCE = "osint_evidence"

_QUERIES = (
    (oe.docket_events, "SELECT docket_id, case_name, date_filed, nos_code, is_enforcement, parent_ticker, materiality_score, url "
                       "FROM corporate_court_dockets WHERE date_filed >= CURRENT_DATE - $1::int AND parent_ticker IS NOT NULL"),
    (oe.contract_events, "SELECT award_id, parent_ticker, awarding_agency, award_usd, revenue_ratio, start_date "
                         "FROM material_federal_contracts WHERE start_date >= CURRENT_DATE - $1::int "
                         "AND start_date <= CURRENT_DATE AND parent_ticker IS NOT NULL"),
    (oe.rule_events, "SELECT document_number, title, publication_date, filed_at, html_url, affected_tickers, materiality_score "
                     "FROM federal_register_inspection WHERE is_material AND updated_at >= NOW() - make_interval(days => $1::int) "
                     "AND COALESCE(filed_at, publication_date::timestamptz) >= NOW() - make_interval(days => $1::int)"),
    (oe.sec_red_flag_events, "SELECT accession, ticker, form, flag_type, severity, filed_date, summary, source_url "
                             "FROM sec_accounting_red_flags WHERE filed_date >= CURRENT_DATE - $1::int"),
    (oe.fdic_stress_events, "SELECT cert, report_date, ticker, bank_name, uninsured_dep_pct, stress_flag "
                            "FROM fdic_bank_stress WHERE ticker IS NOT NULL AND stress_flag IN ('elevated', 'failed') "
                            "AND report_date >= CURRENT_DATE - ($1::int * 6)"),
    (oe.cfpb_spike_events, "SELECT day, ticker, product, complaint_count, velocity_z "
                           "FROM cfpb_complaints_daily WHERE day >= CURRENT_DATE - $1::int AND velocity_z >= 2.5"),
    (oe.cyber_breach_events, "SELECT event_id, source, ticker, entity_name, event_date, severity, summary "
                             "FROM cyber_breach_events WHERE ticker IS NOT NULL AND event_date >= CURRENT_DATE - $1::int"),
    (oe.recall_events, "SELECT recall_id, source, ticker, category, hazard_summary, recall_date, severity "
                       "FROM product_safety_recalls WHERE ticker IS NOT NULL AND recall_date >= CURRENT_DATE - $1::int"),
    (oe.congress_trade_events, "SELECT doc_id, member, ticker, side, traded_date, filed_date, committee_conflict, source_url "
                               "FROM congress_trades WHERE ticker IS NOT NULL AND side IN ('buy', 'sell') "
                               f"AND {live_rows_sql()} AND filed_date >= CURRENT_DATE - $1::int"),
    (oe.federal_grant_events, "SELECT award_id, ticker, agency, award_kind, amount_usd, start_date "
                              "FROM federal_grants_loans WHERE ticker IS NOT NULL AND amount_usd >= 10000000 "
                              "AND start_date >= CURRENT_DATE - $1::int AND start_date <= CURRENT_DATE"),
    (oe.corpjet_events, "SELECT sighting_id, kind, icao_hex, tail_number, ticker, operator, observed_date "
                        "FROM aviation_intel_sightings WHERE ticker IS NOT NULL AND kind = 'corporate_jet' "
                        "AND observed_date >= CURRENT_DATE - $1::int"),
)
_UPSERT_FEATURE = """
    INSERT INTO stock_features_daily (ticker, day, feature, value, source) VALUES ($1, $2, $3, $4, $5)
    ON CONFLICT (ticker, day, feature) DO UPDATE SET value = EXCLUDED.value, source = EXCLUDED.source
"""


class OsintEvidenceJob:
    def __init__(self, db: Any, redis: Any = None):
        self.db = db
        self.raw = getattr(redis, "raw", redis)

    async def run(self) -> None:
        await asyncio.sleep(600)
        while True:
            try:
                logger.info("OSINT evidence: %s", await self.run_once())
            except Exception as e:
                swallowed("agents.osint_evidence.pass", e, logger)
            await asyncio.sleep(INTERVAL_SEC)

    async def run_once(self) -> Dict[str, int]:
        events = []
        succeeded_queries = 0
        for build, sql in _QUERIES:
            try:
                events += build(await self.db.query(sql, oe.EVIDENCE_LOOKBACK_DAYS) or [])
                succeeded_queries += 1
            except Exception as exc:
                swallowed("agents.osint_evidence.query", exc, logger)
        today = datetime.now(timezone.utc).date()
        rows = build_osint_feature_rows(events, [today])
        if rows:
            await self.db.execute_many(_UPSERT_FEATURE, [(*row, SOURCE) for row in rows])
        packets = oe.newest_packets(build_high_grade_osint_packets(events, as_of=today))
        if self.raw is not None:
            if succeeded_queries == 0:
                from shared.utils.quiet_failures import dropped
                dropped("agents.osint_evidence.all_queries_failed", "all OSINT evidence queries failed; preserving existing Redis cache", logger)
            else:
                pipe = self.raw.pipeline(transaction=True)
                pipe.delete(OSINT_EVIDENCE_KEY)
                if packets:
                    pipe.hset(OSINT_EVIDENCE_KEY, mapping={t: json.dumps(v) for t, v in packets.items()})
                    pipe.expire(OSINT_EVIDENCE_KEY, EVIDENCE_TTL_SEC)
                await pipe.execute()
        return {"events": len(events), "features": len(rows), "tickers_with_evidence": len(packets)}


__all__ = ["OsintEvidenceJob"]
