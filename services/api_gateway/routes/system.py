import json
import logging
from fastapi import APIRouter, Depends, HTTPException, Request
from typing import Any, Dict, List, Optional

from services.api_gateway.dependencies import get_db_optional, get_redis_client, get_redis_optional
from shared.utils.rbac import Role, require_role
from shared.utils.config import config
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("api-gateway.system")

router = APIRouter(prefix="/api/v1/health", tags=["System"])

@router.get("/")
async def health_check(request: Request, redis = Depends(get_redis_client)):
    """Verify backend infrastructure status across all critical services."""
    redis_connected = False
    if redis:
        try:
            redis_connected = await redis.ping()
        except Exception:
            redis_connected = False

    timescale_connected = False
    try:
        db = request.app.state.db
        if db:
            await db.query("SELECT 1")
            timescale_connected = True
    except Exception:
        timescale_connected = False

    neo4j_connected = False
    try:
        neo4j = request.app.state.neo4j
        if neo4j:
            await neo4j.execute("RETURN 1")
            neo4j_connected = True
    except Exception:
        neo4j_connected = False

    all_healthy = redis_connected and timescale_connected and neo4j_connected

    return {
        "status": "online" if all_healthy else "degraded",
        "redis_connected": redis_connected,
        "timescale_connected": timescale_connected,
        "neo4j_connected": neo4j_connected,
        "active_configuration": {
            "maritime_dark_thresholds": config.get("maritime", {}).get("dark_threshold_hours"),
            "tracked_financial_instruments": len(config.get("financial", {}).get("geo_instruments", [])),
        }
    }


def _render_prometheus(counters: dict, gauges: dict, latencies: dict) -> str:
    """Renders aggregated metrics in Prometheus text exposition format.

    Metric names may already carry a label suffix (e.g. `foo{service="x"}`)
    from cross-service aggregation, so the label block is split off before the
    name is sanitized and reattached afterwards.
    """
    lines = []

    def emit(name: str, value, kind: str) -> None:
        base, _, labels = name.partition("{")
        clean = base.replace(":", "_").replace(".", "_").replace("-", "_")
        suffix = "{" + labels if labels else ""
        if not suffix:  # TYPE is declared once per metric family, not per series
            lines.append(f"# TYPE sentinel_{clean} {kind}")
        lines.append(f"sentinel_{clean}{suffix} {value}")

    for k, v in sorted(counters.items()):
        emit(k, v, "counter")
    for k, v in sorted(gauges.items()):
        emit(k, v, "gauge")
    for k, stats in sorted(latencies.items()):
        clean = k.replace(":", "_").replace(".", "_").replace("-", "_")
        lines.append(f"# TYPE sentinel_{clean}_seconds summary")
        lines.append(f'sentinel_{clean}_seconds{{quantile="0.5"}} {stats["p50_ms"] / 1000.0}')
        lines.append(f'sentinel_{clean}_seconds{{quantile="0.95"}} {stats["p95_ms"] / 1000.0}')
        lines.append(f'sentinel_{clean}_seconds_count {stats["count"]}')

    return "\n".join(lines) + "\n"


@router.get("/metrics", dependencies=[Depends(require_role(Role.ANALYST))])
async def get_system_metrics(redis=Depends(get_redis_optional)):
    """Prometheus metrics aggregated across every Sentinel process.

    Counters are recorded process-locally and published to Redis; this endpoint
    sums them. Without that aggregation only the gateway's own counters would
    ever be scraped, since each service is a separate container.
    """
    from fastapi.responses import PlainTextResponse
    from shared.utils.metrics import MetricsCollector, collect_all

    agg = await collect_all(redis)
    latencies = MetricsCollector.get_summary()["latencies"]
    return PlainTextResponse(
        _render_prometheus(agg["counters"], agg["gauges"], latencies),
        media_type="text/plain",
    )


@router.get("/metrics/json", dependencies=[Depends(require_role(Role.ANALYST))])
async def get_system_metrics_json(redis=Depends(get_redis_optional)):
    """JSON summary for dashboard components, aggregated across services."""
    from shared.utils.metrics import MetricsCollector, collect_all
    from shared.utils.circuit_breaker import all_breakers

    agg = await collect_all(redis)
    return {
        "counters": agg["counters"],
        "gauges": agg["gauges"],
        "latencies": MetricsCollector.get_summary()["latencies"],
        "circuit_breakers": all_breakers(),
    }

# Its own address since 30 Nov 2026: as "/sources" it was registered first and answered in place of health.py's list, which is the one the
# dashboard's status strip reads, so the strip's two source figures never loaded.
@router.get("/source-report", dependencies=[Depends(require_role(Role.ANALYST))])
async def get_source_health(redis=Depends(get_redis_optional)):
    """Each data source judged against its own rhythm: ok, thin, silent, or
    retired with the reason (services/agents/source_health_job.py)."""
    import json as _json
    from services.agents.source_health_job import REPORT_KEY

    raw = getattr(redis, "raw", redis) if redis is not None else None
    blob = await raw.get(REPORT_KEY) if raw is not None else None
    report = _json.loads(blob) if blob else {"generated_at": None, "counts": {}, "sources": []}
    # A source refusing us is shown even though the daily report cannot see it (shared/utils/source_refusal.py).
    from shared.utils.source_refusal import merge_into_report, refusals
    return merge_into_report(report, await refusals(raw))

@router.get("/subjects", dependencies=[Depends(require_role(Role.ANALYST))])
async def get_subject_board(redis=Depends(get_redis_optional), db=Depends(get_db_optional)):
    """Subjects with several independent kinds of data unusual in the last day, and the investigator's recent findings."""
    import json as _json
    from services.agents.subject_board import BOARD_KEY, WIDE_BOARD_KEY

    raw = getattr(redis, "raw", redis) if redis is not None else None
    blob = await raw.get(BOARD_KEY) if raw is not None else None
    board = _json.loads(blob) if blob else {"as_of": None, "subjects": []}
    # The wider board on trial (17 Dec 2026): only the subjects its five one-figure kinds add. Shown, never alerted.
    # Its failure is counted and leaves the main board served.
    board["wide"] = {"as_of": None, "subjects": []}
    try:
        wide = await raw.get(WIDE_BOARD_KEY) if raw is not None else None
        if wide:
            board["wide"] = _json.loads(wide)
    except Exception as exc:
        swallowed("api_gateway.system.wide_board", exc, logger)
    rows = await db.query("SELECT subject, asked_at, claims, direction, records, model, move_5 FROM subject_investigations "
                          "ORDER BY asked_at DESC LIMIT 20") if db is not None else []
    board["investigations"] = [
        {**dict(r), "claims": _json.loads(r["claims"]) if isinstance(r["claims"], str) else r["claims"],
         "records": _json.loads(r["records"]) if isinstance(r["records"], str) else r["records"]} for r in rows or []]
    return board

# Moved off /liveness (29 Nov 2026): that path is open so an orchestrator can probe it, and this router is mounted first, so the open probe answered
# with the whole mechanism list. health.py's /liveness now answers the probe.
@router.get("/mechanisms", dependencies=[Depends(require_role(Role.ANALYST))])
async def get_mechanism_liveness(redis=Depends(get_redis_optional)):
    """Which declared mechanisms have run, how often, and when they last did.

    The question this answers is the one that produced the largest single class
    of defect in this platform's audit: a mechanism built correctly, wired
    correctly, deployed, and never once executed. The admission bar that had
    never refused a candidate; the focus set that never reached the financial
    domain; the volume/open-interest chain wired end to end and receiving
    nothing; a vector index nobody had pruned. None was visible from the code,
    because the code was right every time.

    `never` is the list worth reading. A declared mechanism with a lifetime
    count of zero is a claim the platform makes about itself and has never once
    honoured.
    """
    from shared.utils.liveness import report

    rows = await report(redis)
    never = [r for r in rows if r["never"]]
    return {
        "declared": len(rows),
        "never_fired": len(never),
        # Named separately rather than left for a caller to filter, because the
        # filtered list is the entire point and a summary count is easy to skim
        # past.
        "never": [{"mechanism": r["mechanism"], "describes": r["describes"]} for r in never],
        "mechanisms": rows,
    }


@router.get("/model-quota")
async def model_quota(
    redis=Depends(get_redis_client),
    user: Dict[str, Any] = Depends(require_role(Role.VIEWER)),
) -> Dict[str, Any]:
    """Where each free-tier hosted model stands against its per-minute and per-day limits, most used first.
    Read only. `status` is ok, near limit (80% of any limit), at limit, cooling down (the provider refused a call) or no key set."""
    from shared.utils import model_quota as mq

    raw = getattr(redis, "raw", redis)
    models = await mq.snapshot(raw)
    return {"count": len(models), "models": models,
            "note": None if models else "No hosted-model limits are configured."}


@router.get("/model-checks", dependencies=[Depends(require_role(Role.VIEWER))])
async def model_checks(redis=Depends(get_redis_optional)):
    """The stored weekly checks (alert expected-move model, second-model audit of the text extractors) and the geopolitical risk reading
    (shared/utils/model_checks.py). Read only."""
    from services.agents.alert_move_job import REPORT_KEY as MOVE_KEY
    from services.agents.extract_audit_job import REPORT_KEY as AUDIT_KEY
    from shared.utils import model_checks as mc
    from shared.utils.gpr import LATEST_KEY as GPR_KEY

    raw = getattr(redis, "raw", redis)
    if raw is None:
        raise HTTPException(status_code=503, detail="Redis is not reachable.")
    return mc.build(await raw.get(MOVE_KEY), await raw.get(AUDIT_KEY), await raw.get(GPR_KEY))


@router.get("/redis", dependencies=[Depends(require_role(Role.ANALYST))])
async def redis_health(redis=Depends(get_redis_optional)):
    """Redis memory against its limit and keys evicted in roughly the last 24 hours (shared/utils/redis_health.py). Any eviction in that window, or 85%
    full, is listed in `alarms`, and the alarm clears by itself once a day passes without one. The baseline (eviction count at the window's start) is stored
    with the Redis run id and its start time; the counter restarts with the process (a new run's baseline is 0), a read never moves it, and an unreadable
    baseline is treated as unknown rather than as an error."""
    import time

    from shared.utils.redis_health import plan_baseline, summarize

    raw = getattr(redis, "raw", redis)
    if raw is None:
        raise HTTPException(status_code=503, detail="Redis is not reachable.")
    mem, stats, server = await raw.info("memory"), await raw.info("stats"), await raw.info("server")
    run_id = str(server.get("run_id") or "")
    evicted = int(stats.get("evicted_keys") or 0)
    key = "sentinel:redis:evicted_baseline"
    baseline, new_value = plan_baseline(await raw.get(key), run_id, int(time.time()), evicted)
    if new_value is not None:
        await raw.set(key, new_value)
    return summarize(mem, stats, baseline)


@router.get("/latency", dependencies=[Depends(require_role(Role.ANALYST))])
async def route_latency(min_requests: int = 1, limit: int = 50):
    """Per-route latency in this gateway process since it started: requests, mean, p50, p95, max, slow (over 1 s) and 5xx counts over each
    route's last 500 requests, slowest p95 first. Keyed by route template, so no tickers or user data appear."""
    from shared.utils.route_latency import BOOK, SLOW_MS, WINDOW

    return {"slow_ms": SLOW_MS, "window": WINDOW, "routes": BOOK.table(min_count=max(1, min_requests), limit=max(1, min(limit, 200)))}


@router.get("/correlation-funnel")
async def correlation_funnel(days: int = 7, db=Depends(get_db_optional), redis=Depends(get_redis_optional)):
    """What each correlation rule family produced in the last `days` (1 to 30): counts by alert tier, share of all correlations, rules and entities behind it
    (shared/utils/correlation_funnel.py). The input to the registered question of which families only ever reach WATCH and could stop feeding agents. Report only."""
    from shared.utils import correlation_funnel as cf
    from shared.utils.response_cache import cached_json

    if db is None:
        raise HTTPException(status_code=503, detail="The funnel is temporarily unavailable.")
    n = max(1, min(int(days), 30))
    raw = getattr(redis, "raw", redis)

    async def compute():
        rows = await db.query("SELECT rule_name, alert_tier, count(*) AS n, count(DISTINCT primary_entity_id) AS entities, "
                              "count(*) FILTER (WHERE 'graded_noise' = ANY(tags)) AS noise FROM correlations "
                              "WHERE detected_at > NOW() - make_interval(days => $1) GROUP BY 1, 2", n)
        return [dict(r) for r in rows or []]

    rows = await cached_json(raw, f"api:health:correlation_funnel_rows:{n}", compute, ttl=600, max_stale=3600)
    # Today's graded list (N16, 17 Dec 2026), read on every request: only the counts are cached, so a failed read is not kept for
    # an hour (code review, 17 Dec 2026). Unreadable grades leave the flag empty rather than showing every family as informative.
    retired = None
    try:
        from shared.utils.producer_grades import uninformative_rules
        from shared.utils.signal_store import PRODUCER_GRADES_KEY
        blob = await raw.get(PRODUCER_GRADES_KEY) if raw is not None else None
        if blob:
            retired = uninformative_rules(json.loads(blob if isinstance(blob, str) else blob.decode("utf-8")))
    except Exception as exc:
        swallowed("api.correlation_funnel.grades", exc, logger)
    return {"days": n, **cf.build(rows, retired)}


_RARITY_WARMUP_UNTIL = "2027-01-22"


@router.get("/rule-placebo", dependencies=[Depends(require_role(Role.VIEWER))])
async def rule_placebo_health(
    days: int = 30,
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
) -> Dict[str, Any]:
    """Compare each correlation rule's real matches against shifted-time placebo matches (`rule_placebo_daily`),
    paired with `correlation_rarity` coverage and its explicit warming-up cutoff (2027-01-22)."""
    from datetime import date as _date
    from shared.utils.response_cache import cached_json

    if db is None:
        raise HTTPException(status_code=503, detail="Placebo checks are temporarily unavailable.")
    n = max(1, min(int(days), 90))
    raw = getattr(redis, "raw", redis)

    async def compute() -> Dict[str, Any]:
        rules: List[Dict[str, Any]] = []
        unavailable: List[str] = []
        try:
            rows = await db.query(
                """
                SELECT rule_id, MAX(rule_name) AS rule_name,
                       COUNT(DISTINCT day) AS days,
                       COALESCE(SUM(triggers), 0) AS triggers,
                       COALESCE(SUM(matched), 0) AS matched,
                       COALESCE(SUM(matched_placebo), 0) AS matched_placebo,
                       COALESCE(SUM(matched_both), 0) AS matched_both
                FROM rule_placebo_daily
                WHERE day >= CURRENT_DATE - $1::int
                GROUP BY rule_id
                ORDER BY SUM(matched) DESC, rule_id
                LIMIT 30
                """,
                n,
            ) or []
            for r in rows:
                d = dict(r)
                trig = int(d.get("triggers") or 0)
                matched = int(d.get("matched") or 0)
                placebo = int(d.get("matched_placebo") or 0)
                both = int(d.get("matched_both") or 0)
                rules.append({
                    "rule_id": str(d.get("rule_id") or ""),
                    "rule_name": str(d.get("rule_name") or d.get("rule_id") or ""),
                    "days": int(d.get("days") or 0),
                    "triggers": trig,
                    "matched": matched,
                    "matched_placebo": placebo,
                    "matched_both": both,
                    "real_rate": round(matched / trig, 4) if trig > 0 else None,
                    "placebo_rate": round(placebo / trig, 4) if trig > 0 else None,
                    "lift": round(matched / placebo, 2) if placebo > 0 else None,
                })
        except Exception as exc:
            swallowed("api.rule_placebo.daily", exc, logger)
            unavailable.append("rule_placebo_daily")

        rarity: Dict[str, Any] = {
            "total_checked": 0,
            "rare_count": 0,
            "median_weeks_checked": None,
            "warming_up_until": _RARITY_WARMUP_UNTIL,
            "warming_up": _date.today().isoformat() < _RARITY_WARMUP_UNTIL,
        }
        try:
            rrow = await db.query_one(
                """
                SELECT COUNT(*) AS total_checked,
                       COUNT(*) FILTER (WHERE weeks_checked >= 4 AND weeks_matched <= 1) AS rare_count,
                       PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY weeks_checked) AS median_weeks_checked
                FROM correlation_rarity
                WHERE detected_at > NOW() - make_interval(days => $1)
                """,
                n,
            )
            if rrow:
                rarity["total_checked"] = int(rrow.get("total_checked") or 0)
                rarity["rare_count"] = int(rrow.get("rare_count") or 0)
                med = rrow.get("median_weeks_checked")
                rarity["median_weeks_checked"] = round(float(med), 1) if med is not None else None
        except Exception as exc:
            swallowed("api.rule_placebo.rarity", exc, logger)
            unavailable.append("correlation_rarity")

        return {"days": n, "rules": rules, "rarity": rarity, "unavailable": unavailable}

    cache_k = f"api:health:rule_placebo:{n}"
    res = await cached_json(raw, cache_k, compute, ttl=300, max_stale=3600)
    if isinstance(res, dict) and res.get("unavailable") and raw is not None and hasattr(raw, "delete"):
        try:
            await raw.delete(cache_k)
        except Exception as exc:
            swallowed("api.rule_placebo.cache_evict", exc, logger)
    return res


_COLLECTOR_CATALOG: tuple[tuple[str, str, str, tuple[str, ...]], ...] = (
    ("collector-tradfi", "Equities, options & shorts", "Finnhub, CBOE, FINRA, IBKR", ("tradfi", "finnhub_", "alpaca_extended", "alpaca_options", "institutional_fix", "equity_block", "options_flow", "market_anomaly")),
    ("collector-filings", "SEC filings & ownership", "EDGAR 8-K, 13D/13G, 13F, Form 4/144/D", ("filing", "sec_edgar", "sec_form4", "sec_company", "sec_filing", "insider_trade")),
    ("collector-macro", "Macro & shipping trade", "FRED, Treasury, EIA, BLS, IMF PortWatch", ("macro", "fred", "bls", "bea", "eia", "treasury", "portwatch", "macro_release")),
    ("collector-news", "News & conflict streams", "GDELT, RSS, wire releases", ("headline", "gdelt", "rss", "news", "reuters")),
    ("collector-crypto", "Crypto & perp funding", "Spot/perps feeds, whale transfers", ("crypto", "coinbase_", "binance_", "okx_", "whale_", "funding_rate")),
    ("collector-prediction", "Prediction markets", "Polymarket, Kalshi contracts", ("prediction_market_trade", "polymarket", "kalshi")),
    ("collector-ais", "Maritime AIS vessels", "Open Waters AIS (ODbL) / AISStream", ("ais", "open_waters", "aisstream", "vessel_dark", "vessel_sts", "vessel_spoof", "maritime")),
    ("collector-ships", "Ship register & plant heat", "GFW, UKMTO, MARAD, SWIR flares", ("ship", "gfw", "ukmto", "marad", "plant_heat")),
    ("collector-sar", "SAR dark-hull radar", "Sentinel-1 synthetic aperture radar", ("sar", "copernicus_sentinel1")),
    ("collector-radar", "Quant market radar", "Alpaca real-time scanner & radar", ("radar", "alpaca_quant_radar")),
    ("collector-adsb", "Aircraft transponders", "ADS-B military & corporate flights", ("adsb", "opensky", "flight_anomaly", "military_aircraft")),
    ("collector-geo", "Geopolitical & hazards", "FIRMS fires, USGS, NHC, GDACS", ("geo", "firms", "usgs", "nhc", "gdacs", "geopolitical")),
    ("collector-civic", "Civic oversight & local", "Flock/ALPR, CCOPS, FOIA, procurement", ("civic", "flock", "foia", "procurement")),
    ("collector-social", "Retail attention", "ApeWisdom, Adanos daily buzz", ("social", "telegram", "reddit", "twitter", "apewisdom", "adanos")),
)

_EXTERNAL_FETCHERS: tuple[tuple[str, str, str], ...] = (
    ("SEC Bulk FTD & N-PORT", "fails_to_deliver", "settle_day"),
    ("Reg SHO Threshold", "reg_sho_threshold", "list_date"),
    ("Congress Disclosures", "congress_trades", "filed_date"),
    ("Federal Register", "federal_register_inspection", "publication_date"),
    ("USAspending Contracts", "material_federal_contracts", "start_date"),
    ("Federal Grants & Loans", "federal_grants_loans", "start_date"),
    ("Corporate Court Dockets", "corporate_court_dockets", "date_filed"),
    ("Lobbying Shocks (LDA)", "lobbying_shocks", "updated_at"),
    ("ClinicalTrials.gov", "clinical_trial_catalysts", "primary_completion_date"),
    ("Physical Hazards", "physical_hazard_events", "event_date"),
    ("Cloud Outages", "cloud_infra_outages", "observed_date"),
    ("FDIC Bank Stress", "fdic_bank_stress", "ingested_at"),
)


@router.get("/collectors", dependencies=[Depends(require_role(Role.ANALYST))])
async def collector_transparency(
    db=Depends(get_db_optional),
    redis=Depends(get_redis_optional),
) -> Dict[str, Any]:
    """Collector transparency strip (#12): all 14 collector services, 12 external fetchers,
    DLQ queue depths, and telemetry integrity summary."""
    from shared.utils.heartbeat import is_component_healthy
    from shared.utils.response_cache import cached_json
    from shared.utils.status_keys import DLQ_DEFERRED_KEY, DLQ_REPLAY_QUEUE_KEY, INTEGRITY_CHECK_KEY

    raw = getattr(redis, "raw", redis)

    async def compute() -> Dict[str, Any]:
        unavailable: List[str] = []
        raw_rows: List[tuple[str, str, int, Optional[str]]] = []
        ship_sightings_24h: Optional[tuple[int, Optional[str]]] = None
        if db is not None:
            try:
                rows = await db.query(
                    """
                    SELECT LOWER(COALESCE(source, '')) AS src,
                           LOWER(COALESCE(type, '')) AS typ,
                           COUNT(*) AS events_24h,
                           MAX(occurred_at) AS newest_at
                    FROM events
                    WHERE occurred_at > NOW() - INTERVAL '24 hours'
                    GROUP BY 1, 2
                    """
                ) or []
                for r in rows:
                    d = dict(r)
                    src = str(d.get("src") or "")
                    typ = str(d.get("typ") or "")
                    cnt = int(d.get("events_24h") or 0)
                    newest = d["newest_at"].isoformat() if hasattr(d.get("newest_at"), "isoformat") else d.get("newest_at")
                    raw_rows.append((src, typ, cnt, str(newest) if newest else None))
            except Exception as exc:
                swallowed("api.health.collectors.events", exc, logger)
                unavailable.append("events")
            try:
                srow = await db.query_one(
                    "SELECT COUNT(*) AS n, MAX(seen_at) AS newest_at FROM ship_sightings WHERE seen_at > NOW() - INTERVAL '24 hours'"
                )
                if srow:
                    s_newest = srow.get("newest_at")
                    ship_sightings_24h = (
                        int(srow.get("n") or 0),
                        s_newest.isoformat() if hasattr(s_newest, "isoformat") else (str(s_newest) if s_newest else None),
                    )
            except Exception as exc:
                swallowed("api.health.collectors.ship_sightings", exc, logger)
        else:
            unavailable.append("database")

        heartbeats: Dict[str, bool] = {}
        if redis is not None:
            for svc, *_ in _COLLECTOR_CATALOG:
                try:
                    heartbeats[svc] = bool(await is_component_healthy(redis, svc))
                except Exception:
                    heartbeats[svc] = False

        collectors: List[Dict[str, Any]] = []
        for svc, domain, sources, prefixes in _COLLECTOR_CATALOG:
            events_24h = 0
            newest_at: Optional[str] = None
            for src, typ, cnt, newest in raw_rows:
                matched = (
                    src == svc
                    or typ == svc
                    or any(src == p or typ == p or src.startswith(p) or typ.startswith(p) for p in prefixes)
                )
                if matched:
                    events_24h += cnt
                    if newest and (not newest_at or newest > newest_at):
                        newest_at = newest
            if svc == "collector-ships" and ship_sightings_24h is not None:
                s_cnt, s_newest = ship_sightings_24h
                events_24h += s_cnt
                if s_newest and (not newest_at or s_newest > newest_at):
                    newest_at = s_newest
            is_unknown = "events" in unavailable or "database" in unavailable
            if is_unknown:
                status = "live" if heartbeats.get(svc) else "unknown"
            elif events_24h > 0 or heartbeats.get(svc):
                status = "live"
            else:
                status = "quiet"
            collectors.append({
                "service": svc,
                "domain": domain,
                "sources": sources,
                "events_24h": events_24h if not is_unknown else None,
                "newest_at": newest_at,
                "status": status,
            })

        fetchers: List[Dict[str, Any]] = []
        for label, table, date_col in _EXTERNAL_FETCHERS:
            if db is None:
                fetchers.append({"name": label, "table": table, "rows": None, "latest": None, "status": "unknown"})
                continue
            try:
                row = await db.query_one(f"SELECT COUNT(*) AS n, MAX({date_col}) AS latest FROM {table}")
                n_rows = int((row or {}).get("n") or 0)
                latest_val = (row or {}).get("latest")
                latest_iso = latest_val.isoformat() if hasattr(latest_val, "isoformat") else (str(latest_val) if latest_val else None)
                fetchers.append({
                    "name": label,
                    "table": table,
                    "rows": n_rows,
                    "latest": latest_iso,
                    "status": "populated" if n_rows > 0 else "empty",
                })
            except Exception as exc:
                swallowed(f"api.health.collectors.{table}", exc, logger)
                fetchers.append({"name": label, "table": table, "rows": None, "latest": None, "status": "unavailable"})

        dlq: Dict[str, Optional[int]] = {"deferred": None, "replay_queue": None}
        integrity: Optional[Dict[str, Any]] = None
        if raw is not None:
            try:
                if hasattr(raw, "zcard"):
                    dlq["deferred"] = int(await raw.zcard(DLQ_DEFERRED_KEY) or 0)
            except Exception as exc:
                swallowed("api.health.collectors.dlq_deferred", exc, logger)
            try:
                if hasattr(raw, "llen"):
                    dlq["replay_queue"] = int(await raw.llen(DLQ_REPLAY_QUEUE_KEY) or 0)
            except Exception as exc:
                swallowed("api.health.collectors.dlq_replay", exc, logger)
            try:
                blob = await raw.get(INTEGRITY_CHECK_KEY)
                if blob:
                    integrity = json.loads(blob.decode() if isinstance(blob, bytes) else blob)
            except Exception as exc:
                swallowed("api.health.collectors.integrity", exc, logger)

        return {
            "collector_count": len(collectors),
            "fetcher_count": len(fetchers),
            "collectors": collectors,
            "external_fetchers": fetchers,
            "dlq": dlq,
            "integrity": integrity,
            "unavailable": unavailable,
        }

    cache_k = "api:health:collectors:v1"
    if db is None:
        return await compute()
    res = await cached_json(raw, cache_k, compute, ttl=60, max_stale=600)
    if isinstance(res, dict) and res.get("unavailable") and raw is not None and hasattr(raw, "delete"):
        try:
            await raw.delete(cache_k)
        except Exception as exc:
            swallowed("api.health.collectors.cache_evict", exc, logger)
    return res

