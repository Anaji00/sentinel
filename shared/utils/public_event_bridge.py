"""
shared/utils/public_event_bridge.py

Pure threshold-gated Kafka event builder for Sentinel's Waves 1-7 public
datasets. No third-party dependency: the stdlib, the shared event models, and
quiet_failures, which is itself stdlib-only.

Design invariants:
  - Persist-before-publish: callers MUST upsert Postgres rows before invoking
    these builders and publishing to Kafka.
  - Emits valid `RawEvent` envelopes on `Topics.RAW_TRADFI` with `source="altdata"`
    (registered in `TradFiEnricher.PASSTHROUGH_SOURCES`) carrying a schema-validated
    `raw_payload["normalized_event"]` dict, so `TradFiEnricher.enrich()` validates
    and forwards every event into TimescaleDB + `Topics.ENRICHED_EVENTS` cleanly
    with zero unrouted drops.
  - Strictly uses active, non-retired `EventType.*` members (never resurrects
    retired `Domain.CYBER` or unproduced types).
  - Deterministic `uuid5` event IDs so duplicate passes never double-store.
"""
from __future__ import annotations

import uuid
from datetime import date, datetime, time, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

from shared.utils.quiet_failures import swallowed

from shared.kafka import Topics
from shared.models.events import Entity, EntityType, EventType, NormalizedEvent
from shared.utils.altdata_events import SOURCE as PASSTHROUGH_SOURCE
from shared.utils.source_time import SOURCE_DAY

NEW_YORK = ZoneInfo("America/New_York")

Emission = Tuple[str, str, Dict[str, Any]]  # (topic, key, RawEvent-compatible dict)

_SEVERITY_SCORE: Dict[str, float] = {
    "critical": 0.85,
    "high": 0.72,
    "medium": 0.55,
    "low": 0.35,
}


def _dt_utc(raw: Any) -> datetime:
    if isinstance(raw, datetime):
        return (raw if raw.tzinfo else raw.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
    if isinstance(raw, date):
        return datetime(raw.year, raw.month, raw.day, tzinfo=timezone.utc)
    text = str(raw or "").strip()
    if text:
        try:
            iso = text.replace("Z", "+00:00") if "T" in text else f"{text[:10]}T00:00:00+00:00"
            dt = datetime.fromisoformat(iso)
            return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)
        except ValueError as _exc:
            # The fallback below stamps the event with now(), so an unparseable date
            # silently becomes today. Counted, since that is a data-quality fault
            # rather than a recoverable one.
            swallowed("utils.public_event_bridge.event_time", _exc)
    return datetime.now(timezone.utc)


def seen_key(event_id: str) -> str:
    """Marks an event as sent. The filings collector and the bridge both set it, so whichever sends a red flag first is the only one."""
    return f"sentinel:pub_bridge:ev:{event_id}"


# Longer than the longest look-back of the bridge (120 days for bank reports): a shorter memory sent one bank record nine times in 130 days.
SEEN_SEC = 180 * 86400


def stamp_today(payload: Dict[str, Any], now: datetime) -> Dict[str, Any]:
    """The payload with a record dated today, and no time of day, stamped `now`; any other as it is. Today is the date in UTC or in New York, where
    most of these offices are."""
    at = datetime.fromisoformat(payload["occurred_at"])
    if at.time() != time(0) or at.date() not in (now.date(), now.astimezone(NEW_YORK).date()):
        return payload
    stamp = now.isoformat()
    raw = payload["raw_payload"]
    return {**payload, "occurred_at": stamp,
            "raw_payload": {**raw, "time_basis": SOURCE_DAY, "normalized_event": {**raw["normalized_event"], "occurred_at": stamp}}}


def _eid(seed: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"sentinel:pub_bridge:{seed}"))


def _make_event(
    *,
    key: str,
    origin_source: str,
    event_type: EventType,
    seed: str,
    occurred_at: Any,
    headline: str,
    summary: str = "",
    ticker: Optional[str] = None,
    entity_id: Optional[str] = None,
    entity_type: EntityType = EntityType.COMPANY,
    entity_name: Optional[str] = None,
    severity: str = "medium",
    tags: Sequence[str] = (),
    url: Optional[str] = None,
    latitude: Optional[float] = None,
    longitude: Optional[float] = None,
    extra: Mapping[str, Any] | None = None,
) -> Emission:
    event_id = _eid(seed)
    occ = _dt_utc(occurred_at)
    primary_id = (ticker or entity_id or key or "PUBLIC").strip().upper()[:64]
    primary_type = EntityType.COMPANY if ticker else entity_type
    primary_name = (entity_name or primary_id)[:120]

    # Context-only ALT_DATA_READING events keep anomaly_score=0.0 per altdata_events invariant.
    score = 0.0 if event_type == EventType.ALT_DATA_READING else _SEVERITY_SCORE.get(severity.lower(), 0.55)
    tag_list = ["public_bridge", origin_source, *[str(t) for t in tags if t]]
    if ticker:
        tag_list.append(f"ticker:{ticker.upper()}")
    if extra and extra.get("sub_kind"):
        tag_list.append(str(extra["sub_kind"]))

    norm = NormalizedEvent(
        event_id=event_id,
        type=event_type,
        source=origin_source,
        occurred_at=occ,
        primary_entity=Entity(id=primary_id, type=primary_type, name=primary_name),
        headline=headline[:240],
        summary=(summary or headline)[:500],
        url=str(url)[:400] if url else None,
        latitude=float(latitude) if latitude is not None else None,
        longitude=float(longitude) if longitude is not None else None,
        tags=list(dict.fromkeys(tag_list)),
        anomaly_score=score,
    )
    norm_dict = norm.model_dump(mode="json")

    raw_payload: Dict[str, Any] = {
        "normalized_event": norm_dict,
        "event_type": event_type.value,
        "headline": headline[:240],
        "severity": severity,
        "origin_source": origin_source,
        **(dict(extra) if extra else {}),
    }
    if ticker:
        raw_payload["ticker"] = ticker.upper()

    return (
        Topics.RAW_TRADFI,
        primary_id,
        {
            "event_id": event_id,
            "source": PASSTHROUGH_SOURCE,
            "type": event_type.value,
            "occurred_at": occ.isoformat(),
            "raw_payload": raw_payload,
        },
    )


def build_sec_red_flag_emissions(rows: Sequence[Mapping[str, Any]]) -> List[Emission]:
    """Emit `EventType.FILING` via passthrough for NT 10-K/Q & 8-K 4.01/4.02/3.01."""
    out: List[Emission] = []
    for r in rows or ():
        accn = str(r.get("accession") or "").strip()
        ticker = str(r.get("ticker") or "").strip().upper()
        if not accn or not ticker:
            continue
        out.append(
            _make_event(
                key=ticker,
                origin_source="sec_red_flags",
                event_type=EventType.FILING,
                seed=f"sec_rf:{accn}",
                occurred_at=r.get("filed_date"),
                headline=f"{ticker} {r.get('form') or 'SEC'}: {r.get('summary') or r.get('flag_type')}",
                ticker=ticker,
                severity=str(r.get("severity") or "high"),
                tags=("sec_red_flag", str(r.get("flag_type") or "")),
                url=r.get("source_url"),
                extra={"form": r.get("form"), "flag_type": r.get("flag_type"), "accession": accn, "url": r.get("source_url")},
            )
        )
    return out


def build_cyber_breach_emissions(rows: Sequence[Mapping[str, Any]]) -> List[Emission]:
    """Emit `INFRASTRUCTURE_DEGRADED` via passthrough for critical KEV or >=100k HIPAA breaches."""
    out: List[Emission] = []
    for r in rows or ():
        eid = str(r.get("event_id") or "").strip()
        src = str(r.get("source") or "").strip()
        sev = str(r.get("severity") or "medium").lower()
        affected = int(r.get("individuals_affected") or 0)
        if not eid:
            continue
        if src == "cisa_kev" and sev != "critical":
            continue
        if src == "hhs_hipaa" and affected < 100_000:
            continue
        ticker = str(r.get("ticker") or "").strip().upper() or None
        sub_kind = "kev_vulnerability" if src == "cisa_kev" else "hipaa_breach"
        out.append(
            _make_event(
                key=ticker or eid,
                origin_source=src or "cyber_public",
                event_type=EventType.INFRASTRUCTURE_DEGRADED,
                seed=f"cyber:{eid}",
                occurred_at=r.get("event_date"),
                headline=f"{r.get('entity_name')}: {r.get('summary') or eid}",
                ticker=ticker,
                entity_id=eid,
                entity_type=EntityType.INFRASTRUCTURE,
                entity_name=str(r.get("entity_name") or eid),
                severity=sev,
                tags=(sub_kind,),
                extra={"sub_kind": sub_kind, "event_id_ref": eid, "individuals_affected": affected or None, "due_date": str(r.get("due_date") or "") or None},
            )
        )
    return out


# The status page's own scale. An incident with no overall impact is "none".
_OUTAGE_SEVERITY = {"critical": "critical", "major": "high", "minor": "medium"}


def build_cloud_outage_emissions(rows: Sequence[Mapping[str, Any]]) -> List[Emission]:
    """Emit `INFRASTRUCTURE_DEGRADED` via passthrough only when an outage is actively occurring."""
    out: List[Emission] = []
    for r in rows or ():
        incidents = int(r.get("active_incidents") or 0)
        ind = str(r.get("indicator") or "none").lower()
        if incidents <= 0 and ind in ("none", "operational", ""):
            continue
        oid = str(r.get("outage_id") or "").strip()
        provider = str(r.get("provider") or "Cloud").strip()
        ticker = str(r.get("ticker") or "").strip().upper() or None
        out.append(
            _make_event(
                key=ticker or provider,
                origin_source="statuspage_cloud",
                event_type=EventType.INFRASTRUCTURE_DEGRADED,
                seed=f"cloud:{oid}:{ind}",     # one event a day for each severity, not one for every change in the count
                occurred_at=r.get("observed_date"),
                headline=f"{provider} outage ({ind}): {r.get('headline') or f'{incidents} active incident(s)'}",
                ticker=ticker,
                entity_id=provider,
                entity_type=EntityType.INFRASTRUCTURE,
                entity_name=provider,
                severity=_OUTAGE_SEVERITY.get(ind, "low"),
                tags=("cloud_outage",),
                extra={"provider": provider, "indicator": ind, "active_incidents": incidents},
            )
        )
    return out


def build_recall_and_grant_emissions(
    *,
    recalls: Sequence[Mapping[str, Any]] = (),
    grants: Sequence[Mapping[str, Any]] = (),
) -> List[Emission]:
    """Emit `REGULATORY_EVENT` via passthrough for major recalls (>=50k units or Class I) and >=$50M grants."""
    out: List[Emission] = []
    for r in recalls or ():
        rid = str(r.get("recall_id") or "").strip()
        ticker = str(r.get("ticker") or "").strip().upper()
        units = int(r.get("affected_units") or 0)
        sev = str(r.get("severity") or "medium").lower()
        if not rid or not ticker or (sev != "high" and units < 50_000):
            continue
        out.append(
            _make_event(
                key=ticker,
                origin_source=str(r.get("source") or "safety_recall"),
                event_type=EventType.REGULATORY_EVENT,
                seed=f"recall:{rid}",
                occurred_at=r.get("recall_date"),
                headline=f"{ticker} {r.get('category') or 'product'} recall: {r.get('hazard_summary') or rid}",
                ticker=ticker,
                severity=sev,
                tags=("safety_recall", str(r.get("category") or "")),
                extra={"recall_id": rid, "affected_units": units or None},
            )
        )
    for g in grants or ():
        aid = str(g.get("award_id") or "").strip()
        ticker = str(g.get("ticker") or "").strip().upper()
        amt = float(g.get("amount_usd") or 0.0)
        if not aid or not ticker or amt < 50_000_000.0:
            continue
        out.append(
            _make_event(
                key=ticker,
                origin_source="usaspending_grants",
                event_type=EventType.REGULATORY_EVENT,
                seed=f"grant:{aid}",
                occurred_at=g.get("start_date"),
                headline=f"{ticker} awarded ${amt / 1e6:,.1f}M federal {g.get('award_kind') or 'grant'} ({g.get('agency')})",
                ticker=ticker,
                severity="high",
                tags=("federal_grant",),
                extra={"award_id": aid, "amount_usd": amt, "agency": g.get("agency")},
            )
        )
    return out


def build_alt_reading_emissions(
    *,
    cfpb_rows: Sequence[Mapping[str, Any]] = (),
    fdic_rows: Sequence[Mapping[str, Any]] = (),
    congress_rows: Sequence[Mapping[str, Any]] = (),
) -> List[Emission]:
    """Emit high-signal CFPB spikes, FDIC bank stress, and committee-conflict Congress trades."""
    out: List[Emission] = []
    for c in cfpb_rows or ():
        ticker = str(c.get("ticker") or "").strip().upper()
        z = float(c.get("velocity_z") or 0.0)
        cnt = int(c.get("complaint_count") or 0)
        if not ticker or z < 3.0 or cnt < 10:
            continue
        day = str(c.get("day") or "")
        prod = str(c.get("product") or "General")
        out.append(
            _make_event(
                key=ticker,
                origin_source="cfpb_complaints",
                event_type=EventType.ALT_DATA_READING,
                seed=f"cfpb:{ticker}:{day}:{prod}",
                occurred_at=c.get("day"),
                headline=f"{ticker} CFPB complaint spike: {cnt} complaints in {prod} (+{z:.1f}σ)",
                ticker=ticker,
                severity="high",
                tags=("alt_data", "context_only", "cfpb_spike"),
                extra={"velocity_z": z, "complaint_count": cnt, "product": prod},
            )
        )
    for b in fdic_rows or ():
        flag = str(b.get("stress_flag") or "normal").lower()
        if flag not in ("elevated", "failed"):
            continue
        ticker = str(b.get("ticker") or "").strip().upper() or None
        cert = str(b.get("cert") or "")
        rdate = str(b.get("report_date") or "")
        out.append(
            _make_event(
                key=ticker or cert,
                origin_source="fdic_bank_stress",
                event_type=EventType.ALT_DATA_READING,
                seed=f"fdic:{cert}:{rdate}:{flag}",
                occurred_at=b.get("report_date"),
                headline=f"FDIC {flag}: {b.get('bank_name')} ({b.get('uninsured_dep_pct') or '?'}% uninsured deposits)",
                ticker=ticker,
                entity_id=f"FDIC:{cert}",
                entity_type=EntityType.COMPANY,
                entity_name=str(b.get("bank_name") or cert),
                severity="critical" if flag == "failed" else "high",
                tags=("alt_data", "context_only", "fdic_stress"),
                extra={"cert": cert, "uninsured_dep_pct": b.get("uninsured_dep_pct"), "cre_to_equity_pct": b.get("cre_to_equity_pct")},
            )
        )
    for t in congress_rows or ():
        ticker = str(t.get("ticker") or "").strip().upper()
        conflict = str(t.get("committee_conflict") or "").strip()
        side = str(t.get("side") or "").lower()
        if not ticker or not conflict:
            continue
        doc_id = str(t.get("doc_id") or "")
        out.append(
            _make_event(
                key=ticker,
                origin_source="congress_stock_act",
                event_type=EventType.INSIDER_TRADE,
                seed=f"congress:{doc_id}",
                occurred_at=t.get("filed_date") or t.get("traded_date"),
                headline=f"Congress {side} on {ticker} by {t.get('member')} ({conflict})",
                ticker=ticker,
                severity="high",
                tags=("congress_trade", "committee_conflict"),
                extra={"doc_id": doc_id, "member": t.get("member"), "side": side, "committee_conflict": conflict},
            )
        )
    return out


def build_aviation_and_hazard_emissions(
    *,
    aviation_rows: Sequence[Mapping[str, Any]] = (),
    hazard_rows: Sequence[Mapping[str, Any]] = (),
) -> List[Emission]:
    """Emit corporate jet sightings (`FLIGHT_ANOMALY`) and severe hurricanes (`HEADLINE`) via passthrough."""
    out: List[Emission] = []
    for a in aviation_rows or ():
        ticker = str(a.get("ticker") or "").strip().upper()
        if str(a.get("kind") or "") != "corporate_jet" or not ticker or not (a.get("alt_ft") or 0) > 0:   # the headline says airborne
            continue
        sid = str(a.get("sighting_id") or "")
        tail = str(a.get("tail_number") or a.get("icao_hex") or "")
        out.append(
            _make_event(
                key=ticker,
                origin_source="airplanes_live_corpjet",
                event_type=EventType.FLIGHT_ANOMALY,
                seed=f"jet:{sid}",
                occurred_at=a.get("observed_date"),
                headline=f"Corporate jet {tail} ({ticker}) airborne",
                ticker=ticker,
                severity="medium",
                tags=("corporate_jet",),
                latitude=a.get("lat"),
                longitude=a.get("lon"),
                extra={"tail_number": a.get("tail_number"), "icao24": a.get("icao_hex"), "lat": a.get("lat"), "lon": a.get("lon"), "alt_ft": a.get("alt_ft")},
            )
        )
    for h in hazard_rows or ():
        sev = str(h.get("severity") or "info").lower()
        if str(h.get("source") or "") != "nhc_hurricane" or sev not in ("high", "critical"):
            continue
        hid = str(h.get("hazard_id") or "")
        out.append(
            _make_event(
                key=hid,
                origin_source="nhc_hurricane",
                event_type=EventType.HEADLINE,
                seed=f"hazard:{hid}:{h.get('event_date')}",
                occurred_at=h.get("event_date"),
                headline=f"NHC {h.get('title')} ({h.get('region')}): {h.get('details')}",
                entity_id=hid,
                entity_type=EntityType.INFRASTRUCTURE,
                entity_name=str(h.get("title") or hid),
                severity=sev,
                tags=("nhc_hurricane", "physical_hazard"),
                latitude=h.get("lat"),
                longitude=h.get("lon"),
                extra={"sub_kind": "nhc_hurricane", "lat": h.get("lat"), "lon": h.get("lon"), "region": h.get("region")},
            )
        )
    return out
