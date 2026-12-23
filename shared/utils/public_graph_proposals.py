"""
shared/utils/public_graph_proposals.py

Pure builders emitting governed Neo4j `Topics.ONTOLOGY_PROPOSALS` payloads in the
exact `LINK_ENTITY` envelope consumed by `services/agents/supervisor.py`
(`GraphSupervisor.execute_proposal` / `execute_batch_proposals`).

Invariants:
  - Every predicate is strictly verified against `VALID_PREDICATES`.
  - Every node label is strictly verified against `ALLOWED_NODE_LABELS`.
  - Every edge is verified against `edge_proposals.refusal_reason(...) is None`
    (never emits self-loops or retired cyber artefacts like `CVE-...`).
  - Edge properties contain scalars only (Neo4j rejects nested dicts/lists).
"""
from __future__ import annotations

import math
from typing import Any, Dict, List, Mapping, Optional, Sequence

from shared.models.ontology import ALLOWED_NODE_LABELS, VALID_PREDICATES
from shared.utils.edge_proposals import refusal_reason


def _scalar_props(raw: Mapping[str, Any] | None) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for k, v in (raw or {}).items():
        if v is None:
            continue
        if isinstance(v, (bool, int, str)):
            if isinstance(v, str) and not v.strip():
                continue
            out[str(k)] = v
        elif isinstance(v, float) and math.isfinite(v):
            out[str(k)] = v
    return out


def _proposal(
    *,
    source_id: str,
    source_label: str,
    predicate: str,
    target_id: str,
    target_label: str,
    confidence: float,
    provenance: str,
    relationship: str = "",
    properties: Mapping[str, Any] | None = None,
) -> Optional[Dict[str, Any]]:
    if predicate not in VALID_PREDICATES:
        raise ValueError(f"Unallowlisted predicate: {predicate}")
    if source_label not in ALLOWED_NODE_LABELS:
        raise ValueError(f"Unallowlisted source label: {source_label}")
    if target_label not in ALLOWED_NODE_LABELS:
        raise ValueError(f"Unallowlisted target label: {target_label}")

    src = str(source_id or "").strip().upper()[:140]
    tgt = str(target_id or "").strip().upper()[:140]
    if not src or not tgt:
        return None
    if refusal_reason(predicate, src, tgt, relationship) is not None:
        return None

    conf = round(max(0.1, min(1.0, float(confidence))), 3)
    props = _scalar_props(properties)
    props["provenance"] = provenance

    return {
        "entity_id": src,
        "action": "LINK_ENTITY",
        "source": provenance,
        "data": {
            "target_id": tgt,
            "source_label": source_label,
            "target_label": target_label,
            "relation_type": predicate,
            "weight": 1.0,
            "confidence": conf,
            "source": provenance,
            "relationship": relationship[:160],
            "properties": props,
        },
    }


def proposals_from_congress_trades(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for r in rows or ():
        member = str(r.get("member") or "").strip()
        ticker = str(r.get("ticker") or "").strip().upper()
        if not member or not ticker:
            continue
        if str(r.get("side") or "").strip().lower() != "buy":
            continue            # a sale, an exchange or an unread side does not show that the member holds the stock
        prop = _proposal(
            source_id=member,
            source_label="Person",
            predicate="HOLDS_STAKE_IN",
            target_id=ticker,
            target_label="Company",
            confidence=0.92,
            provenance="stock_act_ptr",
            relationship=f"STOCK Act {r.get('side') or 'trade'}",
            properties={
                "chamber": r.get("chamber"),
                "party": r.get("party"),
                "side": r.get("side"),
                "amount_range": r.get("amount_range"),
                "committee_conflict": r.get("committee_conflict"),
                "traded_date": str(r.get("traded_date") or ""),
            },
        )
        if prop:
            out.append(prop)
    return out


def proposals_from_fec_pacs(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for r in rows or ():
        ticker = str(r.get("ticker") or "").strip().upper()
        recip = str(r.get("recipient_name") or "").strip()
        if not ticker or not recip:
            continue
        prop = _proposal(
            source_id=ticker,
            source_label="Company",
            predicate="LOBBIED",
            target_id=recip,
            target_label="Person",
            confidence=0.90,
            provenance="openfec_schedule_b",
            relationship="Corporate PAC contribution",
            properties={
                "committee_id": r.get("committee_id"),
                "amount_usd": r.get("amount_usd"),
                "cycle": r.get("cycle"),
            },
        )
        if prop:
            out.append(prop)
    return out


def proposals_from_fara(rows: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for r in rows or ():
        reg = str(r.get("registrant_name") or "").strip()
        principal = str(r.get("foreign_principal") or "").strip()
        if not reg or not principal or r.get("terminated_date"):
            continue
        prop = _proposal(
            source_id=principal,
            source_label="Organization",
            predicate="AFFILIATED_WITH",
            target_id=reg,
            target_label="Lobbyist",
            confidence=0.95,
            provenance="doj_fara",
            relationship="FARA foreign principal registration",
            properties={"country": r.get("country"), "reg_num": r.get("reg_num")},
        )
        if prop:
            out.append(prop)
    return out


def proposals_from_muni_contracts_and_grants(
    *,
    muni_contracts: Sequence[Mapping[str, Any]] = (),
    federal_grants: Sequence[Mapping[str, Any]] = (),
) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for m in muni_contracts or ():
        ticker = str(m.get("ticker") or "").strip().upper()
        agency = str(m.get("agency") or "").strip()
        if not ticker or not agency:
            continue
        prop = _proposal(
            source_id=ticker,
            source_label="Company",
            predicate="CONTRACTED_BY",
            target_id=agency,
            target_label="GovernmentAgency",
            confidence=0.88,
            provenance=str(m.get("source") or "socrata"),
            relationship="Municipal surveillance/tech contract",
            properties={"city": m.get("city"), "state": m.get("state"), "amount_usd": m.get("amount_usd")},
        )
        if prop:
            out.append(prop)
    for g in federal_grants or ():
        ticker = str(g.get("ticker") or "").strip().upper()
        agency = str(g.get("agency") or "").strip()
        aid = str(g.get("award_id") or "").strip()
        if not ticker or not agency or not aid:
            continue
        prop = _proposal(
            source_id=f"GRANT:{aid}",
            source_label="Contract",
            predicate="AWARDED_TO",
            target_id=ticker,
            target_label="Company",
            confidence=0.95,
            provenance="usaspending_grants",
            relationship=f"{agency} {g.get('award_kind') or 'grant'}",
            properties={"agency": agency, "amount_usd": g.get("amount_usd"), "award_kind": g.get("award_kind")},
        )
        if prop:
            out.append(prop)
    return out


def proposals_from_aviation_and_cyber(
    *,
    aviation: Sequence[Mapping[str, Any]] = (),
    cyber: Sequence[Mapping[str, Any]] = (),
    sanctions: Sequence[Mapping[str, Any]] = (),
) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for a in aviation or ():
        ticker = str(a.get("ticker") or "").strip().upper()
        tail = str(a.get("tail_number") or a.get("icao_hex") or "").strip().upper()
        if not ticker or not tail:
            continue
        prop = _proposal(
            source_id=tail,
            source_label="Aircraft",
            predicate="OPERATED_BY",
            target_id=ticker,
            target_label="Company",
            confidence=0.90,
            provenance="faa_airplanes_live",
            relationship="Corporate aircraft registry/sighting",
            properties={"aircraft_type": a.get("aircraft_type"), "operator": a.get("operator")},
        )
        if prop:
            out.append(prop)
    for c in cyber or ():
        ticker = str(c.get("ticker") or "").strip().upper()
        eid = str(c.get("event_id") or "").strip()
        if not ticker or not eid:
            continue
        # Link to the issuing regulatory agency (CISA / HHS OCR) rather than a retired CVE artefact node.
        src = str(c.get("source") or "cisa_kev").lower()
        agency = "CISA" if src == "cisa_kev" else "HHS OCR"
        prop = _proposal(
            source_id=ticker,
            source_label="Company",
            predicate="FLAGGED_BY",
            target_id=agency,
            target_label="GovernmentAgency",
            confidence=0.94,
            provenance=src,
            relationship="Federal security/breach advisory",
            properties={"advisory_ref": eid, "severity": c.get("severity")},
        )
        if prop:
            out.append(prop)
    for s in sanctions or ():
        ticker = str(s.get("ticker") or "").strip().upper()
        if not ticker or str(s.get("source") or "") != "trade_sanctions":
            continue
        agency = str(s.get("category") or "Trade Screening List").strip()
        prop = _proposal(
            source_id=ticker,
            source_label="Company",
            predicate="SANCTIONED_BY",
            target_id=agency,
            target_label="GovernmentAgency",
            confidence=0.92,
            provenance="trade_gov_csl",
            relationship="Federal export/sanctions screening list",
            properties={"event_id": s.get("event_id"), "jurisdiction": s.get("jurisdiction")},
        )
        if prop:
            out.append(prop)
    return out
