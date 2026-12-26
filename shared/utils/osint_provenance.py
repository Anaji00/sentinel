"""
shared/utils/osint_provenance.py

Strict NATO/Admiralty provenance grading (STANAG 2511) and `pravda`-style
immutable SHA-256 hash-chained evidence trails for SENTINEL OSINT events.

Grades:
  Source reliability (A-F):
    A  Completely reliable (official filings, federal registers, PACER, IMF PortWatch, USASpending)
    B  Usually reliable (verified SAR+AIS fusion, NASA FIRMS, ACLED, GFW v5)
    C  Fairly reliable (single-source ADS-B / corporate-jet inference, raw AIS)
    D  Not usually reliable (uncorroborated GDELT velocity spikes, social/media chatter)
    E  Unreliable
    F  Reliability cannot be judged

  Information credibility (1-6):
    1  Confirmed by other independent sources / primary official record
    2  Probably true
    3  Possibly true
    4  Doubtfully true
    5  Improbable
    6  Truth cannot be judged

Only high-grade OSINT (`A1`, `A2`, `B1`, `B2` -- i.e. `is_high_grade`) is
eligible to enter equity-level DossierEngine signal matrices or analyst
case files; lower-grade leads (`C3`, `D4`, ...) stay situational only.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

SOURCE_RELIABILITY_DESCRIPTIONS: Dict[str, str] = {
    "A": "Completely reliable primary or official source",
    "B": "Usually reliable sensor-fused or vetted dataset",
    "C": "Fairly reliable single-source telemetry or inference",
    "D": "Not usually reliable uncorroborated event velocity",
    "E": "Unreliable source",
    "F": "Reliability cannot be judged",
}

INFO_CREDIBILITY_DESCRIPTIONS: Dict[int, str] = {
    1: "Confirmed by primary record or independent sources",
    2: "Probably true",
    3: "Possibly true",
    4: "Doubtfully true",
    5: "Improbable",
    6: "Truth cannot be judged",
}

VALID_SOURCE_GRADES = frozenset(SOURCE_RELIABILITY_DESCRIPTIONS.keys())
VALID_CREDIBILITY_LEVELS = frozenset(INFO_CREDIBILITY_DESCRIPTIONS.keys())

# Canonical Admiralty baseline by normalized source key.
SOURCE_GRADE_DEFAULTS: Dict[str, Tuple[str, int]] = {
    # A1: Authoritative regulatory, judicial, procurement, and official statistical records
    "sec": ("A", 1),
    "sec_edgar": ("A", 1),
    "sec_exhibit_21": ("A", 1),
    "edgar": ("A", 1),
    "federal_register": ("A", 1),
    "federal_register_public_inspection": ("A", 1),
    "fedreg": ("A", 1),
    "pacer": ("A", 1),
    "courtlistener": ("A", 1),
    "courtlistener_v4": ("A", 1),
    "portwatch": ("A", 1),
    "imf_portwatch": ("A", 1),
    "usaspending": ("A", 1),
    "sam_gov": ("A", 1),
    "lda": ("A", 1),
    "lda_gov": ("A", 1),
    "gleif": ("A", 1),
    "opensanctions": ("A", 1),
    "ofac": ("A", 1),
    "bls": ("A", 1),
    "bea": ("A", 1),
    "fred": ("A", 1),
    "eia": ("A", 1),
    "fdic": ("A", 1),
    "cfpb": ("A", 1),
    "cisa_kev": ("A", 1),
    "hhs_hipaa": ("A", 1),
    "nhtsa": ("A", 1),
    "fda": ("A", 1),
    "stock_act": ("A", 1),
    "fec": ("A", 1),
    "fara": ("A", 1),
    "epa_echo": ("A", 1),
    "osha": ("A", 1),
    "nrc": ("A", 1),
    "treasury_dts": ("A", 1),
    "nyfed": ("A", 1),
    "clinicaltrials": ("A", 1),
    "doj_justice": ("A", 1),
    "tsa": ("A", 1),
    "stb": ("A", 1),
    "ercot": ("A", 1),
    "cms": ("A", 1),
    # B2: Verified multi-sensor fusion, satellite remote sensing, and vetted conflict registries
    "sar_ais_fused": ("B", 2),
    "sar_dark_vessel": ("B", 2),
    "sentinel1_sar": ("B", 2),
    "nasa_firms": ("B", 2),
    "firms": ("B", 2),
    "firms_thermal": ("B", 2),
    "acled": ("B", 2),
    "gfw": ("B", 2),
    "gfw_v5": ("B", 2),
    "global_fishing_watch": ("B", 2),
    "ais_spoof_verified": ("B", 2),
    "ais_sts_verified": ("B", 2),
    "noaa": ("B", 2),
    "usgs": ("B", 2),
    # C3: Single-source telemetry or heuristic inference
    "adsb": ("C", 3),
    "adsb_corpjet": ("C", 3),
    "airplanes_live": ("C", 3),
    "corpjet": ("C", 3),
    "corporate_jet": ("C", 3),
    "ais_single": ("C", 3),
    "aisstream": ("C", 3),
    "openwaters": ("C", 3),
    "ais_raw": ("C", 3),
    "opencorporates": ("C", 3),
    "news_wire": ("C", 3),
    # D4: Uncorroborated media velocity, crowd chatter, or weak proxy feeds
    "gdelt": ("D", 4),
    "gdelt_velocity": ("D", 4),
    "social": ("D", 4),
    "reddit": ("D", 4),
    "wikipedia": ("D", 4),
    "uncorroborated": ("D", 4),
}


def normalize_source_key(source: str) -> str:
    return (
        str(source or "")
        .strip()
        .lower()
        .replace("-", "_")
        .replace(" ", "_")
        .replace(".", "_")
    )


def _parse_dt(value: Any) -> Optional[datetime]:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), tz=timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def _iso_utc(dt: Optional[datetime]) -> Optional[str]:
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).isoformat()


def _grade_rank(code: str) -> Tuple[int, int]:
    """Lower tuple = stronger provenance."""
    text = str(code or "F6").strip().upper()
    letter = text[0] if text and text[0] in VALID_SOURCE_GRADES else "F"
    try:
        num = int(text[1:]) if len(text) > 1 else 6
    except ValueError:
        num = 6
    num = num if num in VALID_CREDIBILITY_LEVELS else 6
    return (ord(letter) - ord("A"), num)


def is_high_grade_code(code: str) -> bool:
    """True strictly for Admiralty A1, A2, B1, B2."""
    text = str(code or "").strip().upper()
    if len(text) < 2:
        return False
    letter = text[0]
    try:
        num = int(text[1:])
    except ValueError:
        return False
    return letter in ("A", "B") and 1 <= num <= 2


@dataclass(frozen=True)
class AdmiraltyGrade:
    source_grade: str
    info_credibility: int
    source: str
    observed_at: Optional[str] = None
    ingested_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    freshness_sec: Optional[float] = None
    corroborating_sources: Tuple[str, ...] = ()
    primary_ref: Optional[str] = None
    primary_url: Optional[str] = None
    methodology: str = "NATO STANAG 2511 Admiralty provenance grading"

    def __post_init__(self) -> None:
        sg = str(self.source_grade or "F").strip().upper()
        if sg not in VALID_SOURCE_GRADES:
            raise ValueError(f"Invalid Admiralty source_grade: {self.source_grade!r} (expected A-F)")
        try:
            ic = int(self.info_credibility)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Invalid Admiralty info_credibility: {self.info_credibility!r} (expected 1-6)") from exc
        if ic not in VALID_CREDIBILITY_LEVELS:
            raise ValueError(f"Invalid Admiralty info_credibility: {ic!r} (expected 1-6)")
        object.__setattr__(self, "source_grade", sg)
        object.__setattr__(self, "info_credibility", ic)

    @property
    def code(self) -> str:
        return f"{self.source_grade}{self.info_credibility}"

    @property
    def is_high_grade(self) -> bool:
        return self.source_grade in ("A", "B") and self.info_credibility <= 2

    @property
    def reliability_label(self) -> str:
        return SOURCE_RELIABILITY_DESCRIPTIONS[self.source_grade]

    @property
    def credibility_label(self) -> str:
        return INFO_CREDIBILITY_DESCRIPTIONS[self.info_credibility]

    @property
    def provenance_type(self) -> str:
        if self.is_high_grade:
            return "live_measurement"
        if self.source_grade in ("B", "C") and self.info_credibility <= 3:
            return "computed_deterministic"
        return "disclosed_placeholder"

    def as_dict(self) -> Dict[str, Any]:
        return {
            "source_grade": self.source_grade,
            "info_credibility": self.info_credibility,
            "admiralty_code": self.code,
            "is_high_grade": self.is_high_grade,
            "reliability_label": self.reliability_label,
            "credibility_label": self.credibility_label,
            "source": self.source,
            "observed_at": self.observed_at,
            "ingested_at": self.ingested_at,
            "freshness_sec": self.freshness_sec,
            "corroborating_sources": list(self.corroborating_sources),
            "primary_ref": self.primary_ref,
            "primary_url": self.primary_url,
            "methodology": self.methodology,
        }

    def to_provenance_badge(self) -> Dict[str, Any]:
        """Payload consumable directly by frontend `ProvenanceBadge.tsx`."""
        inputs = [self.source] + [s for s in self.corroborating_sources if s != self.source]
        return {
            "sourceType": self.provenance_type,
            "admiraltyGrade": self.code,
            "sourceGrade": self.source_grade,
            "infoCredibility": self.info_credibility,
            "observedAt": self.observed_at,
            "ingestedAt": self.ingested_at,
            "freshnessSec": self.freshness_sec,
            "corroboratingSources": list(self.corroborating_sources),
            "primaryRef": self.primary_ref,
            "primaryUrl": self.primary_url,
            "methodology": self.methodology,
            "dataInputs": inputs,
        }


def grade_osint_event(
    source: str,
    *,
    observed_at: Any = None,
    ingested_at: Any = None,
    corroborating_sources: Iterable[str] = (),
    primary_ref: Optional[str] = None,
    primary_url: Optional[str] = None,
    source_grade: Optional[str] = None,
    info_credibility: Optional[int] = None,
    methodology: Optional[str] = None,
) -> AdmiraltyGrade:
    """Assign a strict Admiralty provenance grade + freshness metadata to an OSINT event.

    Corroboration from distinct independent sources improves `info_credibility` by at
    most 1 tier (never inflating reliability letter `source_grade` of a weak feed).
    """
    norm = normalize_source_key(source)
    default_sg, default_ic = SOURCE_GRADE_DEFAULTS.get(norm, ("F", 6))

    sg = str(source_grade).strip().upper() if source_grade else default_sg
    ic = int(info_credibility) if info_credibility is not None else default_ic

    # Normalize & deduplicate independent corroborating sources (excluding self).
    corr_clean: List[str] = []
    seen = {norm}
    for item in corroborating_sources or ():
        key = normalize_source_key(item)
        if key and key not in seen:
            seen.add(key)
            corr_clean.append(str(item).strip())

    # Apply conservative corroboration upgrade when info_credibility was not overridden.
    if info_credibility is None and corr_clean:
        has_grade_a_corroboration = any(
            SOURCE_GRADE_DEFAULTS.get(normalize_source_key(c), ("F", 6))[0] == "A"
            for c in corr_clean
        )
        floor_ic = 1 if (sg == "A" or has_grade_a_corroboration) else 2
        if ic > floor_ic:
            ic = max(floor_ic, ic - 1)

    obs_dt = _parse_dt(observed_at)
    ing_dt = _parse_dt(ingested_at) or datetime.now(timezone.utc)
    freshness: Optional[float] = None
    if obs_dt is not None:
        freshness = round(max(0.0, (ing_dt - obs_dt).total_seconds()), 2)

    return AdmiraltyGrade(
        source_grade=sg,
        info_credibility=ic,
        source=str(source or "unknown").strip(),
        observed_at=_iso_utc(obs_dt),
        ingested_at=_iso_utc(ing_dt) or datetime.now(timezone.utc).isoformat(),
        freshness_sec=freshness,
        corroborating_sources=tuple(corr_clean),
        primary_ref=str(primary_ref).strip() if primary_ref else None,
        primary_url=str(primary_url).strip() if primary_url else None,
        methodology=methodology or f"Admiralty {sg}{ic} ({SOURCE_RELIABILITY_DESCRIPTIONS[sg]})",
    )


# ── PRAVDA-STYLE IMMUTABLE EVIDENCE CHAIN ─────────────────────────────────────

GENESIS_HASH = "GENESIS"


def _compute_link_hash(payload: Mapping[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class EvidenceLink:
    seq: int
    kind: str
    source: str
    ref_id: str
    summary: str
    admiralty_code: str
    observed_at: Optional[str]
    recorded_at: str
    prev_hash: str
    link_hash: str
    url: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def hash_payload(self) -> Dict[str, Any]:
        return {
            "seq": self.seq,
            "kind": self.kind,
            "source": self.source,
            "ref_id": self.ref_id,
            "summary": self.summary,
            "admiralty_code": self.admiralty_code,
            "observed_at": self.observed_at,
            "recorded_at": self.recorded_at,
            "prev_hash": self.prev_hash,
            "url": self.url,
            "metadata": self.metadata,
        }

    def as_dict(self) -> Dict[str, Any]:
        d = self.hash_payload()
        d["link_hash"] = self.link_hash
        return d

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "EvidenceLink":
        return cls(
            seq=int(data["seq"]),
            kind=str(data["kind"]),
            source=str(data["source"]),
            ref_id=str(data["ref_id"]),
            summary=str(data["summary"]),
            admiralty_code=str(data["admiralty_code"]),
            observed_at=data.get("observed_at"),
            recorded_at=str(data["recorded_at"]),
            prev_hash=str(data["prev_hash"]),
            link_hash=str(data["link_hash"]),
            url=data.get("url"),
            metadata=dict(data.get("metadata") or {}),
        )


class EvidenceChain:
    """`pravda`-style immutable SHA-256 hash chain from primary OSINT source to derived alert."""

    def __init__(self, alert_id: str, links: Sequence[EvidenceLink] = ()) -> None:
        self.alert_id = str(alert_id)
        self._links: List[EvidenceLink] = list(links)

    @property
    def links(self) -> Tuple[EvidenceLink, ...]:
        return tuple(self._links)

    @property
    def root_hash(self) -> Optional[str]:
        return self._links[0].link_hash if self._links else None

    @property
    def head_hash(self) -> Optional[str]:
        return self._links[-1].link_hash if self._links else None

    @property
    def primary_refs(self) -> List[str]:
        return [link.ref_id for link in self._links if link.kind == "primary_source" and link.ref_id]

    def append(
        self,
        *,
        kind: str,
        source: str,
        ref_id: str,
        summary: str,
        grade: Optional[AdmiraltyGrade] = None,
        admiralty_code: Optional[str] = None,
        observed_at: Any = None,
        recorded_at: Any = None,
        url: Optional[str] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> EvidenceLink:
        seq = len(self._links)
        prev_hash = self._links[-1].link_hash if self._links else GENESIS_HASH
        code = grade.code if grade is not None else (str(admiralty_code or "F6").upper())
        obs = _iso_utc(_parse_dt(observed_at)) if observed_at is not None else (grade.observed_at if grade else None)
        rec = _iso_utc(_parse_dt(recorded_at)) or datetime.now(timezone.utc).isoformat()
        resolved_url = url if url is not None else (grade.primary_url if grade else None)
        meta = dict(metadata or {})

        payload = {
            "seq": seq,
            "kind": str(kind),
            "source": str(source),
            "ref_id": str(ref_id),
            "summary": str(summary),
            "admiralty_code": code,
            "observed_at": obs,
            "recorded_at": rec,
            "prev_hash": prev_hash,
            "url": resolved_url,
            "metadata": meta,
        }
        link_hash = _compute_link_hash(payload)
        link = EvidenceLink(
            seq=seq,
            kind=payload["kind"],
            source=payload["source"],
            ref_id=payload["ref_id"],
            summary=payload["summary"],
            admiralty_code=payload["admiralty_code"],
            observed_at=payload["observed_at"],
            recorded_at=payload["recorded_at"],
            prev_hash=prev_hash,
            link_hash=link_hash,
            url=resolved_url,
            metadata=meta,
        )
        self._links.append(link)
        return link

    def verify(self) -> bool:
        """Verify every link's sequence number, prev_hash continuity, and SHA-256 digest."""
        if not self._links:
            return False
        expected_prev = GENESIS_HASH
        for idx, link in enumerate(self._links):
            if link.seq != idx:
                return False
            if link.prev_hash != expected_prev:
                return False
            if _compute_link_hash(link.hash_payload()) != link.link_hash:
                return False
            expected_prev = link.link_hash
        return True

    def as_dict(self) -> Dict[str, Any]:
        return {
            "alert_id": self.alert_id,
            "verified": self.verify(),
            "length": len(self._links),
            "root_hash": self.root_hash,
            "head_hash": self.head_hash,
            "primary_refs": self.primary_refs,
            "links": [link.as_dict() for link in self._links],
        }

    def as_explainability_payload(self) -> Dict[str, Any]:
        """Structured ground-truth chain for `ExplainabilityModal.tsx` and `SourceFacts.tsx`."""
        return {
            "alert_id": self.alert_id,
            "chain_verified": self.verify(),
            "head_hash": self.head_hash,
            "primary_sources": [
                {
                    "source": link.source,
                    "ref_id": link.ref_id,
                    "url": link.url,
                    "admiralty_code": link.admiralty_code,
                    "observed_at": link.observed_at,
                    "summary": link.summary,
                    "link_hash": link.link_hash,
                }
                for link in self._links
                if link.kind == "primary_source"
            ],
            "steps": [link.as_dict() for link in self._links],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "EvidenceChain":
        links = [EvidenceLink.from_dict(item) for item in data.get("links") or ()]
        return cls(alert_id=str(data.get("alert_id") or ""), links=links)


def attach_osint_provenance(
    event: Mapping[str, Any],
    *,
    source: Optional[str] = None,
    observed_at: Any = None,
    ingested_at: Any = None,
    corroborating_sources: Iterable[str] = (),
    primary_ref: Optional[str] = None,
    primary_url: Optional[str] = None,
    source_grade: Optional[str] = None,
    info_credibility: Optional[int] = None,
    evidence_chain: Optional[EvidenceChain] = None,
) -> Dict[str, Any]:
    """Return a copy of `event` stamped with Admiralty provenance + ProvenanceBadge + optional chain."""
    out = dict(event)
    resolved_source = source or str(out.get("source") or out.get("collector") or "unknown")
    resolved_obs = observed_at if observed_at is not None else (
        out.get("observed_at")
        or out.get("occurred_at")
        or out.get("filing_date")
        or out.get("public_inspection_at")
    )
    resolved_ing = ingested_at if ingested_at is not None else out.get("ingested_at")
    resolved_ref = primary_ref or out.get("primary_ref") or out.get("accession") or out.get("scene_id") or out.get("docket_id") or out.get("id")
    resolved_url = primary_url or out.get("primary_url") or out.get("source_url") or out.get("url")

    grade = grade_osint_event(
        resolved_source,
        observed_at=resolved_obs,
        ingested_at=resolved_ing,
        corroborating_sources=corroborating_sources or out.get("corroborating_sources") or (),
        primary_ref=str(resolved_ref) if resolved_ref else None,
        primary_url=str(resolved_url) if resolved_url else None,
        source_grade=source_grade,
        info_credibility=info_credibility,
    )
    out["admiralty_provenance"] = grade.as_dict()
    out["provenance_badge"] = grade.to_provenance_badge()
    if evidence_chain is not None:
        out["evidence_chain"] = evidence_chain.as_explainability_payload()
    return out


__all__ = [
    "AdmiraltyGrade",
    "EvidenceChain",
    "EvidenceLink",
    "GENESIS_HASH",
    "INFO_CREDIBILITY_DESCRIPTIONS",
    "SOURCE_GRADE_DEFAULTS",
    "SOURCE_RELIABILITY_DESCRIPTIONS",
    "VALID_CREDIBILITY_LEVELS",
    "VALID_SOURCE_GRADES",
    "attach_osint_provenance",
    "grade_osint_event",
    "is_high_grade_code",
    "normalize_source_key",
]
