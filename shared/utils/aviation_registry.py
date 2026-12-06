"""
shared/utils/aviation_registry.py

Categorized Aircraft Registry combining:
  1. `sdr-enthusiasts/plane-alert-db` CSV datasets (`plane-alert-mil.csv`,
     `plane-alert-gov.csv`, `plane-alert-civ.csv`, `plane-alert-pia.csv`)
     covering military, government, civil-interest, and PIA privacy-hex
     aircraft with weekly refresh + local cache fallback.
  2. Public FAA Aircraft Registration Master (`MASTER.txt`) + bank-trust/LLC
     resolution overrides mapping corporate tail numbers (`N-numbers` /
     `ICAO24` hexes) to parent public company tickers.
"""
from __future__ import annotations

import csv
import io
import json
import logging
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from shared.utils.entity_resolution import normalize_name
from shared.utils.equities import asset_class

logger = logging.getLogger("shared.aviation_registry")

PLANE_ALERT_BASE_URL = (
    "https://raw.githubusercontent.com/sdr-enthusiasts/plane-alert-db/main"
)
PLANE_ALERT_FILES: Dict[str, str] = {
    "military": "plane-alert-mil.csv",
    "government": "plane-alert-gov.csv",
    "civil_interest": "plane-alert-civ.csv",
    "pia_privacy": "plane-alert-pia.csv",
}
WEEKLY_REFRESH_SEC = 7 * 86400
DEFAULT_CACHE_PATH = Path(__file__).resolve().parents[1] / "data" / "plane_alert_cache.json"

# ICAO type designators indicative of aerial refueling tankers, ISR, or strategic airlift
TANKER_ICAO_TYPES = frozenset({"K35R", "K35E", "KC35", "KC46", "K46", "KC10", "A332", "A330", "MRTT", "IL78", "KC30", "KC13"})
ISR_ICAO_TYPES = frozenset({"R135", "E3TF", "E3CF", "E8", "P8", "P3", "EP3", "Q4", "RQ4", "MQ9", "U2", "E6", "GLEX", "GLF5", "CL60"})
AIRLIFT_ICAO_TYPES = frozenset({"C17", "C5", "C5M", "C130", "C30J", "A400", "IL76", "AN12", "AN24", "Y20"})

# Known bank-trust / aircraft-trustee wrappers that require SEC/override resolution
TRUSTEE_MARKERS = (
    "BANK OF UTAH",
    "WILMINGTON TRUST",
    "WELLS FARGO TRUST",
    "TVPX AIRCRAFT",
    "DELAWARE TRUST",
    "U.S. BANK",
    "US BANK",
    "TRUSTEE",
    "OWNER TRUSTEE",
    "FLIGHT SERVICES LLC",
    "AVIATION HOLDINGS LLC",
)

# Curated fallback records so offline / sandboxed runs still classify key fleets accurately
FALLBACK_PLANE_ALERT: Dict[str, Dict[str, str]] = {
    "ae0101": {"icao24": "ae0101", "registration": "58-0001", "operator": "USAF", "aircraft_type": "Boeing KC-135R", "icao_type": "K35R", "category": "military", "role": "tanker"},
    "ae0412": {"icao24": "ae0412", "registration": "64-14841", "operator": "USAF", "aircraft_type": "Boeing RC-135V Rivet Joint", "icao_type": "R135", "category": "military", "role": "isr"},
    "ae1234": {"icao24": "ae1234", "registration": "07-7180", "operator": "USAF", "aircraft_type": "Boeing C-17A Globemaster III", "icao_type": "C17", "category": "military", "role": "airlift"},
    "ae5400": {"icao24": "ae5400", "registration": "168852", "operator": "US Navy", "aircraft_type": "Boeing P-8A Poseidon", "icao_type": "P8", "category": "military", "role": "isr"},
    "adfdf8": {"icao24": "adfdf8", "registration": "82-8000", "operator": "USAF VIP", "aircraft_type": "Boeing VC-25A", "icao_type": "B742", "category": "government", "role": "head_of_state"},
    "a835af": {"icao24": "a835af", "registration": "N628TS", "operator": "Falcon Landing LLC", "aircraft_type": "Gulfstream G650ER", "icao_type": "G650", "category": "civil_interest", "role": "corporate_jet"},
    "a99001": {"icao24": "a99001", "registration": "PIA-001", "operator": "FAA PIA Program", "aircraft_type": "Privacy ICAO Address", "icao_type": "GLF6", "category": "pia_privacy", "role": "pia_private"},
}

# Curated corporate-jet trust/LLC -> public ticker overrides (resolves known bank-trust/LLC wrappers)
DEFAULT_CORPJET_OVERRIDES: Dict[str, Dict[str, Any]] = {
    # Keyed by lowercase ICAO24 hex OR uppercase N-number OR normalized owner name
    "a835af": {"ticker": "TSLA", "company": "Tesla Inc.", "confidence": 0.90, "basis": "sec_proxy_override"},
    "N628TS": {"ticker": "TSLA", "company": "Tesla Inc.", "confidence": 0.90, "basis": "sec_proxy_override"},
    "falcon landing": {"ticker": "TSLA", "company": "Tesla Inc.", "confidence": 0.85, "basis": "llc_override"},
    "tvpx aircraft solutions trustee fbo nvidia": {"ticker": "NVDA", "company": "NVIDIA Corporation", "confidence": 0.85, "basis": "trust_override"},
    "bank of utah trustee fbo exxon": {"ticker": "XOM", "company": "Exxon Mobil Corporation", "confidence": 0.85, "basis": "trust_override"},
    "wilmington trust fbo berkshire": {"ticker": "BRK.B", "company": "Berkshire Hathaway Inc.", "confidence": 0.85, "basis": "trust_override"},
}

# Direct normalized company name -> ticker defaults (extended dynamically via company_lookup)
DEFAULT_COMPANY_TICKERS: Dict[str, str] = {
    "exxon mobil": "XOM",
    "chevron": "CVX",
    "nvidia": "NVDA",
    "apple": "AAPL",
    "microsoft": "MSFT",
    "alphabet": "GOOGL",
    "meta platforms": "META",
    "amazon com": "AMZN",
    "tesla": "TSLA",
    "walmart": "WMT",
    "lockheed martin": "LMT",
    "rtx": "RTX",
    "northrop grumman": "NOC",
    "boeing": "BA",
    "jpmorgan chase": "JPM",
    "goldman sachs": "GS",
    "blackstone": "BX",
    "kkr": "KKR",
    "berkshire hathaway": "BRK.B",
    "pfizer": "PFE",
    "eli lilly": "LLY",
    "conocophillips": "COP",
    "occidental petroleum": "OXY",
    "intel": "INTC",
    "broadcom": "AVGO",
    "oracle": "ORCL",
}


@dataclass(frozen=True)
class PlaneAlertRecord:
    icao24: str
    category: str  # military | government | civil_interest | pia_privacy
    registration: str = ""
    operator: str = ""
    aircraft_type: str = ""
    icao_type: str = ""
    role: str = ""
    tags: Tuple[str, ...] = ()

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class CorporateJetMapping:
    icao24: str
    n_number: str
    registrant_name: str
    ticker: str
    owner_confidence: float
    basis: str  # direct_faa_match | trust_override | llc_override | sec_proxy_override

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class AircraftClassification:
    icao24: str
    category: str  # military | government | civil_interest | pia_privacy | corporate_jet | commercial | unknown
    role: str = ""
    operator: str = ""
    registration: str = ""
    aircraft_type: str = ""
    icao_type: str = ""
    is_military: bool = False
    is_tanker_or_isr: bool = False
    is_airlift: bool = False
    is_pia: bool = False
    ticker: Optional[str] = None
    owner_confidence: float = 0.0
    owner_basis: str = ""


def _infer_role(category: str, icao_type: str, aircraft_type: str, tags: Iterable[str] = ()) -> str:
    it = str(icao_type or "").strip().upper()
    at = str(aircraft_type or "").strip().upper()
    joined = " ".join(str(t).upper() for t in tags)
    if it in TANKER_ICAO_TYPES or "TANKER" in at or "TANKER" in joined or "KC-" in at:
        return "tanker"
    if it in ISR_ICAO_TYPES or "RIVET" in at or "POSEIDON" in at or "AWACS" in at or "RECON" in joined or "ISR" in joined:
        return "isr"
    if it in AIRLIFT_ICAO_TYPES or "GLOBEMASTER" in at or "HERCULES" in at or "GALAXY" in at or "AIRLIFT" in joined:
        return "airlift"
    if category == "pia_privacy":
        return "pia_private"
    if category == "government":
        return "government"
    if category == "military":
        return "military_other"
    return "civil"


def parse_plane_alert_csv(csv_text: str, category: str) -> Dict[str, PlaneAlertRecord]:
    """Parse a `sdr-enthusiasts/plane-alert-db` CSV file into `icao24 -> PlaneAlertRecord`."""
    out: Dict[str, PlaneAlertRecord] = {}
    if not csv_text:
        return out
    reader = csv.DictReader(io.StringIO(csv_text))
    for row in reader:
        if not row:
            continue
        # Handle both `$ICAO` (plane-alert-db header) and plain `ICAO`
        norm = {str(k or "").strip().lstrip("$").lower(): str(v or "").strip() for k, v in row.items()}
        icao24 = norm.get("icao", "").lower()
        if not icao24 or len(icao24) != 6:
            continue
        reg = norm.get("registration", "")
        op = norm.get("operator", "")
        atype = norm.get("type", "")
        itype = norm.get("icao type", "") or norm.get("icao_type", "")
        tags = tuple(t for t in (norm.get("tag 1", ""), norm.get("tag 2", ""), norm.get("tag 3", ""), norm.get("category", "")) if t)
        role = _infer_role(category, itype, atype, tags)
        out[icao24] = PlaneAlertRecord(
            icao24=icao24,
            category=category,
            registration=reg,
            operator=op,
            aircraft_type=atype,
            icao_type=itype.upper(),
            role=role,
            tags=tags,
        )
    return out


def is_trustee_wrapper(registrant_name: str) -> bool:
    upper = str(registrant_name or "").upper()
    return any(marker in upper for marker in TRUSTEE_MARKERS)


def resolve_faa_registrant(
    icao24: str,
    n_number: str,
    registrant_name: str,
    *,
    overrides: Optional[Mapping[str, Mapping[str, Any]]] = None,
    company_lookup: Optional[Mapping[str, str]] = None,
) -> Optional[CorporateJetMapping]:
    """Resolve an FAA registrant + ICAO24 + N-number to a verified public equity ticker."""
    hex_key = str(icao24 or "").strip().lower()
    tail_key = str(n_number or "").strip().upper()
    if tail_key and not tail_key.startswith("N"):
        tail_key = f"N{tail_key}"
    reg_clean = str(registrant_name or "").strip()
    norm_name = normalize_name(reg_clean).lower()

    merged_overrides = {**DEFAULT_CORPJET_OVERRIDES, **(overrides or {})}
    for key in (hex_key, tail_key, reg_clean.lower(), norm_name):
        if key and key in merged_overrides:
            ov = merged_overrides[key]
            ticker = str(ov.get("ticker") or "").upper()
            if ticker and asset_class(ticker) is not None:
                return CorporateJetMapping(
                    icao24=hex_key,
                    n_number=tail_key,
                    registrant_name=reg_clean,
                    ticker=ticker,
                    owner_confidence=float(ov.get("confidence", 0.85)),
                    basis=str(ov.get("basis", "trust_override")),
                )

    # Generic bank/owner trustees without an explicit override MUST NOT guess a ticker
    if is_trustee_wrapper(reg_clean):
        return None

    lookup = {**DEFAULT_COMPANY_TICKERS, **{normalize_name(k).lower(): v.upper() for k, v in (company_lookup or {}).items()}}
    ticker = lookup.get(norm_name)
    if ticker and asset_class(ticker) is not None:
        return CorporateJetMapping(
            icao24=hex_key,
            n_number=tail_key,
            registrant_name=reg_clean,
            ticker=ticker,
            owner_confidence=0.95,
            basis="direct_faa_match",
        )
    return None


def parse_faa_master_csv(
    csv_text: str,
    *,
    overrides: Optional[Mapping[str, Mapping[str, Any]]] = None,
    company_lookup: Optional[Mapping[str, str]] = None,
) -> Dict[str, CorporateJetMapping]:
    """Parse FAA Aircraft Registration `MASTER.txt` into `icao24 -> CorporateJetMapping`."""
    out: Dict[str, CorporateJetMapping] = {}
    if not csv_text:
        return out
    reader = csv.DictReader(io.StringIO(csv_text))
    for row in reader:
        if not row:
            continue
        norm = {str(k or "").strip().upper(): str(v or "").strip() for k, v in row.items()}
        icao24 = (norm.get("MODE S CODE HEX") or norm.get("ICAO24") or "").strip().lower()
        n_num = (norm.get("N-NUMBER") or norm.get("N_NUMBER") or "").strip().upper()
        name = (norm.get("NAME") or norm.get("REGISTRANT") or "").strip()
        if not icao24:
            continue
        mapped = resolve_faa_registrant(
            icao24,
            n_num,
            name,
            overrides=overrides,
            company_lookup=company_lookup,
        )
        if mapped is not None:
            out[icao24] = mapped
    return out


class AviationRegistry:
    """Unified lookup over `plane-alert-db` + FAA corporate-jet registry with weekly cache refresh."""

    def __init__(
        self,
        *,
        plane_alerts: Optional[Mapping[str, PlaneAlertRecord]] = None,
        corp_jets: Optional[Mapping[str, CorporateJetMapping]] = None,
        cache_path: Optional[Path] = None,
    ) -> None:
        self.cache_path = cache_path or DEFAULT_CACHE_PATH
        self.plane_alerts: Dict[str, PlaneAlertRecord] = {}
        for k, v in FALLBACK_PLANE_ALERT.items():
            self.plane_alerts[k.lower()] = PlaneAlertRecord(
                icao24=v["icao24"].lower(),
                category=v["category"],
                registration=v.get("registration", ""),
                operator=v.get("operator", ""),
                aircraft_type=v.get("aircraft_type", ""),
                icao_type=v.get("icao_type", ""),
                role=v.get("role", ""),
            )
        if plane_alerts:
            for k, rec in plane_alerts.items():
                self.plane_alerts[k.lower()] = rec

        self.corp_jets: Dict[str, CorporateJetMapping] = {}
        # Seed default overrides that carry a 6-hex ICAO24
        for key, ov in DEFAULT_CORPJET_OVERRIDES.items():
            if len(key) == 6 and all(c in "0123456789abcdef" for c in key.lower()):
                self.corp_jets[key.lower()] = CorporateJetMapping(
                    icao24=key.lower(),
                    n_number=str(ov.get("n_number") or ""),
                    registrant_name=str(ov.get("company") or ""),
                    ticker=str(ov["ticker"]).upper(),
                    owner_confidence=float(ov.get("confidence", 0.85)),
                    basis=str(ov.get("basis", "override")),
                )
        if corp_jets:
            for k, cj in corp_jets.items():
                self.corp_jets[k.lower()] = cj
        self._last_sync_ts: float = 0.0

    def load_cache(self) -> bool:
        """Load cached plane-alert-db JSON from disk if present."""
        if not self.cache_path.exists():
            return False
        try:
            blob = json.loads(self.cache_path.read_text(encoding="utf-8"))
            self._last_sync_ts = float(blob.get("synced_at") or 0.0)
            for icao24, rec in (blob.get("records") or {}).items():
                self.plane_alerts[icao24.lower()] = PlaneAlertRecord(
                    icao24=str(rec["icao24"]).lower(),
                    category=str(rec["category"]),
                    registration=str(rec.get("registration", "")),
                    operator=str(rec.get("operator", "")),
                    aircraft_type=str(rec.get("aircraft_type", "")),
                    icao_type=str(rec.get("icao_type", "")),
                    role=str(rec.get("role", "")),
                    tags=tuple(rec.get("tags") or ()),
                )
            return True
        except Exception as exc:
            logger.debug("AviationRegistry cache load failed: %s", exc)
            return False

    def save_cache(self) -> None:
        self.cache_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "synced_at": self._last_sync_ts or time.time(),
            "count": len(self.plane_alerts),
            "records": {k: v.as_dict() for k, v in self.plane_alerts.items()},
        }
        self.cache_path.write_text(json.dumps(payload), encoding="utf-8")

    def needs_refresh(self, now: Optional[float] = None) -> bool:
        ts = now if now is not None else time.time()
        return (ts - self._last_sync_ts) >= WEEKLY_REFRESH_SEC

    async def sync_plane_alert_db(self, session: Any, *, force: bool = False) -> int:
        """Fetch all 4 plane-alert-db CSVs weekly with graceful local fallback."""
        if not force and not self.needs_refresh():
            return 0
        loaded = 0
        for category, filename in PLANE_ALERT_FILES.items():
            url = f"{PLANE_ALERT_BASE_URL}/{filename}"
            try:
                async with session.get(url, timeout=20) as resp:
                    if resp.status == 200:
                        text = await resp.text()
                        recs = parse_plane_alert_csv(text, category)
                        self.plane_alerts.update(recs)
                        loaded += len(recs)
            except Exception as exc:
                logger.warning("plane-alert-db fetch failed for %s: %s (using local fallback)", filename, exc)
        if loaded > 0:
            self._last_sync_ts = time.time()
            try:
                self.save_cache()
            except Exception as exc:
                logger.debug("Could not persist plane-alert-db cache: %s", exc)
        return loaded

    def load_faa_master(
        self,
        csv_text: str,
        *,
        overrides: Optional[Mapping[str, Mapping[str, Any]]] = None,
        company_lookup: Optional[Mapping[str, str]] = None,
    ) -> int:
        mapped = parse_faa_master_csv(csv_text, overrides=overrides, company_lookup=company_lookup)
        self.corp_jets.update(mapped)
        return len(mapped)

    def classify(
        self,
        icao24: str,
        *,
        callsign: Optional[str] = None,
        icao_type: Optional[str] = None,
    ) -> AircraftClassification:
        key = str(icao24 or "").strip().lower()
        pa = self.plane_alerts.get(key)
        cj = self.corp_jets.get(key)

        if cj is not None:
            return AircraftClassification(
                icao24=key,
                category="corporate_jet",
                role="corporate_jet",
                operator=cj.registrant_name,
                registration=cj.n_number or (pa.registration if pa else ""),
                aircraft_type=pa.aircraft_type if pa else "",
                icao_type=(icao_type or (pa.icao_type if pa else "")).upper(),
                is_pia=bool(pa and pa.category == "pia_privacy"),
                ticker=cj.ticker,
                owner_confidence=cj.owner_confidence,
                owner_basis=cj.basis,
            )

        if pa is not None:
            role = pa.role or _infer_role(pa.category, icao_type or pa.icao_type, pa.aircraft_type, pa.tags)
            return AircraftClassification(
                icao24=key,
                category=pa.category,
                role=role,
                operator=pa.operator,
                registration=pa.registration,
                aircraft_type=pa.aircraft_type,
                icao_type=(icao_type or pa.icao_type).upper(),
                is_military=pa.category == "military",
                is_tanker_or_isr=role in ("tanker", "isr"),
                is_airlift=role == "airlift",
                is_pia=pa.category == "pia_privacy",
            )

        # Heuristic USAF hex block fallback (AE0000 - AE7FFF) when plane-alert-db CSV is not synced yet
        try:
            hex_int = int(key, 16)
        except ValueError:
            hex_int = -1
        if 0xAE0000 <= hex_int <= 0xAE7FFF:
            it = str(icao_type or "").upper()
            role = _infer_role("military", it, "")
            return AircraftClassification(
                icao24=key,
                category="military",
                role=role,
                operator="US Military (AE block)",
                icao_type=it,
                is_military=True,
                is_tanker_or_isr=role in ("tanker", "isr"),
                is_airlift=role == "airlift",
            )

        # Airline callsign check
        from shared.utils.airlines import operator_ticker

        airline_tkr = operator_ticker(callsign)
        if airline_tkr:
            return AircraftClassification(
                icao24=key,
                category="commercial",
                role="airline",
                operator=str(callsign or "")[:3].upper(),
                ticker=airline_tkr,
                owner_confidence=0.98,
                owner_basis="icao_callsign",
            )

        return AircraftClassification(icao24=key, category="unknown")


__all__ = [
    "AIRLIFT_ICAO_TYPES",
    "AircraftClassification",
    "AviationRegistry",
    "CorporateJetMapping",
    "DEFAULT_COMPANY_TICKERS",
    "DEFAULT_CORPJET_OVERRIDES",
    "FALLBACK_PLANE_ALERT",
    "ISR_ICAO_TYPES",
    "PLANE_ALERT_FILES",
    "PlaneAlertRecord",
    "TANKER_ICAO_TYPES",
    "WEEKLY_REFRESH_SEC",
    "is_trustee_wrapper",
    "parse_faa_master_csv",
    "parse_plane_alert_csv",
    "resolve_faa_registrant",
]
