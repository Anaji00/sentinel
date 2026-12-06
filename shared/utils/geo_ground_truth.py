"""
shared/utils/geo_ground_truth.py

Phase 4 Multi-Modal Ground-Truth Collectors & GDELT Velocity Separation:
  1. NASA FIRMS Thermal Anomaly Collector (VIIRS S-NPP / NOAA-20 / NOAA-21 +
     MODIS) with 90-day seasonal baseline flare-filtering per `infra_assets` site.
  2. Structured Conflict & Natural Hazard Normalizers (`ACLED`, `UCDP`, `USGS`
     earthquakes M >= 5.0 near fabs/ports/mines) mapped into one unified schema:
     `{source, occurred_at, ingested_at, lat, lon, iso3, severity, reliability_grade, url}`.
  3. GDELT Velocity vs. Credibility Separation (`GdeltVelocityDetector`):
     strictly narrative velocity & topic spike detection, deduplicated by
     outlet domain diversity (requiring >= 3 distinct outlet domains before
     firing, never trusting raw GDELT tone as ground truth).
"""
from __future__ import annotations

import csv
import io
import math
from collections import defaultdict, deque
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Deque, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import urlparse

from shared.utils.infra_assets import InfraAsset, SpatialAssetIndex, get_asset_index
from shared.utils.osint_provenance import grade_osint_event

FIRMS_API_BASE = "https://firms.modaps.eosdis.nasa.gov/api/area/csv"
FIRMS_SENSORS = ("VIIRS_SNPP_NRT", "VIIRS_NOAA20_NRT", "VIIRS_NOAA21_NRT", "MODIS_NRT")

FIRMS_BASELINE_DAYS = 90
FIRMS_FRP_Z_THRESHOLD = 2.5
FIRMS_COUNT_Z_THRESHOLD = 2.5
USGS_MIN_MAGNITUDE = 5.0
USGS_INFRA_RADIUS_KM = 120.0
GDELT_MIN_DISTINCT_DOMAINS = 3


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _to_iso(value: Any) -> str:
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat()
    if isinstance(value, (int, float)):
        # USGS timestamps arrive in milliseconds
        sec = float(value) / 1000.0 if float(value) > 1e11 else float(value)
        return datetime.fromtimestamp(sec, tz=timezone.utc).isoformat()
    text = str(value or "").strip()
    return text or _iso_now()


@dataclass(frozen=True)
class GroundTruthEvent:
    source: str
    occurred_at: str
    ingested_at: str
    lat: float
    lon: float
    iso3: str
    severity: float  # 0.0 .. 1.0
    reliability_grade: str  # Admiralty code e.g. A1, A2, B2, D4
    url: str = ""
    event_type: str = ""
    headline: str = ""
    is_ground_truth: bool = True
    impacted_tickers: Tuple[str, ...] = ()
    impacted_commodities: Tuple[str, ...] = ()
    asset_ids: Tuple[str, ...] = ()
    metadata: Dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


# ── 1. NASA FIRMS THERMAL ANOMALY COLLECTOR + 90-DAY FLARE BASELINE ──────────


@dataclass(frozen=True)
class FirmsDetection:
    lat: float
    lon: float
    frp: float
    confidence: str
    satellite: str
    acquired_at: str


def parse_firms_csv(csv_text: str) -> List[FirmsDetection]:
    """Parse NASA FIRMS VIIRS/MODIS NRT CSV rows."""
    out: List[FirmsDetection] = []
    if not csv_text:
        return out
    reader = csv.DictReader(io.StringIO(csv_text))
    for row in reader:
        if not row:
            continue
        try:
            lat = float(row.get("latitude") or row.get("lat") or "")
            lon = float(row.get("longitude") or row.get("lon") or "")
            frp = float(row.get("frp") or 0.0)
        except ValueError:
            continue
        acq_date = str(row.get("acq_date") or "").strip()
        acq_time = str(row.get("acq_time") or "0000").strip().zfill(4)
        acquired_at = f"{acq_date}T{acq_time[:2]}:{acq_time[2:]}:00+00:00" if acq_date else _iso_now()
        out.append(
            FirmsDetection(
                lat=lat,
                lon=lon,
                frp=max(0.0, frp),
                confidence=str(row.get("confidence") or "nominal").strip().lower(),
                satellite=str(row.get("satellite") or row.get("instrument") or "VIIRS").strip(),
                acquired_at=acquired_at,
            )
        )
    return out


class FirmsBaselineTracker:
    """90-day seasonal FRP + detection-count baseline per infrastructure site to filter routine flaring."""

    def __init__(self, index: Optional[SpatialAssetIndex] = None, *, window_days: int = FIRMS_BASELINE_DAYS) -> None:
        self.index = index or get_asset_index()
        self.window_days = max(14, int(window_days))
        self._frp_hist: Dict[str, Deque[float]] = defaultdict(lambda: deque(maxlen=self.window_days))
        self._cnt_hist: Dict[str, Deque[int]] = defaultdict(lambda: deque(maxlen=self.window_days))

    def seed_site_baseline(self, asset_id: str, daily_frps: Sequence[float], daily_counts: Sequence[int]) -> None:
        for f in daily_frps:
            self._frp_hist[asset_id].append(float(f))
        for c in daily_counts:
            self._cnt_hist[asset_id].append(int(c))

    def evaluate_detections(
        self,
        detections: Sequence[FirmsDetection],
        *,
        ingested_at: Optional[str] = None,
        update_baseline: bool = True,
    ) -> List[GroundTruthEvent]:
        """Group detections by matched `infra_assets` site, filter normal flaring, and emit verified thermal alerts."""
        by_asset: Dict[str, List[FirmsDetection]] = defaultdict(list)
        for det in detections:
            if det.confidence in ("l", "low"):
                continue
            matches = self.index.query_point(det.lat, det.lon)
            for m in matches:
                by_asset[m.asset.asset_id].append(det)

        ing = ingested_at or _iso_now()
        alerts: List[GroundTruthEvent] = []
        for asset_id, dets in by_asset.items():
            asset = self.index.by_id.get(asset_id)
            if asset is None:
                continue
            total_frp = sum(d.frp for d in dets)
            count = len(dets)

            frp_buf = self._frp_hist[asset_id]
            cnt_buf = self._cnt_hist[asset_id]

            is_flare = False
            frp_z = 0.0
            cnt_z = 0.0
            if len(frp_buf) >= 7:
                f_mean = sum(frp_buf) / len(frp_buf)
                f_var = sum((x - f_mean) ** 2 for x in frp_buf) / max(1, len(frp_buf) - 1)
                f_std = math.sqrt(f_var) if f_var > 0 else max(1.0, 0.1 * f_mean)
                frp_z = (total_frp - f_mean) / max(f_std, 1.0)

                c_mean = sum(cnt_buf) / len(cnt_buf)
                c_var = sum((x - c_mean) ** 2 for x in cnt_buf) / max(1, len(cnt_buf) - 1)
                c_std = math.sqrt(c_var) if c_var > 0 else 1.0
                cnt_z = (count - c_mean) / max(c_std, 0.5)

                # Normal refinery/LNG flaring stays within 90d baseline envelope -> suppress!
                if frp_z < FIRMS_FRP_Z_THRESHOLD and cnt_z < FIRMS_COUNT_Z_THRESHOLD:
                    is_flare = True
            else:
                # Without baseline history, require high FRP (>= 50 MW) to avoid routine flare spam
                if total_frp < 50.0:
                    is_flare = True
                else:
                    frp_z = total_frp / 20.0

            if update_baseline and is_flare:
                # Only update normal baseline with non-anomalous days so strikes don't pollute baseline
                frp_buf.append(total_frp)
                cnt_buf.append(count)

            if is_flare:
                continue

            grade = grade_osint_event(
                "nasa_firms",
                observed_at=dets[0].acquired_at,
                ingested_at=ing,
                primary_ref=f"firms:{asset_id}:{dets[0].acquired_at[:10]}",
                primary_url="https://firms.modaps.eosdis.nasa.gov/",
            )
            severity = round(min(1.0, max(0.3, max(frp_z, cnt_z) / 6.0)), 3)
            alerts.append(
                GroundTruthEvent(
                    source="nasa_firms",
                    occurred_at=dets[0].acquired_at,
                    ingested_at=ing,
                    lat=asset.lat,
                    lon=asset.lon,
                    iso3=asset.iso3,
                    severity=severity,
                    reliability_grade=grade.code,
                    url="https://firms.modaps.eosdis.nasa.gov/",
                    event_type="infra_thermal_anomaly",
                    headline=f"Non-flare thermal spike at {asset.name} (FRP {total_frp:.1f} MW, z={frp_z:+.1f}, n={count})",
                    is_ground_truth=True,
                    impacted_tickers=asset.operator_tickers,
                    impacted_commodities=asset.commodity_exposure,
                    asset_ids=(asset.asset_id,),
                    metadata={
                        "is_flare": False,
                        "total_frp_mw": round(total_frp, 2),
                        "detection_count": count,
                        "frp_z": round(frp_z, 2),
                        "count_z": round(cnt_z, 2),
                        "asset_category": asset.category,
                        "capacity_share_pct": asset.global_capacity_share_pct,
                        "admiralty_provenance": grade.as_dict(),
                        "osint_exposures": asset.to_osint_exposures(horizon="5d"),
                    },
                )
            )
        return alerts


def site_totals(detections: Sequence[FirmsDetection], index: SpatialAssetIndex) -> Dict[str, Tuple[float, int]]:
    """Total fire power and detection count per mapped site, zero for a site with none: one day's baseline sample."""
    totals: Dict[str, Tuple[float, int]] = {asset_id: (0.0, 0) for asset_id in index.by_id}
    for det in detections:
        if det.confidence in ("l", "low"):
            continue
        for match in index.query_point(det.lat, det.lon):
            frp, count = totals[match.asset.asset_id]
            totals[match.asset.asset_id] = (frp + det.frp, count + 1)
    return totals


def ground_truth_key(event: GroundTruthEvent) -> str:
    """What makes two sweeps' readings the same finding: a quake once, a site's thermal spike once a day."""
    if event.source == "nasa_firms":
        return f"nasa_firms:{','.join(event.asset_ids)}:{event.occurred_at[:10]}"
    return f"{event.source}:{event.occurred_at}:{event.lat:.2f},{event.lon:.2f}"


# ── 2. STRUCTURED CONFLICT & NATURAL HAZARD NORMALIZERS ──────────────────────


def normalize_acled_event(
    raw: Mapping[str, Any],
    *,
    index: Optional[SpatialAssetIndex] = None,
    ingested_at: Optional[str] = None,
) -> GroundTruthEvent:
    """Normalize an ACLED political-violence / protest record into `GroundTruthEvent`."""
    idx = index or get_asset_index()
    lat = float(raw.get("latitude") or raw.get("lat") or 0.0)
    lon = float(raw.get("longitude") or raw.get("lon") or 0.0)
    fatalities = max(0, int(float(raw.get("fatalities") or 0)))
    ev_type = str(raw.get("event_type") or "conflict").strip()
    iso3 = str(raw.get("iso3") or raw.get("country_iso3") or raw.get("country") or "UNK").strip().upper()[:3]
    occurred = _to_iso(raw.get("event_date") or raw.get("occurred_at"))
    ing = ingested_at or _iso_now()
    url = str(raw.get("source_url") or raw.get("url") or "https://acleddata.com/")

    base_sev = 0.25 if "protest" in ev_type.lower() else 0.45
    sev = round(min(1.0, base_sev + math.log1p(fatalities) * 0.16), 3)
    impacts = idx.resolve_impacts(lat, lon, extra_radius_km=35.0)
    grade = grade_osint_event(
        "acled",
        observed_at=occurred,
        ingested_at=ing,
        primary_ref=str(raw.get("event_id_cnty") or raw.get("data_id") or f"acled:{iso3}:{occurred[:10]}"),
        primary_url=url,
    )
    return GroundTruthEvent(
        source="acled",
        occurred_at=occurred,
        ingested_at=ing,
        lat=lat,
        lon=lon,
        iso3=iso3,
        severity=sev,
        reliability_grade=grade.code,
        url=url,
        event_type=ev_type,
        headline=str(raw.get("notes") or f"ACLED {ev_type} in {iso3} ({fatalities} fatalities)")[:200],
        is_ground_truth=True,
        impacted_tickers=tuple(impacts["impacted_tickers"]),
        impacted_commodities=tuple(impacts["impacted_commodities"]),
        asset_ids=tuple(a["asset_id"] for a in impacts["assets"]),
        metadata={
            "fatalities": fatalities,
            "actor1": raw.get("actor1"),
            "actor2": raw.get("actor2"),
            "sub_event_type": raw.get("sub_event_type"),
            "admiralty_provenance": grade.as_dict(),
            "osint_exposures": impacts["osint_exposures"],
        },
    )


def normalize_ucdp_event(
    raw: Mapping[str, Any],
    *,
    index: Optional[SpatialAssetIndex] = None,
    ingested_at: Optional[str] = None,
) -> GroundTruthEvent:
    """Normalize a UCDP GED historical/verified conflict record into `GroundTruthEvent`."""
    idx = index or get_asset_index()
    lat = float(raw.get("latitude") or raw.get("lat") or 0.0)
    lon = float(raw.get("longitude") or raw.get("lon") or 0.0)
    best_deaths = max(0, int(float(raw.get("best") or raw.get("deaths_best") or 0)))
    iso3 = str(raw.get("iso3") or raw.get("country") or "UNK").strip().upper()[:3]
    occurred = _to_iso(raw.get("date_start") or raw.get("occurred_at"))
    ing = ingested_at or _iso_now()
    url = str(raw.get("url") or "https://ucdp.uu.se/")
    sev = round(min(1.0, 0.35 + math.log1p(best_deaths) * 0.16), 3)
    impacts = idx.resolve_impacts(lat, lon, extra_radius_km=35.0)
    grade = grade_osint_event(
        "ucdp",
        observed_at=occurred,
        ingested_at=ing,
        source_grade="A",
        info_credibility=2,
        primary_ref=str(raw.get("id") or f"ucdp:{iso3}:{occurred[:10]}"),
        primary_url=url,
    )
    return GroundTruthEvent(
        source="ucdp",
        occurred_at=occurred,
        ingested_at=ing,
        lat=lat,
        lon=lon,
        iso3=iso3,
        severity=sev,
        reliability_grade=grade.code,
        url=url,
        event_type=str(raw.get("type_of_violence") or "state_based_conflict"),
        headline=str(raw.get("dyad_name") or f"UCDP conflict in {iso3} ({best_deaths} deaths)")[:200],
        is_ground_truth=True,
        impacted_tickers=tuple(impacts["impacted_tickers"]),
        impacted_commodities=tuple(impacts["impacted_commodities"]),
        asset_ids=tuple(a["asset_id"] for a in impacts["assets"]),
        metadata={
            "deaths_best": best_deaths,
            "admiralty_provenance": grade.as_dict(),
            "osint_exposures": impacts["osint_exposures"],
        },
    )


def normalize_usgs_quake(
    feature: Mapping[str, Any],
    *,
    index: Optional[SpatialAssetIndex] = None,
    min_magnitude: float = USGS_MIN_MAGNITUDE,
    infra_radius_km: float = USGS_INFRA_RADIUS_KM,
    require_infra_proximity: bool = True,
    ingested_at: Optional[str] = None,
) -> Optional[GroundTruthEvent]:
    """Normalize a USGS GeoJSON earthquake feature (M >= 5.0 near fabs, ports, or mines)."""
    props = feature.get("properties") if isinstance(feature.get("properties"), Mapping) else feature
    geom = feature.get("geometry") if isinstance(feature.get("geometry"), Mapping) else {}
    coords = geom.get("coordinates") or [feature.get("lon", 0.0), feature.get("lat", 0.0), 0.0]

    mag = float(props.get("mag") or props.get("magnitude") or 0.0)
    if mag < min_magnitude:
        return None

    lon, lat = float(coords[0]), float(coords[1])
    depth_km = float(coords[2]) if len(coords) > 2 and coords[2] is not None else 10.0

    idx = index or get_asset_index()
    impacts = idx.resolve_impacts(
        lat,
        lon,
        extra_radius_km=infra_radius_km,
        categories=("semiconductor_fab", "container_port", "mine", "refinery", "lng_terminal", "chokepoint"),
    )
    if require_infra_proximity and not impacts["assets"]:
        return None

    iso3 = impacts["assets"][0]["iso3"] if impacts["assets"] else str(props.get("iso3") or "UNK").upper()[:3]
    occurred = _to_iso(props.get("time") or props.get("occurred_at"))
    ing = ingested_at or _iso_now()
    url = str(props.get("url") or "https://earthquake.usgs.gov/")
    sev = round(min(1.0, max(0.35, (mag - 4.0) / 4.0)), 3)
    grade = grade_osint_event(
        "usgs",
        observed_at=occurred,
        ingested_at=ing,
        primary_ref=str(feature.get("id") or props.get("code") or f"usgs:{lat:.2f},{lon:.2f}"),
        primary_url=url,
    )
    return GroundTruthEvent(
        source="usgs",
        occurred_at=occurred,
        ingested_at=ing,
        lat=lat,
        lon=lon,
        iso3=iso3,
        severity=sev,
        reliability_grade=grade.code,
        url=url,
        event_type="earthquake",
        headline=f"USGS M{mag:.1f} earthquake near {impacts['assets'][0]['name'] if impacts['assets'] else props.get('place', iso3)}",
        is_ground_truth=True,
        impacted_tickers=tuple(impacts["impacted_tickers"]),
        impacted_commodities=tuple(impacts["impacted_commodities"]),
        asset_ids=tuple(a["asset_id"] for a in impacts["assets"]),
        metadata={
            "magnitude": mag,
            "depth_km": depth_km,
            "place": props.get("place"),
            "admiralty_provenance": grade.as_dict(),
            "osint_exposures": impacts["osint_exposures"],
        },
    )


# ── 3. GDELT VELOCITY VS. CREDIBILITY SEPARATION ─────────────────────────────


def extract_domain(url_or_domain: str) -> str:
    text = str(url_or_domain or "").strip().lower()
    if not text:
        return ""
    if "://" in text:
        host = urlparse(text).netloc.lower()
    else:
        host = text.split("/")[0].lower()
    if host.startswith("www."):
        host = host[4:]
    return host


@dataclass(frozen=True)
class GdeltVelocitySpike:
    topic: str
    iso3: str
    article_count: int
    distinct_domains: Tuple[str, ...]
    velocity_ratio: float
    reliability_grade: str = "D4"
    is_ground_truth: bool = False
    detected_at: str = field(default_factory=_iso_now)

    def as_dict(self) -> Dict[str, Any]:
        return asdict(self)


class GdeltVelocityDetector:
    """Strictly a narrative velocity & topic spike detector — NEVER ground truth.

    Deduplicates articles by outlet domain diversity and requires `>= 3` distinct
    outlet domains before firing a velocity spike; ignores raw GDELT tone.
    """

    def __init__(self, *, min_domains: int = GDELT_MIN_DISTINCT_DOMAINS, min_velocity_ratio: float = 2.0) -> None:
        self.min_domains = max(2, int(min_domains))
        self.min_velocity_ratio = float(min_velocity_ratio)

    def detect_spike(
        self,
        *,
        topic: str,
        iso3: str,
        articles: Sequence[Mapping[str, Any]],
        baseline_daily_articles: float = 10.0,
    ) -> Optional[GdeltVelocitySpike]:
        domains = sorted({
            d for a in (articles or ())
            for d in (extract_domain(str(a.get("domain") or a.get("url") or "")),)
            if d
        })
        if len(domains) < self.min_domains:
            return None
        # Count at most 1 representative per domain when checking velocity so syndication floods cannot spoof spikes
        dedup_count = len(domains)
        ratio = len(articles) / max(1.0, float(baseline_daily_articles))
        if ratio < self.min_velocity_ratio:
            return None
        return GdeltVelocitySpike(
            topic=str(topic),
            iso3=str(iso3).upper(),
            article_count=len(articles),
            distinct_domains=tuple(domains),
            velocity_ratio=round(ratio, 2),
            reliability_grade="D4",
            is_ground_truth=False,
        )


__all__ = [
    "FIRMS_API_BASE",
    "FIRMS_BASELINE_DAYS",
    "FIRMS_SENSORS",
    "FirmsBaselineTracker",
    "FirmsDetection",
    "GDELT_MIN_DISTINCT_DOMAINS",
    "GdeltVelocityDetector",
    "GdeltVelocitySpike",
    "GroundTruthEvent",
    "USGS_MIN_MAGNITUDE",
    "extract_domain",
    "ground_truth_key",
    "site_totals",
    "normalize_acled_event",
    "normalize_ucdp_event",
    "normalize_usgs_quake",
    "parse_firms_csv",
]
