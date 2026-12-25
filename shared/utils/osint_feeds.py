"""Pure, I/O-free parsers & normalizers for 6 free global OSINT feeds:
  1. GPSJam / GNSS Electronic Warfare (H3 daily CSVs + live readsb NIC/NACp degradation)
  2. Georgia Tech IODA Internet Outage Detection & Analysis (`/v2/outages/alerts`)
  3. UN/EU GDACS Global Disaster Alert & Coordination System (`/gdacsapi/api/events/geteventlist/SEARCH`)
  4. NOAA SWPC Space Weather (Kp index, G/R/S storm scales, active alerts — separates solar storms from EW jamming)
  5. NASA EONET v3 Open Natural Events GeoJSON (wildfires, severe storms, volcanoes, sea/lake ice)
  6. UN OCHA ReliefWeb v2 Disasters (GLIDE-coded humanitarian & crisis emergencies)

All functions are deterministic, pure, and perform zero network or DB I/O.
"""
from __future__ import annotations

import csv
import io
import math
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence

from shared.utils.h3_cells import cell_centre

# Public keyless / free-tier feed URLs
GPSJAM_MANIFEST_URL = "https://gpsjam.org/data/manifest.csv"
GPSJAM_DATA_BASE_URL = "https://gpsjam.org/data"
IODA_ALERTS_URL = "https://api.ioda.inetintel.cc.gatech.edu/v2/outages/alerts"
GDACS_SEARCH_URL = "https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH"
SWPC_SCALES_URL = "https://services.swpc.noaa.gov/products/noaa-scales.json"
SWPC_KP_URL = "https://services.swpc.noaa.gov/products/noaa-planetary-k-index.json"
SWPC_ALERTS_URL = "https://services.swpc.noaa.gov/products/alerts.json"
EONET_GEOJSON_URL = "https://eonet.gsfc.nasa.gov/api/v3/events/geojson"
RELIEFWEB_DISASTERS_URL = "https://api.reliefweb.int/v2/disasters"

OSINT_FEEDS_REDIS_KEY = "sentinel:geo:osint_feeds"
OSINT_FEEDS_TTL_SEC = 6 * 3600

_GDACS_LEVEL_RANK = {"green": 1, "orange": 2, "red": 3}
_GDACS_TYPE_LABELS = {
    "EQ": "Earthquake",
    "TC": "Tropical Cyclone",
    "FL": "Flood",
    "VO": "Volcano",
    "DR": "Drought",
    "WF": "Wildfire",
}


def _safe_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def _safe_int(val: Any, default: int = 0) -> int:
    f = _safe_float(val)
    return int(round(f)) if f is not None else default


# ---------------------------------------------------------------------------
# 1. GPSJam / GNSS Electronic Warfare (H3 CSV + live readsb NIC/NACp)
# ---------------------------------------------------------------------------

def classify_jamming_tier(bad_pct: float) -> str:
    """GPSJam standard thresholds: <=2% green, 2-10% yellow, >10% red."""
    if bad_pct > 10.0:
        return "red"
    if bad_pct > 2.0:
        return "yellow"
    return "green"


def parse_gpsjam_manifest(csv_text: str) -> List[str]:
    """Return sorted ISO dates available in GPSJam's `manifest.csv`."""
    if not csv_text or not csv_text.strip():
        return []
    dates: List[str] = []
    reader = csv.DictReader(io.StringIO(csv_text.strip()))
    for row in reader:
        d = (row.get("date") or row.get("day") or "").strip()
        if len(d) >= 10 and d[4] == "-" and d[7] == "-":
            dates.append(d[:10])
    return sorted(set(dates))


def _share_floor(bad: int, total: int) -> float:
    """The lower end of the 95% (Wilson) interval for the share of bad reports."""
    if total <= 0:
        return 0.0
    z2, share = 1.96 ** 2, min(1.0, bad / total)
    return (share + z2 / (2 * total) - math.sqrt(z2 * (share * (1 - share) + z2 / (4 * total)) / total)) / (1 + z2 / total)


def parse_gpsjam_daily_csv(
    csv_text: str,
    *,
    min_reports: int = 5,
    only_elevated: bool = True,
) -> List[Dict[str, Any]]:
    """Parse a GPSJam daily H3 interference CSV (`hex`, `count_good_aircraft`, `count_bad_aircraft`)."""
    if not csv_text or not csv_text.strip():
        return []
    out: List[Dict[str, Any]] = []
    reader = csv.DictReader(io.StringIO(csv_text.strip()))
    for row in reader:
        h3_hex = (row.get("hex") or row.get("h3_index") or row.get("h3") or "").strip()
        if not h3_hex:
            continue
        good = _safe_int(row.get("count_good_aircraft") or row.get("good_reports") or 0)
        bad = _safe_int(row.get("count_bad_aircraft") or row.get("bad_reports") or 0)
        total = _safe_int(row.get("total_reports") or row.get("aircraft_count") or (good + bad))
        if total < min_reports:
            continue
        bad_pct = round((bad / total) * 100.0, 2) if total > 0 else 0.0
        tier = classify_jamming_tier(bad_pct)
        if only_elevated and tier == "green":
            continue
        out.append({
            "h3_index": h3_hex,
            "good_aircraft": good,
            "bad_aircraft": bad,
            "total_aircraft": total,
            "bad_pct": bad_pct,
            "tier": tier,
        })
        centre = cell_centre(h3_hex)
        out[-1]["lat"], out[-1]["lon"] = centre if centre else (None, None)
    # By the share the count supports, not the bare share: 5 bad of 5 is weaker evidence than 80 of 90.
    out.sort(key=lambda r: (-_share_floor(r["bad_aircraft"], r["total_aircraft"]), -r["bad_aircraft"]))
    return out


def detect_readsb_gnss_degradation(
    aircraft: Sequence[Mapping[str, Any]],
    *,
    nic_threshold: int = 7,
    nacp_threshold: int = 7,
) -> Dict[str, Any]:
    """Summarize live GNSS navigation-integrity degradation from readsb `/v2/mil` aircraft dicts."""
    evaluated = 0
    degraded: List[Dict[str, Any]] = []
    for ac in aircraft:
        nic = _safe_float(ac.get("nic"))
        nac_p = _safe_float(ac.get("nac_p"))
        if nic is None and nac_p is None:
            continue
        evaluated += 1
        is_bad = (nic is not None and nic < nic_threshold) or (nac_p is not None and nac_p < nacp_threshold)
        if is_bad:
            degraded.append({
                "icao24": ac.get("icao24"),
                "callsign": ac.get("callsign"),
                "latitude": ac.get("latitude"),
                "longitude": ac.get("longitude"),
                "nic": int(nic) if nic is not None else None,
                "nac_p": int(nac_p) if nac_p is not None else None,
            })
    bad_pct = round((len(degraded) / evaluated) * 100.0, 2) if evaluated > 0 else 0.0
    return {
        "evaluated": evaluated,
        "degraded_count": len(degraded),
        "bad_pct": bad_pct,
        "tier": classify_jamming_tier(bad_pct),
        "degraded_aircraft": degraded[:50],
    }


# ---------------------------------------------------------------------------
# 2. Georgia Tech IODA Internet Outage Alerts (`/v2/outages/alerts`)
# ---------------------------------------------------------------------------

def parse_ioda_alerts(
    payload: Mapping[str, Any],
    *,
    min_level: str = "warning",
) -> List[Dict[str, Any]]:
    """Normalize Georgia Tech IODA `/v2/outages/alerts` JSON into structured outage records.

    Each row is a change of level, "normal" being a recovery, so only the newest row per place and data source counts.
    """
    raw_items = payload.get("data") if isinstance(payload, Mapping) else None
    if not isinstance(raw_items, list):
        return []
    rank = {"normal": 0, "warning": 1, "critical": 2}
    min_rank = rank.get(min_level.lower(), 1)
    newest: Dict[tuple, Mapping[str, Any]] = {}
    began: Dict[tuple, Optional[float]] = {}         # the first row of the present unbroken run at or above `min_level`
    for item in sorted((i for i in raw_items if isinstance(i, Mapping)), key=lambda i: _safe_float(i.get("time")) or 0.0):
        place = item.get("entity") if isinstance(item.get("entity"), Mapping) else {}
        key = (str(place.get("type") or item.get("entityType")), str(place.get("code") or item.get("entityCode")), str(item.get("datasource")))
        newest[key] = item
        if rank.get(str(item.get("level") or "normal").strip().lower(), 0) < min_rank:
            began.pop(key, None)
        else:
            began.setdefault(key, _safe_float(item.get("time")))
    out: List[Dict[str, Any]] = []
    for key, item in newest.items():
        level = str(item.get("level") or "normal").strip().lower()
        if rank.get(level, 0) < min_rank:
            continue
        ent = item.get("entity") if isinstance(item.get("entity"), Mapping) else {}
        etype = str(ent.get("type") or item.get("entityType") or "country").strip().lower()
        code = str(ent.get("code") or item.get("entityCode") or "").strip().upper()
        name = str(ent.get("name") or code).strip()
        ts = _safe_float(item.get("time"))
        occurred_at = (
            datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
            if ts is not None else datetime.now(timezone.utc).isoformat()
        )
        val = _safe_float(item.get("value"))
        hist = _safe_float(item.get("historyValue"))
        drop_pct: Optional[float] = None
        if val is not None and hist is not None and hist > 0:
            drop_pct = round(max(0.0, (1.0 - val / hist) * 100.0), 1)
        out.append({
            "source": "ioda",
            "entity_type": etype,
            "entity_code": code,
            "entity_name": name,
            "datasource": str(item.get("datasource") or "unknown"),
            "level": level,
            "condition": str(item.get("condition") or ""),
            "value": val,
            "history_value": hist,
            "drop_pct": drop_pct,
            "occurred_at": occurred_at,
            "started_at": datetime.fromtimestamp(began[key], tz=timezone.utc).isoformat() if began.get(key) is not None else None,
        })
    out.sort(key=lambda r: (-rank.get(r["level"], 0), -(r["drop_pct"] or 0.0)))
    return out


# ---------------------------------------------------------------------------
# 3. GDACS Global Disaster Alerts (`/gdacsapi/api/events/geteventlist/SEARCH`)
# ---------------------------------------------------------------------------

def parse_gdacs_geojson(
    payload: Mapping[str, Any],
    *,
    min_level: str = "orange",
) -> List[Dict[str, Any]]:
    """Normalize GDACS GeoJSON FeatureCollection into structured multi-hazard alerts."""
    features = payload.get("features") if isinstance(payload, Mapping) else None
    if not isinstance(features, list):
        return []
    min_rank = _GDACS_LEVEL_RANK.get(min_level.lower(), 2)
    out: List[Dict[str, Any]] = []
    for feat in features:
        if not isinstance(feat, Mapping):
            continue
        props = feat.get("properties") if isinstance(feat.get("properties"), Mapping) else {}
        geom = feat.get("geometry") if isinstance(feat.get("geometry"), Mapping) else {}
        coords = geom.get("coordinates") if isinstance(geom.get("coordinates"), (list, tuple)) else []
        level = str(props.get("alertlevel") or "Green").strip().lower()
        if _GDACS_LEVEL_RANK.get(level, 1) < min_rank:
            continue
        etype = str(props.get("eventtype") or "").strip().upper()
        lon = _safe_float(coords[0]) if len(coords) >= 2 else None
        lat = _safe_float(coords[1]) if len(coords) >= 2 else None
        out.append({
            "source": "gdacs",
            "event_id": str(props.get("eventid") or ""),
            "event_type": etype,
            "event_label": _GDACS_TYPE_LABELS.get(etype, etype or "Hazard"),
            "name": str(props.get("name") or props.get("htmldescription") or f"GDACS {etype}").strip(),
            "alert_level": level,
            "alert_score": _safe_float(props.get("alertscore")),
            "country": str(props.get("country") or "").strip(),
            "iso3": str(props.get("iso3") or "").strip().upper() or None,
            "latitude": lat,
            "longitude": lon,
            "from_date": str(props.get("fromdate") or ""),
            "to_date": str(props.get("todate") or ""),
            "url": str((props.get("url") or {}).get("report") if isinstance(props.get("url"), Mapping) else (props.get("url") or "")),
        })
    out.sort(key=lambda r: (-_GDACS_LEVEL_RANK.get(r["alert_level"], 0), -(r["alert_score"] or 0.0)))
    return out


# ---------------------------------------------------------------------------
# 4. NOAA SWPC Space Weather (Scales, Kp index, Alerts)
# ---------------------------------------------------------------------------

def parse_swpc_scales(payload: Mapping[str, Any]) -> Dict[str, Any]:
    """Parse NOAA SWPC `noaa-scales.json` current ("0") G/R/S storm scales."""
    cur = payload.get("0") if isinstance(payload, Mapping) else None
    if not isinstance(cur, Mapping):
        return {"date": None, "G": 0, "R": 0, "S": 0, "G_text": "none", "R_text": "none", "S_text": "none"}

    def _scale(k: str) -> tuple[int, str]:
        block = cur.get(k) if isinstance(cur.get(k), Mapping) else {}
        return _safe_int(block.get("Scale"), 0), str(block.get("Text") or "none").strip()

    g_val, g_txt = _scale("G")
    r_val, r_txt = _scale("R")
    s_val, s_txt = _scale("S")
    return {
        "date": cur.get("DateStamp"),
        "time": cur.get("TimeStamp"),
        "G": g_val,
        "R": r_val,
        "S": s_val,
        "G_text": g_txt,
        "R_text": r_txt,
        "S_text": s_txt,
    }


def parse_swpc_kp_index(payload: Sequence[Any]) -> Dict[str, Any]:
    """Parse NOAA SWPC `noaa-planetary-k-index.json` array-of-arrays (first row is header)."""
    if not isinstance(payload, Sequence) or len(payload) < 2:
        return {"latest_kp": None, "max_kp_24h": None, "observed_at": None}
    readings: List[tuple[str, float]] = []
    for row in payload[1:]:
        if not isinstance(row, Sequence) or len(row) < 2:
            continue
        kp = _safe_float(row[1])
        if kp is not None:
            readings.append((str(row[0]), kp))
    if not readings:
        return {"latest_kp": None, "max_kp_24h": None, "observed_at": None}
    recent = readings[-8:]  # 3-hour cadence -> 8 samples = 24 hours
    return {
        "latest_kp": readings[-1][1],
        "max_kp_24h": max(k for _, k in recent),
        "observed_at": readings[-1][0],
    }


def parse_swpc_alerts(payload: Sequence[Any], *, limit: int = 10) -> List[Dict[str, Any]]:
    """Parse NOAA SWPC `alerts.json` active warnings/watches."""
    if not isinstance(payload, Sequence):
        return []
    out: List[Dict[str, Any]] = []
    for item in payload[:limit]:
        if not isinstance(item, Mapping):
            continue
        msg = str(item.get("message") or "").strip()
        first_line = next((ln.strip() for ln in msg.splitlines() if ln.strip()), "")
        out.append({
            "product_id": str(item.get("product_id") or ""),
            "issue_datetime": str(item.get("issue_datetime") or ""),
            "headline": first_line[:180],
        })
    return out


def is_geomagnetic_interference_active(
    scales: Mapping[str, Any],
    *,
    kp_summary: Optional[Mapping[str, Any]] = None,
) -> bool:
    """True when solar/geomagnetic conditions (G>=3, R>=3, or Kp>=7) can naturally degrade GNSS/HF.

    Used to prevent false hostile-EW alerts during severe solar storms.
    """
    if _safe_int(scales.get("G"), 0) >= 3 or _safe_int(scales.get("R"), 0) >= 3:
        return True
    if kp_summary:
        latest = _safe_float(kp_summary.get("latest_kp"))
        max24 = _safe_float(kp_summary.get("max_kp_24h"))
        if (latest is not None and latest >= 7.0) or (max24 is not None and max24 >= 7.0):
            return True
    return False


# ---------------------------------------------------------------------------
# 5. NASA EONET v3 Natural Events GeoJSON
# ---------------------------------------------------------------------------

def parse_eonet_geojson(payload: Mapping[str, Any], *, limit: int = 100) -> List[Dict[str, Any]]:
    """Normalize NASA EONET v3 `/api/v3/events/geojson` FeatureCollection."""
    features = payload.get("features") if isinstance(payload, Mapping) else None
    if not isinstance(features, list):
        return []
    out: List[Dict[str, Any]] = []
    for feat in features[:limit]:
        if not isinstance(feat, Mapping):
            continue
        props = feat.get("properties") if isinstance(feat.get("properties"), Mapping) else {}
        geom = feat.get("geometry") if isinstance(feat.get("geometry"), Mapping) else {}
        coords = geom.get("coordinates") if isinstance(geom.get("coordinates"), (list, tuple)) else []
        lon = lat = None
        if len(coords) >= 2 and isinstance(coords[0], (int, float)):
            lon, lat = _safe_float(coords[0]), _safe_float(coords[1])
        cats = props.get("categories") if isinstance(props.get("categories"), list) else []
        cat_titles = [str(c.get("title") or c.get("id") or "") for c in cats if isinstance(c, Mapping)]
        out.append({
            "source": "nasa_eonet",
            "event_id": str(props.get("id") or ""),
            "title": str(props.get("title") or "").strip(),
            "categories": [c for c in cat_titles if c],
            "date": str(props.get("date") or ""),
            "magnitude_value": _safe_float(props.get("magnitudeValue")),
            "magnitude_unit": props.get("magnitudeUnit"),
            "latitude": lat,
            "longitude": lon,
            "link": str(props.get("link") or ""),
        })
    return out


# ---------------------------------------------------------------------------
# 6. UN OCHA ReliefWeb v2 Disasters
# ---------------------------------------------------------------------------

def parse_reliefweb_disasters(payload: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """Normalize UN OCHA ReliefWeb v2 `/v2/disasters` JSON response."""
    items = payload.get("data") if isinstance(payload, Mapping) else None
    if not isinstance(items, list):
        return []
    out: List[Dict[str, Any]] = []
    for item in items:
        if not isinstance(item, Mapping):
            continue
        fields = item.get("fields") if isinstance(item.get("fields"), Mapping) else {}
        countries = fields.get("country") if isinstance(fields.get("country"), list) else []
        iso3s = [str(c.get("iso3") or "").strip().upper() for c in countries if isinstance(c, Mapping) and c.get("iso3")]
        cnames = [str(c.get("name") or "").strip() for c in countries if isinstance(c, Mapping) and c.get("name")]
        types = fields.get("type") if isinstance(fields.get("type"), list) else []
        tnames = [str(t.get("name") or "").strip() for t in types if isinstance(t, Mapping) and t.get("name")]
        date_block = fields.get("date") if isinstance(fields.get("date"), Mapping) else {}
        out.append({
            "source": "reliefweb",
            "id": str(item.get("id") or ""),
            "name": str(fields.get("name") or "").strip(),
            "glide": str(fields.get("glide") or "").strip() or None,
            "status": str(fields.get("status") or "ongoing").strip().lower(),
            "countries": cnames,
            "iso3": iso3s,
            "types": tnames,
            "event_date": str(date_block.get("event") or date_block.get("created") or ""),
            "url": str(fields.get("url") or item.get("href") or ""),
        })
    return out


__all__ = [
    "EONET_GEOJSON_URL",
    "GDACS_SEARCH_URL",
    "GPSJAM_DATA_BASE_URL",
    "GPSJAM_MANIFEST_URL",
    "IODA_ALERTS_URL",
    "OSINT_FEEDS_REDIS_KEY",
    "OSINT_FEEDS_TTL_SEC",
    "RELIEFWEB_DISASTERS_URL",
    "SWPC_ALERTS_URL",
    "SWPC_KP_URL",
    "SWPC_SCALES_URL",
    "classify_jamming_tier",
    "detect_readsb_gnss_degradation",
    "is_geomagnetic_interference_active",
    "parse_eonet_geojson",
    "parse_gdacs_geojson",
    "parse_gpsjam_daily_csv",
    "parse_gpsjam_manifest",
    "parse_ioda_alerts",
    "parse_reliefweb_disasters",
    "parse_swpc_alerts",
    "parse_swpc_kp_index",
    "parse_swpc_scales",
]
