"""
shared/utils/chokepoints.py

How busy a chokepoint is, relative to how busy it usually is.

The platform watches nine straits and had no measure of traffic through any of
them. It could say a particular vessel went dark; it could not say whether the
Strait of Hormuz was quieter this morning than it has been all month, which is
the question a blockade, a closure or a fleet standing off actually poses.

Two things make that measure awkward, and both are handled here rather than by
the callers:

  Sources differ    AIS delivers a vessel count. Sentinel-1 delivers a share of
                    water surface returning like metal. Neither is convertible
                    into the other, and averaging them would be meaningless.
                    Each source is therefore scored against its own history for
                    its own chokepoint, and only the resulting z-score is
                    comparable.

  Coverage differs  Four of the nine chokepoints have never returned an AIS
                    message, so an AIS count of zero there is a statement about
                    receiver coverage rather than about traffic. A chokepoint
                    with no history for a source is refused rather than reported
                    as quiet.

The output is deliberately a deviation, not a volume. "Forty vessels" means
nothing without knowing that the usual figure is two hundred; "three standard
deviations below normal" is the same sentence in every strait and from either
instrument.
"""

import logging
import math
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

logger = logging.getLogger("shared.chokepoints")

_repeats: Dict[str, int] = {}


def repeated(site: str, key: str) -> None:
    """Count a reading dropped as a re-read, and say so as it becomes routine.

    Silence here would be the defect this function exists to fix: a baseline
    that stops growing for a good reason and a baseline that stops growing
    because nothing is being written look identical from outside.
    """
    n = _repeats[site] = _repeats.get(site, 0) + 1
    if n == 1 or n % 25 == 0:
        logger.info(
            "%s: %s reading(s) not added to a baseline because the window "
            "returned the same acquisition as last time (%s).", site, n, key,
        )

# Observations required before a baseline means anything.
#
# Below this the standard deviation is mostly an artefact of which few readings
# happened to arrive, and a z-score computed from it would be confident nonsense
# -- the same failure the earnings surprise scorer had when it compared the
# first observation of an issuer against itself.
MIN_BASELINE_OBSERVATIONS = 12

# How many observations to keep per chokepoint per source.
BASELINE_WINDOW = 500

# Deviation at which a reading is worth someone's attention. Two sigma either
# way; the direction matters as much as the size, because a strait emptying is
# a different event from one filling.
NOTABLE_SIGMA = 2.0

_BASELINE_KEY = "sentinel:chokepoint:baseline:{source}:{chokepoint}"

# Appended to the key when a source states how it was calibrated.
#
# A z-score compares a reading against readings taken the same way. When the
# SAR threshold was corrected -- it had been comparing a decibel number against
# linear backscatter, so every density was ~1.0 -- the corrected readings came
# back around 0.001. Scored against the old history, the first one would have
# been about a thousand sigma below the mean, and this collector would have
# announced that every chokepoint it watches had emptied simultaneously.
#
# So the calibration is part of the identity of the series. Change it and a new
# baseline starts, which is the honest behaviour: there is no history for the
# new measurement, and `assess` already refuses to judge a reading it has no
# history for.
_CALIBRATED_KEY = "sentinel:chokepoint:baseline:{source}@{calibration}:{chokepoint}"

# The latest per-cell radar grid for a chokepoint.
#
# Current state rather than a time series: the question it answers is "where was
# the metal on the most recent pass", and the answer is replaced wholesale each
# time the satellite comes round. It lives here rather than in either caller
# because the collector writes it and the API reads it, and two spellings of one
# key is how this platform lost a watchlist lookup.
GRID_KEY = "sentinel:chokepoint:grid:{chokepoint}"


def grid_key(chokepoint: str) -> str:
    """The grid key for one chokepoint, normalised the way the baseline is."""
    return GRID_KEY.format(
        chokepoint=str(chokepoint).strip().lower().replace(" ", "_")
    )


@dataclass(frozen=True)
class TrafficReading:
    """One measurement of one chokepoint from one instrument."""

    chokepoint: str
    source: str          # "ais" or "sar"
    value: float
    observed_at: str
    # How this number was produced, when the producer can say. Two readings with
    # different calibrations are not the same measurement and must not share a
    # baseline; see _CALIBRATED_KEY.
    calibration: str = ""


@dataclass(frozen=True)
class TrafficAssessment:
    """What a reading means against that chokepoint's own history."""

    reading: TrafficReading
    baseline_mean: float
    baseline_std: float
    observations: int
    z_score: float

    @property
    def is_notable(self) -> bool:
        return abs(self.z_score) >= NOTABLE_SIGMA

    @property
    def direction(self) -> str:
        """Quieter or busier. A strait emptying is not a strait filling."""
        if self.z_score <= -NOTABLE_SIGMA:
            return "quieter_than_usual"
        if self.z_score >= NOTABLE_SIGMA:
            return "busier_than_usual"
        return "normal"

    def as_payload(self) -> dict:
        return {
            "chokepoint": self.reading.chokepoint,
            "source": self.reading.source,
            "value": self.reading.value,
            "baseline_mean": round(self.baseline_mean, 4),
            "baseline_std": round(self.baseline_std, 4),
            "observations": self.observations,
            "z_score": round(self.z_score, 3),
            "direction": self.direction,
            "observed_at": self.reading.observed_at,
        }


def baseline_key(source: str, chokepoint: str, calibration: str = "") -> str:
    """The history key for one source's readings of one chokepoint.

    `calibration` names how the number was produced. Sources that do not state
    one keep the original key, so nothing that was already accumulating a
    baseline loses it.
    """
    source = str(source).strip().lower()
    chokepoint = str(chokepoint).strip().lower().replace(" ", "_")
    calibration = str(calibration or "").strip().lower().replace(" ", "_")
    if not calibration:
        return _BASELINE_KEY.format(source=source, chokepoint=chokepoint)
    return _CALIBRATED_KEY.format(
        source=source, calibration=calibration, chokepoint=chokepoint,
    )


def assess(reading: TrafficReading, history: Sequence[float]) -> Optional[TrafficAssessment]:
    """A reading against its own chokepoint's history, or None when it cannot be judged.

    None is a real answer. A chokepoint with no history for this source has not
    been quiet -- it has not been measured, and the two are only distinguishable
    if one of them declines to produce a number.
    """
    values = []
    for item in history or []:
        try:
            v = float(item)
        except (TypeError, ValueError):
            continue
        if v == v and math.isfinite(v):
            values.append(v)

    if len(values) < MIN_BASELINE_OBSERVATIONS:
        return None

    mean = sum(values) / len(values)
    variance = sum((v - mean) ** 2 for v in values) / len(values)
    std = math.sqrt(variance)

    if std <= 0:
        # A baseline that never varies cannot rank a new reading. This is the
        # frozen-quote shape: repetition looks like certainty.
        return None

    return TrafficAssessment(
        reading=reading,
        baseline_mean=mean,
        baseline_std=std,
        observations=len(values),
        z_score=(reading.value - mean) / std,
    )


async def record_and_assess(redis_client, reading: TrafficReading) -> Optional[TrafficAssessment]:
    """Scores a reading against stored history, then adds it to that history.

    Read before write, deliberately: scoring a reading against a baseline that
    already contains it pulls the mean toward the very observation being judged,
    which is how a first sighting was made to look ordinary elsewhere in this
    system.
    """
    key = baseline_key(
        reading.source, reading.chokepoint, getattr(reading, "calibration", ""),
    )
    history: List[float] = []
    try:
        raw = await redis_client.raw.lrange(key, 0, BASELINE_WINDOW - 1)
        history = [float(x) for x in (raw or [])]
    except (TypeError, ValueError):
        history = []
    except Exception as e:
        logger.debug(f"Chokepoint baseline read failed for {key}: {e}")

    assessment = assess(reading, history)

    # One observation per acquisition, not one per sweep.
    #
    # The SAR window is eight days wide and reduced with max-over-time, so a
    # daily sweep re-reads the same acquisitions and returns bit-identical
    # numbers. Appending each of those made a baseline of fifteen observations
    # out of three: measured on this deployment, bab-el-mandeb held 3 distinct
    # values across 15 entries and strait_of_hormuz 4 across 9.
    #
    # It inflates the count past MIN_BASELINE_OBSERVATIONS on a third of the
    # evidence, and it drives the standard deviation toward zero -- so the first
    # reading that genuinely differs scores an enormous z against a series that
    # never moved because nothing new was ever read.
    #
    # Equality is the right test here rather than a timestamp: these are the
    # same pixels through the same computation, so a repeat is exact. Two
    # distinct acquisitions agreeing to sixteen significant figures is not a
    # thing that happens.
    if history and history[0] == reading.value:
        repeated("chokepoints.baseline.same_acquisition", key)
        return assessment

    try:
        await redis_client.raw.lpush(key, reading.value)
        await redis_client.raw.ltrim(key, 0, BASELINE_WINDOW - 1)
        await redis_client.raw.expire(key, 90 * 86400)
    except Exception as e:
        logger.debug(f"Chokepoint baseline write failed for {key}: {e}")

    return assessment


# -- Radar beyond the blind chokepoints ----------------------------------------
#
# Small boxes, because every area is one openEO job a day against the CDSE
# credit allowance. Each is a place where tankers load, wait or meet, so a
# change in radar returns there bears on crude.
#
# Bounding boxes in openEO's spelling: west, south, east, north.
SAR_TERMINALS: Dict[str, Dict[str, float]] = {
    # Iran's main crude export terminal.
    "Kharg Island":       {"west": 50.20, "south": 29.15, "east": 50.40, "north": 29.35},
    # Saudi Aramco's largest export terminal.
    "Ras Tanura":         {"west": 50.05, "south": 26.55, "east": 50.30, "north": 26.80},
    # The bunkering and ship-to-ship anchorage outside Hormuz.
    "Fujairah Anchorage": {"west": 56.35, "south": 25.00, "east": 56.65, "north": 25.40},
    # Russia's largest Black Sea crude port (Sheskharis).
    "Novorossiysk":       {"west": 37.70, "south": 44.60, "east": 38.00, "north": 44.80},
    # Russia's largest Baltic crude port, a shadow-fleet loading point.
    "Primorsk":           {"west": 28.50, "south": 60.25, "east": 28.80, "north": 60.45},
    # The Greek anchorage where Russian cargoes are moved between tankers.
    "Laconian Gulf":      {"west": 22.60, "south": 36.45, "east": 22.95, "north": 36.75},
    # The Houthi-held Red Sea oil terminal.
    "Ras Isa":            {"west": 42.80, "south": 14.75, "east": 43.00, "north": 15.05},
}

# Areas where AIS reception is good, so a radar return with no AIS vessel in
# the same cell over the same days is a hull not transmitting. Inside the
# AISStream boxes by construction; the Kerch box is the southern anchorage,
# clear of the Crimean Bridge, which would otherwise return on every pass.
SAR_AIS_CHECK_AREAS: Dict[str, Dict[str, float]] = {
    "Singapore Strait":  {"west": 103.60, "south": 1.10,  "east": 104.30, "north": 1.45},
    "Taiwan Strait Mid": {"west": 119.70, "south": 24.05, "east": 120.20, "north": 24.55},
    "Kerch Anchorage":   {"west": 36.35,  "south": 44.95, "east": 36.75,  "north": 45.20},
}

# The AIS cell index: which hulls AIS saw in each ~3 nm cell on each day,
# written by the maritime enricher inside the check areas only.
AIS_CELL_DEG = 0.05
AIS_CELL_KEY = "sentinel:ais:cell:{day}:{i}:{j}"
AIS_CELL_TTL_SEC = 10 * 86400
# When the index started, so a radar window older than the index is not read
# as "no AIS" for days nothing was recorded.
AIS_CELL_INDEX_SINCE_KEY = "sentinel:ais:cell_index_since"

# How a cell's radar presence is remembered across passes, to tell a fixed
# structure (platform, buoy, bridge pier) from a hull.
# One entry per day asked, which is what every score has used: a pass read on eight mornings counts eight times.
SAR_CELL_HISTORY_KEY = "sentinel:sar:cell_history:{area}"
# One entry per satellite pass. Recorded beside the other and scored only with SAR_PLATFORMS_BY_PASS=1.
SAR_PASS_HISTORY_KEY = "sentinel:sar:pass_history:{area}"
SAR_CELL_HISTORY_LEN = 10
FIXED_STRUCTURE_SHARE = 0.8
FIXED_STRUCTURE_MIN_PASSES = 4


def ais_cell(lat: float, lon: float) -> tuple:
    """The (i, j) index of the AIS cell containing a position."""
    return (math.floor(lat / AIS_CELL_DEG), math.floor(lon / AIS_CELL_DEG))


def in_ais_check_area(lat: Optional[float], lon: Optional[float]) -> bool:
    if lat is None or lon is None:
        return False
    for b in SAR_AIS_CHECK_AREAS.values():
        if b["south"] <= lat <= b["north"] and b["west"] <= lon <= b["east"]:
            return True
    return False


def ais_cells_in_box(south: float, west: float, north: float, east: float) -> List[tuple]:
    """Every AIS cell index that overlaps a box."""
    i0, j0 = ais_cell(south, west)
    i1, j1 = ais_cell(north, east)
    return [(i, j) for i in range(i0, i1 + 1) for j in range(j0, j1 + 1)]


def likely_fixed_structure(history: Sequence[int]) -> bool:
    """A cell that returns on nearly every pass is a structure, not a ship.

    `history` is 1 for a pass with a radar return in the cell and 0 without,
    newest first, not counting the current pass.
    """
    if len(history) < FIXED_STRUCTURE_MIN_PASSES:
        return False
    return sum(1 for h in history if h) / len(history) >= FIXED_STRUCTURE_SHARE


# ── Phase 2: Keyless IMF PortWatch Chokepoint Transit Z-Scores & Queue Wait ──

PORTWATCH_CHOKEPOINT_URL = (
    "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/"
    "Daily_Chokepoints_Data/FeatureServer/0/query"
)
PORTWATCH_PORT_URL = (
    "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/"
    "Daily_Ports_Data/FeatureServer/0/query"
)
PORTWATCH_CHOKEPOINTS_KEY = "sentinel:chokepoint:portwatch:latest"
PORTWATCH_ROLLING_DAYS = 30

# Canonical chokepoint watch list for PortWatch daily/weekly polling.
PORTWATCH_CHOKEPOINTS: Dict[str, Tuple[str, ...]] = {
    "strait_of_hormuz": ("chokepoint6", "Strait of Hormuz", "Hormuz"),
    "bab_el_mandeb": ("chokepoint4", "Bab el-Mandeb", "Bab-el-Mandeb"),
    "suez_canal": ("chokepoint1", "Suez Canal", "Suez"),
    "strait_of_malacca": ("chokepoint5", "Malacca Strait", "Strait of Malacca"),
    "panama_canal": ("chokepoint2", "Panama Canal", "Panama"),
    "bosporus_strait": ("chokepoint3", "Bosporus Strait", "Bosphorus", "Turkish Straits"),
    "danish_straits": ("chokepoint13", "Danish Straits", "Danish"),
}


@dataclass(frozen=True)
class PortWatchAnomaly:
    chokepoint: str
    obs_date: str
    transit_volume: float
    transit_mean_30d: float
    transit_z_30d: Optional[float]
    tanker_volume: Optional[float]
    queue_wait_proxy: Optional[float]
    queue_wait_z_30d: Optional[float]
    history_days: int
    direction: str


def _canonical_portwatch_site(raw_id: str, raw_name: str) -> Optional[str]:
    low_id = str(raw_id or "").strip().lower()
    low_nm = str(raw_name or "").strip().lower()
    for key, aliases in PORTWATCH_CHOKEPOINTS.items():
        if any(a.lower() == low_id or a.lower() in low_nm for a in aliases):
            return key
    return None


def rolling_zscore(
    series: Mapping[date, float],
    *,
    window_days: int = PORTWATCH_ROLLING_DAYS,
    min_observations: int = MIN_BASELINE_OBSERVATIONS,
) -> Tuple[Optional[date], Optional[float], Optional[float], Optional[float], int]:
    """Compute rolling N-day Z-score of the latest observation against the preceding window.

    Returns `(latest_date, latest_value, window_mean, z_score, history_count)`.
    Strictly excludes the latest day from its own baseline (read-before-write).
    """
    ordered = sorted((d, float(v)) for d, v in series.items() if v is not None and math.isfinite(float(v)))
    if not ordered:
        return None, None, None, None, 0
    latest_d, latest_v = ordered[-1]
    prior = [v for d, v in ordered[:-1] if 0 < (latest_d - d).days <= window_days]
    if len(prior) < min_observations:
        return latest_d, latest_v, None, None, len(prior)
    mean = sum(prior) / len(prior)
    var = sum((x - mean) ** 2 for x in prior) / len(prior)
    std = math.sqrt(var)
    z = None if std <= 0 else (latest_v - mean) / std
    return latest_d, latest_v, mean, (round(z, 3) if z is not None else None), len(prior)


def assess_portwatch_chokepoints(
    port_days: Sequence[Any],
    *,
    window_days: int = PORTWATCH_ROLLING_DAYS,
    wait_hours_by_site: Optional[Mapping[str, Mapping[date, float]]] = None,
) -> List[PortWatchAnomaly]:
    """Compute 30-day rolling transit-volume Z-scores and queue-wait anomalies from PortWatch rows."""
    wait_hours_by_site = wait_hours_by_site or {}
    by_site_total: Dict[str, Dict[date, float]] = {}
    by_site_tanker: Dict[str, Dict[date, float]] = {}
    by_site_cap_ratio: Dict[str, Dict[date, float]] = {}

    for row in port_days or []:
        if isinstance(row, Mapping):
            eid = str(row.get("entity_id") or row.get("portid") or "")
            name = str(row.get("name") or row.get("portname") or "")
            obs = row.get("obs_date") or row.get("date")
            total = row.get("n_total")
            tanker = row.get("n_tanker")
            cap = row.get("capacity")
        else:
            eid = getattr(row, "entity_id", "")
            name = getattr(row, "name", "")
            obs = getattr(row, "obs_date", None)
            total = getattr(row, "n_total", None)
            tanker = getattr(row, "n_tanker", None)
            cap = getattr(row, "capacity", None)

        site = _canonical_portwatch_site(eid, name)
        if not site or obs is None or total is None:
            continue
        obs_d = obs if isinstance(obs, date) else date.fromisoformat(str(obs)[:10])
        tot_f = float(total)
        by_site_total.setdefault(site, {})[obs_d] = tot_f
        if tanker is not None:
            by_site_tanker.setdefault(site, {})[obs_d] = float(tanker)
        if cap is not None and tot_f > 0:
            by_site_cap_ratio.setdefault(site, {})[obs_d] = float(cap) / tot_f

    out: List[PortWatchAnomaly] = []
    for site, series in sorted(by_site_total.items()):
        ld, lv, mean, z, n_hist = rolling_zscore(series, window_days=window_days)
        if ld is None or lv is None:
            continue
        tanker_v = by_site_tanker.get(site, {}).get(ld)
        wait_series = wait_hours_by_site.get(site) or by_site_cap_ratio.get(site) or {}
        _wd, wv, _wm, wz, _wn = rolling_zscore(wait_series, window_days=window_days)
        direction = (
            "quieter_than_usual" if z is not None and z <= -NOTABLE_SIGMA else
            "busier_than_usual" if z is not None and z >= NOTABLE_SIGMA else
            "normal"
        )
        out.append(PortWatchAnomaly(
            chokepoint=site,
            obs_date=ld.isoformat(),
            transit_volume=round(lv, 2),
            transit_mean_30d=round(mean, 2) if mean is not None else 0.0,
            transit_z_30d=z,
            tanker_volume=round(tanker_v, 2) if tanker_v is not None else None,
            queue_wait_proxy=round(wv, 2) if wv is not None else None,
            queue_wait_z_30d=wz,
            history_days=n_hist,
            direction=direction,
        ))
    return out


async def poll_portwatch_chokepoints(session: Any, redis_client: Any = None) -> List[PortWatchAnomaly]:
    """Keyless IMF PortWatch poll for the 7 strategic chokepoints, caching 30d Z-scores in Redis."""
    import json as _json
    from shared.utils.altdata_portwatch import parse_features

    params = {
        "where": "1=1",
        "outFields": "portid,portname,date,n_total,n_tanker,n_container,n_dry_bulk,capacity",
        "orderByFields": "date DESC",
        "resultRecordCount": "1000",
        "f": "json",
    }
    async with session.get(PORTWATCH_CHOKEPOINT_URL, params=params, timeout=60) as resp:
        resp.raise_for_status()
        payload = await resp.json(content_type=None)
    days = parse_features(payload, kind="chokepoint")
    anomalies = assess_portwatch_chokepoints(days)
    if redis_client and anomalies:
        raw = getattr(redis_client, "raw", redis_client)
        await raw.set(
            PORTWATCH_CHOKEPOINTS_KEY,
            _json.dumps({
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "source": "imf_portwatch",
                "chokepoints": [a.__dict__ for a in anomalies],
            }),
            ex=7 * 86400,
        )
    return anomalies
