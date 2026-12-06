"""
services/enrichment/enrichers/ground_truth.py

Sensor and registry readings from collector-geo (a fire at a mapped site, a quake near one), stored as they were measured.

Context only (CONTEXT_ONLY_TYPES): these detectors have no graded record, so no rule, agent or model is triggered by them.
"""
import logging
from datetime import datetime, timezone
from typing import List, Optional

from pydantic import BaseModel, Field, ValidationError

from shared.models import Entity, EntityType, EventType, NormalizedEvent
from shared.utils.quiet_failures import dropped
from shared.utils.source_scorecard import baseline_reliability

logger = logging.getLogger("enrichment.ground_truth")


class _Reading(BaseModel):
    headline: str = Field(min_length=1)
    event_type: str = Field(min_length=1)
    iso3: str = ""
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    severity: float = Field(ge=0.0, le=1.0)
    reliability_grade: str = Field(min_length=2, max_length=2)
    url: str = ""
    impacted_tickers: List[str] = Field(default_factory=list)
    impacted_commodities: List[str] = Field(default_factory=list)
    asset_ids: List[str] = Field(default_factory=list)


def ground_truth_event(raw) -> Optional[NormalizedEvent]:
    try:
        reading = _Reading.model_validate(raw.raw_payload)
    except ValidationError as exc:
        dropped("enrichment.ground_truth", f"malformed reading: {exc.errors()[0]['loc']}", logger)
        return None
    site = reading.asset_ids[0] if reading.asset_ids else f"{reading.iso3 or 'unknown'}:{reading.lat:.1f},{reading.lon:.1f}"
    tags = ["ground_truth", reading.event_type, f"admiralty:{reading.reliability_grade}"]
    tags += [f"asset:{a}" for a in reading.asset_ids]
    tags += [f"exposes:{t}" for t in reading.impacted_tickers + reading.impacted_commodities]
    return NormalizedEvent(
        event_id=raw.event_id,
        trace_id=raw.trace_id,
        type=EventType.ALT_DATA_READING,
        occurred_at=raw.occurred_at or datetime.now(timezone.utc),
        source=raw.source,
        source_reliability=baseline_reliability(raw.source),
        primary_entity=Entity(id=f"site:{site}", type=EntityType.INFRASTRUCTURE, name=site),
        latitude=reading.lat,
        longitude=reading.lon,
        country_code=None,
        headline=reading.headline,
        url=reading.url or None,
        tags=tags,
        anomaly_score=0.0,
    )
