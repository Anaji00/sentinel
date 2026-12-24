"""
services/collector-macro/economic_calendar.py

ECONOMIC CALENDAR COLLECTOR (§5.1)
==================================
Polls and ingests scheduled macroeconomic releases:
- CPI (Consumer Price Index YoY / MoM)
- Core CPI
- NFP (Non-Farm Payrolls)
- Unemployment Rate
- FOMC Rate Decisions / Dot Plot
- GDP Growth (Annualized QoQ)
- ISM Manufacturing PMI (profile only; no free source)
- PCE / Core PCE Inflation

Produces structurally distinct NormalizedEvent records with:
- type = EventType.MACRO_RELEASE
- actual, forecast, prior, surprise, and directional bias
"""

import json
import logging
import sys
import uuid
import aiohttp
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Tuple, Optional, Any

from shared.models import NormalizedEvent, EventType, EntityType, Entity, MacroReleaseData, AnomalyBreakdown, RawEvent
from shared.kafka import SentinelProducer, Topics

from shared.utils import macro_surprise
from shared.utils.collector_metrics import for_service as _collector_metrics
from shared.utils.quiet_failures import dropped, swallowed
from shared.utils.rates import FRED_CONTEXT_KEY

import importlib.util as _ilu
import time as _time
from pathlib import Path as _Path


def _load_sibling(name: str):
    """A sibling module, by path: `collector-macro` is not importable by name."""
    spec = _ilu.spec_from_file_location(
        f"collector_macro_{name}", str(_Path(__file__).parent / f"{name}.py")
    )
    module = _ilu.module_from_spec(spec)
    # Registered first: @dataclass resolves its module through sys.modules.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


fred = _load_sibling("fred_releases")
publishers = _load_sibling("publisher_releases")

logger = logging.getLogger("feed.macro_calendar")

# Standard macro indicators with their economic transmission bias rules
INDICATOR_PROFILES = {
    "CPI": {
        "unit": "%",
        "description": "US Consumer Price Index (YoY)",
        "higher_is": "INFLATIONARY_HAWKISH",
        "aliases": ["CPI", "CONSUMER PRICE INDEX"],
    },
    "CORE_CPI": {
        "unit": "%",
        "description": "US Core CPI Ex-Food & Energy (YoY)",
        "higher_is": "INFLATIONARY_HAWKISH",
        "aliases": ["CORE CPI", "CPI EX FOOD"],
    },
    "NFP": {
        "unit": "k",
        "description": "US Non-Farm Payrolls Employment Change",
        "higher_is": "EXPANSIONARY_HAWKISH",
        "aliases": ["NFP", "NON-FARM", "NONFARM", "PAYROLLS"],
    },
    "JOBLESS_CLAIMS": {
        "unit": "",
        "description": "US Initial Jobless Claims (weekly)",
        "higher_is": "CONTRACTIONARY_DOVISH",
        "aliases": ["JOBLESS CLAIMS", "INITIAL CLAIMS"],
    },
    "UNEMPLOYMENT": {
        "unit": "%",
        "description": "US Unemployment Rate",
        "higher_is": "CONTRACTIONARY_DOVISH",
        "aliases": ["UNEMPLOYMENT", "JOBLESS RATE"],
    },
    "FOMC_RATE_DECISION": {
        "unit": "%",
        "description": "Federal Reserve Target Fed Funds Rate Upper Bound",
        "higher_is": "HAWKISH_TIGHTENING",
        "aliases": ["FOMC", "FED FUNDS", "RATE DECISION", "INTEREST RATE"],
    },
    "GDP": {
        "unit": "%",
        "description": "US Real GDP Annualized Growth (QoQ)",
        "higher_is": "EXPANSIONARY",
        "aliases": ["GDP", "GROSS DOMESTIC PRODUCT"],
    },
    "ISM_MANUFACTURING_PMI": {
        "unit": "index",
        "description": "ISM Manufacturing Purchasing Managers Index",
        "higher_is": "EXPANSIONARY",
        "aliases": ["ISM", "PMI", "MANUFACTURING PMI"],
    },
    "PPI": {
        "unit": "%",
        "description": "US Producer Price Index, Final Demand (YoY)",
        "higher_is": "INFLATIONARY_HAWKISH",
        "aliases": ["PPI", "PRODUCER PRICE INDEX", "PRODUCER PRICES"],
    },
    "PCE": {
        "unit": "%",
        "description": "US PCE Price Index (YoY)",
        "higher_is": "INFLATIONARY_HAWKISH",
        "aliases": ["PCE PRICE INDEX", "PCE DEFLATOR"],
    },
    "CORE_PCE": {
        "unit": "%",
        "description": "US Core PCE Price Index (Fed's Preferred Gauge)",
        "higher_is": "INFLATIONARY_HAWKISH",
        "aliases": ["CORE PCE", "PCE CORE"],
    },
    # Market conditions, announced on a large weekly move.
    "HY_OAS": {"unit": "%", "description": "US High Yield Option-Adjusted Spread",
               "higher_is": "CREDIT_STRESS", "aliases": []},
    "IG_OAS": {"unit": "%", "description": "US Investment Grade Option-Adjusted Spread",
               "higher_is": "CREDIT_STRESS", "aliases": []},
    "CURVE_10Y2Y": {"unit": "%", "description": "10-Year minus 2-Year Treasury Spread",
                    "higher_is": "STEEPENING", "aliases": []},
    "CURVE_10Y3M": {"unit": "%", "description": "10-Year minus 3-Month Treasury Spread",
                    "higher_is": "STEEPENING", "aliases": []},
    "NFCI": {"unit": "", "description": "Chicago Fed National Financial Conditions Index",
             "higher_is": "TIGHTENING", "aliases": []},
}


class EconomicCalendarCollector:
    """
    Polls scheduled macroeconomic calendar events and publishes
    EventType.MACRO_RELEASE events with quantified surprise metrics.
    """

    def __init__(
        self,
        producer: Optional[SentinelProducer] = None,
        poll_interval_sec: int = 120,
        redis_client: Any = None,
        record: Any = None,
    ):
        self.producer = producer
        self.poll_interval_sec = poll_interval_sec
        self.redis = redis_client
        self._session: Optional[aiohttp.ClientSession] = None
        self.feeds = publishers.ReleaseFeeds(redis_client, record=record)
        self._polled_at: float = 0.0

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
        return self._session

    def compute_surprise(
        self, indicator: str, actual: float, forecast: Optional[float], previous: Optional[float], scale: Optional[float] = None
    ) -> Tuple[float, float, str, float]:
        """
        Calculates surprise magnitude, surprise percentage, impact bias, and anomaly score.

        `scale` is the indicator's own typical change (shared/utils/macro_surprise.py); without it nothing scores as significant.
        """
        import math
        expected = forecast if forecast is not None else previous
        if (
            actual is None
            or expected is None
            or not (math.isfinite(actual) and math.isfinite(expected))
        ):
            surprise = 0.0
            surprise_pct = 0.0
        else:
            surprise = round(actual - expected, 4)
            # A percentage of nothing is not a size; the surprise itself still is.
            surprise_pct = round((surprise / abs(expected)) * 100.0, 2) if abs(expected) >= 1e-6 else 0.0

        # Determine directional bias
        profile = INDICATOR_PROFILES.get(indicator, {})
        higher_bias = profile.get("higher_is", "EXPANSIONARY")
        if surprise > 0:
            bias = higher_bias
        elif surprise < 0:
            bias = f"INVERSE_{higher_bias}"
        else:
            bias = "IN_LINE_WITH_CONSENSUS"

        anomaly_score = macro_surprise.score(surprise, surprise_pct, scale)

        return surprise, surprise_pct, bias, anomaly_score

    def build_macro_release_event(
        self,
        indicator: str,
        actual: float,
        forecast: Optional[float] = None,
        previous: Optional[float] = None,
        country: str = "US",
        period: Optional[str] = None,
        source: str = "economic_calendar",
        occurred_at: Optional[datetime] = None,
        detail: str = "",
        scale: Optional[float] = None,
    ) -> NormalizedEvent:
        """Constructs a validated NormalizedEvent for a macroeconomic release."""
        surprise, surprise_pct, bias, anomaly_score = self.compute_surprise(
            indicator, actual, forecast, previous, scale
        )
        sigmas = macro_surprise.sigmas(surprise, scale)

        profile = INDICATOR_PROFILES.get(indicator, {})
        unit = profile.get("unit", "")
        desc = profile.get("description", f"{indicator} Release")
        period_str = f" ({period})" if period else ""

        macro_data = MacroReleaseData(
            indicator=indicator,
            country=country,
            period=period,
            actual=actual,
            forecast=forecast,
            previous=previous,
            surprise=surprise,
            surprise_pct=surprise_pct,
            unit=unit,
            impact_bias=bias,
            raw_source=source,
        )

        # Measured against the prior reading when no consensus was supplied,
        # and worded that way. Publishers give values, not forecasts, and a
        # change from last month called a "surprise" claims an expectation
        # nobody gave.
        has_consensus = forecast is not None
        extra = f" ({detail})" if detail else ""
        prior_text = f"{previous}{unit}" if previous is not None else "N/A"
        if has_consensus:
            headline = (
                f"📊 Macro Release: {indicator} Actual {actual}{unit} vs Forecast {forecast}{unit} "
                f"(Surprise: {surprise:+0.2f}{unit}, Bias: {bias})"
            )
            summary = (
                f"Official {desc} release for {country}{period_str}. Actual: {actual}{unit}, "
                f"Consensus: {forecast}{unit}, Prior: {prior_text}. "
                f"Surprise magnitude: {surprise_pct:+.1f}%. Directional bias: {bias}."
            )
        else:
            headline = (
                f"📊 Macro Release: {indicator} {actual}{unit} vs prior {prior_text} "
                f"(change {surprise:+0.2f}{unit}){extra}"
            )
            summary = (
                f"Official {desc} release for {country}{period_str}. Actual: {actual}{unit}, "
                f"Prior: {prior_text}{extra}. No consensus forecast is available from this "
                f"source, so the change is measured against the prior reading. Directional "
                f"reading of the change: {bias}."
            )

        if sigmas is not None:
            summary += f" That is {abs(sigmas):.1f} times this indicator's usual change."

        event = NormalizedEvent(
            event_id=f"macro_{indicator.lower()}_{uuid.uuid4().hex[:8]}",
            type=EventType.MACRO_RELEASE,
            occurred_at=occurred_at or datetime.now(timezone.utc),
            collected_at=datetime.now(timezone.utc),
            source=source,
            source_reliability=0.98,
            primary_entity=Entity(
                id=f"MACRO:{indicator.upper()}",
                name=f"{desc}{period_str}",
                type=EntityType.INSTRUMENT,
                flags=["macro_economic_release"],
            ),
            headline=headline,
            summary=summary,
            region="US",
            country_code=country,
            anomaly_score=anomaly_score,
            anomaly_breakdown=AnomalyBreakdown(
                composite_score=anomaly_score,
                volatility_z_score=round(min(3.5, abs(sigmas)), 2) if sigmas is not None else 0.0,
                is_significant=(anomaly_score >= 0.70),
                domain="financial",
            ),
            macro_data=macro_data,
            tags=["macro_release", f"indicator:{indicator.lower()}", f"bias:{bias.lower()}"]
                 + ([] if has_consensus else ["no_consensus"]),
        )
        return event

    async def poll_and_publish(self) -> List[NormalizedEvent]:
        """New releases and large moves in market conditions, published to Kafka."""
        return await self.poll_releases()

    async def _publish(self, event: NormalizedEvent) -> None:
        """Through enrichment, so the release is persisted as well as read.

        Sent straight to ENRICHED_EVENTS it reached the agents and nothing
        wrote it to the events table. Wrapped as a RawEvent whose payload
        carries the finished event, the tradfi enricher passes it through
        unchanged -- it does not re-score it -- and the enrichment service
        stores and publishes it like any other.
        """
        raw = RawEvent(
            source=event.source,
            occurred_at=event.occurred_at,
            raw_payload={"normalized_event": event.model_dump(mode="json")},
        )
        await self.producer.send(Topics.RAW_TRADFI, raw.model_dump(), key=event.primary_entity.id)

    async def _read(self, session, series, limit: int, now: datetime):
        """(observations newest first, when posted, source) from the series' publisher, else from FRED when a key is set."""
        if series.series_id in publishers.mp.PUBLISHED:
            reading = await self.feeds.read(session, series.series_id, limit, now)
            return None if reading is None else (reading.observations, reading.published, reading.source)
        if not fred.FRED_API_KEY:
            return None
        observations, last_updated = await fred.fetch_series(session, series)
        return observations, last_updated, "fred"

    async def poll_releases(self) -> List[NormalizedEvent]:
        """New releases, at most once per FRED_POLL_INTERVAL_SEC."""
        now_mono = _time.monotonic()
        if self._polled_at and now_mono - self._polled_at < fred.FRED_POLL_INTERVAL_SEC:
            return []
        self._polled_at = now_mono

        published: List[NormalizedEvent] = []
        session = await self._get_session()
        raw = getattr(self.redis, "raw", self.redis) if self.redis is not None else None
        now = datetime.now(timezone.utc)
        for series in fred.FRED_SERIES:
            try:
                read = await self._read(session, series, fred.OBSERVATION_LIMIT, now)
            except Exception as e:
                swallowed("collector_macro.release_fetch", e, logger, variant=series.series_id)
                continue
            if read is None:
                continue
            observations, last_updated, source = read
            release = fred.release_from_observations(series, observations)
            if release is None:
                dropped(
                    "collector_macro.release_insufficient_history",
                    "not enough observations to compute the release",
                    logger, variant=series.series_id,
                )
                _collector_metrics("collector-macro").rejected("release_insufficient_history")
                continue
            last_seen = None
            if raw is not None:
                try:
                    stored = await raw.hget(fred.FRED_STATE_KEY, series.series_id)
                    last_seen = stored.decode() if isinstance(stored, bytes) else stored
                except Exception as e:
                    # Without the record a restart would re-announce; skip
                    # this series until it can be read.
                    swallowed("collector_macro.release_state_read", e, logger)
                    continue
            if fred.is_behind(release, last_seen):
                continue
            new = fred.is_new_release(series, release, last_seen, last_updated, now)
            if not new:
                if raw is not None:
                    await raw.hset(fred.FRED_STATE_KEY, series.series_id, fred.state_marker(series, release))
                continue
            forecast = await _kalshi_forecast(raw, series.indicator, now)
            event = self.build_macro_release_event(
                indicator=series.indicator,
                actual=release["actual"],
                forecast=forecast,
                previous=release["previous"],
                period=release["period"],
                source=source,
                occurred_at=last_updated,
                detail=release.get("detail", ""),
                scale=fred.release_scale(series, observations),
            )
            if self.producer:
                await self._publish(event)
            if raw is not None:
                await raw.hset(fred.FRED_STATE_KEY, series.series_id, fred.state_marker(series, release))
            logger.info("📊 Emitted release from %s: %s", source, event.headline)
            published.append(event)
        published += await self._poll_fred_context(session, raw)
        return published

    async def _poll_fred_context(self, session, raw) -> List[NormalizedEvent]:
        """Spreads, curve and conditions: stored as context, announced on a big move."""
        readings: Dict[str, Dict[str, Any]] = {}
        announced: List[NormalizedEvent] = []
        for series in fred.FRED_CONTEXT_SERIES:
            try:
                read = await self._read(session, series, fred.OBSERVATION_LIMIT, datetime.now(timezone.utc))
            except Exception as e:
                swallowed("collector_macro.context_fetch", e, logger, variant=series.series_id)
                continue
            if read is None:
                continue
            observations, last_updated, source = read
            reading = fred.context_reading(series, observations)
            if reading is None:
                continue
            readings[series.indicator] = reading
            if not reading["notable"] or raw is None:
                continue
            marker = f"move:{reading['date']}"
            try:
                if await raw.hget(fred.FRED_STATE_KEY, series.series_id) in (marker, marker.encode()):
                    continue
            except Exception as e:
                swallowed("collector_macro.fred_context_state", e, logger)
                continue
            event = self.build_macro_release_event(
                indicator=series.indicator,
                actual=reading["value"],
                forecast=None,
                previous=reading["week_ago"],
                period=reading["date"],
                source=source,
                occurred_at=last_updated,
                detail="1-week change" + (", crossed zero" if reading["crossed_zero"] else ""),
                scale=series.move / fred.NOTABLE_SIGMAS,
            )
            if self.producer:
                await self._publish(event)
            try:
                await raw.hset(fred.FRED_STATE_KEY, series.series_id, marker)
            except Exception as e:
                swallowed("collector_macro.fred_context_state", e, logger)
            logger.info("📊 Emitted market move from %s: %s", source, event.headline)
            announced.append(event)
        if readings and raw is not None:
            try:
                await raw.set(
                    FRED_CONTEXT_KEY,
                    json.dumps({"line": fred.context_line(readings), "readings": readings,
                                "as_of": datetime.now(timezone.utc).isoformat()}),
                    ex=3 * 86400,
                )
            except Exception as e:
                swallowed("collector_macro.fred_context_store", e, logger)
        return announced

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()


from shared.utils.kalshi_consensus import KALSHI_CONSENSUS_KEY  # noqa: E402  (re-exported for main.py)


async def _kalshi_forecast(raw, indicator: str, now: datetime) -> Optional[float]:
    """The Kalshi-implied median for this release, if the snapshot is for it:
    its markets closed within the last three days (they close minutes before
    the release) or close within the hour."""
    if raw is None:
        return None
    try:
        stored = await raw.hget(KALSHI_CONSENSUS_KEY, indicator)
    except Exception as e:
        swallowed("collector_macro.kalshi_consensus_read", e, logger)
        return None
    if not stored:
        return None
    try:
        snap = json.loads(stored.decode() if isinstance(stored, bytes) else stored)
        close = datetime.fromisoformat(str(snap["close_time"]).replace("Z", "+00:00"))
    except (ValueError, KeyError, TypeError):
        return None
    if not (now - timedelta(days=3) <= close <= now + timedelta(hours=1)):
        return None
    return float(snap["median"])
