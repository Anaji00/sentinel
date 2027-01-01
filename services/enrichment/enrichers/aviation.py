"""
services/enrichment/enrichers/aviation.py

ADS-B Aviation Enricher
Translates raw ADS-B telemetry state vectors into NormalizedEvent instances.
Features:
  - Batching via Redis pipelining & asyncio.gather parallel scoring.
  - Routine telemetry guard: Sub-threshold events write calm baselines (capped at score 0.15) instead of dropping.
  - Ontology proposals for operators and aircraft.
"""

import logging
import asyncio
from datetime import datetime, timezone
from typing import Optional

from shared.models import NormalizedEvent, EventType, Entity, EntityType, FlightData
from shared.utils.regions import classify_region
from shared.utils.sanctions import check_sanctions
from shared.utils.airlines import operator_designator, operator_ticker
from shared.utils.regions import routine_band_score
from shared.utils.source_scorecard import baseline_reliability
from shared.utils.territory_outlines import weighed_as
from shared.utils.aviation_findings import FINDING_SCORE, is_finding, parse_finding
from shared.utils.quiet_failures import dropped, swallowed

from services.enrichment.anomaly_scorer import breakdown_from_score, lift_score

FINDING_SEEN_PREFIX = "sentinel:aviation:finding:"


def _kinematic_score(kin, default: float = 0.10) -> float:
    """The kinematic detector's score, preserving a measured zero."""
    if not isinstance(kin, dict):
        return default
    value = kin.get("score")
    if not isinstance(value, (int, float)):
        return default
    return float(value)


logger = logging.getLogger("enrichment.aviation")

# How hard a sanctions match lifts an aircraft's measured behaviour.
#
# A lift, not a replacement: a sanctioned aircraft flying an ordinary cruise
# should not rank with one manoeuvring off its filed route, and the flat 0.80
# this replaced meant they always did.
SANCTIONED_LIFT_WEIGHT = 0.55



import math


def _as_float(v) -> Optional[float]:
    """OpenSky sends nulls and occasional strings; a bad field must not drop a fix."""
    if v is None:
        return None
    try:
        val = float(v)
    except (TypeError, ValueError):
        return None
    return val if math.isfinite(val) else None


_COUNTRY_ISO2 = {
    "UNITED STATES": "US",
    "UNITED STATES OF AMERICA": "US",
    "USA": "US",
    "UNITED KINGDOM": "GB",
    "GREAT BRITAIN": "GB",
    "CANADA": "CA",
    "GERMANY": "DE",
    "FRANCE": "FR",
    "ITALY": "IT",
    "SPAIN": "ES",
    "NETHERLANDS": "NL",
    "SWITZERLAND": "CH",
    "AUSTRIA": "AT",
    "BELGIUM": "BE",
    "SWEDEN": "SE",
    "NORWAY": "NO",
    "DENMARK": "DK",
    "FINLAND": "FI",
    "POLAND": "PL",
    "IRELAND": "IE",
    "PORTUGAL": "PT",
    "GREECE": "GR",
    "TURKEY": "TR",
    "TÜRKIYE": "TR",
    "RUSSIA": "RU",
    "RUSSIAN FEDERATION": "RU",
    "UKRAINE": "UA",
    "CHINA": "CN",
    "TAIWAN": "TW",
    "JAPAN": "JP",
    "SOUTH KOREA": "KR",
    "REPUBLIC OF KOREA": "KR",
    "KOREA": "KR",
    "NORTH KOREA": "KP",
    "INDIA": "IN",
    "PAKISTAN": "PK",
    "AUSTRALIA": "AU",
    "NEW ZEALAND": "NZ",
    "BRAZIL": "BR",
    "MEXICO": "MX",
    "ARGENTINA": "AR",
    "CHILE": "CL",
    "COLOMBIA": "CO",
    "ISRAEL": "IL",
    "IRAN": "IR",
    "ISLAMIC REPUBLIC OF IRAN": "IR",
    "IRAQ": "IQ",
    "SYRIA": "SY",
    "SAUDI ARABIA": "SA",
    "UNITED ARAB EMIRATES": "AE",
    "UAE": "AE",
    "QATAR": "QA",
    "KUWAIT": "KW",
    "BAHRAIN": "BH",
    "OMAN": "OM",
    "JORDAN": "JO",
    "EGYPT": "EG",
    "SOUTH AFRICA": "ZA",
    "SINGAPORE": "SG",
    "MALAYSIA": "MY",
    "INDONESIA": "ID",
    "THAILAND": "TH",
    "VIETNAM": "VN",
    "VIET NAM": "VN",
    "PHILIPPINES": "PH",
    "CZECHIA": "CZ",
    "CZECH REPUBLIC": "CZ",
    "HUNGARY": "HU",
    "ROMANIA": "RO",
    "BULGARIA": "BG",
    "CROATIA": "HR",
    "SERBIA": "RS",
    "BELARUS": "BY",
    "LUXEMBOURG": "LU",
    "ICELAND": "IS",
    "MALTA": "MT",
    "CYPRUS": "CY",
    "KAZAKHSTAN": "KZ",
    "MOROCCO": "MA",
    "ALGERIA": "DZ",
    "ETHIOPIA": "ET",
    "NIGERIA": "NG",
    "KENYA": "KE",
    "PANAMA": "PA",
    "BERMUDA": "BM",
    "CAYMAN ISLANDS": "KY",
    "HONG KONG": "HK",
}


def _country_to_iso2(country: str) -> Optional[str]:
    text = (country or "").strip()
    if not text:
        return None
    upper = text.upper()
    if len(upper) == 2 and upper.isascii() and upper.isalpha():
        return upper
    return _COUNTRY_ISO2.get(upper)



SQUAWK_LABELS = {
    "7500": "hijacking",
    "7600": "radio_failure",
    "7700": "general_emergency",
}

KNOTS_PER_METRE_PER_SECOND = 1.943844

class AviationEnricher:
    def __init__(self, scorer, redis_client, graph_writer, resolver=None):
        self.scorer = scorer
        self.redis = redis_client
        self.graph = graph_writer
        self.resolver = resolver

    async def enrich(self, raw) -> Optional[NormalizedEvent]:
        """Backward compatibility for single event enrich call."""
        res = await self.enrich_batch([raw])
        return res[0] if res else None

    async def enrich_batch(self, events: list) -> list:
        if not events:
            return []

        parsed = []
        findings = []
        for raw in events:
            p = raw.raw_payload or {}
            if is_finding(p):
                event = await self._finding_event(raw, p)
                if event is not None:
                    findings.append(event)
                continue
            icao24 = (p.get("icao24") or "").strip()
            if not icao24:
                continue

            lat = p.get("latitude")
            lon = p.get("longitude")
            on_ground = p.get("on_ground", False)

            if on_ground or lat is None or lon is None:
                continue

            callsign = (p.get("callsign") or "").strip() or None
            squawk = str(p.get("squawk") or "").strip()
            is_emerg = squawk in SQUAWK_LABELS or p.get("is_emergency", False)
            region = classify_region(lat, lon) if (lat and lon) else None
            country = p.get("origin_country") or ""      # the feed sends null for some aircraft, which failed the whole batch
            flags = check_sanctions(f"{callsign or ''} {country}", "")
            is_sanctioned = len(flags) > 0

            parsed.append((raw, p, icao24, lat, lon, callsign, squawk, is_emerg, region, country, flags, is_sanctioned))

        if not parsed:
            return findings

        # The kinematic scores for the whole batch, in one call.
        #
        # This built one _score_flight coroutine per aircraft, each of which
        # called score_kinematic_event -- a singular wrapper whose entire body
        # constructs a one-item batch and unwraps the result. Aviation is the
        # highest-volume domain in the platform at 240,984 flight_position
        # events in 48 hours, nearly three times maritime's 85,115, and it was
        # the one paying a Redis pipeline round trip and an executor dispatch
        # per event while maritime called the batch API directly.
        entities, lats, lons, speeds, headings, timestamps, extras = [], [], [], [], [], [], []
        for (raw, p, icao24, lat, lon, callsign, squawk, is_emerg, region, country, flags, is_sanctioned) in parsed:
            entities.append(icao24)
            lats.append(lat)
            lons.append(lon)
            # OpenSky's `velocity` is metres a second; the kinematic filter dead-reckons in knots, so it predicted about half the distance
            # an aircraft really covered.
            vel_ms = _as_float(p.get("velocity"))
            spd_fallback = _as_float(p.get("speed"))
            speeds.append(vel_ms * KNOTS_PER_METRE_PER_SECOND if vel_ms is not None else (spd_fallback or 0.0))
            trk = _as_float(p.get("true_track"))
            hdg_fallback = _as_float(p.get("heading"))
            headings.append(trk if trk is not None else (hdg_fallback or 0.0))
            timestamps.append((raw.occurred_at or datetime.now(timezone.utc)).timestamp())
            baro_alt = _as_float(p.get("baro_altitude"))
            geo_alt = _as_float(p.get("geo_altitude"))
            alt_val = baro_alt if baro_alt is not None else (geo_alt or 0.0)
            extras.append([alt_val / 45000.0])

        try:
            kinematic_results = await self.scorer.score_kinematic_event_batch(
                entities, lats, lons, speeds, headings, timestamps, extras,
                # Named, because an ICAO24 hex code cannot be told from an MMSI
                # by looking at it -- and the guess that used to be made here
                # sent every aircraft to the maritime detector.
                domain="aviation",
            )
        except Exception as e:
            # A failed batch must not lose the batch. Each aircraft falls back
            # to the floor the singular path used, and the reason is recorded
            # rather than swallowed.
            logger.error(f"Kinematic batch scoring failed for {len(entities)} aircraft: {e}", exc_info=True)
            kinematic_results = [{} for _ in entities]

        # Parallelize the per-aircraft work that genuinely is per-aircraft:
        # squawk floors, watchlist lookups and frequency tracking.
        scoring_tasks = []
        for (raw, p, icao24, lat, lon, callsign, squawk, is_emerg, region, country, flags, is_sanctioned), kin in zip(parsed, kinematic_results):
            scoring_tasks.append(self._score_flight(
                icao24=icao24, callsign=callsign, squawk=squawk, is_emerg=is_emerg,
                is_sanctioned=is_sanctioned,
                # Same shape as the tradfi and prediction paths: `or 0.10` fired on a
                # measured 0.0, which is the detector saying the track is
                # entirely ordinary.
                kinematic=_kinematic_score(kin),
            ))

        scoring_results = await asyncio.gather(*scoring_tasks, return_exceptions=True)

        results = []
        graph_tasks = []

        # kinematic_results joins the loop so the breakdown can carry what the
        # detector measured. The failure branch above builds one empty dict per
        # aircraft rather than a shorter list, so the three stay aligned.
        for (raw, p, icao24, lat, lon, callsign, squawk, is_emerg, region, country, flags, is_sanctioned), score_res, kin in zip(parsed, scoring_results, kinematic_results):
            speed = _as_float(p.get("velocity") or p.get("speed"))
            heading = _as_float(p.get("true_track") or p.get("heading"))
            if isinstance(score_res, Exception):
                logger.error(f"Scoring error for flight {icao24}: {score_res}")
                score, is_watched = 0.10, False
            else:
                score, is_watched = score_res

            # ROUTINE TELEMETRY GUARD:
            # Routine pings are held below the alerting band -- but *ordered*
            # within it, which `min(ROUTINE_CEILING, score * 0.3)` was not.
            #
            # That expression clamps to exactly the ceiling for any score at or
            # above 0.5, so 291 of 1,204 consecutive enriched events -- 205
            # aircraft over the Mediterranean and 86 vessels in the South China
            # Sea, Taiwan Strait, Black Sea and Turkish Straits -- carried the
            # identical 0.15. Within the watched geographies the system could
            # not rank one contact above another, and the region's own
            # sensitivity, which the platform measures, reached the number not
            # at all.
            #
            # Compressed into the band instead of clamped to its top, and scaled
            # by the region multiplier so a contact in a chokepoint outranks one
            # in open water without either leaving the routine band.
            if not is_emerg and not is_sanctioned and not is_watched:
                anomaly = routine_band_score(score, weighed_as(region, lat, lon))
            else:
                anomaly = min(1.0, score)

            event_type = EventType.FLIGHT_ANOMALY if (is_emerg or anomaly >= 0.60) else EventType.FLIGHT_POSITION

            tags = []
            if region:
                tags.append(region.lower().replace(" ", "_"))
            # The listed company flying this aircraft, from its callsign. The
            # bridge from an aircraft to a stock: 24,778 aircraft had edges only
            # to a region and a flag. See shared/utils/airlines.py.
            operator = operator_ticker(callsign)
            if operator:
                tags += [f"exposes:{operator}", f"operator:{operator_designator(callsign)}"]
            # No region exposure for aircraft. A tanker in Hormuz bears on
            # crude; an airliner overhead does not, and tagging it so let 109
            # single-flight "surges" a day reach the reasoning gate as crude and
            # grain signals. An aircraft reaches a stock through its operator.
            if is_emerg:
                tags += [f"squawk_{squawk}", "aviation_emergency", SQUAWK_LABELS.get(squawk, "emergency")]
            if is_sanctioned:
                tags += ["sanctioned_ofac"]
            if isinstance(p.get("orbit"), dict):
                tags += ["aircraft_orbit", f"role:{p.get('aircraft_role') or 'military'}"]

            cc = _country_to_iso2(country)
            headline = f"Aviation Alert: {callsign or icao24} | {SQUAWK_LABELS.get(squawk, 'Emergency Alert')}" if (is_emerg or is_sanctioned or anomaly >= 0.50) else f"Flight {callsign or icao24} position in {region or 'global airspace'}"

            # Typed aviation payload. Without this the flight_data column stays
            # NULL on every flight event, so /api/v1/events/aviation returns
            # nothing while tens of thousands of positions are ingested -- the
            # domain is invisible to the API and the map. FlightData was defined
            # in the schema but constructed nowhere in the codebase.
            flight_data = FlightData(
                icao24=icao24,
                callsign=callsign or None,
                origin_country=country or None,
                baro_altitude_m=_as_float(p.get("baro_altitude")),
                geo_altitude_m=_as_float(p.get("geo_altitude")),
                velocity_ms=speed,
                true_track=heading,
                vertical_rate=_as_float(p.get("vertical_rate")),
                on_ground=bool(p["on_ground"]) if p.get("on_ground") is not None else None,
                squawk=squawk or None,
            )

            event = NormalizedEvent(
                event_id=raw.event_id,
                trace_id=raw.trace_id,
                type=event_type,
                occurred_at=raw.occurred_at or datetime.now(timezone.utc),
                source=raw.source,
                source_reliability=baseline_reliability(raw.source),
                primary_entity=Entity(
                    id=icao24,
                    type=EntityType.AIRCRAFT,
                    name=callsign or f"FLIGHT_{icao24}",
                    country_code=cc,
                    flags=flags,
                ),
                latitude=lat,
                longitude=lon,
                region=region,
                headline=headline,
                tags=tags,
                anomaly_score=anomaly,
                # 2,152 flight events in the measured hour carried no breakdown.
                # The kinematic detector had produced coverage, significance and
                # a spatial residual for every one of them.
                anomaly_breakdown=breakdown_from_score(kin, "aviation"),
                flight_data=flight_data,
            )
            results.append(event)

            # The aviation enricher never touched the knowledge graph, which is
            # why it held a single Aircraft node against ~7,000 flight events per
            # ten minutes. Registration country and region are observed here, so
            # the aircraft arrives connected rather than as an orphan.
            if self.graph is not None:
                graph_tasks.append(self.graph.upsert_aircraft(icao24, {
                    "callsign": callsign,
                    "origin_country": country,
                    "region": region,
                    "operator_ticker": operator,
                }))

        if graph_tasks:
            await asyncio.gather(*graph_tasks, return_exceptions=True)

        return findings + results

    async def _finding_event(self, raw, payload: dict) -> Optional[NormalizedEvent]:
        """One aggregate finding as an event, once per subject per repeat window."""
        finding = parse_finding(payload)
        if finding is None:
            dropped("enrichment.aviation.finding", f"malformed {payload.get('anomaly_kind')}", logger)
            return None
        if self.redis is not None:
            try:
                first = await getattr(self.redis, "raw", self.redis).set(
                    f"{FINDING_SEEN_PREFIX}{finding.dedupe_key}", str(raw.event_id), nx=True, ex=finding.repeat_sec)
                if not first:
                    return None
            except Exception as exc:
                # Without the marker a repeat is stored twice, which is better than losing the finding.
                swallowed("enrichment.aviation.finding_dedupe", exc, logger)
        return NormalizedEvent(
            event_id=raw.event_id,
            trace_id=raw.trace_id,
            type=EventType.FLIGHT_ANOMALY,
            occurred_at=raw.occurred_at or datetime.now(timezone.utc),
            source=raw.source,
            source_reliability=baseline_reliability(raw.source),
            primary_entity=Entity(
                id=finding.entity_id,
                type=EntityType.AIRCRAFT if finding.is_aircraft else EntityType.INFRASTRUCTURE,
                name=finding.entity_name,
            ),
            related_entities=[Entity(id=t, type=EntityType.COMPANY, name=t) for t in finding.related_tickers],
            latitude=finding.latitude,
            longitude=finding.longitude,
            region=finding.region,
            headline=finding.headline,
            tags=finding.tags,
            anomaly_score=FINDING_SCORE,
        )

    async def _score_flight(self, icao24: str, callsign: Optional[str], squawk: str,
                            is_emerg: bool, is_sanctioned: bool, kinematic: float):
        """Combines a precomputed kinematic score with this aircraft's context.

        The kinematic score arrives already measured, from one batch call for
        the whole scan rather than a one-item batch per aircraft.

        It is always measured, including for aircraft that already qualify on
        their squawk or their operator. `elif is_sanctioned: raw_score = 0.80`
        replaced the measurement with a category, so all 85 flight_anomaly
        events in a 45-minute window shared one score: a sanctioned aircraft
        holding a normal cruise was ranked identically to one manoeuvring off
        its filed route. Being sanctioned is a reason to look, not a description
        of what the aircraft is doing.

        This is the same correction already made to crypto transfers, where a
        watched counterparty was overwriting the size signal instead of raising
        it, and 39,262 transfers shared one score for the same reason.
        """
        if is_emerg:
            # Squawk codes are standardised and their meanings genuinely differ,
            # so these are floors rather than assertions: 7500 is a hijack, 7700
            # a general emergency, 7600 a radio failure. Kinematics can still
            # lift one above its floor.
            floor = {"7500": 1.0, "7700": 0.85, "7600": 0.70}.get(squawk, 0.60)
            raw_score = lift_score(floor, SANCTIONED_LIFT_WEIGHT * kinematic)
        elif is_sanctioned:
            raw_score = lift_score(kinematic, SANCTIONED_LIFT_WEIGHT)
        else:
            raw_score = kinematic

        # Check watchlist in parallel
        watch_tasks = [self.scorer.check_watchlist(icao24, "aircraft")]
        if callsign:
            watch_tasks.append(self.scorer.check_watchlist(callsign, "aircraft"))
        
        watch_res = await asyncio.gather(*watch_tasks, return_exceptions=True)
        is_watched = any(r is True for r in watch_res if not isinstance(r, Exception))

        w_boost = 0.15 if is_watched else 0.0
        f_boost = await self.scorer.track_frequency(icao24, "aviation_position")
        # Headroom lift, not addition. `raw + w + f` puts every boosted event on
        # the ceiling and makes a 0.85 indistinguishable from a 0.99.
        final_score = lift_score(raw_score, w_boost)
        final_score = lift_score(final_score, f_boost, w_boost)

        return final_score, is_watched