# SENTINEL Five-Layer Pipeline Audit

**Date:** 2026-12-05  
**Scope:** End-to-end read-only audit of **Collection**, **Enrichment**, **Correlation**, **Agentic**, and **Reasoning** layers, focusing on correctness bugs, silent drop/contract mismatches, dead/unwired paths, unbounded state, prompt-injection/citation gaps, and Phase 2–6 OSINT integration.

---

## Executive Summary

SENTINEL's core market, enrichment, consensus, and prompt-sanitization foundations are mature and heavily guarded by regression invariants. However, **cross-layer wiring** between the newly implemented Phase 2–6 OSINT modules and the live running pipeline has several **Critical** and **High** gaps where new modules either never start in `docker-compose.yml`, emit payload shapes that downstream enrichers silently drop, or write/read Redis keys with no live counterpart yet.

---

## 1. Collection Layer

**Verdict:** Collector implementations are well-structured and avoid routine commercial fix flooding, but `collector-geo` is not deployed in `docker-compose.yml`, `collector-adsb` has a macro-region loop bug that causes false airspace-emptying alerts, and several Phase 2–4 polling helpers are not yet invoked by a running service.

| Severity | Finding | Location | Recommended Fix |
|---|---|---|---|
| **Critical** | `collector-geo` (NASA FIRMS thermal anomalies, USGS `M >= 5.0` quakes, and the **only** live writer of `COUNTRY_RISK_KEY`) is absent from `docker-compose.yml`, so it never starts in production. | [docker-compose.yml](file:///c:/Users/najia/sentinel/docker-compose.yml#L554-L1145), [services/collector-geo/main.py](file:///c:/Users/najia/sentinel/services/collector-geo/main.py#L1-L163) | Add a `collector-geo` service entry in `docker-compose.yml` (with memory cap, Kafka/Redis deps, optional `FIRMS_MAP_KEY`). |
| **Critical** | `collector-adsb` evaluates **every** conflict polygon in `AIRSPACE_DIVERSION_DETECTOR.polygons` inside `poll_zone()` for **each** macro region. Polling `Asia Pacific` passes 0 European/Middle East flights into `Strait of Hormuz` / `Black Sea` / `Ukrainian Airspace`, falsely triggering `corridor_emptying` and corrupting the corridor baseline. | [services/collector-adsb/main.py](file:///c:/Users/najia/sentinel/services/collector-adsb/main.py#L415-L433) | Aggregate `classified_sweep` and `commercial_parsed` across all `MACRO_REGIONS` once per sweep in `collect()` before calling `THEATER_SURGE_DETECTOR` and `AIRSPACE_DIVERSION_DETECTOR`. |
| **High** | `THEATER_SURGE_DETECTOR.evaluate_sweep()` is similarly called per macro-region poll instead of once per full sweep, appending `0` to out-of-region theaters on every unrelated macro box and skewing their 30-day diurnal baselines downward. | [services/collector-adsb/main.py](file:///c:/Users/najia/sentinel/services/collector-adsb/main.py#L399-L413) | Move `evaluate_sweep()` out of `poll_zone()` into `collect()` after all `MACRO_REGIONS` finish. |
| **High** | Keyless IMF PortWatch poller (`poll_portwatch_chokepoints`) and `portwatch_oil_route_rows` in `shared/utils/chokepoints.py` / `oil_flow.py` have **no live caller** in any collector or scheduled job. | [shared/utils/chokepoints.py](file:///c:/Users/najia/sentinel/shared/utils/chokepoints.py) | Schedule `poll_portwatch_chokepoints()` in `collector-ais` or `collector-geo` on a 6-hour cadence and persist to Redis/Postgres. |
| **Medium** | Unbounded in-memory state in long-running `collector-adsb`: `ORBIT_TRACKER._tracks` never prunes stale `icao24` keys, and `CORPJET_TRACKER._owner_history` / `_airport_history` append forever without pruning entries older than `ROUTINE_LOOKBACK_DAYS` (180d). | [shared/utils/aviation_behavior.py](file:///c:/Users/najia/sentinel/shared/utils/aviation_behavior.py#L87-L115), [shared/utils/corpjet_osint.py](file:///c:/Users/najia/sentinel/shared/utils/corpjet_osint.py#L229-L234) | Prune stale `icao24` keys older than `ORBIT_WINDOW_SEC` and evict corporate-jet arrivals older than 180 days during sweeps. |
| **Low** | `collector-geo` `poll_firms_thermal` fetches the global `world/1` CSV in one request even when only 32 geo-fenced `infra_assets` sites are monitored, increasing bandwidth and parse time. | [services/collector-geo/main.py](file:///c:/Users/najia/sentinel/services/collector-geo/main.py#L87-L101) | Keep `world/1` (single API credit) or filter by bounding boxes if payload size exceeds budget; add explicit `aiohttp` retry/backoff on 429/5xx. |

**Strengths:** Emergency-squawk and state-transition gating in `collector-adsb` prevents routine commercial fix flooding; `mark_source_filtered` cleanly distinguishes quiet sweeps from dead collectors; IMO-keyed vessel tracking in `collector-ais` survives MMSI/name changes.

---

## 2. Enrichment Layer

**Verdict:** Core enrichers (`maritime.py`, `aviation.py`, `news.py`, `tradfi.py`, `crypto.py`, `prediction.py`) are well-batched and resilient, but **none** of the enrichers yet consume the new Phase 2–6 structured OSINT payloads — causing silent event drops on `raw.aviation` and loss of structured metadata on `raw.news` and `raw.maritime`.

| Severity | Finding | Location | Recommended Fix |
|---|---|---|---|
| **Critical** | `AviationEnricher.enrich_batch()` drops every `raw.aviation` event where `not icao24`, `lat is None`, `lon is None`, or `on_ground == True`. That **silently drops 100%** of Phase 3 `theater_military_surge` events, `airspace_diversion` events (no `icao24`/`lat`/`lon`), AND landed `corpjet_anomaly` events (`on_ground == True`). | [services/enrichment/enrichers/aviation.py](file:///c:/Users/najia/sentinel/services/enrichment/enrichers/aviation.py#L85-L97), [services/collector-adsb/main.py](file:///c:/Users/najia/sentinel/services/collector-adsb/main.py#L337-L433) | Add an explicit branch at the top of `AviationEnricher.enrich_batch()` for `anomaly_kind in ("theater_military_surge", "airspace_diversion", "orbit_loitering", "hq_to_target_convergence", "multi_bidder_cluster")` that builds a `NormalizedEvent` directly with Admiralty provenance and `exposes:` tags. |
| **High** | `collector-geo` publishes `GroundTruthEvent` (`nasa_firms`, `usgs`, `acled`) to `Topics.RAW_NEWS`, where `NewsEnricher` treats them as ordinary RSS headlines (running spaCy NER + keyword regex sentiment) and drops structured `impacted_tickers`, `asset_ids`, `reliability_grade` (`B2`), and `osint_exposures`. | [services/collector-geo/main.py](file:///c:/Users/najia/sentinel/services/collector-geo/main.py#L103-L112), [services/enrichment/enrichers/news.py](file:///c:/Users/najia/sentinel/services/enrichment/enrichers/news.py#L1-L130) | Detect `raw_payload.get("is_ground_truth") is True` in `NewsEnricher` (or add a dedicated `GeoEnricher` route) to preserve `impacted_tickers`, `exposes:` tags, `reliability_grade`, and `osint_exposures` verbatim. |
| **High** | `MaritimeEnricher` reads `shared/utils/maritime_behaviour.py` but ignores `raw_payload["maritime_osint"]` attached by Phase 2 `collector-ais` (spoof flags, Kåsa circle spoofing, identity cloning, IMO-keyed gap + draft delta). | [services/collector-ais/main.py](file:///c:/Users/najia/sentinel/services/collector-ais/main.py#L304), [services/enrichment/enrichers/maritime.py](file:///c:/Users/najia/sentinel/services/enrichment/enrichers/maritime.py#L34-L48) | Propagate `maritime_osint` anomaly flags and Admiralty `B2` provenance onto `NormalizedEvent.tags` and `VesselData` in `MaritimeEnricher`. |
| **Medium** | `osint_provenance.attach_osint_provenance` and `infra_assets.SpatialAssetIndex` are not called inside `services/enrichment/main.py` or any enricher, so `NormalizedEvent` records entering TimescaleDB/Kafka lack standardized `admiralty_provenance` metadata unless stamped upstream. | [services/enrichment/main.py](file:///c:/Users/najia/sentinel/services/enrichment/main.py#L1-L130) | Stamp Admiralty provenance on enriched OSINT events centrally in `services/enrichment/main.py` before publishing to `enriched.events`. |

**Strengths:** Batch kinematic scoring in `AviationEnricher` avoids per-event Redis round-trips; `MaritimeEnricher` properly masks ITU-R M.1371 sentinel values (`511`, `360.0`, `102.3`); `_attach_cross_domain_signals` uses canonical `resolve_event_domain` instead of collector prefixes.

---

## 3. Correlation Layer

**Verdict:** The correlation layer (`cascade.py`, `soft_correlator.py`, `hawkes_correlator.py`, `main.py`) has strong domain-boundary discipline and vector-retention hygiene, but Phase 4's Cross-Modal Tip-and-Cue gate (`evaluate_tip_and_cue`) and `GdeltVelocityDetector` are not yet enforced on live correlation paths.

| Severity | Finding | Location | Recommended Fix |
|---|---|---|---|
| **High** | Phase 4's `evaluate_tip_and_cue()` and `GdeltVelocityDetector` are not imported or called anywhere in `services/correlation/`. Live `GeopoliticalCascadeEngine` can therefore still elevate news/GDELT-heavy clusters without checking for independent physical/structured corroboration or >= 3 distinct domains. | [services/correlation/cascade.py](file:///c:/Users/najia/sentinel/services/correlation/cascade.py#L1-L140), [shared/utils/country_risk.py](file:///c:/Users/najia/sentinel/shared/utils/country_risk.py#L72-L127) | Gate `AlertTier.CRITICAL`/`ELEVATED` escalation for news-only geopolitical windows in `cascade.py` through `evaluate_tip_and_cue()`. |
| **Medium** | `soft_correlator.py` excludes `POSITION_TELEMETRY_TYPES` (good), but does not yet check `admiralty_provenance` (`D4`/`F6` uncorroborated velocity) when deciding whether a soft semantic match warrants an alert cluster. | [services/correlation/soft_correlator.py](file:///c:/Users/najia/sentinel/services/correlation/soft_correlator.py#L81-L101) | Require at least one `A1`–`B2` or `C3` event (or multi-domain corroboration) before emitting a high-tier soft correlation cluster. |
| **Low** | Duplicate `logger = logging.getLogger("correlation.soft")` initialization in `soft_correlator.py` (minor cleanup). | [services/correlation/soft_correlator.py](file:///c:/Users/najia/sentinel/services/correlation/soft_correlator.py#L29-L45) | Remove the duplicate line 45. |

**Strengths:** `cascade.py` uses canonical `resolve_event_domain` (preventing same-domain event types from faking cross-domain cascades) and separates company-news-meets-trading from true physical geopolitical cascades; `soft_correlator.py` enforces 90-day Qdrant vector retention aligned with TimescaleDB.

---

## 4. Agentic Layer

**Verdict:** Phase 6's hard bar-less entity isolation (`consensus_engine.py`, `prediction_scoring.py`) and strict `TRIAL_REGISTRY` protection of live B1 weights are solid, **but** the producer side of the Phase 6 OSINT loop (`OSINT_EVIDENCE_KEY`, `stock_features_daily` writers for the 7 OSINT trial features, and API Gateway exposure of `situational_consensus` and `COUNTRY_RISK_KEY`) is not yet wired end-to-end.

| Severity | Finding | Location | Recommended Fix |
|---|---|---|---|
| **Critical** | **Readers exist, no live writer yet:** `DossierEngine._osint_evidence()` and `CaseFileJob._osint_packets()` both read `OSINT_EVIDENCE_KEY` (`sentinel:osint:verified_evidence`), and `scripts/audit_osint_alpha.py` reads the 7 OSINT trial features from `stock_features_daily` — but **no running job or agent currently writes** `OSINT_EVIDENCE_KEY` or inserts `build_osint_feature_rows()` into `stock_features_daily`. | [services/agents/dossier_engine.py](file:///c:/Users/najia/sentinel/services/agents/dossier_engine.py#L379-L392), [services/agents/case_file_job.py](file:///c:/Users/najia/sentinel/services/agents/case_file_job.py#L178-L197), [shared/utils/osint_features.py](file:///c:/Users/najia/sentinel/shared/utils/osint_features.py#L140-L310) | Add a scheduled `OsintFeatureJob` in `services/agents/` (started by `supervisor.py`) that reads verified `A1`–`B2` events from Postgres `events`, writes `build_high_grade_osint_packets()` to `OSINT_EVIDENCE_KEY`, and upserts `build_osint_feature_rows()` into `stock_features_daily`. |
| **High** | `ConsensusEngine` now routes all `asset_class is None` entities to `report.situational_consensus` and persists `SITUATIONAL_CONSENSUS_KEY` (`sentinel:consensus:situational`), **but** `services/api_gateway/routes/agents.py:300-321` only reads `consensus_signals` (so `non_instrument_signals` is now always empty and `situational_consensus` is never returned to `GlobalMap` / `IntelConsole`). | [services/agents/consensus_engine.py](file:///c:/Users/najia/sentinel/services/agents/consensus_engine.py#L628-L685), [services/api_gateway/routes/agents.py](file:///c:/Users/najia/sentinel/services/api_gateway/routes/agents.py#L300-L321) | Expose `"situational_consensus": consensus.get("situational_consensus") or []` (and a `/api/v1/agents/country-risk` endpoint reading `COUNTRY_RISK_KEY`) in `api_gateway` while keeping `non_instrument_signals` intact for backwards compatibility. |
| **High** | No live agent currently populates `payload["osint_exposures"]` on `AgentBulletin`, so the verified exposure-matrix projection path in `ConsensusEngine.analyze()` is tested in unit tests but inactive in live swarm traffic. | [services/agents/consensus_engine.py](file:///c:/Users/najia/sentinel/services/agents/consensus_engine.py#L631-L651) | Attach `osint_exposures` from `infra_assets.SpatialAssetIndex` / `osint_bridges` when geopolitical, maritime, or aviation agents publish physical-entity bulletins. |
| **Medium** | `PredictionScoringMixin.record_prediction()` correctly blocks bar-less entities (`asset_class(ticker) is None`) on `prediction_kind == "price"`, but `ConsensusEngine._build_summary()` does not summarize `situational_consensus` count, so swarm summaries can say `"No corroborated swarm signals."` even when high-severity physical situational alerts are active. | [services/agents/consensus_engine.py](file:///c:/Users/najia/sentinel/services/agents/consensus_engine.py#L910-L945) | Append a brief situational count suffix (e.g., `| 2 situational OSINT alerts`) when `situational_consensus` is non-empty, keeping equity signals clearly separated. |

**Strengths:** Hard boundary in `consensus_engine.py` and `prediction_scoring.py` permanently eliminates bar-less entity contamination; all 7 OSINT features are strictly isolated in `TRIAL_REGISTRY` with zero mutation of live B1 weights; `signal_matrix.osint_signals` and `case_file.build` strictly enforce the Admiralty `A1`–`B2` gate.

---

## 5. Reasoning Layer

**Verdict:** Prompt-injection hygiene (`untrusted_text.py`), deterministic post-generation checks (`llm_output_checks.py`), and Ollama single-resident-model discipline (`ollama.py`) are strong. Remaining gaps are around wiring Phase 5 legal citation verification and surfacing Admiralty provenance + `COUNTRY_RISK_KEY` inside `ContextBuilder`.

| Severity | Finding | Location | Recommended Fix |
|---|---|---|---|
| **High** | Phase 5 implemented `AsyncCourtListener.verify_citations()` to validate legal citations generated by reasoning agents, **but nothing in `services/reasoning/` calls `verify_citations()`** on generated scenario narratives or legal rationales. | [shared/utils/courts.py](file:///c:/Users/najia/sentinel/shared/utils/courts.py#L225), [services/reasoning/scenario_generator.py](file:///c:/Users/najia/sentinel/services/reasoning/scenario_generator.py#L1-L140) | Add an optional post-check hook in `scenario_generator.py` (when legal/civic tags are present and `COURTLISTENER_API_TOKEN` is set) that calls `verify_citations()` and flags unverified citations in `llm_output_checks`. |
| **Medium** | `ContextBuilder.build()` fetches `consensus_report` (`sentinel:consensus:latest`), but does not pass `situational_consensus`, `COUNTRY_RISK_KEY`, or Admiralty provenance grades (`A1`–`D4`) into the compressed event table — so the scenario generator cannot distinguish `A1` primary filings/PortWatch from `D4` uncorroborated GDELT velocity. | [services/reasoning/context_builder.py](file:///c:/Users/najia/sentinel/services/reasoning/context_builder.py#L112-L160) | Include `[Admiralty: {code}]` tags on each row of `_compress_event_sequence()` and include elevated `COUNTRY_RISK_KEY` hotspots alongside `consensus_analysis`. |
| **Medium** | `llm_output_checks.py` checks (`confidence_mismatch`, `round_triple`, `calls_itself_artifact`, `output_problems`) are **observational only** ("COUNT and describe; never reject or gate"), and `scenario_generator.py` does not verify `case_file.cited_ids_exist()` on scenario rationales referencing case facts. | [shared/utils/llm_output_checks.py](file:///c:/Users/najia/sentinel/shared/utils/llm_output_checks.py#L1-L99) | Keep non-blocking counting for calibrated metrics, but reject or re-request outputs where `output_problems()` detects out-of-range probabilities (`> 1.0` or `NaN`). |
| **Low** | `untrusted_text.py` strips invisible Unicode format chars (`Cf`), role markers, and common override phrases, which is solid; however, `cluster.tags` and `entity_graph` edge labels passed in `ContextBuilder.build()` are not run through `sanitize_untrusted()` (only `cluster.description` is sanitized at line 139). | [services/reasoning/context_builder.py](file:///c:/Users/najia/sentinel/services/reasoning/context_builder.py#L139-L145) | Sanitize untrusted entity names and free-form tags with `sanitize_untrusted()` before rendering into the scenario prompt. |

**Strengths:** `untrusted_text.py` strips hidden Unicode (`Cf`) before regex matching and logs mixed-alphabet homoglyphs; `GeneratedSignal` enforces strict JSON grammar at Ollama decode time while keeping DB reads permissive; `ollama.py` enforces a single-family `OLLAMA_ALLOWED_MODELS` allowlist and wall-clock `INFERENCE_CHAIN_DEADLINE_SEC` budget to prevent OOM evictions.

---

## Priority Remediation Order

1. **Fix `collector-adsb` + `AviationEnricher` contract** (move `THEATER_SURGE_DETECTOR` & `AIRSPACE_DIVERSION_DETECTOR` out of `poll_zone()` into `collect()`, and add an explicit Phase 3 anomaly branch in `AviationEnricher.enrich_batch()` so `theater_military_surge`, `airspace_diversion`, and landed `corpjet_anomaly` events are never silently dropped).
2. **Add `collector-geo` to `docker-compose.yml`** and add a `GroundTruthEvent` pass-through in `NewsEnricher` (or dedicated `GeoEnricher`) so NASA FIRMS / USGS / ACLED events keep their `B2` reliability grade, `impacted_tickers`, and `osint_exposures`.
3. **Add `OsintFeatureJob` in `services/agents/`** to populate `OSINT_EVIDENCE_KEY` and `stock_features_daily` (the 7 OSINT trial features) on a schedule so `DossierEngine`, `CaseFileJob`, and `scripts/audit_osint_alpha.py` receive live data.
4. **Expose `situational_consensus` and `COUNTRY_RISK_KEY` in `services/api_gateway/routes/agents.py`** and enforce `evaluate_tip_and_cue()` in `services/correlation/cascade.py`.
5. **Surface Admiralty grades in `ContextBuilder`** and wire `verify_citations()` for legal/civic scenarios in `services/reasoning/scenario_generator.py`.
