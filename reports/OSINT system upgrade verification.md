# SENTINEL OSINT System Upgrade Verification (Phases 2–6)

**Date:** 2026-12-05  
**Scope:** End-to-end verification of the SENTINEL OSINT overhaul covering Maritime/SAR Fusion (Phase 2), Behavioral Aviation & Corporate-Jet Tracking (Phase 3), Multi-Modal Geo Ground Truth & Infrastructure Registry (Phase 4), Entity Resolution, Civic/Legal Collectors & Ontology Expansion (Phase 5), and Admiralty Provenance, Bar-Less Entity Isolation, Point-in-Time Feature Store & Walk-Forward Ablation (Phase 6).

---

## 1. Summary of Architecture Changes

### Phase 2 — Maritime AIS Spoofing, STS Transfers, SAR Dark-Vessel Fusion, GFW v5 & IMF PortWatch
- **Kinematic AIS Spoofing & IMO-Keyed State (`shared/utils/maritime_osint.py`, `services/collector-ais/main.py`):**
  - Vessel state keyed on immutable **IMO number** (MMSI fallback only when IMO is absent).
  - Kinematic checks: impossible implied speed (`> 1.5x` vessel class max or `> 40 kts` for tankers/bulk carriers), impossible turn rates, overland coordinates, Kåsa GNSS circle-spoofing rings, and identity cloning (`> 50 km` within `5 min`).
  - Ship-to-Ship (STS) transfer detection (`< 500 m`, `< 3 kts`, `>= 2 hours` outside recognized anchorages) and AIS-off gaps (`>= 6 hours` silent inside AIS-covered waters followed by `|Δdraft| >= 0.5 m`).
- **Verified SAR-to-AIS Fusion (`services/collector-sar/sar_fusion.py`, `services/collector-sar/feeds.py`, `services/collector-sar/main.py`):**
  - Three-stage `baltic-dark-vessel-detection` cascade: time-interpolated `scipy.optimize.linear_sum_assignment` Hungarian matching (`300 m` azimuth-stretched gate), `100 m` repeat-pass fixed-structure suppression mask, and AIS reception-coverage gate (`>= 3` vessels/7d & `>= 50%` normal hourly traffic) with `>= 50 m` length filter and `high >= 0.60` / `possible 0.45–0.60` tiers.
  - Optional GFW v3/v5 distance-from-port filter, loitering events, and Sentinel-1/2 fixed offshore infrastructure mask (`GFW_API_TOKEN`).
- **Keyless IMF PortWatch Chokepoints (`shared/utils/chokepoints.py`, `shared/utils/oil_flow.py`):**
  - Tracks 7 strategic maritime straits with 30-day rolling Z-scores, queue-wait anomalies, and an adapter into `OilRoutes.tsx`.

### Phase 3 — Behavioral Aviation Engine, `plane-alert-db` & Corporate-Jet M&A Tracking
- **Categorized Aircraft Registry (`shared/utils/aviation_registry.py`):**
  - Weekly-synced `sdr-enthusiasts/plane-alert-db` CSV datasets (`military`, `government`, `civil_interest`, `pia_privacy`) with local disk cache and curated offline fallback.
  - FAA Aircraft Registration Master (`MASTER.txt`) parser with bank-trust/LLC override resolution (`normalize_name` + SEC/registry overrides) that refuses to guess tickers for unmapped generic trustees.
- **Behavioral Trajectory & Airspace Analytics (`shared/utils/aviation_behavior.py`, `shared/utils/airlines.py`, `services/collector-adsb/main.py`):**
  - **Orbit / ISR / Refueling Detector (`OrbitTracker`):** cumulative turn `>= 540°` inside `<= 25 km` bounding radius over `>= 20 min` for military/tanker/ISR categories, firing once per state transition (1-hour cooldown).
  - **Regional Military Airlift & Tanker Surge Z-Scores (`TheaterSurgeDetector`):** 5 theaters (Middle East, Eastern Europe, Taiwan Strait, South China Sea, Red Sea) against 30-day diurnal baselines emitting a single structured surge alert (`Z >= 2.0`) rather than per-aircraft chatter.
  - **Commercial Airspace Diversion (`AirspaceDiversionDetector` + `airlines.estimate_airspace_disruption_impact`):** detects `>= 60%` corridor emptying over `regions.geojson` conflict polygons and quantifies airline extra fuel burn and daily cost delta.
  - Zero routine commercial passenger fix flooding on `raw.aviation`.
- **Corporate-Jet M&A, Activist & HQ Convergence (`shared/utils/corpjet_osint.py`):**
  - Tracks arrival transitions (`< 1,500 ft`, `< 60 kts` within airport polygons) strictly for ticker-mapped corporate jets.
  - Excludes owner hubs and routine destinations (`>= 3` visits in prior 180 days); flags HQ-to-target convergence (`<= 30 km`, boosted by `>= 2` visits in 21d or financial-hub linkage) and multi-bidder airport clusters (`>= 2` unrelated acquirers at small regional airports within 72h).
  - Stamps every anomaly with Admiralty provenance (`C3`) + SHA-256 `EvidenceChain` and emits point-in-time `osint_corpjet_cluster_21d` feature rows.

### Phase 4 — Multi-Modal Ground Truth, Geo-Fenced Infrastructure Registry & Country Risk Index
- **Geo-Fenced Industrial Infrastructure Registry (`shared/data/infra_assets.json`, `shared/utils/infra_assets.py`):**
  - Versioned catalog of 32 global high-impact physical nodes (refineries, LNG export terminals, Tier-1 mines, TSMC/Samsung/Intel semiconductor fabs, major container ports, energy chokepoints) with fast grid-cell spatial hashing (`SpatialAssetIndex`).
- **Multi-Modal Ground-Truth Collectors (`shared/utils/geo_ground_truth.py`, `services/collector-geo/main.py`):**
  - **NASA FIRMS Thermal Anomaly Collector (`FirmsBaselineTracker`):** 90-day seasonal FRP + detection-count baseline per infrastructure site so normal refinery flaring is suppressed and only non-flare outages/strikes fire `B2` alerts.
  - **Structured Conflict & Hazard Normalizers:** `ACLED` (`B2`), `UCDP` (`A2`), and `USGS` earthquakes (`M >= 5.0` within proximity of mapped infrastructure, `B2`) unified into `GroundTruthEvent`.
  - **GDELT Velocity Separation (`GdeltVelocityDetector`):** domain-diversity deduplication requiring `>= 3` distinct outlet domains before firing; strictly `D4` (`is_ground_truth=False`), never trusting raw tone as ground truth.
- **Cross-Modal Tip-and-Cue & Country Intelligence Index (`shared/utils/country_risk.py`, `shared/utils/gpr.py`, `services/agents/analyst_agent.py`):**
  - Uncorroborated GDELT spikes strictly cap at `WATCH`/`ALERT`; promoting to `ELEVATED` requires independent physical/structured corroboration (`acled`, `ucdp`, `nasa_firms`, `usgs`, `portwatch`, `adsb_military_surge`, `kalshi`/`prediction_market`).
  - Six-pillar 0–100 `CountryRiskScore` persisted to Redis (`sentinel:country_risk:latest`) and surfaced in `gpr.multimodal_gpr_summary` and `AnalystAgent._context`.

### Phase 5 — Entity Resolution, Corporate Subsidiary Graph, Civic/Legal Collectors & Ontology Expansion
- **FollowTheMoney / `rigour`-Style Entity Resolution (`shared/utils/entity_resolution.py`, `shared/data/entity_overrides.json`, `services/collector-civic/corporate_osint.py`):**
  - Deterministic Unicode transliteration, legal suffix stripping, SEC 10-K Exhibit 21 subsidiary tables, GLEIF LEI parent-child links, and OpenSanctions/yente reconciliation.
- **Expanded Neo4j Ontology (`shared/models/ontology.py`, `shared/models/events.py`, `services/agents/knowledge_graph_engine.py`, migration `0126`):**
  - Expanded `ALLOWED_NODE_LABELS` across 6 structured domains (45 total canonical labels).
- **High-Alpha Civic/Legal/Regulatory Collectors (`shared/utils/courts.py`, `shared/utils/federal_register.py`, `shared/utils/lobbying.py`, `shared/utils/procurement.py`, `services/collector-civic/main.py`):**
  - CourtListener API v4 + citation verification, keyless Federal Register Public Inspection pre-publication polling, LDA lobbying spend-spike/new-issue shock detection, and revenue-normalized USASpending/SAM.gov awards (`>= 0.5%` revenue filter).

### Phase 6 — Admiralty Provenance, Bar-Less Entity Isolation, OSINT Feature Store & Walk-Forward Ablation
- **Admiralty Provenance & `pravda`-Style Evidence Chains (`shared/utils/osint_provenance.py`, `ProvenanceBadge.tsx`, `SourceFacts.tsx`, `ExplainabilityModal.tsx`):**
  - NATO STANAG 2511 reliability (`A`–`F`) & credibility (`1`–`6`) grading (`A1` official filings/registers/PACER/PortWatch, `B2` SAR+AIS/FIRMS/ACLED, `C3` ADS-B/corpjet, `D4` GDELT velocity), freshness metrics, conservative corroboration upgrades, and SHA-256 hash-chained `EvidenceChain` with tamper verification.
- **Hard Bar-Less Entity Boundary (`services/agents/consensus_engine.py`, `services/agents/prediction_scoring.py`):**
  - Non-tradable physical entities (`asset_class is None`: flight callsigns like `ETD8MY`, vessels like `SAMANYOLU`, towns, chokepoints) route exclusively to `situational_consensus` (`sentinel:consensus:situational`) and are rejected from price-graded `agent_predictions`.
  - Equity-level consensus signals project ONLY through verified exposure mappings carrying a real listed ticker (`asset_class is not None`), explicit `revenue_share`/`capacity_share`, and approved horizon (`5d`, `21d`, `60d`).
- **Point-in-Time Trial Feature Store & Walk-Forward Ablation (`shared/utils/stock_features.py`, `shared/utils/osint_features.py`, `shared/utils/signal_matrix.py`, `shared/utils/case_file.py`, `services/agents/{dossier_engine,case_file_job,analyst_agent}.py`, `scripts/audit_osint_alpha.py`):**
  - 7 OSINT features registered strictly in `TRIAL_REGISTRY` (zero mutation of live `REGISTRY` or live B1 model weights).
  - Only high-grade (`A1`–`B2`) verified OSINT packets enter `DossierEngine` (as `status="context"`, 0 tally votes) and `CaseFile` / `AnalystAgent` (`kind="osint"`).
  - Purged walk-forward Spearman RankIC + multi-horizon (`1d`/`5d`/`21d`/`60d`) excess-return event study + Benjamini-Hochberg FDR auditor in `scripts/audit_osint_alpha.py`.

---

## 2. Verification Results

| Check | Scope | Result |
|---|---|---|
| `python -m scripts.check_constructor_arity` | Entire repo | **PASS** (0 issues) |
| `python -m scripts.check_reachability` | 632 Python files | **PASS** (0 issues) |
| `python scripts/check_model_refs.py` | 12 payload models | **PASS** (0 issues) |
| `python -m pytest -q` (19 OSINT + domain + invariant suites) | Phases 2–6, airlines, bridges, GPR, conflicts, consensus, graph, SAR, oil flow, migrations | **PASS — 382 passed, 0 failed** |
| `npm run typecheck` (`tsc --noEmit`) | Frontend TypeScript | **PASS — 0 errors** |
| `vitest run --pool=forks` | Entire frontend test suite | **PASS — 114/114 files, 728/728 tests passed** |

### Pre-Promotion Ablation Gate (Live B1 Safety)
- **Live B1 weights untouched:** `live_b1_mutated = False`. All 7 OSINT features remain isolated in `TRIAL_REGISTRY` and `signal_matrix` context (`0` tally votes) until `python -m scripts.audit_osint_alpha` clears purged walk-forward RankIC (`>= 0.025`), `|t| >= 2.0`, and Benjamini-Hochberg FDR (`q < 0.10`) on live accumulated Postgres history.
- **Note on local host environment:** `tests/test_entity_golden.py::test_the_baseline_is_recorded_and_never_goes_down` requires spaCy model `en_core_web_sm`, which is present in Docker containers but not installed in host Windows Python.
