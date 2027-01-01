# Sentinel Intelligence Platform

**Sentinel** is a multi-domain real-time event correlation, quantitative research, civic transparency, and threat intelligence platform. It ingests, normalizes, and correlates streaming telemetry across US equities & options, SEC filings & institutional ownership, macroeconomic releases & alternative data, crypto perpetuals & on-chain flows, prediction markets, maritime AIS & Sentinel-1 SAR radar, aviation ADS-B, OSINT news/social feeds, and public surveillance records. Deterministic quantitative models and record-only LLM agents (free hosted models only; a local Ollama model is optional and off) analyze the stream, while an isolated nightly cross-sectional stock model drives a **paper-only** auto-trader.

> **New here?** [GUIDE.md](GUIDE.md) explains in plain English how to run Sentinel, what each page is for, and how stock calls are made.
> **Model trials:** [MODEL_TRIALS.md](MODEL_TRIALS.md) records every change tested against the stock model, the pre-registered bar it had to clear, and the result.
> **Data sources:** [DATA_PIPELINE.md](DATA_PIPELINE.md) documents where every stock, options, and macro input comes from, how the model reads it, and the latest accuracy checks.

**Where things stand (2 January 2027).** Nothing here has yet been shown to beat the market reliably.

- **Stock model.** The paper book (`B1`) has a simple-return backtest estimate near 0.40 net Sharpe across eight calendars, with no alpha shown beyond known factors. The model passes its first bar (net Sharpe 0.5) and not the strict one (deflated Sharpe 0.95).
- **Agents.** No LLM agent has passed its standing bar, and every agent is record-only (`AGENT_PROVEN` is empty). The registered December read was done once, on 31 December: the macro agent and the stock agent's baseline, evidence and sympathy series show no difference from the market over 20 sessions. The bar (t 2.5) could only have seen a large edge. The quant agent is read alone, about February.
- **Rules and patterns.** 28 correlation rules are on trial and judged when they have enough evidence, not on a date (`shared/utils/trial_register.py`). A rule a model wrote is checked before it runs and judged once, on its first 40 alert days (`RULES_JUDGED_ONCE`). One that passes can halve a stock's paper position for five sessions. The 30 patterns report what happened and record the size of what followed; none has a proven record.
- **Models.** Since 1 January no local chat model runs (`LOCAL_LLM=0`). Groq and Gemini answer, a full or failing model hands over to the next, and OpenRouter's free models serve only four jobs that read published SEC filings: the customer job uses nothing else, for the other three they are a reserve. If all refuse, that work waits; trading does not. FinBERT and the sentence model still run locally.
- **Outside data.** All alternative-data feeds and public-data features are context or forward recording only. The filing Reader failed its first test (T1(b), 3 December).
- **Trader.** Paper only. Since 31 December a halt is also kept in a file, cancels the trader's own opening orders and leaves exits alone. Neither side grows while borrow rates are over seven days old, and every item of an 8-K can veto a name.
- **Ships.** AISStream stopped on 23 December and closed on 31 December. Open Waters (`OPEN_WATERS_AIS=1`) replaces it for six small areas. It hears nobody in three of them: the Taiwan Strait, since AISHub's receivers left the feed on 1 January, and Bab el-Mandeb and Suez. The pages name waters that are not heard. A public tracker lists ships for the Gulf, Hormuz, Bab el-Mandeb and Suez, and satellites cover three areas off Taiwan. No free live feed covers the inside of Hormuz, Bab el-Mandeb or Suez.
- **January batch.** One set of changes to what raises an alert, a message or a scenario, behind 23 switches that are 0 in the code and act only once set in `.env`: see [What raises an alert](DATA_PIPELINE.md#what-raises-an-alert-january-batch-2027). After it, such changes go in once a month, so that trials can finish.

Counts from before and after 24 December do not compare for news, alert tiers, scenario labels or the stock page lean: see "Series that restart" in [DATA_PIPELINE.md](DATA_PIPELINE.md). Treat every figure below as a measurement with its limits stated beside it, and see [How changes are tested](#-how-changes-are-tested).

> **Plain-English system guide (PDF):** [reports/Sentinel - How It Works.pdf](reports/Sentinel%20-%20How%20It%20Works.pdf) — regenerate with `python -m scripts.build_system_pdf`.

---

## 🧠 Intelligence Layer Update (6–8 December 2026)

All additions below are pure, deterministic functions (no model calls, no new data sources, no effect on sizing, caps, kill-switch or the paper trader). They read data Sentinel already collects.

| Capability | Where | What it does |
|---|---|---|
| **Situation Room + Executive Digest** | `GET /api/v1/intel/situation-room`, `user_intel.synthesize_intelligence_digest` | One brief combining active crisis playbooks, macro regime, swarm consensus and disagreements, debunked false alarms (e.g. solar storms faking GPS jamming), historical analogs, and a sensor-health confidence discount |
| **Stock intelligence card** | `GET /api/v1/intel/stock-signals/{ticker}` | Conviction + veto gates, 1st→3rd order causal brief, early-warning radar, smart-money cohort divergence (insiders vs 13F vs options vs short sellers), 4 composite patterns, asymmetric expected-move band, governance/litigation velocity, data health |
| **Portfolio radar** | `GET /api/v1/intel/portfolio-radar?tickers=` | Hidden shared crisis exposure, veto-exposed weight, natural hedges, and buckets (asymmetric longs / fragile avoids / battlegrounds) |
| **Shock simulator** | `GET /api/v1/intel/shock-simulator?shock=&severity=` | 3-hop contagion for Hormuz, Taiwan Strait, Red Sea, Panama Canal, Black Sea, European LNG, NVDA |
| **Cross-market mispricing** | `stock_signals.compute_cross_market_mispricing_radar` | Flags stocks lagging a sharp prediction-market odds move, or options under-pricing an event |
| **Prediction-market settlement loop** | `collector-prediction.sync_settled_outcomes` | Settled Kalshi/Polymarket outcomes now resolve `MarketCalibrationTracker` forecasts, so the Brier skill score can finally fill |
| **ScenarioGenerator prompt** | `services/reasoning/scenario_generator.py` | Now receives the stock-domain conviction, vetoes and causal chain; budget is shared so short sections no longer starve rich ones |
| **RuleSynthesizerAgent** | `services/agents/rule_agent.py` | Rule quality score (≥35 required), structural near-duplicate block, lifecycle evaluator, routes macro assessments and active playbooks, exact 40-rule ceiling |

**Legacy audit (Rounds 18–20).** Fixed ~60 older defects across collectors, enrichment, correlation, reasoning and the agent swarm — among them Polymarket YES/NO legs colliding, Kalshi cent/dollar confusion, AIS "Null Island" positions, empty airspace disabling the diversion detector, partitioned scorecards overwriting agent weights, one agent counted as a two-agent consensus, double-recorded predictions, look-ahead bias in the weekly researcher, OSINT dropped from case files, and fact-check missing `CL=F` and 500% claims.

**Verification.** 15 end-to-end crisis replays (`python -m scripts.replay_crisis`) — including Hormuz, Suez, SVB, Black Sea grain, European LNG, an FDA CRL leak and a solar-storm false alarm — each checked from raw sensors through to the scenario prompt, plus chaos suites Rounds 3–23 and the three static checks.

---

## 🗞️ Public Data Expansion (35 Free Feeds), 6-Layer Bridge & Editorial Broadsheet UI (19–21 December 2026)

Expanded Sentinel's free public-record coverage across **35 new datasets** (migrations `0138_public_data_expansion`, `0139_public_data_wave4_to_6`, and `0140_public_data_wave7` — 22 new normalized tables + 19 `alt_series` feeds, all applied live), bridged them across all 6 pipeline layers, added 6 auto-graded convergence patterns (`shared/patterns/pub_*.py`), hardened every live feed across two code-review passes, and redesigned the frontend into an uncluttered investigative broadsheet:

- **Waves 1–3 (15 feeds, migration `0138_public_data_expansion`):** House Clerk STOCK Act PTRs (with multi-cell stdlib PDF line-item ticker/side/amount extraction & `KNOWN_MEMBER_COMMITTEES` conflict tagging), OpenFEC corporate PACs, DOJ FARA foreign agents, CFPB consumer complaints (bucketed by `(day, ticker, product)` with 90-day velocity z-score), EIA v2 hourly RTO power demand & natgas storage, SEC `DEF 14A` XBRL CEO pay ratios (preserving Summary Compensation Table `PeoTotalCompAmt` over CAP) & `8-K 5.07` Say-on-Pay (via `sec_slot()` with rotating CIK cursors), NHTSA & openFDA enforcement recalls, Hugging Face / PyPI / GitHub AI & cloud developer adoption, DOL H-1B LCA & state WARN layoffs, FCC ID & USPTO PatentsView grants, Socrata municipal police contracts & MuckRock FOIA releases, EPA ECHO & DOL OSHA violations, ProPublica/IRS Form 990 foundations, USGS river freight gauges (official USGS OGC GeoJSON API with legacy NWIS fallback) & USDA crop progress, and DeFiLlama deduplicated stablecoins & protocol fees.
- **Waves 4–6 (14 feeds, migration `0139_public_data_wave4_to_6`):** US Treasury Fiscal Data DTS (TGA cash, withheld payroll taxes, debt interest) & NY Fed ON RRP/SRF/Primary Dealers (combined into a live **US Dollar Liquidity Plumbing** metric), FDIC BankFind Call Report stress & bank failures, SEC accounting red flags (`NT 10-K/Q`, `8-K 4.01` auditor quit, `8-K 4.02` restatements, `8-K 3.01` delisting via `sec_slot()`), CISA KEV zero-days & HHS OCR HIPAA breaches (with strict public-ticker word-boundary matching and upsert ticker self-healing), NRC daily US nuclear reactor fleet output, ClinicalTrials.gov v2 Phase 2/3 catalysts, Zillow (ZHVI/ZORI) & Redfin housing/rents, FAA corporate jet registry & keyless `api.adsb.lol` (Airplanes.live fallback) military/VIP ADS-B, NOAA Space Weather (Kp) + NHC active hurricanes + TeleGeography submarine cables (`submarinecablemap.com/api/v3`), Statuspage live cloud/AI outages, USAspending CHIPS/IRA/DOE federal grants & direct loans (split Grants `Award Amount` and Loans `Loan Value` queries), CMS Open Payments & Medicare Part D drug spend, and Trade.gov BIS/OFAC sanctions + Congress.gov bills + NLRB union drives.
- **Wave 7 (6 feeds, migration `0140_public_data_wave7`):** TSA daily airport checkpoint passenger volumes & YoY %, STB weekly Class I freight rail performance, ERCOT real-time wholesale power LMP (`$/MWh` latest + intraday `peak_usd_mwh`), DOJ Press & Antitrust Releases RSS, bounded SEC capital-structure events (`Form D`, `S-1`, `424B3/4/5`, `SC 13E-3`, `SC TO-T` via `sec_slot()`, `max_events=25`), and Steam concurrent players (verified listed publishers only) + Apple App Store Top-Free brand charts.
- **6-Layer Pipeline Bridge & 6 Auto-Graded Patterns:**
  - *Layer 1–2 (`public_event_bridge.py`, `public_graph_proposals.py`, `collector-civic` shared `SentinelProducer`)*: Deterministic `uuid5` threshold-gated `RawEvent` passthrough envelopes on `Topics.RAW_TRADFI` (`source="altdata"` via `TradFiEnricher.PASSTHROUGH_SOURCES` with Redis dedupe, persisting directly into `events` with zero unrouted drops) and governed Neo4j `Topics.ONTOLOGY_PROPOSALS → GraphSupervisor` `LINK_ENTITY` triples (`HOLDS_STAKE_IN`, `LOBBIED`, `AFFILIATED_WITH`, `CONTRACTED_BY`, `AWARDED_TO`, `OPERATED_BY`, `FLAGGED_BY`, `SANCTIONED_BY`).
  - *Layer 3 (`shared/patterns/pub_*.py`)*: 6 auto-discovered, empirically graded convergence patterns (`pub_accounting_distress`, `pub_policy_insider_trifecta`, `pub_bank_fragility_pulse`, `pub_grid_nuclear_squeeze`, `pub_cyber_cloud_shock`, `pub_barge_grain_chokepoint`, raising total discovered patterns to **30**).
  - *Layer 4–6 (`osint_evidence.py`, `osint_features.py`, `osint_provenance.py`, `osint_evidence_job.py`, `intel_hub.py`)*: 7 PIT public trial features (`PUBLIC_TRIAL_FEATURE_NAMES`) + live `osint_corpjet_cluster_21d` + Admiralty `A1` provenance packets into Redis `OSINT_EVIDENCE_KEY` (`CaseFileJob`/`DossierEngine`/`ScenarioGenerator`) + parallelized red-flag wiring into `early_warning["precursor_signals"]`.
- **API Gateway (`/api/v1/public-data/*`, `services/api_gateway/routes/public_data.py`):** Parallelized (`UNION ALL` + `asyncio.gather`) `/overview` (~70 ms live across **6,743 records/points** in 30 active tables/feeds), `/ticker/{ticker}`, `/civic`, `/macro`, and `/risk-radar`.
- **Editorial Broadsheet Frontend & Desktop Launcher:** Asymmetric broadsheet `/login` front door, live-data masthead + 3-track *"Pick Your Rabbit Hole"* strip + signal magnitude bars on `/`, unified `.editorial-rule` `PageHeader`, compact single-bar studio filter on `/scan`, proportional Vanguard/BlackRock visual ownership split bar + 10-tab `Public Accountability Filings` explorer on `/money#public-records`, directional `TickerHero` + `The Paper Trail` red-flag/capital-events & public-record pack on `/stock/[ticker]`, 4-beat rundown on `/morning`, expanded physical/liquidity/nuclear/real-economy/cloud cards in `/intel` (`Energy & Freight`), and optional Windows desktop launcher `Sentinel.exe` (`tools/launcher/`).
- **Dual-Agent Coding Harness:** Added `AGENTS.md`, `.agents/rules/*.md`, `.agents/hooks/*.py`, and `.agents/hooks.json` sharing pure validation and test-mapping logic with `.claude/hooks/` (verified by `tests/test_antigravity_hooks.py` + `tests/test_claude_hooks.py`).

---

## ⚡ System Architecture

```text
                                  [ 14 DOMAIN COLLECTORS ]
  TradFi & Options | SEC Filings & 13F | Macro & Alt Data | Crypto & On-Chain | Prediction Markets
  Maritime AIS & SAR | Aviation ADS-B | Geo Hazards | News & Conflict | Social OSINT | Radar | Civic
                                              │
                                              ▼
                                 [ APACHE KAFKA (32 TOPICS) ]
            (events.raw.* → enriched.events → sentinel.correlations → agents.* / scenarios.*)
                                              │
                                              ▼
                                 [ ENRICHMENT ENGINE (scalable) ]
    ┌─────────────────────────────────────────┴─────────────────────────────────────────┐
    │ - Dynamic RRCF / multi-dim anomaly scoring   - OCC option contract & block parser │
    │ - PostGIS spatial & chokepoint indexing      - OFAC SDN sanctions screening       │
    │ - Dark-vessel gap sweep & entity resolution  - Reference data → Graph proposals   │
    └─────────────────────────────────────────┬─────────────────────────────────────────┘
                                              │
                                              ▼
                               [ STORAGE & KNOWLEDGE LAYER ]
    ┌─────────────────────────────────────────┼─────────────────────────────────────────┐
    │ TimescaleDB + PostGIS + pgvector        │ Neo4j 5.13 Knowledge Graph              │
    │ (migrations to 0172, 126+ tables)      │ (45 labels, 48 predicates, 1 writer)    │
    │ Redis 7.2 (Pub/Sub, quotes, heartbeats) │ Qdrant (sentinel_events_v2, 768-dim)    │
    └─────────────────────────────────────────┬─────────────────────────────────────────┘
                                              │
                                              ▼
                        [ CORRELATION, DISCOVERY & THEME WATCH ]
    ┌─────────────────────────────────────────┴─────────────────────────────────────────┐
    │ - Dynamic JSON rules + episode capping       - Geopolitical cascade detector      │
    │ - Soft semantic correlator (Qdrant 768-dim)  - Cross-domain & 11-sector Hawkes    │
    │ - Pearson / Granger / Engle-Granger / peers  - FinBERT & news-embedding models    │
    │ - ThemeWatch (15m basket moves & rotations)  - Out-of-sample edge survival tests  │
    │ - Linked context & ship-noise filter         - Pattern runner (30) & follow-ups   │
    └─────────────────────────────────────────┬─────────────────────────────────────────┘
                                              │
                                              ▼
                    [ REVITALIZED AGENT SUITE, FACTOR MODEL & PAPER TRADER ]
    ┌─────────────────────────────────────────┼─────────────────────────────────────────┐
    │ agents-fast & agents-heavy (record-only)│ reasoning (ScenarioGenerator,           │
    │ - Free hosted LLMs; local model is off  │   Research Packs, Claims v2 & Verdicts) │
    │ - GateLog → inference_gate_log          │                                         │
    │ - GraphSupervisor (sole Neo4j writer)   │ factor-model (8 GiB, nightly 11-yr      │
    │ - SignalEngine, Divergence, RippleJob   │   cross-sectional ranker + ~35 jobs)    │
    │                                         │   └─► auto-trader (isolated, leader-    │
    │                                         │       leased, Alpaca PAPER ONLY)        │
    └─────────────────────────────────────────┬─────────────────────────────────────────┘
                                              │
                                              ▼
                 [ FASTAPI GATEWAY (58 routers / 250+ endpoints) ] ──► [ NEXT.JS 16 UI (21 pages) ]
                      (HMAC cookie / RBAC / BFF proxy / WS)            (six menu links, Workbench)
                                              │
                                              ▼
                           [ NGINX TLS INGRESS (127.0.0.1:80 / 443) ]
             (Sole published host ports; /api/v1/, /api/v1/events/ws, /grafana/, /)
                         │                                       │
                         ▼                                       ▼
          [ LOCAL OBSERVABILITY ]                 [ OPTIONAL REMOTE ACCESS ($0) ]
      Prometheus + Grafana (/grafana/)         Tailscale Serve (:443 private tailnet)
      Kafka UI + DLQ + Telemetry Worker        Tailscale Funnel (:10000 /api/v1 & /health)
                                                 └─► Vercel Hobby Frontend
```

---

## 🛠️ Microservices & Subsystem Architecture

Sentinel runs **40 Docker Compose services** across 6 profiles (`default`, `collectors`, `agents`, `local-llm`, `obs`, `test`), backed by **23 directories** under `services/`:

### 1. Ingestion Collectors (`services/collector-*`, 14 services in profile `collectors`)

*(Note: the `cyber` domain is retired — `RETIRED_DOMAINS = {"cyber"}` in `shared/models/events.py` with no active collector.)*

- **`collector-tradfi`** (`services/collector-tradfi/`): Multi-session US equity quotes, dark-pool/block prints, Form 4 insider polling, corporate actions, and live Alpaca IEX minute bars + tick trades/quotes (`tradfi_bars`, `tick_trades`, `tick_quotes`). Also runs split/dividend-adjusted historical backfill and bar-hole repair, live MessagePack option ticks (up to 200 contracts → `option_ticks`), EOD option IV history (`option_iv_history`), Cboe delayed option chains (`option_chain_daily`), Alpaca EOD indicative surfaces (`option_surface_indicative`), FINRA daily short volume (`finra_short_volume`), IBKR guest-FTP borrow rates (`borrow_rates`), SEC FTDs/N-PORT/13F/ETF holdings, Finnhub earnings estimates & surprises, Alpaca/Benzinga company news (`stock_news`), and commodity futures + DRAM/NAND/GDDR/GPU spot rates + Geopolitical Risk (GPR) index (`commodity_prices`, `macro_indices`).
- **`collector-filings`** (`services/collector-filings/`): Live SEC EDGAR 8-K firehose (`edgar_firehose.py`) with publish-once deduplication (`shared/utils/publish_once.py`), 13F XML InfoTable institutional holdings & consensus, Schedule 13D/13G beneficial ownership, Form 144 notices, append-only filing-dated SEC XBRL `fundamental_facts` (restatements preserved, common-stock-first `issuer_ticker`), FINRA consolidated short interest since 2020 (`short_interest`), FDA approvals, USAspending federal contract obligations, and deep point-in-time historical archives (`signal_event_archive`, `insider_transactions`, `company_profile`). All bulk EDGAR loops share one fair-access rate limiter (`shared/utils/sec_rate.py`).
- **`collector-macro`** (`services/collector-macro/`):
  - *Live quotes & rates:* 25 macro instruments (`CL=F`, `BZ=F`, `NG=F`, `GC=F`, `SI=F`, `ZC=F`, `ZW=F`, `NQ=F`, `ES=F`, `VXX`, `TIP`, `TLT`, `HYG`, `LQD`, and all 11 GICS sector SPDR ETFs) plus NY Fed SOFR, US Treasury constant-maturity nominal/real yields (`US2Y`, `US10Y`, `US30Y`, `TIPS_YIELD`), EIA weekly petroleum stocks, Kalshi-implied macro consensus, Federal Register regulatory actions, and measurement-only CFTC COT, TreasuryDirect auctions, and Nasdaq Reg SHO lists.
  - *Publisher-direct economic calendar (Dec 4):* Scheduled macro releases pulled directly from primary publishers (`shared/utils/macro_publishers.py`, `publisher_releases.py`) — **BLS** (CPI, core CPI, NFP, unemployment), **BEA NIPA files** (PCE, core PCE, real GDP), **NY Fed + FOMC RSS** (fed funds target), and **US Treasury** (`T10Y2Y`, `T10Y3M`), keeping ALFRED/FRED only for remaining series.
  - *Alternative Data suite (Dec 1–4, context-only):* **IMF PortWatch** (28 chokepoints, 15 US ports → `portwatch_daily`), **US Census Advance Monthly Retail Sales** (`census_retail_releases`), **NY Fed GSCPI** (`gscpi_vintages`), **Wikimedia daily pageviews** for 800 traded companies (`alt_wiki.py` → `wiki_pageviews_daily`), keyless **npm downloads / Indeed job postings / BTS border crossings / US Drought Monitor** (`alt_series.py` → `alt_series`), publisher-vs-FRED verification (`alt_publishers.py` → `macro_publisher_values`), and opt-in keyed feeds (`alt_keyed.py`: US Census port imports via `CENSUS_API_KEY`, NASA FIRMS NOAA-20 oil-terminal heat detections via `NASA_FIRMS_MAP_KEY`). Notable readings emit once as `EventType.ALT_DATA_READING` (`CONTEXT_ONLY_TYPES` — displayed and added to case files, never fed to correlation rules, the factor model, or the trader).
- **`collector-crypto`** (`services/collector-crypto/`): Coinbase spot & candles, Binance & OKX perpetual funding/liquidations/open interest, multi-chain RPC whale transfers (Ethereum, Arbitrum, Base), and cross-exchange basis/price divergence.
- **`collector-prediction`** (`services/collector-prediction/`): Real-time Polymarket CLOB WebSocket odds/liquidity and Kalshi REST v2 economic series (Fed, CPI, PCE, payrolls, GDP, recession, WTI, index levels). The followed Polymarket markets survive a restart. `SWEEP_SKIPS_MATCHES=1` leaves sports matches out.
- **`collector-radar`** (`services/collector-radar/`): Intraday equity universe anomaly scanner comparing Alpaca snapshots against VWAP volume curves and rolling z-scores (`Topics.RAW_RADAR`).
- **`collector-ais`** (`services/collector-ais/`): Live vessel positions (`Topics.RAW_MARITIME`) from Open Waters AIS in six small areas with `OPEN_WATERS_AIS=1`. The older AISStream reader is the default of the switch, but that service closed on 31 December 2026. A starvation watchdog and a last-heard time per area keep a dead feed from reading as ships going dark. Vessel state is keyed on IMO number, with kinematic spoofing, shared-identity, ship-to-ship and AIS-gap checks (`shared/utils/maritime_osint.py`).
- **`collector-sar`** (`services/collector-sar/`): Daily Copernicus Sentinel-1 SAR radar sweeps via openEO over AIS-blind maritime chokepoints (Hormuz, Bab-el-Mandeb, Suez, Gulf of Guinea), matched to AIS positions in time with fixed-structure and reception-coverage filters (`sar_fusion.py`), plus optional Global Fishing Watch / VIIRS feeds.
- **`collector-ships`** (`services/collector-ships/`): Finds and measures single ships in free Sentinel-2 photos and Sentinel-1 radar passes over Hormuz, Fujairah, Kharg, Bab el-Mandeb and ten more areas, three of them off Taiwan, keeps a ship register with sourced marks (sanctioned, attacked, identity conflict, went quiet, Gulf regular), and joins hulls to reported positions by elimination. Reads names from a public tracker and, four to five days late, from Global Fishing Watch. It warns when the tracker shrinks or hears nobody inside a strait, and ignores a tracker report that only repeats an old one. Publishes nothing to Kafka; the count of hulls against reporting ships (`ship_passes.gap`) is a record only.
- **`collector-adsb`** (`services/collector-adsb/`): OpenSky Network ADS-B aircraft state vectors for emergency squawks and five watch zones (`Topics.RAW_AVIATION`), with orbit/loiter behaviour detection and corporate-jet tracking.
- **`collector-geo`** (`services/collector-geo/`, 5 Dec): Keyless USGS M5+ earthquakes matched to mapped industrial sites and chokepoints, NASA FIRMS heat detections inside those sites (needs `NASA_FIRMS_MAP_KEY`; it first needs 7 days of baseline), optional ACLED conflict events (`ACLED_API_KEY` + `ACLED_EMAIL`), and a rolling country and chokepoint risk index in Redis.
- **`collector-news`** (`services/collector-news/`): Conditional-HTTP RSS wire ingestion (BBC, France24, NPR, AP, NYT) plus `conflict.py` (GDELT conflict-zone article volume/tone & NGA maritime navigation warnings served at `/api/v1/conflict-zones`).
- **`collector-social`** (`services/collector-social/`): Public OSINT feeds (curated Telegram channels, Reddit, X/Twitter RSS bridge) plus daily record-only ApeWisdom/Adanos retail attention (`retail_attention_daily`).
- **`collector-civic`** (`services/collector-civic/`): Weekly public-surveillance and accountability collector writing directly to Postgres (see [Civic: Watching the Watchers](#-civic-watching-the-watchers)). Since 5 December it also runs company passes (`corporate_osint.py`): federal court dockets, federal contracts and lobbying spikes daily, Federal Register pre-publication hourly, and an entity-graph pass weekly.

### 2. Enrichment & Threat Intelligence (`services/enrichment`)
Stateless, horizontally scalable consumer of all `events.raw.*` topics (`Events` → `Topics.ENRICHED_EVENTS` + live Redis Pub/Sub `sentinel:events:live` + `Topics.DLQ` on failure):
- **Domain enrichers (`enrichers/`):** `maritime.py` (AIS normalization, ship-to-ship/spoof/inland flags), `aviation.py` (kinematics), `tradfi.py` (OCC option contract parsing, blocks, candles, filings, earnings surprises, macro releases), `crypto.py`, `news.py` (spaCy NER, sentiment, corroboration), and `prediction.py`.
- **Scoring & spatial context:** Streaming RRCF / multi-dimensional `DynamicAnomalyScorer`, PostGIS SRID 4326 spatial & chokepoint geo-fencing, OFAC SDN sanctions screening (`ofac_sync.py`), 15-minute `VesselGapDetector` dark-vessel sweeps, and daily Finnhub reference-data & supply-chain graph promotion (`ref_data.py` → `Topics.ONTOLOGY_PROPOSALS`).
- **Batch persistence:** Writes normalized batches to TimescaleDB (`events`, `vessel_positions`, `tradfi_bars`).

### 3. Correlation, Statistical Discovery & Theme Watch (`services/correlation`)
Consumes `Topics.ENRICHED_EVENTS` (skipping `POSITION_TELEMETRY_TYPES` and `CONTEXT_ONLY_TYPES`) and persists findings to TimescaleDB `correlations` + `Topics.CORRELATIONS`:
- **Dynamic JSON Rule Engine (`main.py`, `event_store.py`):** Evaluates hot-reloaded correlation rules (`sentinel:correlation:rule_updates`), enforces episode frequency caps, and emits uncovered co-occurrences to `Topics.RULE_CANDIDATES`.
- **Semantic & Cascade Engines:** `soft_correlator.py` (768-dim SentenceTransformer embeddings in Qdrant `sentinel_events_v2` with conformal similarity calibration) and `cascade.py` (`GeopoliticalCascadeEngine` multi-domain flashpoint detector).
- **Statistical Discovery & Hawkes:** `statistical_discovery.py` (rolling Pearson, Spearman, bidirectional Granger causality, Engle-Granger cointegration with Benjamini-Hochberg FDR), `hawkes_correlator.py` & `sector_hawkes.py` (cross-domain and 11-sector GICS volatility contagion), `peer_graph.py` (`PEER_OF` return-correlation edges), and `edge_survival.py` (out-of-sample survival retests).
- **News Models:** `stock_news_scorer.py` (FinBERT tone on `stock_news`) and `news_model_job.py` (weekly out-of-sample news-embedding ridge model → `news_embed_daily` / `news_embed_oos`).
- **Theme Watch (`theme_watch.py`, Dec 4–5):** Move-first basket/theme anomaly and rotation detector (`THEME_MOVE`, `THEME_ROTATION`, `GROUP_MOVE`, `STOCK_CATALYST`) running every 15 minutes during US trading hours (`09:45–20:30 ET`) over daily + intraday bars and recent news, with optional hosted-LLM write-ups capped at `THEME_LLM_DAILY_CAP=24/day` and historical odds from stored bars. Alerts can add matching prediction-market prices, listed earnings dates and the next rate decision, dated alternative-data background lines, citations of news-first ripple alerts, and a follow-up of the subject against the S&P 500 after 1 and 5 sessions.
- **What an alert says (5 Dec):** Rule and cascade alerts quote their most telling events and tally the rest (`shared/utils/alert_cited.py`). Correlation alerts at `ALERT` tier or higher also carry linked context measured when raised (the stocks' moves, their baskets, who is moving with them, headlines, what followed earlier; `shared/utils/alert_context.py`); peer and divergence alerts are made elsewhere and do not get it. Leisure craft going quiet, vessel contacts longer than 72 hours and position jumps over 1,000 nm are stored but set off and support no correlation (`shared/utils/ship_noise.py`).
- **Patterns & follow-ups (`services/pattern-runner`, profile `agents`, no model calls):** Every 15 minutes it runs the **30 patterns** in `shared/patterns/` (24 original patterns covering joined cases, broken market habits, news/filing behaviour, alternative-data episodes, quiet/unexplained activity, and detector health, plus 6 `pub_*` public-data convergence patterns added 21 Dec), stores findings at `WATCH`, and sends one digest per session. Every stock alert at `ALERT` tier or higher (theme alerts have their own follow-up) is looked at again after 1 and 5 sessions (`pattern_followups`): did the stock move more than it usually does, with other liquid stocks on the same days beside it. Size only, never direction.

### 4. Storage & Knowledge Layer (`shared/db`, `shared/kafka`, `shared/models`, `shared/utils`)
- **Apache Kafka (`cp-kafka:7.5.0` + `cp-zookeeper:7.5.0`):** 32 topic constants (`shared/kafka/__init__.py`) carrying canonical `NormalizedEvent` schemas (`shared/models/events.py`: 45 `EventType`s, 12 `EntityType`s, 5 `AlertTier`s).
- **TimescaleDB / PostgreSQL 15 (`Dockerfile.timescale`):** Extensions `timescaledb`, `postgis`, `pgvector` (768-dim HNSW on `scenarios.embedding`), `pg_trgm`, `uuid-ossp`. **164 versioned migrations** (`0001_initial_schema` → `0172_alert_check` in `shared/db/migrate.py`, locked in `tests/migration_history.json`) creating **126+ tables** on top of base `init.sql`, including `tradfi_bars` continuous aggregates (`5m`, `15m`, `30m`, `1h`, `4h`, `1d`, `1w`, `1mth`, plus rolling 20-period Z-score view).
- **Neo4j 5.13 + APOC (`shared/models/ontology.py`):** 45 `ALLOWED_NODE_LABELS`, 48 `VALID_PREDICATES` (including 6 `STATISTICAL_PREDICATES` with 30-day exponential decay), 6 explicit `PROHIBITED_DATA_CATEGORIES` (anti-surveillance boundary), and **one single write choke point** (`GraphSupervisor` consuming `Topics.ONTOLOGY_PROPOSALS`).
- **Qdrant (`shared/utils/vector_index.py`):** Active collection `sentinel_events_v2` (768-dim int8-quantized embeddings) for semantic clustering and `/api/v1/search`.
- **Redis 7.2 (`maxmemory 640mb`, `volatile-lru`, AOF):** 3 Pub/Sub channels (`sentinel:events:live`, `sentinel:correlation:rule_updates`, `sentinel:config:updates`) plus structured keys/hashes/lists/sorted-sets for heartbeats, live quotes, factor scores, producer grades, auto-trader leader lease, scorecards, and response caches.

### 5. Revitalized Agent Suite & Reasoning Engine (`services/agents` & `services/reasoning`)
Between 27 November and 4 December 2026, the agent suite was retooled around **"models read and check, rules call"** (`reports/Agent retool plan - 27 Nov.md`):

- **Record-Only Standing by Default (`shared/utils/agent_standing.py`):** Every producer is record-only until it clears its pre-registered standing bar (`>=20` entry sessions for `<=24h` calls or `max(20, 2 * horizon // 24)` for multi-day horizons, beta-adjusted excess net of 20 bps round-trip, `t >= 2.5`, positive in both halves, plus Newey-West `t_overlap >= 2.5` for multi-session horizons) and is manually added to `AGENT_PROVEN` in `.env`. With `AGENT_PROVEN` empty, `ConsensusEngine` emits an intentionally empty combined view and `QuantTradingEngine` caps win probability `<= 0.5` and Kelly `<= 2%`.
- **Hosted-First LLM Routing & Gate Ledger (`shared/utils/hosted_llm.py`, `ollama.py`, `services/agents/gate_log.py`):** Free hosted tiers (Groq, then Gemini, then OpenRouter) sit behind per-model client-side request/token buckets (`LLM_QUOTAS`). With `LOCAL_LLM=0` no call reaches a local model, and a call no hosted model can take fails at once; with `LOCAL_LLM=1` the last step is a local Ollama model (`qwen2.5:3b`). OpenRouter is pinned last, only its named `:free` models are called, and only from four jobs whose whole prompt is a published SEC filing (`OPENROUTER_SITES`); its step names carry the vendor as well as the model (`openrouter/nvidia/nemotron-3.5-lightning:free`), and every OpenRouter request sends `reasoning: {"enabled": false}` because its models reason by default out of the same `max_tokens` the answer needs -- a short-answer caller paid for the thinking and read back nothing (measured: 129 output tokens to say "OK", against 2 with thinking off). Every admission and refusal is recorded in `inference_gate_log` (migration `0106`). Input sanitization (`shared/utils/untrusted_text.py`) strips invisible characters and logs mixed-alphabet obfuscation.
- **Two-Tier Runtime Split (`services/agents/main.py` via `AGENT_TIER_FILTER=fast|heavy`):**
  - *Fast tier (`agents-fast`):* `stock_correlation_agent` (record-only second opinion on deterministic baselines with peer-context provenance tagging via `shared/utils/context_tag.py` → `sentinel:agents:context_tags`), `radar_agent` (deterministic), `rule_synthesizer` (proposes rules under WATCH probation; conditions that cannot work are refused, a flooding rule is stopped within the hour, and each rule is judged once), `edge_validator`, and `FactorWatchdog` (halts paper orders if `factor-model` heartbeat goes stale). `knowledge_graph_engine` runs here on a hosted Groq model (switched on 13 December), briefs only, at most `KG_DAILY_CALL_CAP` calls a day. With `BRIEFS_BEST_FIRST=1` it briefs the most important stories, spread over the hour, on Gemini first.
  - *Heavy tier (`agents-heavy`):* `analyst_shadow` (hosted control reduced on 4 Dec to **1 sample** via `ANALYST_SHADOW_SAMPLES=1` with an unpooled series split at `sentinel:series:analyst_shadow:one_sample_since`), `quant_trading_engine` (deterministic rules desk; LLM thesis disabled), `macro_intelligence_engine` (market view; LLM disabled), `consensus_engine` (proven producers only), `supervisor` (`GraphSupervisor`), `SignalEngine` (proven reaction-study live signals), `DivergenceWatch` (peer divergence alerts), and **`RippleJob`** (`ripple_job.py`, Dec 4–5: news-first surging-entity & reached-stock alerts stored in `sentinel:ripple:alerts`, descriptive only, capped at 5 hosted LLM calls/day). `adversarial_wargamer` (Checker) and `analyst_agent` (B1 Risk Reviewer) remain **off** pending Reader T1(b2) and Checker T2.
- **OSINT evidence (`osint_evidence_job.py`, in `factor-model`):** Every six hours, stored court dockets, federal contracts, pre-publication rules, and Waves 1–7 public-record datasets become Admiralty-graded (`A1`–`C3`) evidence packets in Redis (`OSINT_EVIDENCE_KEY` for `CaseFileJob`, `DossierEngine`, and `ScenarioGenerator`) plus point-in-time `osint_*` trial features (`PUBLIC_TRIAL_FEATURE_NAMES`) in `stock_features_daily` that nothing live trades on. No model calls.
- **Reader → Checker → B1 Reviewer Pipeline (Offline / Gated):**
  - **Reader** (`filing_extractor` + `llm_news`): Extracts typed filing/headline facts with mandatory verbatim quotes. Failed T1(b) on 3 Dec; **T1(b2)** is registered (`reports/Reader second registration - 4 Dec.md`).
  - **Checker** (`shared/utils/checker.py`, `planted_errors.py`): Deterministic free verification first (CIK, verbatim quote, numbers, history); optional LLM refutation kept only if T2 proves `>=10 pp` lift at `<=5%` false rejections. Blocked on 400 Reader facts.
  - **B1 Risk Reviewer** (`reports/Book-name warnings pre-registration - 4 Dec.md`): Revised to a **zero-LLM nightly rule join** of checked Reader facts against scored/held book names (warnings only, no trade/size changes). Blocked on T1(b2) and T2.
- **Reasoning Engine (`services/reasoning/`):** `ScenarioGenerator` builds multi-hypothesis scenarios from `INTELLIGENCE`-tier+ correlations (excluding rules graded uninformative). With `SCENARIO_FROM_BREAKING=1` a confirmed breaking story about a large listed company can start one too, and with `SCENARIO_TITLE_LAST=1` the title is written last and states the likeliest explanation. `scenario_research.py` and `shared/utils/scenario_claims.py` attach deterministic research packs (`scenarios.research`), compile testable **`version = 2` claims** (`scenario_claims`, measured from first close after write time), run shadow pack comparisons (`scenario_pack_shadow`), and settle two-sided hypothesis verdicts into **`scenario_verdicts`** (migration `0125`, record-only). Also includes `scenario_tracker.py`, `calibration_harness.py`, `market_calibration.py`, `signal_attribution.py`, and `strategy_backtester.py`.

### 6. API Gateway & Radar Dashboard (`services/api_gateway` & `frontend`)
- **FastAPI Gateway (`services/api_gateway/routes/main.py`):** **58 mounted routers** (**250+ route handlers** including WebSocket `/api/v1/events/ws/live-feed` plus `/health` and `/metrics`) with HMAC-SHA256 `sentinel_session` cookie & API-key auth, hierarchical RBAC (`ADMIN > ANALYST > VIEWER`), Pro feature gating, route latency middleware, and cache warmup (`warmup.py`). Covers auth/OIDC/billing, events/scenarios/alerts, **alt-data** (`/api/v1/alt-data/*`), **public-data** (`/api/v1/public-data/*`), intel hub (`/api/v1/intel/*`), chokepoints/conflict-zones, **civic** (21 endpoints), signals/predictions/portfolio, market/commodities/calendar/quotes, stocks/screener/filings/ownership, Neo4j graph, radar, agents, attribution/backtest/explain/feedback/cases/reports/search, flags, methodology, sovereignty, audit, DLQ, and system health.
- **Next.js 16 Dashboard (`frontend/` — React 19, Tailwind CSS v4, SWR, Zustand, Leaflet, PWA):**
  - **21 dashboard pages** behind six menu links, redesigned on 26 December 2026 in the style of a sea chart (day and night). Solid marks are measured, dashed ones are estimates, hatched ones were not read, and a page says "not read" when its data did not load. Redirects in `frontend/next.config.ts` keep earlier URLs working.
    - **Today:** `/` (what changed and what it touches), `/morning` (what is coming, a headline check, public money near you).
    - **Places:** `/places` and `/places/[key]` (Hormuz, Bab el-Mandeb, Suez, the Black Sea, Taiwan and Cuba, each with one verdict on whether ships can use the water), `/intel` (world map, news feed, situation, what-if, cases, reports), `/osint` (open-source reports).
    - **Markets:** `/markets` (prices, economy, crypto, large trades, unusual volume), `/calls` (stock signals, proven signals, the record of past calls), `/scan` (breadth, sectors, screener), `/filings` (8-Ks, insiders, fund holdings), and `/stock/[ticker]`.
    - **Power:** `/money` (who owns the companies, congress trades, public records), `/connections` (the graph of links).
    - **Your town:** `/watch` (public surveillance, the rules that cover it, a privacy plan).
    - **Our record:** `/performance` (the model portfolio and, apart from it, the practice account), `/methodology`.
    - **Workbench:** `/workbench` lists every tool, including `/agents` and, for administrators, `/operations` and `/audit`. Also `/account`, the sign-in pages, and `/preview`, which is closed unless `PUBLIC_PREVIEW_PAGES=1`.
  - **Server-side BFF & Security:** `frontend/src/app/api/auth/*` mints `sentinel_session` cookies (`HttpOnly`, `Secure`, `SameSite=Strict`, failing closed without `SESSION_SECRET`); `api/proxy/[...path]` forwards only `/api/v1/*` and `/health` with the caller's own session cookie (never injects a master API key, blocks `/docs`, `/openapi.json`, `/metrics`, enforces 2 MiB body cap). `frontend/public/sw.js` caches only static assets and `/offline.html` (never `/api/*`), paired with a strict `'self'` CSP in `next.config.ts`.

### 7. Platform Operations, Security & Observability
- **Port Isolation & TLS Ingress (`deploy/nginx/nginx.conf`):** **Only `sentinel-ingress`** publishes host ports (`127.0.0.1:80` and `127.0.0.1:443` by default; `test_docker_compose_port_isolation` enforces zero other host ports). Auto-generates local self-signed TLS certs or uses Let's Encrypt via `scripts/tls-cert.sh`. Uses dynamic Docker DNS resolution so optional profiles (`grafana`) can start/stop cleanly.
- **Fail-Closed Secrets & Non-Root Containers:** `shared/utils/secrets.py` refuses startup without required secrets outside `SAFE_DEV_ENVS` (`dev`, `test`, `local`). Python containers run as `sentinel` (UID 1001) with `:ro` code mounts; frontend runs as `nextjs` (UID 1001).
- **Workers & Alerting:** `dlq-worker` persists failed payloads to `failed_events` with deferred exponential-backoff replay; `telemetry-worker` logs agent telemetry and runs `ModelDriftScheduler` (PSI/KS anomaly drift checks); `alert-manager` delivers rate-limited alerts to Telegram/Webhooks and builds user notification inboxes. Before sending an `ELEVATED` or higher alert under an hour old it may add a three-line model reading (`reader.py`: hosted only, capped by `ALERT_READ_DAILY_CAP`, default 40; refused if it cites no line, adds a figure or symbol, or gives trading advice; holdings lines are never sent; none had been stored in production when this was written); `services/reporting` generates executive markdown briefs.
- **Immutable Audit Trail:** Append-only Postgres `audit_ledger` with SHA-256 hash chaining (`shared/utils/audit_ledger.py`) and tamper verification (`POST /api/v1/audit/verify`).
- **Observability (`obs` profile):** Prometheus scrapes `api-gateway:8000/metrics` every 5s via a Docker-config Bearer token (`METRICS_TOKEN`); Grafana is served at `https://localhost/grafana/` with pre-provisioned Prometheus datasource and Ollama telemetry dashboard; Kafka UI stays internal to `sentinel-network`.
- **Heartbeat-Based Healthchecks:** Application containers run `scripts/healthcheck.py` checking Redis `sentinel:heartbeat:{SENTINEL_SERVICE}` freshness and stall counters, aggregated in `/operations` (`PlatformHealth`) and `/api/v1/health/data`.

---

## 📐 Quantitative & Statistical Models

The shared math library lives in `shared/utils/quant_calc.py`:
- **Options:** Black-Scholes pricing and analytical Greeks ($\Delta, \Gamma, \Theta, \mathcal{V}, \rho$), Brent-Dekker IV root finding, and covered-call strike selection.
- **Risk:** Empirical VaR 95% / CVaR 99%, maximum drawdown, and half-Kelly position sizing driven by measured win rates.
- **Relationships:** Pearson/Spearman correlation, Engle-Granger cointegration, and bidirectional Granger causality with Benjamini-Hochberg FDR multiple-testing correction.
- **Market Dynamics:** GARCH/EWMA volatility, Hurst exponent, and multivariate Hawkes excitation.

All annualized metrics scale to their measured bar timeframe, statistical tests difference non-stationary price levels first, and synthetic unit tests verify calibration (e.g., random walks score near 0.5 Hurst and unrelated series clear significance at <=5%).

---

## 📈 Stock Research Pipeline & Paper Auto-Trader

Everything below is measured out of sample and published as it accumulates; nothing is asserted in advance.

### Nightly Cross-Sectional Factor Model (`factor-model`, `services/agents/factor_engine.py`)
Runs nightly at `22:00 UTC` (8 GiB container) over an **11-year daily panel** (`FACTOR_LOOKBACK_YEARS=12`, which reaches the first stored bar, 4 Jan 2016) across the 1,000 most liquid common stocks by consolidated dollar volume:
- **Candidates & features:** Evaluates `lgbm_rank`, `gbm`, `ridge`, and plain `momentum` across daily, weekly, and monthly horizons on 29 features (momentum 12-1/6-1/overnight, reversal, volatility, beta, liquidity, 52-week high, lottery returns, days-to-cover, earnings reaction, industry momentum/reversal, FINRA short volume, quality/earnings yield, and option-implied IV/skew/put-call features). Walk-forward validation uses purging, embargo, and deflated Sharpe across all tried candidates.
- **Simple-return reality check:** Earlier log-return summaries flattered volatile shorts (~0.97 net Sharpe). On **simple returns**, book `B1`'s best estimate is **~0.40 net Sharpe** across eight test calendars (0.19 in a drifted-weight cost simulator; 0.56 raw / **0.48 deflated Sharpe vs. 0.95 required** as of 3 Dec), with edge concentrated on the short leg and no alpha shown beyond known factors (`t = 1.36`). Delisted names are only partially present (1,078 broker-served tickers), so survivorship bias remains under measurement (`delisting_coverage.py`).
- **Companion nightly jobs (~35 jobs in `factor-model`):** Computes `CaseFileJob` (per-ticker Redis fact packs), `Grader` + `GradesV2Job` (date-clustered, beta-adjusted producer grades with Newey-West multi-session `t_overlap`), `DossierEngine` (Signal Board), `RecommendationEngine` (industry-neutral Idea Cards with Grinold-Kahn expected returns, Abdi-Ranaldo + square-root costs, and option EV search), `PortfolioEngine` (model portfolio + industry-neutral shadow), and **record-only shadow challengers** (`BookShadow` S5, `ShadowLedger`, `CovWeightShadow` S2, `InteractionShadow`, `Phase4Shadow`, `AiBookJob`, `ExposureLensJob`). None of the shadow books places trades.

### Paper-Only Auto-Trader (`auto-trader`, `services/agents/trader_service.py`, `auto_trader.py`)
Isolated in its own 1 GiB container (separated from `factor-model` on 30 Nov) with an atomic Redis leader lease (`sentinel:autotrade:leader`, 90s TTL / 20s renew) and **zero LLM agent input**:
- **Venue:** Hardcoded to **Alpaca Paper Trading** regardless of `BROKER_TYPE`; off unless `AUTO_TRADE_ENABLED` is set.
- **Strategy (`B1`):** Rebuilds every 21 sessions from `FactorEngine`'s monthly ranks — equal-weight long 90th–99th percentile (excluding the top 1%), short bottom 10% (easy-to-borrow names under the borrow-fee cap, >=$1bn cap, no ETFs/index funds).
- **Daily windows & guards:** Urgent risk-off window at `09:40 ET` (vetoes on recent adverse 8-Ks or peer divergence alerts + closing legs of flips), routine rebalance at `10:15 ET`, intraday `quote_guard` until `15:55 ET`, and post-close fill/shortfall/equity reconciliation after `16:05 ET` (`auto_trade_orders`, `auto_trade_equity` with `spy_at_equity`, `auto_trade_net_equity`).
- **Halts & limits:** Halts new orders and cancels its own opening orders (never liquidates held names) on manual/tripped `master_stop`, >5% daily loss, >15% drawdown, >25% order failure rate, stale `factor-model` heartbeat/scores, or unreadable broker positions. The loss and drawdown figures are the code defaults and can be set in `.env`. A halt lives in Redis and in a file, so a restart does not clear it: `docker exec sentinel-auto-trader python -m services.agents.trader_service halt` shows it, and `--clear` ends it. Enforces <=3% account per name, <=1% average daily dollar volume per opening order, and 0.5% marketable limit bands. Realized vs. predicted implementation shortfall warns above 2x (halts only with `AUTO_TRADE_SHORTFALL_HALT=1`).
- **Session & look-ahead guards:** Intraday vendor daily bars are never stored as closes; a `16:35 ET` post-close top-up runs before the `22:00 UTC` model run; fundamentals, short interest, earnings, and `universe_snapshot_daily` are read strictly point in time with truncation tests.

### Event Reaction Study, Signal Board & Paper Ledger
- **Reaction study (`shared/utils/reaction_study.py`):** Tests 212 event-family/horizon cells across 282,171 episodes against size-matched ETFs (`SPY`, `IJH`, `IJR`, `IWC`) with winsorised t-tests and Benjamini-Hochberg FDR (`q <= 0.10`), requiring prior-direction agreement. 16 cells proven (e.g., 8-K 3.02 dilution, 3.01 delistings, auditor changes, opportunistic insider sales, negative news); `stock_news_fade` is tracked forward-only from 18 Oct.
- **Connections audit (`shared/utils/customer_links.py`):** Sympathy and 10-K text peers describe contemporaneous co-movement/exposure, not lead-lag alpha (`|t| < 2`); customer links stay contextual case-file facts.
- **Paper ledger (`shared/utils/paper_ledger.py`):** Marks every trade idea at next-session open with spread + square-root impact, horizon-scaled ATR stops, and volatility-managed sizing comparisons.

---

## 👁️ Civic: Watching the Watchers

**Watchlight** (`/watch`, powered by `collector-civic` + 21 endpoints under `/api/v1/civic/*`) turns Sentinel's ingestion and evidence machinery onto public surveillance — tracking agencies and vendors only (never individuals or plates, never storing clicked map coordinates):

| Layer | Public Source | Refresh |
|---|---|---|
| Licence-plate readers (ALPRs) | DeFlock national file (OSM, ~144k readers) | Weekly |
| Gunshot detectors | OpenStreetMap via Overpass | Weekly |
| Agency tech deployments | EFF Atlas of Surveillance (~15k deployments, ~9.5k agencies) | Weekly |
| Flock transparency portals & search logs | EyesOnFlock (1,528 agencies, 533 audit logs; keyword counts only, reason text never stored) | Weekly |
| ICE 287(g) agreements | Official ICE list (2,650 agreements) | Weekly |
| Drone waivers & federal money | EFF FOIA FAA waivers (963) + USAspending surveillance contracts/grants | Weekly |
| Data brokers, courts & lobbying | California Data Broker Registry (603), CourtListener RECAP + judicial financial disclosures (`COURTLISTENER_TOKEN`), Senate LDA lobbying filings (`lda.gov`) | Weekly |

Includes **state-law ALPR compliance checks** (`shared/utils/civic_law.py`, 50-state NCSL citations + public-records request drafts), a stateless **Privacy Plan** (`POST /api/v1/civic/plan`), a tuned **Watch Feed** (`/api/v1/civic/feed` combining civil-liberties outlets and dataset diffs), and server-side **OSM map tile proxying** (`/api/v1/civic/tiles`) so viewer browsers never contact third-party tile servers.

---

## 📊 Market & Alternative Data Sources

Daily equity history uses consolidated SIP bars from January 2015 (split- and dividend-adjusted, plus 1,078 broker-served delisted names); minute streams use Alpaca IEX within free slot caps (`shared/utils/live_focus.py`: 30 IEX symbols, 50 Finnhub ticks, 200 indicative option quotes).

| Category | Sources | Tables | Role |
|---|---|---|---|
| **Equities & Shorts** | Alpaca SIP/IEX, Finnhub, FINRA short volume & short interest, IBKR guest-FTP borrow, SEC FTDs, Nasdaq Reg SHO | `daily_bars`, `tradfi_bars`, `finra_short_volume`, `short_interest`, `borrow_rates`, `fails_to_deliver`, `universe_snapshot_daily` | Model, trader & board |
| **Options & Flow** | Alpaca option bars/ticks/indicative surface, Cboe delayed chains | `option_ticks`, `option_iv_history`, `option_chain_daily`, `option_surface_indicative` | Model features & flow |
| **Filings, Earnings & News** | SEC EDGAR (8-K, 10-K/Q XBRL, Form 4/144, 13F/13D/N-PORT), Finnhub estimates, Alpaca/Benzinga news | `fundamental_facts`, `inst_holdings_13f`, `inst_positions_13f`, `earnings_estimates`, `stock_news`, `news_embed_daily` | Fundamentals, events & embeddings |
| **Macro & Commodities** | BLS, BEA, NY Fed/FOMC, US Treasury, ALFRED/FRED, EIA, Yahoo futures, DRAMeXchange, RunPod GPUs, GPR, Polymarket, Kalshi | `macro_first_release`, `macro_publisher_values`, `eia_weekly`, `commodity_prices`, `macro_indices` | Macro board & calendar |
| **Alternative Data (Dec 1–4)** | IMF PortWatch, US Census retail sales & port imports*, NY Fed GSCPI, Wikimedia pageviews, npm downloads, Indeed Hiring Lab, BTS border crossings, US Drought Monitor, NASA FIRMS* | `portwatch_daily`, `census_retail_releases`, `gscpi_vintages`, `wiki_pageviews_daily`, `alt_series`, `census_port_imports`, `firms_area_daily` | **Context-only** (`/markets?view=altdata`, `/stock/[ticker]`) |
| **Geo & Legal OSINT (Dec 5)** | USGS earthquakes, NASA FIRMS*, ACLED*, CourtListener, Federal Register, USAspending, Senate LDA | `corporate_court_dockets`, `stock_features_daily` (`osint_*`) | Context & trial features |
| **Public Accountability & Real-World Waves 1–3 (Dec 19)** | House Clerk STOCK Act PTRs (XML + stdlib PDF parser), OpenFEC PACs*, DOJ FARA, CFPB complaints, EIA v2 grid/natgas*, SEC DEF 14A CEO pay, NHTSA & openFDA recalls, HF/PyPI/GitHub dev adoption, H-1B/WARN*, FCC/PatentsView*, Socrata city checkbooks & MuckRock FOIA, EPA ECHO/OSHA, ProPublica IRS 990s, USGS OGC river gauges & USDA crops*, DeFiLlama stablecoins/fees | 11 tables (migration `0138`) + 9 `alt_series` feeds | `/api/v1/public-data/*`, 6-layer bridge, `intel_hub`, `/money`, `/stock/[ticker]`, `/intel` |
| **Liquidity, Credit, Cyber & Policy Waves 4–6 (Dec 20)** | Treasury DTS (TGA/tax/interest), NY Fed ON RRP/SRF/Dealers, FDIC BankFind Call Reports & failures, SEC accounting red flags (`NT`, `4.01`, `4.02`, `3.01`), CISA KEV & HHS HIPAA*, NRC nuclear fleet, ClinicalTrials.gov v2, Zillow/Redfin* housing, FAA/`adsb.lol` (Airplanes.live fallback) jets & mil, NOAA Kp/NHC storms/TeleGeography submarine cables, Statuspage outages, USAspending grants & direct loans, CMS Open Payments* & Medicare Part D, Trade.gov*/Congress.gov*/NLRB* | 10 tables (migration `0139`) + 5 `alt_series` feeds | `/api/v1/public-data/*` & `/risk-radar`, 6-layer bridge, `pub_*` patterns, `/stock/[ticker]`, `/money`, `/intel` |
| **Real-Economy & Capital Markets Wave 7 (Dec 21)** | TSA daily checkpoint passengers, STB weekly Class I freight rail*, ERCOT real-time power LMP (`$/MWh`), DOJ Press & Antitrust RSS, SEC capital events (`Form D`, `S-1`, `424B3/4/5`, `SC 13E-3`, `SC TO-T`), Steam concurrent players & Apple App Store Top-Free charts | `sec_capital_events` (migration `0140`) + `trade_labor_policy_events` + 5 `alt_series` feeds | `/api/v1/public-data/*`, `PublicDataPack` (`Real-Economy Pulse` & `The Paper Trail`) |

*\*Keyed/optional feeds (`CENSUS_API_KEY`, `NASA_FIRMS_MAP_KEY`, `ACLED_API_KEY`, `EIA_API_KEY`, `FEC_API_KEY`, `PATENTSVIEW_API_KEY`, `USDA_NASS_API_KEY`, `TRADE_GOV_API_KEY`, `CONGRESS_API_KEY`, plus optional public CSV/JSON URLs) stay cleanly skipped via `dropped()` + `CollectorMetrics.rejected()` until configured in `.env`. OpenFEC works keyless via `DEMO_KEY`. Endpoints behind upstream anti-bot 403 challenges (`nrc.gov`, `echodata.epa.gov`) are gracefully dropped without bypassing.*

---

## 🧪 How Changes Are Tested

Every rule or model change requires a pass bar written down **before** looking at the answer (`MODEL_TRIALS.md`, `reports/Agent retool plan - 27 Nov.md`, `reports/*pre-registration*.md`). Failed tests stay recorded as failed; a pass never flips live trading automatically.

| Test / Trial | Pre-Registered Question & Bar | State (5 Dec 2026, the agent rows and peer tiering 1 Jan 2027) |
|---|---|---|
| **Agent Standing Bar** | Beta-adjusted excess net of 20 bps, >=20 entry sessions (scaled for >24h), `t >= 2.5`, positive in both halves, Newey-West `t_overlap >= 2.5` | **None proven** (all record-only) |
| **Late-Dec Agent Read** (`scripts/agent_read_december.py`) | 24h calls >= 26 Nov 15:51 UTC per agent arm across first 20 entry sessions (`t >= 2.5`) | **Read once, 31 Dec 2026: no difference from the market** for the macro agent and the stock agent series. Never rerun. The quant agent is read alone, about Feb 2027 |
| **Filing Reader T1(b)** (`t1b_model_reader.json`) | `gemini-3.1-flash-lite` on 486 masked 8-Ks (`prec >= 0.95`, `rec >= 0.85`, beat keyword rule) | **FAILED (3 Dec):** 3.01 prec `0.9415`, 3.02 prec `0.7670` (0 ungrounded quotes) |
| **Filing Reader T1(b2)** | Disjoint post-27 Nov 8-Ks (`reader-2`) + blind check on disagreements & 50 random agreements | **Registered (4 Dec)**, awaiting sign-off; deadline 28 Feb 2027 |
| **Checker T2 & Book Warnings T3/S3** | T2: >=80% planted errors caught, <=5% false rejects; T3: 300 units, `mean <= -150 bps`, `t <= -2.5` | **Blocked** on Reader T1(b2) passing |
| **Peer Alert Tiering** (`scripts/peer_tier_test.py`) | `peer_count >= 2` & `sharpe_ratio > 0` vs rest on 1-session `move_ratio` (`t >= 2.0`, 20 sessions) | Starts **Mon 7 Dec 2026** (est. early Jan 2027) |
| **Scenario Claims v2 & Verdicts** | Registered for v2 claims: 200 settled; >=30% of 100 two-sided hypotheses confirmed/ruled out & <=3/30 faithfulness errors | **Not to be read:** on 31 Dec most settled price claims turned out to be stored without their direction. The count has to start again |
| **Shadow Portfolio Challengers** | `fair_combined` (F5, 126 sessions), `cov_weights` (S2, 60 sessions), `T4 no-trade` (30 sessions from 1 Dec), `shock_catch_up` (S1), `ai_book`, `interaction_ic` | **Recording in shadow** (`scripts/grade_*.py`); never traded |
| **Pattern Follow-Ups** | Every stock alert after 1 and 5 sessions: a larger move than its usual, beside other liquid stocks on the same days. Most patterns have no written pass bar yet | **Recording**; first pattern-specific results possible after 7 Dec |
| **Connected-Company Catch-Up** | Quiet linked company follows a mover next session; first 60 sessions from 7 Dec, mean > 0, `t >= 2.0`, both halves | **Registered (5 Dec)**, about March 2027 |
| **Not-Moved-Yet Laggard** | Larger-than-usual move share `>= 0.65` over 40 findings on 20 sessions, `t >= 2.0` (size only) | **Registered (5 Dec)**, accruing |
| **Ripple Alerts** | Linked stocks move `>= 1.3x` usual (`t >= 2.0`); direction `t >= 2.5` after 20 bps; at 40 alert days | **Registered (5 Dec)**, deadline 31 May 2027 |
| **OSINT Trial Features** | Federal Register exposure (rank) and litigation shock (event study), `t >= 2.5`, both halves, forward only | **Registered (5 Dec)**, not before 1 June 2027 |
| **Steady-Beta Short Side (H2)** | Replay of steering the book's beta to about 0.6 | **Passed replay** with all extra return in the first half; **not applied** |
| **T4 Event Ranking** | 15% random admission draw (`RANDOM_ADMIT_SHARE=0.15`) vs ranked gate over 20 sessions | Built, currently **OFF** |

---

## ⚡ Quick Start & Local Operations

### Prerequisites
- **Docker Engine** 24.0+ & **Docker Compose** v2+
- **Python 3.11** for host tests. `requirements-base.txt` pins `numpy 1.26.4`, `scipy 1.12.0` and `asyncpg 0.29.0`, none of which publish a 3.15 wheel, so a newer interpreter fails the suite at import rather than at an assertion.
- **Node.js** 22+ & **npm** (for frontend development; `npm ci --legacy-peer-deps` required by `react-simple-maps` on React 19)

### 1. Environment & Preflight
```bash
make setup          # copies .env.example -> .env and generates all 8 required secrets
make preflight      # validates .env and host prerequisites
```

### 2. Start Sentinel (Compose Profiles)
A bare `docker compose up` starts only the 14 profile-less core services (no collectors, agents, or monitoring). Always use the `Makefile` or name `--profile` explicitly:

```bash
make up             # default core + collectors (28 services, ingestion + dashboard)
make reasoning      # stops collectors, starts agents profile (22 services, LLM swarm + factor-model + auto-trader)
make obs            # adds Prometheus, Grafana, and Kafka UI
make budget         # prints live memory/CPU ceilings per mode
```

To run collectors and agents together on a host with enough RAM:
```bash
docker compose --profile collectors --profile agents up -d
```

| Profile | Services (40 total) | Role |
|---|---|---|
| *(default, 14)* | `ingress`, `zookeeper`, `kafka`, `timescaledb`, `neo4j`, `redis`, `qdrant`, `migrator`, `enrichment`, `correlation`, `api-gateway`, `frontend`, `dlq-worker`, `telemetry-worker` | Always started |
| `collectors` *(14)* | `collector-tradfi`, `collector-filings`, `collector-macro`, `collector-crypto`, `collector-prediction`, `collector-radar`, `collector-ais`, `collector-sar`, `collector-ships`, `collector-adsb`, `collector-geo`, `collector-news`, `collector-social`, `collector-civic` | Ingestion (`make up`) |
| `agents` *(7)* | `reasoning`, `agents-fast`, `agents-heavy`, `factor-model`, `auto-trader`, `alert-manager`, `pattern-runner` | Inference, factor model & paper trader (`make reasoning`) |
| `obs` *(3)* | `prometheus`, `grafana`, `kafka-ui` | Monitoring (`make obs`) |
| `local-llm` *(1)* | `ollama` | Optional local model, off on the live host since 1 Jan 2027 (`LOCAL_LLM=0`) |
| `test` *(1)* | `integration-tests` | In-network CI integration suite |

### 3. Pull Local Ollama Model (only with `LOCAL_LLM=1`)
```bash
docker compose --profile local-llm up -d ollama
docker exec -it sentinel-ollama ollama pull qwen2.5:3b
```

### 4. Safe Redeploys, Migrations & Backups
Python services mount `./services` and `./shared` read-only (`:ro`), so restarts load the live working tree:
```bash
python scripts/deploy_gate.py run               # lint + pytest + writes SHA-256 stamp
bash scripts/redeploy.sh <compose-service>      # checks stamp, blocks unsafe windows, archives logs, recreates
make migrate                                    # applies numbered migrations in shared/db/migrate.py
make backup                                     # snapshots TimescaleDB, audit_ledger, Neo4j, Redis + SHA256SUMS
python scripts/backup_copy.py                   # copies latest snapshot to off-disk BACKUP_COPY_DIR and verifies hashes
```
Restore drills (`scripts/restore_drill.sh`, `scripts/restore_drill_graph_cache.sh`) verify snapshots in throwaway containers without touching live volumes.

---

## 🌍 Remote Access (Optional $0 Vercel + Tailscale Setup)

Sentinel can run completely free remotely without opening router ports or exposing internal Docker services:

1. **Private Full Access (Tailscale Serve, tailnet-only):**
   Proxy your own devices directly to local `sentinel-ingress` (`https://127.0.0.1:443`) for full Sentinel UI, live same-origin WebSockets, and `/grafana/` with automatic Let's Encrypt TLS:
   ```bash
   tailscale serve --bg --https=443 https+insecure://127.0.0.1:443
   ```
2. **Public Frontend on Vercel Hobby + Path-Scoped Tailscale Funnel:**
   - `frontend/vercel.json` builds the Next.js frontend with `npm ci --legacy-peer-deps`.
   - Expose **only** `/api/v1` and `/health` from `sentinel-ingress` via Tailscale Funnel (keeping `/docs`, `/openapi.json`, `/metrics`, `/grafana/`, and `/` unreachable from the public internet):
     ```bash
     tailscale funnel --bg --https=10000 --set-path=/api/v1 https+insecure://127.0.0.1:443/api/v1
     tailscale funnel --bg --https=10000 --set-path=/health https+insecure://127.0.0.1:443/health
     ```
   - Set `API_GATEWAY_URL=https://<machine>.<tailnet>.ts.net:10000` (Config) and `SESSION_SECRET` (Secret, matching local `.env`) in Vercel Project Environment Variables, then deploy `frontend/` via `vercel --prod`.

---

## 💻 CLI, API & Testing Operations

### Cluster Management
```bash
make ps                                         # container states, health & memory headroom
make logs S=correlation                         # tail a single service
make health                                     # quick host health probe
make stop                                       # stop all profiles (keeps volumes)
make down                                       # compose down across all profiles (keeps volumes)
```

### API & WebSocket Queries (via Nginx TLS Ingress on `:443`)
Internal services do not publish port `8000` on the host; send API and WebSocket traffic through `https://localhost` (`-k` for local self-signed dev cert):
```bash
# Health & Readiness
curl -sk https://localhost/health
curl -sk https://localhost/api/v1/health/readiness

# 1-Hop & 2-Hop Epistemic Graph Query
curl -sk "https://localhost/api/v1/graph/entity/NVDA?hops=1" -H "X-API-KEY: ${API_GATEWAY_KEY}"
curl -sk "https://localhost/api/v1/graph/shortest-path?source_id=NVDA&target_id=TSM" -H "X-API-KEY: ${API_GATEWAY_KEY}"

# Alternative Data, Public Data Expansion & Producer Grades
curl -sk https://localhost/api/v1/alt-data -H "X-API-KEY: ${API_GATEWAY_KEY}"
curl -sk https://localhost/api/v1/public-data/overview -H "X-API-KEY: ${API_GATEWAY_KEY}"
curl -sk https://localhost/api/v1/public-data/risk-radar -H "X-API-KEY: ${API_GATEWAY_KEY}"
curl -sk https://localhost/api/v1/predictions/producer-grades -H "X-API-KEY: ${API_GATEWAY_KEY}"

# Real-Time WebSocket Feed
npx wscat -n -c "wss://localhost/api/v1/events/ws/live-feed?api_key=${API_GATEWAY_KEY}"
```

### Automated Test Suite & CI
The repository contains **about 930 backend `test_*.py` files** in `tests/` and **about 140 frontend Vitest files** in `frontend/src/__tests__/`, plus dual-agent coding guardrails in `AGENTS.md`, `.agents/hooks.json`, and `.claude/hooks/` enforcing secret protection, lint (`ruff F,E9`), model-reference checks (`scripts/check_model_refs.py`), targeted `pytest`, and `tsc --noEmit`.

```bash
# Backend & Frontend unit suites
make test

# Full release verification gate (tsc, check_model_refs, pytest, vitest, next build, compose config)
make verify

# Targeted runs
python -m pytest tests/test_tier2_hardening.py tests/test_analyst.py
cd frontend && npm run typecheck && npm run lint && npm test

# In-network integration suite (against live Kafka, TimescaleDB and, if started, Ollama)
docker compose --profile test run --rm integration-tests
```

GitHub Actions runs one workflow on push/PR to `main`: `.github/workflows/verify.yml` (4 jobs: backend `ruff` + `pytest` + `shellcheck`, frontend Node 22 build/lint/test, multi-profile Compose validation, and advisory `pip-audit`/`bandit`/`gitleaks`).

---

## 🌐 Service & Port Directory

All external traffic enters through **Nginx TLS Ingress** (`127.0.0.1:80` → `301` HTTPS, `127.0.0.1:443` TLS 1.2/1.3). No other container binds a host port.

| Surface | Local Address | Authentication |
|---|---|---|
| **Web Dashboard** | `https://localhost/` | Signed `sentinel_session` cookie |
| **API Gateway (REST)** | `https://localhost/api/v1/...` | `sentinel_session` cookie or `X-API-KEY` header |
| **WebSocket Live Feed** | `wss://localhost/api/v1/events/ws/live-feed` | Session cookie or `?api_key=` |
| **Health Probe** | `https://localhost/health` | Public liveness / dependency status |
| **Grafana** (`obs` profile) | `https://localhost/grafana/` | Grafana admin login (`GRAFANA_ADMIN_PASSWORD`) |

### Internal Services (Docker `sentinel-network` only — no host port exposure)

| Service | Internal Address | Purpose |
|---|---|---|
| `api-gateway` | `api-gateway:8000` | FastAPI gateway + aggregated `/metrics` |
| `frontend` | `frontend:3000` | Next.js 16 SSR & BFF proxy |
| `timescaledb` | `timescaledb:5432` | PostgreSQL 15 + TimescaleDB + PostGIS + pgvector |
| `neo4j` | `neo4j:7687` | Entity & statistical correlation graph |
| `redis` | `redis:6379` | Pub/Sub, caches, heartbeats, leases, scorecards |
| `qdrant` | `qdrant:6333` | 768-dim semantic event vector store |
| `kafka` | `kafka:29092` | Apache Kafka event backbone |
| `ollama` | `ollama:11434` | Optional local LLM (`qwen2.5:3b`), profile `local-llm` |
| `prometheus` | `prometheus:9090` | Metrics scraper (`obs` profile) |
| `kafka-ui` | `kafka-ui:8080` | Topic/offset inspector (`obs` profile) |

---

**Author:** Alessio Naji | **License:** Proprietary / All Rights Reserved.
