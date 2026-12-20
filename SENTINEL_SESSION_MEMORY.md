# Sentinel — Deep Session Continuity & Cross-Laptop Handoff Dossier

> **Purpose**: Keep 100% of our marathon session's architecture context, completed work, bug fixes, test invariants, concurrent Claude boundaries, and next priorities alive across laptops and new chat sessions.
> **Antigravity Artifact Mirror**: Also saved at `C:\Users\najia\.gemini\antigravity\brain\c34d32a6-b86e-44ee-8cc0-5d35a219ed8c\sentinel_continuity_dossier.md`.

---

## 1. Quick Resume Protocol (For Laptop #2 / Any New Session)

When opening a new Antigravity or Claude session on your other laptop:

1. **Sync the branch**: Current branch is `sentinel-4-dec` (HEAD commit `14acb60 3.5.8`, with substantial uncommitted work from both Antigravity and Claude — see Section 4 before committing or stashing!).
2. **Do NOT copy secrets via git**: `.env` is gitignored and never read by agents. Copy `.env` securely out-of-band to Laptop #2 (plus any optional free API keys in Section 6).
3. **Bootstrap the new chat with one line**:
   > *"Read `SENTINEL_SESSION_MEMORY.md`, `AGENTS.md`, and `HANDOFF_FOR_CLAUDE.md` first, then run `git status --short` before making edits. Pick up from Section 7."*

---

## 2. Sentinel Architecture & Data Flow Map

- **Ingestors (`services/collector-*`, profile `collectors`)**: Produce `events.raw.*`; Redis for poll state; several write directly to TimescaleDB/Neo4j.
- **Enrichment & Correlation (`services/enrichment`, `services/correlation`, `services/pattern-runner`)**: `events.raw.*` → `enriched.events` → `sentinel.correlations`; TimescaleDB, Neo4j, Qdrant.
- **Reasoning & Agents (`services/reasoning`, `services/agents`, profile `agents`)**: Nightly cross-sectional factor model + paper-only `auto_trader.py` (Alpaca paper, Book B1 only). Note: `--profile collectors` and `--profile agents` do not co-fit in RAM on this host.
- **API Gateway (`services/api_gateway`)**: FastAPI over TimescaleDB, Redis, Neo4j, Qdrant; serves `frontend/` (Next.js 16 / React 19).

### Hard Safety Boundaries (Never Violate)
- **Paper trading only**: Never target `https://api.alpaca.markets`. Book B1 only. LLMs never size positions, bypass risk checks, or invoke live broker execution. Do not edit `services/agents/auto_trader.py` or `shared/broker/` without explicit approval.
- **Secrets off-limits**: Never read, echo, or commit `.env` or `.env.*` (except templates). Always pass `--quiet` to `docker compose config`.
- **Free public data only**: No paid feeds; every SEC EDGAR call MUST `await sec_slot()` (`shared.utils.sec_rate.sec_slot`).
- **Deterministic failure accounting**: Every collector that imports `dropped(...)` MUST also call `_collector_metrics("<service>").rejected(...)` (enforced by `tests/test_collection_fixes_19_nov.py`).

---

## 3. Everything Built & Verified in This Session

### A. Deterministic Antigravity Coding Harness (Parity with `.claude/hooks/`)
- `AGENTS.md` — Root always-on contract (<150 lines, no YAML frontmatter).
- `.agents/rules/kafka-contracts.md`, `.agents/rules/trading-safety.md`, `.agents/rules/frontend.md` — Scoped glob rules with valid YAML `trigger: glob` and double-quoted globs.
- `.agents/hooks/` (`_loader.py`, `guard_paths.py`, `guard_bash.py`, `post_edit_track.py`, `stop_gate.py`) + `.agents/hooks.json` (strict flat `Stop` array — no nested `hooks` wrapper).
- `.gitignore` updated for `.agents/hooks/.state/`.
- Verified with `tests/test_antigravity_hooks.py` + `tests/test_claude_hooks.py` (184 hook tests passed).

### B. Windows Desktop Launcher
- `Sentinel.exe` at repo root + `tools/launcher/`.

### C. Frontend Overhaul, Live Bug Fixes & Broadsheet Anti-Slop Redesign
1. **Critical Bug Fixes**:
   - **P0 React #31 crash on `/stock/NVDA`**: Fixed rendering of `/predictions/model/{ticker}` `traits` objects via `extractPlainText()` in `frontend/src/lib/liveSeries.ts` + `frontend/src/__tests__/liveSeries.test.ts`.
   - **100× under-scaled `ret_1d` on Home (`/`)**: Fixed via `formatReturnRatio(r.ret_1d)` (`r.ret_1d * 100`) in `frontend/src/components/TodayOverview.tsx`.
   - **Backwards-in-time live charts**: Fixed chronological WebSocket tick merge in `frontend/src/lib/liveSeries.ts`.
   - **Next 16.2.3 Turbopack `Newsreader` font crash**: Removed explicit `weight` array in `frontend/src/app/layout.tsx`.
   - **Dark-mode Leaflet bright-white controls**: Theme-aware `.leaflet-bar` / `.leaflet-popup` rules in `frontend/src/app/globals.css`.
   - **New high-alpha UI components**: `StockIntelHeader.tsx`, `PortfolioChokepointRadar.tsx`, `ShockSimulator.tsx`, `SurveillanceAlphaBridge.tsx`, `CopyReceiptButton.tsx`, `PublicDataPack.tsx`.
2. **Creative Editorial Anti-Slop Redesign**:
   - `frontend/src/app/login/page.tsx`: Replaced floating glass card + `blur-3xl` blobs with an asymmetric broadsheet front door (`.broadsheet-grid` subtle 24px drafting dots, `.editorial-rule` double hairline masthead, serif manifesto *"Follow the money. See who's watching. Check the receipts."*, 3 numbered public-record proof beats, and a top-ruled `border-t-2 border-t-accent` sign-in desk).
   - `frontend/src/components/TodayOverview.tsx`: Live-data-driven broadsheet front page (`.editorial-rule` dateline + lens tabs, dynamic serif lead headline citing today's biggest moving stock and Big-Two ownership share, 3 numbered hairline lead columns, and proportional **visual magnitude bars** in `SignalsList`).
   - `frontend/src/components/WhoIsWatching.tsx`: Replaced generic SaaS gradient box and rounded mini-cards with a sharp `border-t-2 border-t-civic` **Public Surveillance Ledger** band and 4-column hairline stat ledger.
   - `frontend/src/components/PublicDataPack.tsx`: Plain-English `"The Paper Trail"` dossier on `/stock/[ticker]`, live receipt counts on the 7 accountability tabs on `/money#public-records`, and 4-card physical/AI/DeFi macro strip on `/intel` (`Energy & Freight`).
   - `frontend/src/components/ui/PageHeader.tsx`: Unified `.editorial-rule` broadsheet masthead (`SENTINEL DESK` + serif display title) across all workspace routes.
   - `frontend/src/components/ScanBoard.tsx`: Collapsed 26 stacked filter/sort pills into one compact studio toolbar (grouped Sort `<select>`, direction toggle, Sector `<select>`, segmented Size bar, Reset pill) + serif Market Breadth headline.
   - `frontend/src/components/TickerHero.tsx`: Directional top accent rule, `Newsreader` company name, directional `%` pill, 3M chip, and clean `Daily Picks` summary.
   - `frontend/src/app/(dashboard)/morning/page.tsx`: 4-beat anchor rundown strip (`01`–`04`).
   - `frontend/src/components/TodayOverview.tsx` & `frontend/src/components/FollowTheMoney.tsx`: 3-track *"Pick Your Rabbit Hole"* command strip on Home and proportional Vanguard/BlackRock/Others visual ownership split bar in the `/money` hero.

### D. All 15 Free Public Data Expansion Feeds (Waves 1–3)

Migration `0138_public_data_expansion` (`shared/db/migrate.py`, hash `9fd0d838a2642e2b` in `tests/migration_history.json`) + 3 pure parser modules + 3 async collector modules + 4 API Gateway routes + `congress_trades` signal wiring into `services/api_gateway/routes/intel_hub.py`:

| # | Feed | Pure Parser | Storage (`0138` / `alt_series`) | Collector Service | Auth / Key Requirement |
|---|---|---|---|---|---|
| 1 | Congress Stock Trades (STOCK Act) | `shared/utils/public_accountability.py` | `congress_trades` | `services/collector-civic/public_expansion.py` | Keyless (House Clerk XML) + optional `CONGRESS_TRADES_JSON_URL` |
| 2 | OpenFEC Corporate PACs | `shared/utils/public_accountability.py` | `fec_pac_contributions` | `services/collector-civic/public_expansion.py` | `DEMO_KEY` default; optional free `FEC_API_KEY` |
| 3 | DOJ FARA Foreign Agents | `shared/utils/public_accountability.py` | `fara_foreign_agents` | `services/collector-civic/public_expansion.py` | Keyless bulk CSV/ZIP |
| 4 | CFPB Consumer Complaints + Z-Score | `shared/utils/public_consumer_corp.py` | `cfpb_complaints_daily` | `services/collector-filings/public_corp_expansion.py` | Keyless REST JSON |
| 5 | EIA v2 Power Grid & NatGas Storage | `shared/utils/public_physical_dev.py` | `alt_series` (`eia_grid`, `eia_natgas`) | `services/collector-macro/public_macro_expansion.py` | Optional free `EIA_API_KEY` |
| 6 | SEC DEF 14A CEO Pay & 8-K 5.07 | `shared/utils/public_consumer_corp.py` | `executive_comp_proxy` | `services/collector-filings/public_corp_expansion.py` | Keyless SEC EDGAR via `sec_slot()` |
| 7 | NHTSA + openFDA Safety Recalls | `shared/utils/public_consumer_corp.py` | `product_safety_recalls` | `services/collector-filings/public_corp_expansion.py` | Keyless REST JSON |
| 8 | Hugging Face / PyPI / GitHub Dev Adoption | `shared/utils/public_physical_dev.py` | `alt_series` (`hf_models`, `pypi_downloads`, `github_stars`) | `services/collector-macro/public_macro_expansion.py` | Keyless (optional `GITHUB_TOKEN`) |
| 9 | DOL H-1B LCA & State WARN Layoffs | `shared/utils/public_consumer_corp.py` | `workforce_signals` | `services/collector-filings/public_corp_expansion.py` | Optional `DOL_H1B_LCA_CSV_URL`, `STATE_WARN_CSV_URLS` |
| 10 | FCC ID & USPTO PatentsView | `shared/utils/public_consumer_corp.py` | `innovation_filings` | `services/collector-filings/public_corp_expansion.py` | Optional free `PATENTSVIEW_API_KEY`, `FCC_GRANTS_JSON_URL` |
| 11 | City Police Contracts (Socrata + MuckRock) | `shared/utils/public_accountability.py` | `municipal_surveillance_contracts` | `services/collector-civic/public_expansion.py` | Keyless REST JSON |
| 12 | EPA ECHO & DOL OSHA Enforcement | `shared/utils/public_accountability.py` | `environmental_safety_violations` | `services/collector-civic/public_expansion.py` | Keyless EPA ECHO + optional `OSHA_INSPECTIONS_JSON_URL` |
| 13 | IRS Form 990 Foundations (ProPublica) | `shared/utils/public_accountability.py` | `nonprofit_990_links` | `services/collector-civic/public_expansion.py` | Keyless REST JSON |
| 14 | USGS River Gauges & USDA Crops | `shared/utils/public_physical_dev.py` | `alt_series` (`usgs_water`, `usda_crops`) | `services/collector-macro/public_macro_expansion.py` | Keyless USGS + optional free `USDA_NASS_API_KEY` |
| 15 | DeFiLlama Stablecoins & Protocol Fees | `shared/utils/public_physical_dev.py` | `alt_series` (`defillama_stables`, `defillama_fees`) | `services/collector-macro/public_macro_expansion.py` | Keyless REST JSON |

API Gateway endpoints (`services/api_gateway/routes/public_data.py`):
- `GET /api/v1/public-data/overview`
- `GET /api/v1/public-data/ticker/{ticker}`
- `GET /api/v1/public-data/civic`
- `GET /api/v1/public-data/macro`
- `GET /api/v1/public-data/risk-radar`

### E. Wave 4–6 Free Public Data Expansion (14 Additional Feeds — 29 Total!)

Migration `0139_public_data_wave4_to_6` (`shared/db/migrate.py`, hash `1264f270f254a768` in `tests/migration_history.json`) + `shared/utils/public_liquidity_credit.py`, `shared/utils/public_cyber_health_infra.py`, `shared/utils/public_subsidies_trade.py` + `services/collector-macro/public_macro_wave4.py`, `services/collector-filings/public_corp_wave4.py`, `services/collector-civic/public_wave4.py` + `tests/test_public_data_wave4_to_6.py`:
- Treasury DTS (TGA/withheld taxes/debt interest) + NY Fed ON RRP/SRF/Primary Dealers + Net Dollar Liquidity calculation
- FDIC BankFind Call Reports & Failures + SEC Accounting Red Flags (`NT 10-K/Q`, `8-K 4.01/4.02/3.01` via `sec_slot()`)
- CISA KEV + HHS HIPAA Breaches + NRC Daily Nuclear Fleet Uptime + ClinicalTrials.gov v2 + Zillow/Redfin Housing
- FAA Corporate Jets / Airplanes.live Military ADS-B + NOAA Space Weather Kp / NHC Hurricanes / Submarine Cables + Statuspage Cloud/AI Outages
- USAspending CHIPS/IRA/DOE Grants & Loans + CMS Open Payments & Medicare Part D Spend + Trade.gov Sanctions / Congress.gov Bills / NLRB Union Drives

---

## 4. Concurrent Claude Work & Merge Boundaries

See `HANDOFF_FOR_CLAUDE.md` for full file-by-file ownership. Do not overwrite Claude's uncommitted backend/everyday files (`services/agents/*`, `services/enrichment/*`, `services/correlation/*`, `services/api_gateway/routes/everyday.py`, `reports/*pre-registration*`, `shared/utils/local_*.py`, `shared/utils/shock_select.py`, etc.).

---

## 5. Hard-Won Gotchas & Guardrail Invariants

- **Windows PowerShell 5.1**: Use `;` + `$LASTEXITCODE` (never `&&`/`||`). Use `python` (not `python3`).
- **Migration Fingerprint Guard**: Any new migration in `shared/db/migrate.py` needs its 16-hex SHA-256 hash in `tests/migration_history.json` (`hashlib.sha256(json.dumps(m["sql"], sort_keys=True).encode()).hexdigest()[:16]`).
- **Collector Dropped-Metrics Guard**: Any `services/collector-*/*.py` importing `dropped` MUST call `.rejected(...)` (`tests/test_collection_fixes_19_nov.py`).
- **Frontend Color Token Guard**: Zero raw Tailwind hue classes or `text-white`/`bg-white`/`border-white` in `.tsx` (`color_tokens.test.ts`).
- **Frontend Sidebar Guard**: Exact 16 viewer / 18 admin sidebar links in order (`sidebar_roles.test.tsx`).
- **Frontend Palette Sync**: `:root` hex values in `globals.css` must match `PALETTE_HEX` in `lib/palette.ts` (`ui_states.test.tsx`).
- **Next 16 Turbopack Fonts**: Never set a `weight` array on variable font `Newsreader` in `app/layout.tsx`.
- **Sandbox vs Docker / Next Build**: Run `docker compose` and `npm run build` outside the sandbox (`BypassSandbox: true`); keep `tsc`, `eslint`, `vitest`, `ruff`, and unit `pytest` sandboxed.

---

## 6. Deployment & Live Verification Status

Run on the Docker host when ready to push migration `0138` and restart all updated containers:

```powershell
docker compose run --rm migrator
docker compose --profile collectors up -d --build collector-civic collector-macro collector-filings api-gateway frontend
docker logs sentinel-civic 2>&1 | Select-Object -Last 40
docker logs sentinel-api-gateway 2>&1 | Select-Object -Last 40
```

Optional free API keys for `.env`: `EIA_API_KEY`, `FEC_API_KEY`, `PATENTSVIEW_API_KEY`, `USDA_NASS_API_KEY`, `GITHUB_TOKEN`, plus optional CSV/JSON URLs `CONGRESS_TRADES_JSON_URL`, `DOL_H1B_LCA_CSV_URL`, `STATE_WARN_CSV_URLS`, `FCC_GRANTS_JSON_URL`, `OSHA_INSPECTIONS_JSON_URL`.

---

## 7. Prioritized Next Roadmap (Pick Up Here on Laptop #2)

1. **Apply `0138_public_data_expansion` & Live-Verify First Collection Pass** — inspect `/api/v1/public-data/overview`, `/civic`, `/macro`, `/ticker/AXON`, and live pages with populated data.
2. **House Clerk PTR PDF Line-Item Extractor** — parse recent House PTR PDFs into exact `ticker`/`side`/`amount_range` so `detect_policy_catalyst_convergence` fires automatically on House trades.
3. **Remaining Frontend Polish** — compact `/scan`'s 26 filter pills into a clean bar, open primary TrackRecord tables by default on `/performance?view=record`, fix `StockStory.tsx` 136px heatstrip alignment, and render FINRA 12-period short interest in `OptionsHistory.tsx`.
4. **Clean Git Commit Split** — split Claude's backend/everyday commits, Antigravity's harness commit, frontend anti-slop overhaul commit, and 15-feed expansion commit cleanly before merging to `main`.
