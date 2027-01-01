# Handoff for Claude — Frontend Overhaul, Live Audits & Harness Sync

> **Kept as a record, not current.** Written in December 2026 by another coding tool; branch names, page lists and "next steps" here are out of date.
> Start from [README.md](README.md) ("Where things stand") and [CLAUDE.md](CLAUDE.md) or [AGENTS.md](AGENTS.md). Section 5 of SENTINEL_SESSION_MEMORY.md (guard tests and gotchas) still helps.

**Date:** 2026-12-17  
**Author:** Antigravity  
**Scope:** Frontend-only overhaul (`frontend/`), Antigravity coding harness (`AGENTS.md`, `.agents/`), and Windows desktop launcher (`Sentinel.exe`, `tools/launcher/`). **Zero backend/Python pipeline files were modified** so there are no merge conflicts with your active backend work.

---

## 1. Current State (Verified & Live)

- **Frontend checks:**
  - `npm run typecheck` (`tsc --noEmit`): **0 errors**
  - `npm run lint` (`eslint`): **0 errors, 0 warnings**
  - `npm test` (`vitest run`): **123/123 files passed, 788/788 tests passed** (including `color_tokens.test.ts`, `sidebar_roles.test.tsx`, `ui_states.test.tsx`, `intelHub.test.tsx`, `money.test.ts`, and new `liveSeries.test.ts`)
  - `npm run build` (`next build`): **32/32 routes compiled cleanly**
- **Docker live state (`https://localhost/`):**
  - Rebuilt and restarted `sentinel-frontend` (and `sentinel-api_gateway` healthy) via `docker compose up -d --build frontend`.
  - Visually verified via authenticated headless browser screenshots at 1440×900 across `/`, `/morning`, `/hub`, `/calls`, `/stock/NVDA`, `/money`, `/watch`, and `/intel?view=sim` with **zero console errors**.
- **SSL cert (local Windows host):** `deploy/nginx/ssl/sentinel.crt` was trusted in Windows Current User Root store for local browser inspection.

---

## 2. File Ownership Boundaries (Zero Overlap With Your Dirty Files)

### Left 100% Untouched (Your Active Files)
- **All `services/**`, `shared/**`, `scripts/**`, `reports/**`, `tests/test_*.py` (except `tests/test_antigravity_hooks.py`)**
- **Your frontend files:**
  - `frontend/src/components/{HeadlineCheck,LocalMoney,PlatformHealth,ScanBoard,StockNumbers,SubjectBoard,WhatsComing,CountyJobs,LocalCompanies,LocalStakes,StockNumbersMore}.tsx`
  - `frontend/src/lib/{everyday,numbers,platformHealth,scan,subjects}.ts`
  - `frontend/src/__tests__/{everyday.test.ts,platformHealth.test.tsx,scan.test.ts,subjectBoard.test.tsx,stockNumbersMore.test.tsx}`

### New Files Created by Antigravity
- **Frontend pure helpers & tests:**
  - `frontend/src/lib/liveSeries.ts` — `mergeLiveSeries` (reverses newest-first WS ticks, dedupes, sorts chronologically, preserves base ref), `normalizeIvPct`, `isFeedSpam`, `humanizeFactText`
  - `frontend/src/__tests__/liveSeries.test.ts` — 9 unit tests covering `mergeLiveSeries`, `normalizeIvPct`, `isFeedSpam`, `humanizeFactText`, `extractPlainText` (React #31 object-child guard), `buildReceiptMarkdown`, and `format.ts` signed-zero / duration rollover fixes
- **Frontend components:**
  - `frontend/src/components/PortfolioChokepointRadar.tsx` — wires `GET /intel/portfolio-radar?tickers=...`
  - `frontend/src/components/ShockSimulator.tsx` — wires `GET /intel/situation-room` + `GET /intel/shock-simulator?shock=...&severity=...`
  - `frontend/src/components/SurveillanceAlphaBridge.tsx` — wires `GET /civic/vendor-watchlist`, `GET /civic/vendor-bridge/{ticker}`, `GET /civic/agency-scorecard`
  - `frontend/src/components/StockIntelHeader.tsx` — wires `GET /intel/stock-signals/{ticker}`, `GET /intel/timeline/{ticker}`, `GET /predictions/model/{ticker}` (90D close + Kalman trend SVG with event pins + plain-English Quick Read)
  - `frontend/src/components/StockDrawerBody.tsx` — code-split body dynamically loaded by `StockDrawer.tsx` only when `?t=TICKER` is present
  - `frontend/src/components/ui/CopyReceiptButton.tsx` — zero-dependency 1200×675 Canvas PNG + Reddit Markdown receipt generator
- **Windows desktop launcher:**
  - `Sentinel.exe` + `tools/launcher/{SentinelLauncher.cs,make_icon.py,build.ps1,sentinel.ico}`
- **Antigravity coding harness (mirrors `.claude/hooks/`):**
  - Already committed or tracked earlier: `AGENTS.md`, `.agents/rules/{kafka-contracts,trading-safety,frontend}.md`, `.agents/hooks/{_loader,guard_paths,guard_bash,post_edit_track,stop_gate}.py`, `.agents/hooks.json`, `tests/test_antigravity_hooks.py`

### Existing Frontend Files Modified by Antigravity
- **Shell, styling & framing:**
  - `frontend/src/app/layout.tsx` — self-hosted variable `Newsreader` (`--font-newsreader`, **no explicit `weight` array** — passing `weight` hits a Next 16.2.3 Turbopack `next/font/google` single-query bug)
  - `frontend/src/app/globals.css` — `--font-serif`, softer borders, `10px` radius, `.panel-hero`, `.panel-civic`, `.kpi-tile`, `.fade-in`, dark Leaflet overrides (all `:root` hex tokens checked by `ui_states.test.tsx` preserved)
  - `frontend/src/app/(dashboard)/layout.tsx` — centered editorial `max-w-6xl` canvas with generous padding
  - `frontend/src/components/ui/Header.tsx` & `HeaderSearch.tsx` — minimal calm header (single centered search, compact circular avatar `AL`, removed clipped email/ADMIN box, ticking clock, redundant `Ctrl K` badge, and 2xl telemetry strip)
  - `frontend/src/components/ui/Sidebar.tsx` & `frontend/src/__tests__/sidebar_roles.test.tsx` — separated `Watchlight` (`/watch`, `/money`), folded `Book`, `Radar`, and `Audit` so collapsed icon rail shows 7 core icons instead of 18 (all 16 viewer / 18 admin routes remain in DOM & exact test order)
  - `frontend/src/components/ui/PageHeader.tsx` — `font-serif` page titles + quiet inline `→` related links
  - `frontend/src/app/(dashboard)/{page,morning/page,hub/page,calls/page,intel/page,markets/page,performance/page,watch/page}.tsx` — removed nested `h-full overflow-y-auto` scrollers, added `Shock simulator` tab on `/intel`, tucked `OperatorConsole` under a disclosure on Home, framed `/morning` cleanly in `max-w-5xl`
- **Critical bug fixes & data hygiene:**
  - `frontend/src/lib/format.ts` — fixed signed negative zero (`-0.0`, `-$0.00`), `formatDuration(119.6)` rollover (`2m 00s`), cached `Intl.DateTimeFormat`
  - `frontend/src/app/api/proxy/[...path]/route.ts` — single session verify per request, streaming `res.body`, sanitized 502 error
  - `frontend/src/app/login/page.tsx` & `AuthShell.tsx` — scrollable short viewports, sanitized `?next=`, awaited `session.refresh()`
  - `frontend/src/components/{MarketCharts,charts/BondYieldsChart,charts/CryptoPriceChart,charts/EquitiesFlowChart}.tsx` — chronological `mergeLiveSeries`, dynamic Y-domain with true `0.0%` baseline on EquitiesFlowChart, calmed polling
  - `frontend/src/components/StockStory.tsx` — pixel-aligned closing-price SVG, earnings dots, and crosshair with heatstrip lanes
  - `frontend/src/components/FinancialAdvisorAdvice.tsx` — removed fake hardcoded SMA fallbacks (`+3.4%`/`+8.2%`/`+18.5%`), calmed polling
  - `frontend/src/components/TodayOverview.tsx` — borderless 3-column front page, 3-lens switcher (`Overview` | `Stocks` | `Money & Watch`), **fixed `ret_1d` decimal-ratio bug (`* 100`)**, tucked secondary panels into disclosures (~69% bloat reduction)
  - `frontend/src/components/FullStock.tsx`, `ThesisPanel.tsx`, `HeldBack.tsx`, `SourceFacts.tsx`, `OptionsHistory.tsx`, `StockRecords.tsx`, `TickerHero.tsx` — fixed P0 React #31 crash on `/stock/[ticker]`, lazy-mounted 4-tab Deep Dock, Call–Put IV Skew + FINRA `short_interest` tracks, plain-English copy
  - `frontend/src/components/IntelHub.tsx` — icon tablist, Situation Room lead banner, eliminated blank right column on `Morning Brief`, embedded `PortfolioChokepointRadar`, `ShockSimulator`, `StockIntelHeader`, and `SurveillanceAlphaBridge`
  - `frontend/src/components/FollowTheMoney.tsx` & `frontend/src/lib/money.ts` — fixed `"Goldman Sachs"` / `"JPMorgan Chase"` SVG label overlap, linked tickers to `/stock/<TICKER>`, added `SurveillanceAlphaBridge`
  - `frontend/src/components/CivicWatch.tsx` — removed duplicate 4-button bar above the sticky `Explore` tablist
  - `frontend/src/components/{CallsWorkspace,Connections,TrackRecord,ModelHealth,SignalAttribution,PaperTradingBook,BookReplay,PredictionMarketPanel,OilStocks,WatchStrip,MarketPulse,MoversBoard,CivicLegal,QuantRadarPanel,OsintThreatMatrix,IntelligenceFeed,AutoTradePanel,WhoIsWatching}.tsx`
  - `frontend/src/components/ui/{useDialog,Tabs,Button,Skeleton,CommandPalette,DataGrid,DeskFigures,Feedback}.tsx` + `frontend/src/lib/ui.ts`

---

## 3. Backend Issues Discovered Live (High-Leverage Fixes for You)

These came directly from live authenticated browser passes on `https://localhost/` and were mitigated defensively in the UI, but the root causes live in the backend:

1. **Federal Register antidumping notices mapped to bogus closed-end fund tickers (`/intel/morning-brief`):**
   - Antidumping/countervailing notices (steel racks, mattresses, solar cells, truck bed covers) are currently tagged to `PPLI`, `MXF`, and `KF` with `A1` badges and mid-word truncated titles (`"...People's Republic of Chi"`).
   - **Suggested fix:** Tighten entity/ticker matching for Federal Register rules (exclude closed-end country funds unless explicitly named, and truncate titles on word boundaries).
2. **Defense/intel primes unlinked in Watchlight Vendor Bridge (`/civic/vendor-watchlist` & `/civic/vendor-bridge/{ticker}`):**
   - `BAH`, `CACI`, `LDOS`, and `SAIC` currently return `agency_count: 0`, `federal_contracts_usd: 0.0`, `public_contract_momentum: 0.0`. Frontend now displays `—` ("Limited records linked") instead of misleading `$0.00`, but linking their USAspending awards would make the Watchlight × Markets bridge much stronger.
3. **Weak peer matches on `/stock/NVDA` (`"Similar business, by what each says it does"`):**
   - Currently surfaces `U` (Unity Software) and `AKAM` (Akamai) alongside `NVDA` instead of semiconductor peers (`AMD`, `AVGO`, `TSM`, `MRVL`, `INTC`).
4. **Raw quant feature slugs & truncated citations in `/case/{ticker}` (`SourceFacts`):**
   - Facts emit strings like `fil_change = 0.01416`, `comention mom 21 = -0.04214`, `ev alert drift 5 = -1`, `llm news 30 = -0.0133`, and truncated parentheticals like `(Scherbina & Schl`. Frontend now cleans these in `humanizeFactText()`, but emitting clean human labels upstream in the case builder would keep API consumers consistent too.
5. **`/predictions/model/{ticker}` `traits` & `/signals/matrix` `ret_1d` schema notes:**
   - `traits` is `Array<{ feature, rank, text }>` (now safely parsed in `StockIntelHeader.tsx` via `extractPlainText`).
   - `ret_1d` is a decimal ratio (`0.118` = `+11.8%`) whereas some other endpoints send percentage points; worth standardizing or documenting clearly in schemas.
6. **Contradictory regime wording between Home & Desk Hub:**
   - Home's `RegimeStrip` showed `"The chance that SPY just changed regime is 3%"` while `/intel/morning-brief` had `cusum_drift_detected: true` (`"Regime shift detected"`). Frontend renamed the Hub tile to `"Model error trend: Shifted vs. history"` to avoid contradicting SPY regime probability.

---

## 4. Guardrails to Keep Green When Touching Frontend

- **Semantic color tokens only (`color_tokens.test.ts`):** Never use raw Tailwind hue classes (`red-*`, `green-*`, `slate-*`, `cyan-*`, `purple-*`, etc.) or `text-white`/`bg-white`/`border-white` in `.tsx` files.
- **Theme palette sync (`ui_states.test.tsx`):** Do not change `:root` hex values for `--accent`, `--positive`, `--negative`, `--caution`, `--info`, `--bg-base`, `--bg-raised`, `--text-primary` in `globals.css` without updating `frontend/src/lib/palette.ts` (`PALETTE_HEX`).
- **Variable font in `app/layout.tsx`:** Keep `Newsreader` without an explicit `weight` array so Next 16 Turbopack doesn't fail `next/font/google` in Docker builds.
- **Role test (`sidebar_roles.test.tsx`):** All 16 viewer / 18 admin routes must stay rendered in `Sidebar` DOM order (folded `<details>` groups satisfy this while keeping the UI clean).
- **Exports checked by unit tests:** Keep `greeting`, `signedPct`, `sparkPoints` exported from `TodayOverview.tsx`, `onlyStopsSoFar` from `TrackRecord.tsx`, `autoTradeLine` from `AutoTradePanel.tsx`, and the 7 core tab labels in `IntelHub.tsx`.
