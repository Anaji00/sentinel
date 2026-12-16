---
trigger: glob
globs: "frontend/**"
description: "Next.js 16, React 19, TypeScript, Vitest, and API-gateway rules for the frontend."
---

# Frontend Rules

1. **Stack & boundary.** `frontend/` is Next.js 16 (App Router) + React 19 + TypeScript 5 + Tailwind CSS 4 + Vitest 4. Talk to `services/api_gateway` only — never connect directly to TimescaleDB, Neo4j, Qdrant, Redis, Kafka, or broker APIs.
2. **Server vs Client Component boundary.** Add `"use client"` at the top of any component using React hooks, event handlers, or browser APIs (e.g. Leaflet, `window`, `document`). `tsc --noEmit` does **not** catch missing `"use client"` directives — only `next build` does.
3. **No secrets in client bundles.** Never place API keys, session secrets, or credentials inside `NEXT_PUBLIC_*` variables or fallback literals in client code.
4. **Never hand-edit generated files or lockfiles.** Do not edit `frontend/package-lock.json`, `frontend/next-env.d.ts`, `frontend/tsconfig.tsbuildinfo`, `frontend/.next/`, or `frontend/src/__generated__/`. Update `package.json` or `tsconfig.json` and ask before running `npm install` / `npm ci`.
5. **Verification commands (PowerShell 5.1):**
   - Typecheck (required before finishing): `Push-Location frontend; npm run typecheck; Pop-Location`
   - Unit tests: `Push-Location frontend; npm test; Pop-Location` (or `node node_modules/vitest/vitest.mjs related --run --passWithNoTests <rel-files>`)
   - Lint: `Push-Location frontend; npm run lint; Pop-Location`
   - Production build (when changing component boundaries/routes):
     `Push-Location frontend; $env:SESSION_SECRET = "build-only"; $env:API_GATEWAY_KEY = "build-only"; npm run build; Pop-Location`
6. **Keep API types aligned.** When changing request/response shapes shared with `services/api_gateway`, keep `frontend/src/lib/` types and backend contract tests (`tests/test_frontend_contract_matches_the_server.py`, `tests/test_frontend_api_contract.py`) in sync.
