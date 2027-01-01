# AGENTS.md

Sentinel is an event-driven market-intelligence platform:
`collectors -> enrichment -> correlation -> reasoning/agents -> api_gateway -> frontend`,
backed by TimescaleDB, Neo4j, Qdrant, Redis, and local Ollama models, plus a nightly cross-sectional factor
model driving a **paper-trading** auto-trader (Alpaca paper account). Python 3.11 in `services/` and
`shared/`; TypeScript in `frontend/`; ~410 test files in `tests/`. Read `README.md`, `GUIDE.md`,
`DATA_PIPELINE.md`, or `MODEL_TRIALS.md` only when a task touches that area.

This file mirrors `CLAUDE.md` so Antigravity and Claude Code enforce the same contract.

## Service boundaries

| Area | Code | Reads / writes |
|---|---|---|
| Ingestors | `services/collector-*` (profile `collectors`) | produce `events.raw.*`; Redis for poll state; some write TimescaleDB/Neo4j directly |
| Enrichment | `services/enrichment` | `events.raw.*` -> `enriched.events`; TimescaleDB, Neo4j |
| Correlator | `services/correlation`, `services/pattern-runner` | `enriched.events` -> `sentinel.correlations`; TimescaleDB, Neo4j, Qdrant |
| Reasoning & agents | `services/reasoning`, `services/agents` (profile `agents`; factor model & `auto_trader.py`) | `sentinel.correlations`, `scenarios.generated`, `agents.*`; Ollama, TimescaleDB, Neo4j, Qdrant, Redis |
| Trader broker | `shared/broker/` (Alpaca paper, local paper) | used by the auto-trader and portfolio routes; paper by default |
| API gateway | `services/api_gateway` | TimescaleDB, Redis, Neo4j, Qdrant; serves the frontend |
| Frontend | `frontend/` (Next.js 16 / React 19) | API gateway only |
| Workers | `services/alert_manager`, `dlq-worker` (`dead.letter`), `telemetry-worker`, `reporting` | TimescaleDB, Redis |
| Shared schemas | `shared/models/`, `shared/kafka/` (`Topics`, serialization), `shared/db/` (`init.sql`, `migrate.py`) | imported by every service |

## Non-negotiables

- **Kafka schema changes are atomic.** Any change to a topic payload (a model in `shared/models/`, a service-local Pydantic payload, or a `Topics` constant) must update the producer *and* every consumer model in the same change, plus pass `scripts/check_model_refs.py` and the contract tests.
- **Trading safety is deterministic and paper-only.** In `services/agents/auto_trader.py` and `shared/broker/`, LLMs never size positions, bypass risk checks, or invoke live broker execution. Book B1 only (never SPY, QQQ, or index funds). Changes to sizing, caps, kill-switch, or execution logic require explicit user approval. Never target `https://api.alpaca.markets`.
- **Every edit passes lint and targeted tests before finishing.** The Stop gate enforces `ruff F,E9`, targeted `pytest`, contract checks, and `tsc --noEmit`. Do not finish on a red gate.
- **Never read, echo, or commit secrets.** `.env` and `.env.*` (except `.env.example`, `.env.sample`, `.env.template`), keys, and credential files are off-limits. Reach Postgres/Redis through the app or inside the container; never print `docker inspect` env blocks or `docker compose config` without `--quiet`.

## Commands (Windows PowerShell 5.1)

Use `python` (not `python3`) and `;` with `$LASTEXITCODE` checks (not `&&`).

- **Lint changed Python files** (CI pin `ruff 0.8.4` — do not upgrade or install into host Python):
  `python -m ruff check --select F,E9 <files>`
- **Model-reference check**:
  `$env:PYTHONPATH = "."; python scripts/check_model_refs.py`
- **Targeted tests** (unit / non-integration):
  `python -m pytest tests/<file>.py -q --tb=short`
- **Full Python suite**:
  `python -m pytest tests/ -q --tb=short`
- **Find Kafka topic producers & consumers**:
  `Get-ChildItem services,shared -Recurse -Filter *.py | Select-String "Topics\.<NAME>"`
- **Frontend typecheck / lint / tests** (do not gate with `mypy`):
  `Push-Location frontend; npm run typecheck; npm run lint; npm test; Pop-Location`
- **Frontend production build** (catches missing `"use client"`):
  `Push-Location frontend; $env:SESSION_SECRET = "build-only"; $env:API_GATEWAY_KEY = "build-only"; npm run build; Pop-Location`
- **Compose config validity** (always pass `--quiet` so secrets are never printed):
  `docker compose --profile collectors --profile agents --profile obs config --quiet`
- **Profiles** (`analyst` = `--profile collectors`, `reasoning` = `--profile agents` — they do not co-fit in RAM; add `--profile obs` for Prometheus/Grafana/Kafka UI).
- **Redeploy one service** (compose service names can differ from container names, e.g. `collector-tradfi` -> `sentinel-tradfi`):
  `docker compose --profile agents --profile collectors up -d --no-build --force-recreate <service>`
- **Migrations**: add a numbered step to `shared/db/migrate.py`, then apply with `docker compose run --rm migrator` (or in Git Bash: `MSYS_NO_PATHCONV=1 docker exec -w /app sentinel-factor-model python shared/db/migrate.py`).
- **Gotchas**: containers lack `kill`/`ps` (use Python `os.kill(PID, signal.SIGTERM)`); `docker logs --since` is unreliable on this host (pipe full logs to `Select-Object -Last` / `tail`).

## Engineering invariants

- **Root cause first, minimal diffs.** Trace callers, consumers, schemas, and tests before editing. Leave unrelated code and pre-existing uncommitted work untouched. No `TODO`, `...`, or placeholders.
- **Typed and validated; pure logic apart from I/O.** Put pure logic in `shared/utils/<topic>.py` with unit tests; keep services in `services/`. Add return types on new functions; avoid unmotivated `Any`. Use Pydantic at external boundaries.
- **Never block the event loop.** Offload CPU-bound or synchronous I/O via `asyncio.to_thread` or an executor.
- **Persist before publish.** Commit rows (`correlation_id`, `scenario_id`) before sending messages referencing them; consumers verify the row exists before spending inference.
- **Failures are counted, never silent.** Use `dropped(...)` or `swallowed(...)` from `shared/utils/quiet_failures.py`; never report a caught error as success.
- **Don't retry overload; bound batch retries.** A local model's timeout means host saturation: don't retry it or resend the prompt to another local model. After a hosted model's timeout, the call may move to the next hosted model within the limits in `shared/utils/llm_rotation.py`. Otherwise retry only malformed output. Contain per-item batch errors and park after a small retry limit.
- **Missing data is not "no filter."** Fall back to stored data when a live key is absent; never treat an empty set as "everything qualifies."
- **Inference is the scarcest resource.** Every new model call defines its trigger, dedupe/cap, admission check, and consumer.
- **Guard tests encode past incidents.** Fix the code or update the test deliberately with an explanatory comment; never skip, delete, weaken, or edit `.claude/hooks/known_failures.txt`.
- **Free data only; SEC via `sec_slot()`.** No paid feeds; no new third-party packages when stdlib/existing deps suffice.

## Safety & harness

- Ask before destructive or outward commands (`git commit`, `git push`, `git reset --hard`, `git clean`, `rm -rf`, `Remove-Item -Recurse`, SQL `DROP`/`TRUNCATE`/`DELETE`, `docker volume rm`, `docker system prune`, `make nuke`, switching branches with dirty files).
- Do not hand-edit lockfiles or generated output (`package-lock.json`, `yarn.lock`, `pnpm-lock.yaml`, `tsconfig.tsbuildinfo`, `next-env.d.ts`, `.next/`, `__generated__/`).
- Deterministic hooks live in `.agents/hooks.json` and `.agents/hooks/` and reuse pure validation/planning logic from `.claude/hooks/` (state is stored per session in `.agents/hooks/.state/`). Scoped glob rules live in `.agents/rules/`.
- A denied or failing hook is a finding, not an obstacle — fix the cause; never route around it with another tool.

## Definition of done

1. `ruff check --select F,E9` is clean on edited Python files; `tsc --noEmit` passes if `frontend/` changed.
2. Targeted tests (and `check_model_refs.py` + contract suites for schema/topic changes) pass.
3. For deployed changes, verify live logs/data rather than relying solely on unit tests.
4. Report a short changelog (files, failure modes fixed, edge cases), anything skipped/unverified, and a two-sentence plain-English summary.
