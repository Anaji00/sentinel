# CLAUDE.md

Sentinel: an event-driven market-intelligence platform. Collectors → Kafka → correlation, reasoning and an agent swarm
(free hosted models; local Ollama is optional and off) → TimescaleDB, Neo4j, Qdrant and Redis → a Next.js dashboard, plus a nightly cross-sectional factor
model that drives a **paper-trading** auto-trader (Alpaca paper account). Python 3.11 in `services/` and `shared/`,
TypeScript in `frontend/`, about 970 test files in `tests/`. See `README.md`, `GUIDE.md`, `DATA_PIPELINE.md` and
`MODEL_TRIALS.md` for depth; read them only when the task touches that area.

## Service boundaries

| Area | Code | Reads / writes |
|---|---|---|
| Ingestors | `services/collector-*` (profile `collectors`) | produce `events.raw.*`; Redis for poll state; some write TimescaleDB/Neo4j directly |
| Enrichment | `services/enrichment` | `events.raw.*` → `enriched.events`; TimescaleDB, Neo4j |
| Correlator | `services/correlation`, `services/pattern-runner` | `enriched.events` → `sentinel.correlations`; TimescaleDB, Neo4j, Qdrant (soft correlator) |
| Reasoning and agents | `services/reasoning`, `services/agents` (profile `agents`; also the factor model and `auto_trader.py`) | `sentinel.correlations`, `scenarios.generated`, `agents.*`; hosted models, TimescaleDB, Neo4j, Qdrant, Redis |
| Trader broker | `shared/broker/` (Alpaca paper, local paper) | used only by the auto-trader |
| API | `services/api_gateway` | TimescaleDB, Redis, Neo4j, Qdrant; serves the frontend |
| Frontend | `frontend/` (Next.js) | API gateway only |
| Workers | `services/alert_manager`, `dlq-worker` (`dead.letter`), `telemetry-worker`, `reporting` | TimescaleDB, Redis |
| Shared schemas | `shared/models/` (Pydantic events), `shared/kafka/` (`Topics` registry, serialization), `shared/db/` (`init.sql`, `migrate.py`) | imported by every service |

## Non-negotiables

- **Kafka schema changes are atomic.** A change to a topic's payload (a model in `shared/models/`, a service-local Pydantic payload, or a `Topics` constant) updates the producer *and* every consumer model in the same change. Find both sides with `grep -rn "Topics.<NAME>" services shared` first.
- **Every Python edit passes lint and its targeted tests before you finish.** The Stop hook enforces this (see Harness); don't end a task on a red gate.

## Commands

- Lint changed Python files: `python -m ruff check --select F,E9 <files>`. Use ruff **0.8.4** (the CI pin, already in the host Python); don't upgrade it or install other tools into the host Python.
- Model-reference check: `PYTHONPATH=. python scripts/check_model_refs.py`.
- Tests (host Python): `python -m pytest tests/ -q --tb=short`, or `python -m pytest tests/<file>.py -q --tb=short` for the files that cover the change.
- Typecheck frontend: `cd frontend && npm run typecheck` (mypy is installed but not configured or gated; don't use it as a gate).
- Compose validity: `docker compose --profile collectors --profile agents --profile obs config --quiet` (never without `--quiet`: it prints resolved secrets).
- Full gate: `make verify` (tsc, model-reference check, pytest, vitest, `next build`, compose config).
- Frontend only: `cd frontend && npm run typecheck && npm run lint && npm test`.
- Migrations: add a numbered step to `shared/db/migrate.py`, then apply it with
  `MSYS_NO_PATHCONV=1 docker exec -w /app sentinel-factor-model python shared/db/migrate.py`.
- Redeploy one service (code is bind-mounted read-only; a restart picks it up, a recreate also picks up `.env` and compose changes):
  `docker compose --profile agents --profile collectors up -d --no-build --force-recreate <service>`.
  Compose service names differ from container names (service `collector-tradfi` is container `sentinel-tradfi`).

## Environment gotchas (Windows host, Git Bash)

- Prefix `docker exec` with `MSYS_NO_PATHCONV=1` when an argument is a container path.
- Multi-line quoting in Bash heredocs breaks easily: write a script file with the Write tool, then run it.
- Containers have no `kill` or `ps`; signal a process with `python -c "import os,signal; os.kill(PID, signal.SIGTERM)"`.
- `docker logs --since` is unreliable here: pipe the full log through `grep`/`tail` instead.
- Redis and Postgres need credentials from `.env`. Reach them through the app (`from shared.db import get_redis`) or
  `psql -U "$POSTGRES_USER"` inside the container. Never print `.env` or `docker inspect` environment blocks.

## How to work

- **Find the root cause before patching.** Trace callers, consumers, schemas and tests of anything you change; grep every producer and consumer of a Kafka topic or Redis key before changing its shape.
- **Minimal diffs.** Change only what the task needs. Don't reformat, rename or rewrite comments in unrelated code. Match the surrounding comment density and idiom.
- **No placeholders.** Never leave `TODO`, `...` or "rest unchanged" in code.
- **Typed and validated.** No `Any` without a reason, return types on new functions, Pydantic models at every external boundary (HTTP, Kafka payloads, model output).
- **Keep pure logic apart from I/O.** Put pure functions in `shared/utils/<topic>.py`, put the service or job in `services/`, and give the pure part its own tests.
- **Never block the event loop.** Offload CPU-bound or synchronous I/O with `asyncio.to_thread` or an executor.
- **Read large files in targeted ranges** (`offset` and `limit`), and cap command output (`| tail -n 30`, `-q`).

## Invariants learned the hard way

- **Persist before publish.** A message that references a row (`correlation_id`, `scenario_id`) is sent only after that row is committed. Consumers check the row exists before spending inference on it.
- **Failures are counted, never silent.** Use `dropped(...)` or `swallowed(...)` from the shared telemetry utilities; a guard test scans for silent drops. A caught error must not be reported as success (counters, heartbeats, broadcasts).
- **Don't retry overload.** A local model's timeout means this host is saturated: don't retry it or resend the same long prompt to another local model.
  A hosted model's timeout means only that provider is busy: let it cool down and let the call move to the next hosted model its caller allows. The caller's
  plan in `shared/utils/llm_rotation.py` caps the requests and allows at most one wait and one more round; add no retry loop around it. Otherwise retry only malformed output.
- **Batch jobs bound their retries.** Contain each item's errors so one failure can't abort the run. Count attempts and park an item after a small limit.
- **Missing data is not "no filter."** When a live key (for example the monthly factor scores) is absent, fall back to the stored copy. Never treat an empty set as "everything qualifies".
- **Inference is the scarcest resource.** Every new model call states its trigger, a dedupe or cap, its admission check, and what consumes its output. Tier and grading gates apply to every producer of alerts.
- **Guard tests encode past incidents.** When one fails, fix the code or update the test deliberately with a comment explaining why. Never skip, delete or weaken a test to go green.

## Trading and data rules

- **Paper trading only.** The auto-trader trades the factor model's picks (book B1), never SPY, QQQ or index funds.
- Changes to sizing, caps, kill-switch or execution logic need explicit approval.
- **Free data only:** no paid feeds, and no new third-party packages when the standard library or existing dependencies suffice.
- **SEC requests** use `SEC_USER_AGENT` from `.env` and go through `sec_slot()` rate limiting.

## Safety

- Never hardcode or echo secrets; they live in `.env` (template: `.env.example`).
- Ask before anything destructive or hard to reverse: `git reset --hard`, `git clean`, `rm -rf`, dropping or truncating tables, deleting volumes (`make nuke`), or switching branches with uncommitted work.
- Commit only when asked.
- Don't hand-edit generated files or lockfiles (`package-lock.json`, `.next/`, `__generated__/`).

## Harness (`.claude/settings.json`, `.claude/hooks/`)

- `guard_paths.py` (before Read/Edit/Write/Grep) denies `.env` and `.env.*` (not `.env.example`), keys and credential files, and edits to lockfiles and generated output.
- `guard_bash.py` (before Bash/PowerShell) denies commands that print secrets and asks first for destructive git, file, database, volume and install commands, and for `git commit`/`git push`.
- `post_edit_lint.py` (after Edit/Write) runs ruff `F,E9` on the edited `.py` file and records every edited file for the session.
- `stop_gate.py` (on Stop) lints the session's edited Python files, runs the test files that reference them, runs `check_model_refs.py` and the contract suites when schemas, topics or Kafka code changed, and runs `tsc` and `vitest related` when the frontend changed. It blocks finishing until green, gives up after 3 tries and reports what is still red.
- A denied or failing hook is a finding, not an obstacle: fix the cause; don't route around it with another tool.

## Definition of done

1. Lint is clean on the changed Python files, and `tsc --noEmit` passes if the frontend changed.
2. The tests covering the changed path pass. If a public interface, topic payload or shared utility changed, the adjacent suites pass too (or the full suite).
3. If it is deployed, check the live logs or data for the expected effect; don't infer success from a green test alone.
4. Report a short changelog (files, failure modes fixed, edge cases), anything skipped or unverified, then a two-sentence plain-English summary.
