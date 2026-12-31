# Sentinel — operational entry points.
#
# Two operating modes, because the full stack does not fit in memory at once:
#   analyst    ingestion + correlation + dashboard        ~24.2 GiB
#   reasoning  LLM swarm, collectors stopped              ~43.1 GiB
# See `make budget` for the measured ceilings.

SHELL := /bin/bash
COMPOSE := docker compose
COLLECTOR_SERVICES := collector-tradfi collector-crypto collector-prediction collector-radar \
	collector-filings collector-sar collector-ships collector-civic collector-ais collector-adsb \
	collector-geo collector-news collector-social collector-macro
AGENT_SERVICES := reasoning pattern-runner agents-fast agents-heavy \
	factor-model auto-trader alert-manager
.DEFAULT_GOAL := help

.PHONY: help setup preflight up analyst reasoning obs local-llm build down stop ps logs health bootstrap \
        budget backup restore test verify migrate psql redis clean nuke

help: ## Show available targets
	@echo ""
	@echo "SENTINEL OPERATIONS"
	@echo ""
	@grep -hE '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | \
	  awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-12s\033[0m %s\n",$$1,$$2}'
	@echo ""

# ── Setup ────────────────────────────────────────────────────────────────────
setup: ## First run: create .env and generate all secrets
	@test -f .env || cp .env.example .env
	@./scripts/preflight.sh --generate-secrets

preflight: ## Validate environment without starting anything
	@./scripts/preflight.sh

# ── Lifecycle ────────────────────────────────────────────────────────────────
up: analyst ## Alias for `analyst`

analyst: preflight ## Start ingestion + dashboard (default mode)
	$(COMPOSE) --profile agents stop $(AGENT_SERVICES)
	$(COMPOSE) --profile agents rm -f $(AGENT_SERVICES)
	$(COMPOSE) --profile collectors up -d
	@$(MAKE) --no-print-directory health

reasoning: preflight ## Start the LLM swarm (stops collectors — they do not co-fit)
	$(COMPOSE) --profile collectors stop $(COLLECTOR_SERVICES)
	$(COMPOSE) --profile collectors rm -f $(COLLECTOR_SERVICES)
	$(COMPOSE) --profile agents up -d
	@$(MAKE) --no-print-directory health

build: ## Rebuild every image, including the ones behind profiles
	@# `docker compose build` with no profiles builds 9 of the 30 images: a
	@# service behind a profile is not in the default set, so it is skipped
	@# silently. Twenty-one of them were last built days before the code they
	@# run, and nothing said so.
	@#
	$(COMPOSE) --profile collectors --profile agents --profile obs build
	@echo ""
	@echo "  Built every image in collectors, agents and obs."

obs: ## Add Prometheus + Grafana + Kafka UI to the running mode
	$(COMPOSE) --profile obs up -d

local-llm: ## Start the optional local model (also needs LOCAL_LLM=1 in .env)
	$(COMPOSE) --profile local-llm up -d ollama

stop: ## Stop containers, keep volumes
	$(COMPOSE) --profile collectors --profile agents --profile obs --profile local-llm stop

down: ## Remove containers, KEEP volumes (data survives)
	$(COMPOSE) --profile collectors --profile agents --profile obs --profile local-llm down

# ── Observation ──────────────────────────────────────────────────────────────
ps: ## Running services with memory headroom
	@$(COMPOSE) ps --format 'table {{.Name}}\t{{.State}}\t{{.Status}}'

logs: ## Tail logs (make logs S=api-gateway)
	@$(COMPOSE) logs -f --tail=120 $(S)

health: ## One-line health verdict per dependency
	@./scripts/health.sh

budget: ## Memory ceiling per operating mode vs the Docker VM
	@python -c "import yaml;d=yaml.safe_load(open('docker-compose.yml'));S=d['services'];\
p=lambda m:float(str(m)[:-1])*(1024 if str(m).upper().endswith('G') else 1);\
mem=lambda n:p(((S[n].get('deploy') or {}).get('resources') or {}).get('limits',{}).get('memory','0M'));\
sel=lambda pr:[n for n,s in S.items() if not s.get('profiles') or any(x in pr for x in s['profiles'])];\
[print(f'  {k:<22}{sum(mem(n) for n in sel(v))/1024:>7.2f} GiB   {len(sel(v))} services') for k,v in \
[('analyst',{'collectors'}),('analyst + obs',{'collectors','obs'}),('reasoning',{'agents'}),\
('reasoning + obs',{'agents','obs'}),('everything',{'collectors','agents','obs'})]]"

# ── Data ─────────────────────────────────────────────────────────────────────
backup: ## Snapshot Timescale, Neo4j, Redis and the audit ledger
	@./scripts/backup.sh

restore: ## Restore from a snapshot (make restore F=backups/2026-08-21T1200)
	@./scripts/restore.sh $(F)

bootstrap: ## Backfill real historical bars so the first run is not empty
	python scripts/bootstrap.py --days $(or $(DAYS),90)

migrate: ## Re-run database migrations
	$(COMPOSE) run --rm migrator

psql: ## Open a psql shell
	@$(COMPOSE) exec timescaledb psql -U $${POSTGRES_USER:-sentinel} -d $${POSTGRES_DB:-sentinel}

redis: ## Open a redis-cli shell
	@$(COMPOSE) exec redis redis-cli -a "$$(grep -E '^REDIS_PASSWORD=' .env | cut -d= -f2-)"

# ── Quality ──────────────────────────────────────────────────────────────────
test: ## Backend + frontend test suites
	PYTHONPATH=. python -m pytest tests/ -q
	cd frontend && node_modules/.bin/vitest run

verify: ## Full gate: types, tests, production build, compose validity
	cd frontend && node_modules/.bin/tsc --noEmit
	# Enum members and payload fields that do not exist raise only on the one
	# runtime path that touches them -- SecurityData.severity took enrichment
	# down while every test stayed green. Static, so it cannot be missed.
	PYTHONPATH=. python scripts/check_model_refs.py
	PYTHONPATH=. python -m pytest tests/ -q --tb=short
	cd frontend && node_modules/.bin/vitest run
	# `tsc` does not check the Server/Client Component boundary -- a component
	# using hooks without "use client" typechecks cleanly and fails only here,
	# which is exactly how a latent build break reached a docker build.
	cd frontend && SESSION_SECRET=build-only API_GATEWAY_KEY=build-only npm run build
	$(COMPOSE) --profile collectors --profile agents --profile obs config --quiet
	@echo "verify: all gates passed"

# ── Destructive ──────────────────────────────────────────────────────────────
clean: ## Remove stopped containers and dangling images
	$(COMPOSE) --profile collectors --profile agents --profile obs down --remove-orphans
	docker image prune -f

nuke: ## DESTROY ALL DATA — containers and volumes. Requires CONFIRM=yes
ifeq ($(CONFIRM),yes)
	$(COMPOSE) --profile collectors --profile agents --profile obs down -v
	@echo "All volumes destroyed."
else
	@echo "Refusing: this deletes every volume (Timescale, Neo4j, Redis, audit ledger)."
	@echo "Take a backup first, then re-run:  make nuke CONFIRM=yes"
	@exit 1
endif
