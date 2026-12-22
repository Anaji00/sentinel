"""Unit and static contract tests for PR-5: infra mode-switch, bootstrap, .env.example, and compose deps."""
from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

yaml = pytest.importorskip("yaml")

ROOT = Path(__file__).resolve().parents[1]


def test_bootstrap_uses_execute_without_transaction(monkeypatch):
    from shared.db import bootstrap

    db = SimpleNamespace(
        query=AsyncMock(return_value=[{"ready": False}]),
        execute=AsyncMock(),
        execute_without_transaction=AsyncMock(),
    )
    monkeypatch.setattr(bootstrap, "get_timescale", AsyncMock(return_value=db))

    asyncio.run(bootstrap.bootstrap_database())
    db.execute.assert_not_awaited()
    assert db.execute_without_transaction.await_count == 1
    sql_arg = db.execute_without_transaction.await_args.args[0]
    assert "CREATE TABLE" in sql_arg


def test_env_example_is_complete_and_sanitized():
    import re

    env_path = ROOT / ".env.example"
    assert env_path.is_file()
    entries = {}
    for line in env_path.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        entries[k] = v

    required_secrets = {
        "API_GATEWAY_KEY", "SESSION_SECRET", "ADMIN_PASSWORD",
        "POSTGRES_PASSWORD", "NEO4J_PASSWORD", "REDIS_PASSWORD",
        "GRAFANA_ADMIN_PASSWORD", "METRICS_TOKEN",
    }
    required_plain = {"POSTGRES_USER", "POSTGRES_DB", "NEO4J_USER", "ADMIN_EMAIL", "SENTINEL_ENV"}
    compose_text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    compose_vars = set(re.findall(r"\$\{([A-Z0-9_]+)(?:[:?\-][^}]*)?\}", compose_text))

    assert required_secrets.issubset(entries)
    assert required_plain.issubset(entries)
    assert compose_vars.issubset(entries), sorted(compose_vars - set(entries))
    for k in required_secrets:
        assert entries[k] == "", f".env.example must leave {k} blank"
    assert entries.get("BROKER_TYPE") == "paper"
    assert "TRUSTED_PROXY_CIDRS" in entries
    assert "DATABASE_URL" in entries and "REDIS_URL" in entries
    assert "://api.alpaca.markets" not in env_path.read_text(encoding="utf-8")


def test_makefile_mode_switch_never_downs_full_profile():
    mk = (ROOT / "Makefile").read_text(encoding="utf-8")
    assert "COLLECTOR_SERVICES :=" in mk
    assert "AGENT_SERVICES :=" in mk
    assert "--profile collectors down" not in mk
    assert "--profile agents down" not in mk
    assert "$(COMPOSE) --profile agents stop $(AGENT_SERVICES)" in mk
    assert "$(COMPOSE) --profile agents rm -f $(AGENT_SERVICES)" in mk
    assert "$(COMPOSE) --profile collectors stop $(COLLECTOR_SERVICES)" in mk
    assert "$(COMPOSE) --profile collectors rm -f $(COLLECTOR_SERVICES)" in mk


def test_sentinel_launcher_safety_and_locking_invariants():
    cs = (ROOT / "tools/launcher/SentinelLauncher.cs").read_text(encoding="utf-8")
    assert "compose --profile agents down" not in cs
    assert "compose --profile collectors down" not in cs
    assert "CollectorServiceArgs" in cs
    assert "AgentServiceArgs" in cs
    assert "_isRefreshing" in cs
    assert "lock (outLock)" in cs and "lock (errLock)" in cs
    assert 'Process.Start("explorer.exe", "\\"" + _repoRoot + "\\"")' in cs


def test_compose_migrator_deps_healthcheck_and_replay_mount():
    doc = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = doc["services"]

    fm = services["factor-model"]
    assert "SENTINEL_SERVICE=factor-engine" in (fm.get("environment") or [])
    assert any("scripts/healthcheck.py" in v for v in (fm.get("volumes") or []))
    assert "/app/scripts/healthcheck.py" in " ".join((fm.get("healthcheck") or {}).get("test") or [])

    tw = services["telemetry-worker"]
    assert any("scripts/replay_crisis.py" in v for v in (tw.get("volumes") or []))

    for svc in (
        "correlation", "collector-tradfi", "collector-filings", "collector-civic",
        "pattern-runner", "collector-macro", "api-gateway", "agents-fast",
        "agents-heavy", "factor-model", "auto-trader", "alert-manager",
        "dlq-worker", "telemetry-worker",
    ):
        deps = services[svc].get("depends_on") or {}
        assert deps.get("migrator", {}).get("condition") == "service_completed_successfully", svc

    for svc in ("collector-filings", "collector-sar", "collector-civic"):
        deps = services[svc].get("depends_on") or {}
        assert deps.get("kafka", {}).get("condition") == "service_healthy", svc
        assert deps.get("redis", {}).get("condition") == "service_healthy", svc

    assert services["dlq-worker"]["depends_on"]["redis"]["condition"] == "service_healthy"
