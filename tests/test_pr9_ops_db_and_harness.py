"""Unit tests for PR-9: Ops workers, DB pools, telemetry, Grafana & harness parity."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import numpy as np
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.alert_manager.formatters.telegram import format_intel_brief
from shared.kafka import Topics
from shared.models import AlertTier, CorrelationCluster
from shared.utils import heartbeat as hb


def _load_module(name: str, rel_path: str) -> Any:
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Pipe:
    def __init__(self, redis: "_FakeRedis") -> None:
        self.redis = redis
        self.ops: List[tuple[str, tuple[Any, ...], Dict[str, Any]]] = []

    def __getattr__(self, name: str) -> Any:
        def _record(*args: Any, **kwargs: Any) -> "_Pipe":
            self.ops.append((name, args, kwargs))
            return self

        return _record

    async def execute(self) -> List[Any]:
        out: List[Any] = []
        for name, args, kwargs in self.ops:
            if name == "zremrangebyscore":
                out.append(0)
            elif name == "zcard":
                key = args[0]
                out.append(len(self.redis.zsets.get(key, {})))
            elif name == "zadd":
                key, mapping = args[0], args[1]
                self.redis.zsets.setdefault(key, {}).update(mapping)
                out.append(len(mapping))
            elif name == "lpush":
                self.redis.lists.setdefault(args[0], []).insert(0, args[1])
                out.append(len(self.redis.lists[args[0]]))
            elif name == "ltrim":
                key, start, end = args
                self.redis.lists[key] = self.redis.lists.get(key, [])[start : end + 1]
                out.append(True)
            else:
                out.append(True)
        return out


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: Dict[str, Any] = {}
        self.zsets: Dict[str, Dict[str, float]] = {}
        self.lists: Dict[str, List[Any]] = {}
        self.raw = self

    def pipeline(self) -> _Pipe:
        return _Pipe(self)

    async def exists(self, key: str) -> int:
        return 1 if key in self.kv else 0

    async def get(self, key: str) -> Any:
        return self.kv.get(key)

    async def set(self, key: str, val: Any, ex: Optional[int] = None, nx: bool = False) -> bool:
        if nx and key in self.kv:
            return False
        self.kv[key] = val
        return True

    async def zrange(self, key: str, start: int, end: int, withscores: bool = False) -> List[Any]:
        items = sorted(self.zsets.get(key, {}).items(), key=lambda kv: kv[1])
        sliced = items if end == -1 else items[start : end + 1]
        return sliced if withscores else [m for m, _ in sliced]

    async def zrem(self, key: str, *members: Any) -> int:
        removed = 0
        bucket = self.zsets.get(key, {})
        for m in members:
            if bucket.pop(m, None) is not None:
                removed += 1
        return removed

    async def lrange(self, key: str, start: int, stop: int) -> List[Any]:
        items = self.lists.get(key, [])
        return items if stop == -1 else items[start : stop + 1]


def test_heartbeat_profile_aware_analyst_and_reasoning_modes() -> None:
    for comp in ("collector-sar", "collector-civic", "pattern-runner"):
        assert comp in hb.ALL_KNOWN_COMPONENTS

    # Healthy Analyst Mode (collectors + core live, agents profile offline) -> OPERATIONAL 1.0
    async def _check() -> None:
        analyst_redis = _FakeRedis()
        for comp in hb.ALL_KNOWN_COMPONENTS:
            if comp not in hb.AGENTS_PROFILE_COMPONENTS:
                await hb.touch_heartbeat(analyst_redis, comp)
        st = await hb.get_all_heartbeats_status(analyst_redis)
        assert st["detected_profile"] == "collectors"
        assert st["system_status"] == "OPERATIONAL"
        assert st["healthy_ratio"] == 1.0
        assert st["components"]["pattern-runner"]["status"] == "NOT_DEPLOYED"
        assert st["components"]["reasoning"]["status"] == "NOT_DEPLOYED"

        # Healthy Reasoning Mode (agents + core live, collectors profile offline) -> OPERATIONAL 1.0
        reasoning_redis = _FakeRedis()
        for comp in hb.ALL_KNOWN_COMPONENTS:
            if comp not in hb.COLLECTOR_PROFILE_COMPONENTS:
                await hb.touch_heartbeat(reasoning_redis, comp)
        st_agents = await hb.get_all_heartbeats_status(reasoning_redis)
        assert st_agents["detected_profile"] == "agents"
        assert st_agents["system_status"] == "OPERATIONAL"
        assert st_agents["healthy_ratio"] == 1.0
        assert st_agents["components"]["collector-sar"]["status"] == "NOT_DEPLOYED"
        assert st_agents["components"]["collector-civic"]["status"] == "NOT_DEPLOYED"

        # Explicit profile="all" counts offline components as OFFLINE, not NOT_DEPLOYED.
        st_all = await hb.get_all_heartbeats_status(analyst_redis, profile="all")
        assert st_all["detected_profile"] == "all"
        assert st_all["not_deployed_count"] == 0
        assert st_all["components"]["reasoning"]["status"] == "OFFLINE"

    asyncio.run(_check())


def test_alert_manager_slot_retention_webhook_delivery_and_store_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    am = _load_module("alert_manager_pr9", "services/alert_manager/main.py")
    redis = _FakeRedis()
    now_s = str(time.time())
    rule = "test_rule"
    rl_key = f"sentinel:alert:rate_limit:{rule}"
    del_key = am.AlertManager._DELIVERED_KEY.format(rule=rule)
    for i in range(am.RATE_LIMIT_MAX):
        member = f"{float(now_s) - i}"
        redis.zsets.setdefault(rl_key, {})[member] = float(now_s) - i
        redis.zsets.setdefault(del_key, {})[member] = 0.50 + i * 0.01

    cluster = CorrelationCluster(
        rule_id="R1",
        rule_name=rule,
        trigger_event_id="E1",
        alert_tier=AlertTier.CRITICAL,
        description="Test alert",
        entity_ids=["NVDA"],
        confidence_score=0.95,
        correlation_id="corr-12345678",
        detected_at=datetime.now(timezone.utc),
    )

    mgr = am.AlertManager(session=None, db_client=None, redis_client=redis)

    async def _noop_reading(*args: Any, **kwargs: Any) -> None:
        return None

    async def _fail_send(*args: Any, **kwargs: Any) -> bool:
        return False

    async def _ok_send(*args: Any, **kwargs: Any) -> bool:
        return True

    monkeypatch.setattr(am, "add_reading", _noop_reading)
    monkeypatch.setattr(am, "WEBHOOK_URL", "https://example.invalid/hook")
    monkeypatch.setattr(mgr, "_send_telegram", _fail_send)
    monkeypatch.setattr(mgr, "_send_webhook", _fail_send)

    # Failed outbound send MUST NOT evict the weakest existing slot.
    asyncio.run(mgr.handle_correlation(cluster))
    assert len(redis.zsets[del_key]) == am.RATE_LIMIT_MAX
    assert len(redis.zsets[rl_key]) == am.RATE_LIMIT_MAX
    assert json.loads(redis.lists[am.ALERT_LOG_KEY][0])["delivered"] is False

    # Webhook-only success DOES evict weakest slot and marks delivered=True.
    monkeypatch.setattr(mgr, "_send_webhook", _ok_send)
    asyncio.run(mgr.handle_correlation(cluster))
    assert len(redis.zsets[del_key]) == am.RATE_LIMIT_MAX
    assert 0.50 not in redis.zsets[del_key].values()
    assert 0.95 in redis.zsets[del_key].values()
    assert json.loads(redis.lists[am.ALERT_LOG_KEY][0])["delivered"] is True

    # handle_intel_brief treats webhook-only send as delivered & deduplicated.
    monkeypatch.setattr(mgr, "_send_telegram", _fail_send)
    monkeypatch.setattr(mgr, "_send_webhook", _ok_send)
    brief = {"agent_run_id": "run-1", "computed_severity": 4, "brief": {"headline_summary": "Headline"}}
    asyncio.run(mgr.handle_intel_brief(brief))
    assert "alert:sent:intel_brief:run-1" in redis.kv
    assert json.loads(redis.lists[am.ALERT_LOG_KEY][0])["delivered"] is True

    # _store_unreachable distinguishes transient store errors from bad payloads.
    assert am._store_unreachable(ConnectionError("refused")) is True
    assert am._store_unreachable(asyncio.TimeoutError()) is True
    assert am._store_unreachable(ValueError("bad json")) is False


def test_format_intel_brief_escapes_float_severity_and_handles_none() -> None:
    msg = format_intel_brief({"computed_severity": 3.5, "brief": {"headline_summary": "Test", "entities": [None, {"name": "ACME", "type": "ORG"}]}})
    assert "3\\.5/5" in msg
    assert "ACME" in msg

    empty_msg = format_intel_brief(None)  # type: ignore[arg-type]
    assert "Intel Brief" in empty_msg
    assert "Severity: 3/5" in empty_msg


def test_db_clients_timeouts_close_and_atomic_migration(monkeypatch: pytest.MonkeyPatch) -> None:
    import shared.db as db_mod

    # RedisClient preserves docker hostname and configures timeouts + close().
    captured_redis: Dict[str, Any] = {}
    closed_flags: List[str] = []

    class _FakeAioRedis:
        async def aclose(self) -> None:
            closed_flags.append("redis")

    def _fake_from_url(url: str, **kwargs: Any) -> _FakeAioRedis:
        captured_redis["url"] = url
        captured_redis["kwargs"] = kwargs
        return _FakeAioRedis()

    monkeypatch.setenv("REDIS_URL", "redis://redis:6379/0")
    monkeypatch.setattr(db_mod.aioredis, "from_url", _fake_from_url)
    rc = db_mod.RedisClient()
    assert captured_redis["url"] == "redis://redis:6379/0"
    assert captured_redis["kwargs"]["socket_connect_timeout"] == 5.0
    assert captured_redis["kwargs"]["socket_timeout"] == 10.0
    assert captured_redis["kwargs"]["health_check_interval"] == 30
    asyncio.run(rc.close())
    assert "redis" in closed_flags

    # Neo4jClient passes timeouts and resets _driver = None even if close() raises.
    class _BrokenDriver:
        async def close(self) -> None:
            raise RuntimeError("close error")

    nc = db_mod.Neo4jClient()
    nc._driver = _BrokenDriver()
    with pytest.raises(RuntimeError):
        asyncio.run(nc.close())
    assert nc._driver is None

    # TimescaleClient execute_migration_tx runs DDL + schema_migrations inside one transaction.
    events: List[Any] = []

    class _Tx:
        async def __aenter__(self) -> "_Tx":
            events.append("tx_enter")
            return self

        async def __aexit__(self, *args: Any) -> bool:
            events.append("tx_exit")
            return False

    class _Conn:
        def transaction(self) -> _Tx:
            return _Tx()

        async def execute(self, sql: str, *args: Any) -> None:
            events.append((sql, args))

    class _Acquire:
        async def __aenter__(self) -> _Conn:
            return _Conn()

        async def __aexit__(self, *args: Any) -> bool:
            return False

    class _Pool:
        def acquire(self) -> _Acquire:
            return _Acquire()

        async def close(self) -> None:
            events.append("pool_close")

    tc = db_mod.TimescaleClient()
    tc._pool = _Pool()
    asyncio.run(tc.execute_migration_tx("CREATE TABLE t(id int);", "9999_test"))
    assert events == [
        "tx_enter",
        ("CREATE TABLE t(id int);", ()),
        ("INSERT INTO schema_migrations (version) VALUES ($1);", ("9999_test",)),
        "tx_exit",
    ]
    asyncio.run(tc.close())
    assert tc._pool is None
    assert "pool_close" in events

    # docker-compose.yml timescaledb max_connections raised to 100.
    dc = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    cmd = str(dc["services"]["timescaledb"]["command"])
    assert "-c max_connections=100" in cmd


def test_drift_scheduler_cooldown_and_telemetry_dedupe(monkeypatch: pytest.MonkeyPatch) -> None:
    ds_mod = _load_module("drift_scheduler_pr9", "services/telemetry-worker/drift_scheduler.py")
    np.random.seed(42)
    base = list(np.random.normal(0.2, 0.05, size=100))
    curr = list(np.random.normal(0.7, 0.05, size=100))

    class _ListRedis(_FakeRedis):
        async def lrange(self, key: str, start: int, stop: int) -> List[Any]:
            return [str(x) for x in (base if "baseline" in key else curr)]

    sent: List[Any] = []

    class _Prod:
        async def send(self, topic: str, msg: Any, key: Optional[str] = None) -> None:
            sent.append((topic, msg, key))

    redis = _ListRedis()
    sched = ds_mod.ModelDriftScheduler(redis_client=redis, producer=_Prod(), check_interval_sec=3600)
    r1 = asyncio.run(sched.check_model_drift())
    r2 = asyncio.run(sched.check_model_drift())
    assert r1["retrain_dispatched"] is True
    assert r2["retrain_dispatched"] is False
    assert len(sent) == 1 and sent[0][0] == Topics.RULES_FEEDBACK

    # Separate instance respects Redis cooldown key.
    sched2 = ds_mod.ModelDriftScheduler(redis_client=redis, producer=_Prod(), check_interval_sec=3600)
    r3 = asyncio.run(sched2.check_model_drift())
    assert r3["retrain_dispatched"] is False
    assert len(sent) == 1

    # Kill switch disables dispatch.
    monkeypatch.setattr(ds_mod, "DRIFT_RETRAIN_ENABLED", False)
    sched3 = ds_mod.ModelDriftScheduler(redis_client=_ListRedis(), producer=_Prod(), check_interval_sec=3600)
    r4 = asyncio.run(sched3.check_model_drift())
    assert r4["retrain_dispatched"] is False

    # telemetry-worker/main.py uses _message_time(message) and WHERE NOT EXISTS dedupe.
    tw_src = (ROOT / "services" / "telemetry-worker" / "main.py").read_text(encoding="utf-8")
    assert "WHERE NOT EXISTS" in tw_src
    assert "IS NOT DISTINCT FROM $2" in tw_src
    assert "_message_time(message)" in tw_src


def test_ollama_dashboard_p95_selector_fixed() -> None:
    dash = json.loads((ROOT / "deploy" / "grafana" / "dashboards" / "ollama_dashboard.json").read_text(encoding="utf-8"))
    expr = dash["panels"][1]["targets"][0]["expr"]
    assert expr == "sentinel_ollama_latency_seconds_p95"


def test_harness_parity_guards_and_stop_gate(tmp_path: Path) -> None:
    guard_paths = _load_module("claude_guard_paths_pr9", ".claude/hooks/guard_paths.py")
    guard_bash = _load_module("claude_guard_bash_pr9", ".claude/hooks/guard_bash.py")
    ag_stop = _load_module("ag_stop_gate_pr9", ".agents/hooks/stop_gate.py")

    for target in (".agents/hooks/stop_gate.py", ".agents/hooks.json"):
        v = guard_paths.check("Edit", {}, target, target)
        assert v and v[0] == "ask", target

    for cmd in (
        "cat server.pem",
        "cat id.key",
        "cat prod.env",
        "cat credentials.json",
        "cat ~/.pgpass",
        "cat secrets.yaml",
        "Get-Content env:",
        'python -c "import os; print(os.environ)"',
    ):
        v = guard_bash.check_command(cmd)
        assert v and v[0] == "deny", (cmd, v)

    v_ask = guard_bash.check_command("sed -i 's/a/b/' .agents/hooks.json")
    assert v_ask and v_ask[0] == "ask"

    # Antigravity stop_gate requires vitest alongside tsc.
    fe_file = tmp_path / "frontend" / "src" / "app" / "page.tsx"
    fe_file.parent.mkdir(parents=True)
    fe_file.write_text("export default function Page() { return null; }\n", encoding="utf-8")
    tsc_bin = tmp_path / "frontend" / "node_modules" / "typescript" / "bin" / "tsc"
    tsc_bin.parent.mkdir(parents=True)
    tsc_bin.write_text("", encoding="utf-8")
    failures, _ = ag_stop.run_gate(tmp_path, ["frontend/src/app/page.tsx"])
    assert any("frontend tooling missing" in f for f in failures)

    # Confirm vitest related invocation when both binaries exist.
    vitest_bin = tmp_path / "frontend" / "node_modules" / "vitest" / "vitest.mjs"
    vitest_bin.parent.mkdir(parents=True)
    vitest_bin.write_text("", encoding="utf-8")
    calls: List[List[str]] = []
    orig_run = ag_stop._run_cmd
    ag_stop._run_cmd = lambda cmd, cwd, timeout, env=None: (calls.append(list(cmd)) or (0, ""))
    try:
        failures2, _ = ag_stop.run_gate(tmp_path, ["frontend/src/app/page.tsx"])
    finally:
        ag_stop._run_cmd = orig_run
    assert failures2 == []
    assert any("related" in c and "--passWithNoTests" in c for c in calls)
    # Keep SimpleNamespace imported check clean if unused? No unused import!
    _ = SimpleNamespace
