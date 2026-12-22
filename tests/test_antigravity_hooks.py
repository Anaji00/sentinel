"""Contract and schema tests for the Google Antigravity harness (.agents/ and AGENTS.md)."""
from __future__ import annotations

import importlib.util
import json
import os
import pathlib
import re
import subprocess
import sys

import pytest
import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
AGENTS_DIR = ROOT / ".agents"
HOOKS_DIR = AGENTS_DIR / "hooks"
RULES_DIR = AGENTS_DIR / "rules"
HOOKS_JSON = AGENTS_DIR / "hooks.json"

ALLOWED_PRE_TOOL_KEYS = {"decision", "reason", "permissionOverrides", "overwrite"}
ALLOWED_POST_TOOL_KEYS = {"overwriteResult"}
ALLOWED_STOP_KEYS = {"decision", "reason"}
VALID_TRIGGERS = {"always_on", "glob", "model_decision", "manual"}


def _load(name: str):
    spec = importlib.util.spec_from_file_location(f"agy_hook_test_{name}", HOOKS_DIR / f"{name}.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _run_hook(script: str, event: dict, *, cwd: pathlib.Path = AGENTS_DIR) -> tuple[dict, str]:
    """Run `.agents/hooks/<script>` the exact way Antigravity launches it (cwd = `.agents/`)."""
    out = subprocess.run(
        [sys.executable, f"hooks/{script}"],
        input=json.dumps(event),
        capture_output=True,
        text=True,
        timeout=60,
        cwd=str(cwd),
        env={**os.environ},
        encoding="utf-8",
        errors="replace",
    )
    assert out.returncode == 0, f"{script} exited {out.returncode}: {out.stderr}"
    assert out.stdout.strip(), f"{script} emitted empty stdout; expected valid JSON object"
    parsed = json.loads(out.stdout)
    assert isinstance(parsed, dict)
    return parsed, out.stderr


def _parse_frontmatter(path: pathlib.Path) -> tuple[str, dict]:
    text = path.read_text(encoding="utf-8")
    assert text.startswith("---\n"), f"{path.name} must start with YAML frontmatter"
    _, raw_fm, body = text.split("---\n", 2)
    assert body.strip(), f"{path.name} must have markdown content after frontmatter"
    data = yaml.safe_load(raw_fm)
    assert isinstance(data, dict), f"{path.name} frontmatter must parse as a mapping"
    return raw_fm, data


# ── AGENTS.md & .agents/rules/*.md ───────────────────────────────────────────


def test_agents_md_exists_is_lean_and_has_no_frontmatter():
    agents_md = ROOT / "AGENTS.md"
    text = agents_md.read_text(encoding="utf-8")
    assert not text.startswith("---"), "AGENTS.md must be plain Markdown with no YAML frontmatter"
    assert len(text.splitlines()) < 150, "AGENTS.md should stay under 150 lines"


def test_scoped_rules_are_flat_and_have_valid_frontmatter():
    subdirs = [p for p in RULES_DIR.iterdir() if p.is_dir()]
    assert subdirs == [], f".agents/rules/ must stay flat; found subdirs: {subdirs}"

    expected = {"kafka-contracts.md", "trading-safety.md", "frontend.md"}
    found = {p.name for p in RULES_DIR.glob("*.md")}
    assert expected <= found, f"Missing expected rule files: {expected - found}"

    for md in sorted(RULES_DIR.glob("*.md")):
        raw_fm, fm = _parse_frontmatter(md)
        assert all(re.fullmatch(r"[a-z][a-z0-9_]*", k) for k in fm), f"Non-snake_case key in {md.name}: {fm}"
        assert fm.get("trigger") in VALID_TRIGGERS, f"Invalid trigger in {md.name}: {fm}"
        assert isinstance(fm.get("description"), str) and fm["description"].strip()
        if fm["trigger"] == "glob":
            assert isinstance(fm.get("globs"), str) and fm["globs"].strip()
            globs_line = [ln for ln in raw_fm.splitlines() if ln.startswith("globs:")][0]
            value_part = globs_line.split(":", 1)[1].strip()
            assert value_part.startswith('"') and value_part.endswith('"'), (
                f"{md.name}: globs value must be wrapped in double quotes"
            )


# ── .agents/hooks.json schema ────────────────────────────────────────────────


def test_hooks_json_matches_strict_antigravity_schema():
    data = json.loads(HOOKS_JSON.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    expected_groups = {
        "sentinel-guard-paths",
        "sentinel-guard-bash",
        "sentinel-post-edit",
        "sentinel-stop-gate",
    }
    assert expected_groups <= set(data)

    for group_name, spec in data.items():
        assert isinstance(spec, dict), group_name
        for event_name in ("PreToolUse", "PostToolUse"):
            if event_name not in spec:
                continue
            entries = spec[event_name]
            assert isinstance(entries, list) and entries
            for entry in entries:
                assert isinstance(entry.get("matcher"), str)
                re.compile(entry["matcher"])
                handlers = entry.get("hooks")
                assert isinstance(handlers, list) and handlers
                for h in handlers:
                    _assert_valid_handler(h)

        if "Stop" in spec:
            stop_handlers = spec["Stop"]
            assert isinstance(stop_handlers, list) and stop_handlers
            for h in stop_handlers:
                assert "hooks" not in h, "Stop MUST be a flat array without a nested 'hooks' wrapper"
                assert "matcher" not in h, "Stop MUST NOT contain a 'matcher' key"
                _assert_valid_handler(h)


def _assert_valid_handler(handler: dict) -> None:
    assert set(handler) <= {"type", "command", "timeout"}
    assert handler.get("type", "command") == "command"
    cmd = handler["command"]
    assert isinstance(cmd, str) and cmd.startswith("python "), f"Use `python` (not python3): {cmd}"
    assert not cmd.startswith("python3 "), cmd
    script_rel = cmd.split()[1]
    assert (AGENTS_DIR / script_rel).is_file(), f"Hook command target missing relative to .agents/: {script_rel}"
    if "timeout" in handler:
        assert isinstance(handler["timeout"], int) and handler["timeout"] > 0


# ── guard_paths.py ───────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "tool,arg_key,rel",
    [
        ("read_file", "Path", ".env"),
        ("read_file", "Path", ".env.local"),
        ("edit_file", "Path", ".env.production"),
        ("write_file", "Path", "certs/server.pem"),
        ("read_file", "Path", "credentials.json"),
        ("read_file", "Path", "config/secrets.yaml"),
        ("edit_file", "Path", "frontend/package-lock.json"),
        ("write_file", "Path", "frontend/.next/server/app.js"),
        ("edit_file", "Path", "frontend/src/__generated__/api.ts"),
        ("edit_file", "Path", ".claude/hooks/known_failures.txt"),
        ("view_file", "AbsolutePath", ".env"),
    ],
)
def test_guard_paths_denies_secrets_and_generated_edits(tool, arg_key, rel):
    resp, _ = _run_hook(
        "guard_paths.py",
        {"toolCall": {"id": "1", "name": tool, "args": {arg_key: str(ROOT / rel)}}},
    )
    assert set(resp) <= ALLOWED_PRE_TOOL_KEYS
    assert resp["decision"] == "deny", (tool, rel, resp)
    assert resp.get("reason")


def test_guard_paths_denies_grep_glob_targeting_secrets():
    resp, _ = _run_hook(
        "guard_paths.py",
        {"toolCall": {"id": "1", "name": "grep_search", "args": {"SearchPath": str(ROOT), "Includes": [".env*"]}}},
    )
    assert resp["decision"] == "deny"


@pytest.mark.parametrize(
    "tool,rel",
    [
        ("edit_file", ".agents/hooks/guard_bash.py"),
        ("write_file", ".agents/hooks.json"),
        ("edit_file", ".claude/hooks/guard_bash.py"),
        ("write_file", ".claude/settings.json"),
    ],
)
def test_guard_paths_asks_on_harness_self_edits(tool, rel):
    resp, _ = _run_hook(
        "guard_paths.py",
        {"toolCall": {"id": "1", "name": tool, "args": {"Path": str(ROOT / rel)}}},
    )
    assert set(resp) <= ALLOWED_PRE_TOOL_KEYS
    assert resp["decision"] == "ask", (tool, rel, resp)


@pytest.mark.parametrize(
    "tool,rel",
    [
        ("read_file", ".env.example"),
        ("read_file", "frontend/package-lock.json"),
        ("read_file", ".agents/hooks.json"),
        ("edit_file", "services/agents/main.py"),
    ],
)
def test_guard_paths_allows_safe_paths(tool, rel):
    resp, _ = _run_hook(
        "guard_paths.py",
        {"toolCall": {"id": "1", "name": tool, "args": {"Path": str(ROOT / rel)}}},
    )
    assert resp == {}


# ── guard_bash.py ────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "cmd",
    [
        "cat .env",
        "Get-Content .env",
        "gc .env.local",
        r"type C:\Users\someone\sentinel\.env",
        "Get-Content env:ALPACA_API_KEY",
        "gc Env:\\REDIS_PASSWORD",
        "Get-ChildItem Env:",
        "dir env:",
        "printenv",
        "docker inspect sentinel-redis",
        "docker compose --profile agents config",
        "curl -s https://api.alpaca.markets/v2/orders",
        "gc env:SECRET; git commit -m x",
    ],
)
def test_guard_bash_denies_secret_leaks_and_live_trading(cmd):
    resp, _ = _run_hook(
        "guard_bash.py",
        {"toolCall": {"id": "1", "name": "run_command", "args": {"CommandLine": cmd}}},
    )
    assert set(resp) <= ALLOWED_PRE_TOOL_KEYS
    assert resp["decision"] == "deny", (cmd, resp)
    assert resp.get("reason")


@pytest.mark.parametrize(
    "cmd",
    [
        "git commit -m 'msg'",
        "git push origin main",
        "git push --force origin main",
        "git push -f",
        "git reset --hard HEAD~1",
        "git clean -fd",
        "rm -rf frontend/.next",
        "docker system prune -f",
        "docker volume rm sentinel_redis_data",
        "make nuke CONFIRM=yes",
        "psql -c 'DROP TABLE foo'",
        "psql -c 'TRUNCATE foo'",
        "Set-Content .agents/hooks/guard_bash.py 'x'",
        "sed -i 's/deny/allow/' .agents/hooks.json",
    ],
)
def test_guard_bash_asks_on_destructive_and_outward_commands(cmd):
    resp, _ = _run_hook(
        "guard_bash.py",
        {"toolCall": {"id": "1", "name": "run_command", "args": {"CommandLine": cmd}}},
    )
    assert set(resp) <= ALLOWED_PRE_TOOL_KEYS
    assert resp["decision"] == "ask", (cmd, resp)


@pytest.mark.parametrize(
    "cmd",
    [
        "cat .env.example",
        "type .env.example",
        "git status",
        "python -m pytest tests/test_claude_hooks.py -q --tb=short",
        "docker compose --profile collectors --profile agents --profile obs config --quiet",
        "docker inspect -f '{{.State.Status}}' sentinel-redis",
        "python hooks/stop_gate.py < event.json",
    ],
)
def test_guard_bash_allows_safe_commands(cmd):
    resp, _ = _run_hook(
        "guard_bash.py",
        {"toolCall": {"id": "1", "name": "run_command", "args": {"CommandLine": cmd}}},
    )
    assert resp == {}


# ── post_edit_track.py ───────────────────────────────────────────────────────


def test_post_edit_track_records_only_successful_repo_edits(tmp_path):
    ws = [str(tmp_path)]
    sid = "conv/../track-1"
    f1 = tmp_path / "shared" / "a.py"
    f2 = tmp_path / "shared" / "b.py"
    outside = tmp_path.parent / "outside.py"

    for payload in (
        {"conversationId": sid, "workspacePaths": ws, "toolCall": {"name": "edit_file", "args": {"Path": str(f1)}}},
        {"conversationId": sid, "workspacePaths": ws, "toolCall": {"name": "write_file", "args": {"Path": str(f2)}}},
        {"conversationId": sid, "workspacePaths": ws, "toolCall": {"name": "edit_file", "args": {"Path": str(f1)}}},
        {
            "conversationId": sid,
            "workspacePaths": ws,
            "error": "Target not found",
            "toolCall": {"name": "edit_file", "args": {"Path": str(tmp_path / "shared" / "failed.py")}},
        },
        {"conversationId": sid, "workspacePaths": ws, "toolCall": {"name": "write_file", "args": {"Path": str(outside)}}},
    ):
        resp, _ = _run_hook("post_edit_track.py", payload)
        assert set(resp) <= ALLOWED_POST_TOOL_KEYS
        assert resp == {}

    loader = _load("_loader")
    sdir = tmp_path / ".agents" / "hooks" / ".state"
    assert loader.edited_paths(sid, sdir) == ["shared/a.py", "shared/b.py"]
    assert loader.edits_file(sid, sdir).parent == sdir


# ── stop_gate.py ─────────────────────────────────────────────────────────────


def test_stop_gate_is_silent_with_no_edits(tmp_path):
    resp, _ = _run_hook(
        "stop_gate.py",
        {"conversationId": "empty-conv", "workspacePaths": [str(tmp_path)], "terminationReason": "NO_TOOL_CALL"},
    )
    assert resp == {}


def test_stop_gate_continues_on_failure_and_caps_at_three_retries(tmp_path):
    bad = tmp_path / "shared" / "bad.py"
    bad.parent.mkdir(parents=True)
    bad.write_text("import os\n", encoding="utf-8")  # F401 unused import

    sid = "retry-conv"
    ws = [str(tmp_path)]
    _run_hook(
        "post_edit_track.py",
        {"conversationId": sid, "workspacePaths": ws, "toolCall": {"name": "write_file", "args": {"Path": str(bad)}}},
    )

    # Non-normal termination does not block and preserves session edits.
    resp, _ = _run_hook(
        "stop_gate.py",
        {"conversationId": sid, "workspacePaths": ws, "terminationReason": "USER_CANCELED"},
    )
    assert resp == {}

    for attempt in (1, 2, 3):
        resp, _ = _run_hook(
            "stop_gate.py",
            {
                "conversationId": sid,
                "workspacePaths": ws,
                "terminationReason": "NO_TOOL_CALL",
                "continuationActive": attempt > 1,
            },
        )
        assert set(resp) <= ALLOWED_STOP_KEYS
        assert resp["decision"] == "continue"
        assert f"attempt {attempt}/3" in resp["reason"]
        assert "F401" in resp["reason"]

    # 4th failure hits cap -> clears gate retry counter while retaining .edits (parity with .claude/hooks/stop_gate.py).
    resp, stderr = _run_hook(
        "stop_gate.py",
        {
            "conversationId": sid,
            "workspacePaths": ws,
            "terminationReason": "NO_TOOL_CALL",
            "continuationActive": True,
        },
    )
    assert resp == {}
    assert "still failing after 3" in stderr
    loader = _load("_loader")
    sdir = tmp_path / ".agents" / "hooks" / ".state"
    assert not loader.gate_file(sid, sdir).exists()
    assert loader.edits_file(sid, sdir).exists()


def test_stop_gate_clears_state_when_clean_and_ignores_integration_tests(tmp_path):
    mod = tmp_path / "shared" / "ok.py"
    mod.parent.mkdir(parents=True)
    mod.write_text("VALUE = 1\n", encoding="utf-8")

    # An integration test under tests/integration/ referencing shared.ok must NOT be executed.
    integ = tmp_path / "tests" / "integration" / "test_ok_live.py"
    integ.parent.mkdir(parents=True)
    integ.write_text("from shared.ok import VALUE\ndef test_boom():\n    assert False\n", encoding="utf-8")

    # A unit test referencing shared.ok passes, while a marked integration test inside it is deselected.
    unit = tmp_path / "tests" / "test_ok.py"
    unit.write_text(
        "import pytest\nfrom shared.ok import VALUE\n"
        "def test_unit():\n    assert VALUE == 1\n"
        "@pytest.mark.integration\ndef test_marked_live():\n    assert False\n",
        encoding="utf-8",
    )

    sid = "clean-conv"
    ws = [str(tmp_path)]
    _run_hook(
        "post_edit_track.py",
        {"conversationId": sid, "workspacePaths": ws, "toolCall": {"name": "write_file", "args": {"Path": str(mod)}}},
    )
    resp, _ = _run_hook(
        "stop_gate.py",
        {"conversationId": sid, "workspacePaths": ws, "terminationReason": "NO_TOOL_CALL"},
    )
    assert resp == {}
    sdir = tmp_path / ".agents" / "hooks" / ".state"
    assert not list(sdir.glob("*"))


def test_stop_gate_applies_known_failures_baseline_ratchet(tmp_path):
    test_file = tmp_path / "tests" / "test_ratchet.py"
    test_file.parent.mkdir(parents=True)
    test_file.write_text(
        "def test_old():\n    assert False\n"
        "def test_pass():\n    assert True\n",
        encoding="utf-8",
    )
    kf = tmp_path / "known_failures.txt"
    kf.write_text("# pre-existing\ntests/test_ratchet.py::test_old\n", encoding="utf-8")

    stop_gate = _load("stop_gate")
    failures, notes = stop_gate.run_gate(tmp_path, ["tests/test_ratchet.py"], known_failures_path=kf)
    assert failures == []
    assert any("baseline failure" in n for n in notes)


def test_stop_gate_runs_model_refs_on_schema_edits(tmp_path):
    schema = tmp_path / "shared" / "models" / "events.py"
    schema.parent.mkdir(parents=True)
    schema.write_text("X = 1\n", encoding="utf-8")
    checker = tmp_path / "scripts" / "check_model_refs.py"
    checker.parent.mkdir(parents=True)
    checker.write_text("import sys; print('dangling attr'); sys.exit(1)\n", encoding="utf-8")

    stop_gate = _load("stop_gate")
    failures, _ = stop_gate.run_gate(tmp_path, ["shared/models/events.py"])
    assert any("check_model_refs.py" in f and "dangling attr" in f for f in failures)


def test_stop_gate_requires_tsc_on_frontend_edits(tmp_path):
    comp = tmp_path / "frontend" / "src" / "app" / "page.tsx"
    comp.parent.mkdir(parents=True)
    comp.write_text("export default function Page() { return null; }\n", encoding="utf-8")

    stop_gate = _load("stop_gate")
    failures, _ = stop_gate.run_gate(tmp_path, ["frontend/src/app/page.tsx"])
    assert any("frontend tooling missing" in f for f in failures)
