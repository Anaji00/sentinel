"""The Claude Code harness hooks in .claude/hooks: secret and lockfile guards, the shell-command guard,
and the Stop gate's choice of what to lint and test. The hooks are the enforcement behind CLAUDE.md's
Safety and Definition-of-done rules, so a regex that quietly stops matching is a silent loss of a guard."""
import importlib.util
import json
import pathlib
import subprocess
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
HOOKS = ROOT / ".claude" / "hooks"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(f"claude_hook_{name}", HOOKS / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod  # dataclasses resolve string annotations through sys.modules
    spec.loader.exec_module(mod)
    return mod


guard_paths = _load("guard_paths")
guard_bash = _load("guard_bash")
stop_gate = _load("stop_gate")
common = _load("_common")


# ── guard_paths ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize("rel", [".env", ".env.local", ".env.production", "deploy/prod.env", "certs/server.pem",
                                 "keys/id_rsa", "credentials.json", "config/secrets.yaml", ".pgpass"])
def test_secret_files_are_denied_to_every_file_tool(rel):
    for tool in ("Read", "Grep", "Edit", "Write"):
        verdict = guard_paths.check(tool, {}, rel, rel)
        assert verdict and verdict[0] == "deny", (tool, rel)


@pytest.mark.parametrize("rel", [".env.example", "services/agents/main.py", "shared/utils/env_tools.py", "docs/env.md"])
def test_ordinary_files_and_the_env_template_are_readable(rel):
    assert guard_paths.check("Read", {}, rel, rel) is None


def test_secret_outside_the_repo_is_still_denied():
    assert guard_paths.check("Read", {}, None, "C:\\Users\\someone\\other\\.env")[0] == "deny"


@pytest.mark.parametrize("glob,denied", [(".env*", True), ("*.env", True), ("**/*.pem", True),
                                         ("*.py", False), (".env.example", False), ("*.{ts,tsx}", False)])
def test_grep_globs_aimed_at_secrets_are_denied(glob, denied):
    verdict = guard_paths.check("Grep", {"glob": glob}, "shared", "shared")
    assert (verdict is not None and verdict[0] == "deny") is denied


@pytest.mark.parametrize("rel", ["frontend/package-lock.json", "frontend/tsconfig.tsbuildinfo", "frontend/next-env.d.ts",
                                 "frontend/.next/server/app.js", "frontend/src/__generated__/api.ts",
                                 "shared/__pycache__/x.pyc"])
def test_generated_files_cannot_be_edited_but_can_be_read(rel):
    assert guard_paths.check("Edit", {}, rel, rel)[0] == "deny"
    assert guard_paths.check("Read", {}, rel, rel) is None


@pytest.mark.parametrize("rel", [".claude/settings.json", ".claude/settings.local.json", ".claude/hooks/guard_bash.py"])
def test_editing_the_harness_asks_first(rel):
    assert guard_paths.check("Write", {}, rel, rel)[0] == "ask"
    assert guard_paths.check("Read", {}, rel, rel) is None


# ── guard_bash ───────────────────────────────────────────────────────────────

@pytest.mark.parametrize("cmd", [
    "cat .env",
    "grep REDIS .env | head",
    r"type C:\Users\someone\sentinel\.env",
    "python -c \"print(open('.env').read())\"",
    "cp .env /tmp/x",
    "docker compose --env-file=.env.prod up -d",
    "docker inspect sentinel-redis",
    "docker inspect -f '{{json .Config.Env}}' sentinel-redis",
    "docker compose --profile agents config",
    "printenv",
    "MSYS_NO_PATHCONV=1 docker exec sentinel-factor-model env",
    "Get-ChildItem env:",
    "echo $REDIS_PASSWORD",
    "Write-Output $env:ALPACA_API_KEY",
    "cat /proc/1/environ",
    "curl -s https://api.alpaca.markets/v2/orders",
])
def test_secret_leaks_and_live_trading_are_denied(cmd):
    verdict = guard_bash.check_command(cmd)
    assert verdict and verdict[0] == "deny", cmd


@pytest.mark.parametrize("cmd", [
    "git commit -m 'x'",
    "git -C . push origin main",
    "git reset --hard HEAD~1",
    "git clean -fd",
    "git checkout main",
    "git switch -c feature",
    "git restore services/agents/main.py",
    "git stash drop",
    "git branch -D old",
    "git rebase main",
    "rm -rf frontend/.next",
    "rm -r logs/archive",
    "Remove-Item -Recurse -Force build",
    "rmdir /s /q build",
    "find logs -name '*.log' -delete",
    "make nuke CONFIRM=yes",
    "docker volume rm sentinel_redis_data",
    "docker system prune -f",
    "docker compose --profile agents down -v",
    "docker exec sentinel-timescaledb psql -U \"$POSTGRES_USER\" -c 'TRUNCATE alerts'",
    "psql -c \"DROP TABLE trial_rows\"",
    "docker exec sentinel-timescaledb psql -c \"DELETE FROM alerts WHERE id=1\"",
    "docker exec sentinel-redis redis-cli FLUSHALL",
    "pip install requests",
    "python -m pip install ruff==0.9.0",
    "npm install left-pad",
    "cd frontend && npm ci",
    "sed -i 's/deny/allow/' .claude/hooks/guard_bash.py",
])
def test_destructive_and_outward_commands_ask_first(cmd):
    verdict = guard_bash.check_command(cmd)
    assert verdict and verdict[0] == "ask", cmd


@pytest.mark.parametrize("cmd", [
    "cat .env.example",
    "git status && git diff --stat",
    "git log --oneline -5",
    "python -m pytest tests/ -q --tb=short",
    "python -m ruff check --select F,E9 shared/utils/book.py",
    "docker compose --profile collectors --profile agents --profile obs config --quiet",
    "docker compose config --services",
    "docker inspect -f '{{.State.Status}}' sentinel-redis",
    "docker compose run --rm migrator",
    "docker compose --profile agents up -d --no-build --force-recreate auto-trader",
    "grep -rn \"DELETE FROM\" services shared",
    "rm -f out.log",
    "echo $PYTHONPATH",
    "python -m venv .venv-scratch",
    "MSYS_NO_PATHCONV=1 docker exec -w /app sentinel-factor-model python shared/db/migrate.py",
    "curl -s https://paper-api.alpaca.markets/v2/account",
    "cd frontend && npm run typecheck && npm test",
    "python .claude/hooks/stop_gate.py < event.json",
])
def test_everyday_commands_pass_through(cmd):
    assert guard_bash.check_command(cmd) is None, cmd


def test_deny_wins_over_ask():
    assert guard_bash.check_command("git add .env && git commit -m x")[0] == "deny"


# ── stop_gate planning ───────────────────────────────────────────────────────

def _plan(edited, texts=None, tests=None, missing=()):
    exists = {rel: rel not in missing for rel in edited}
    return stop_gate.plan_for(edited, exists, texts or {}, tests or {})


def test_dotted_and_from_imports_select_their_tests():
    tests = {
        "tests/test_a.py": "from services.agents import consensus_engine\n",
        "tests/test_b.py": "import services.agents.consensus_engine as ce\n",
        "tests/test_c.py": "from services.agents import (\n    base,\n    consensus_engine,\n)\n",
        "tests/test_d.py": "from services.agents.consensus_engine_v2 import x\n",
    }
    plan = _plan(["services/agents/consensus_engine.py"], tests=tests)
    assert plan.tests == ["tests/test_a.py", "tests/test_b.py", "tests/test_c.py"]
    assert plan.lint == ["services/agents/consensus_engine.py"]
    assert not plan.uncovered


def test_hyphenated_services_are_matched_by_path():
    tests = {
        "tests/test_tradfi.py": 'SRC = ROOT / "services" / "collector-tradfi" / "main.py"\n',
        "tests/test_tradfi2.py": 'p = "services/collector-tradfi/main.py"\n',
        "tests/test_other.py": 'SRC = ROOT / "services" / "collector-news" / "main.py"\n',
    }
    plan = _plan(["services/collector-tradfi/main.py"], tests=tests)
    assert plan.tests == ["tests/test_tradfi.py", "tests/test_tradfi2.py"]


def test_package_init_matches_package_imports_only():
    tests = {
        "tests/test_k.py": "from shared.kafka import Topics\n",
        "tests/test_k2.py": "from shared.kafka_extra import x\n",
    }
    plan = _plan(["shared/kafka/__init__.py"], tests=tests)
    assert "tests/test_k.py" in plan.tests and "tests/test_k2.py" not in plan.tests


def test_schema_and_topic_edits_pull_in_the_contract_suites():
    contract = {t: "" for t in stop_gate.CONTRACT_TESTS[:3]}
    plan = _plan(["shared/models/events.py"], tests={**contract, "tests/test_x.py": "from shared.models.events import X"})
    assert plan.contracts
    assert set(contract) <= set(plan.tests) and "tests/test_x.py" in plan.tests

    producer = "services/agents/radar_agent.py"
    plan = _plan([producer], texts={producer: "await p.send(Topics.RADAR_DECISIONS, m)"}, tests=contract)
    assert plan.contracts and set(contract) <= set(plan.tests)

    plan = _plan(["services/agents/radar_agent.py"], texts={"services/agents/radar_agent.py": "x = 1"}, tests=contract)
    assert not plan.contracts


def test_api_routes_pull_in_the_frontend_contract_suites():
    tests = {t: "" for t in stop_gate.API_CONTRACT_TESTS}
    plan = _plan(["services/api_gateway/routes/alerts.py"], tests=tests)
    assert set(stop_gate.API_CONTRACT_TESTS) <= set(plan.tests)


def test_edited_tests_run_and_untested_modules_are_reported():
    plan = _plan(["tests/test_new.py", "shared/utils/brand_new.py"], tests={"tests/test_new.py": ""})
    assert plan.tests == ["tests/test_new.py"]
    assert plan.uncovered == ["shared/utils/brand_new.py"]


def test_deleted_files_and_non_python_are_not_linted():
    plan = _plan(["shared/utils/gone.py", "README.md", "docker-compose.yml"], missing=("shared/utils/gone.py",))
    assert plan.lint == [] and plan.tests == [] and plan.uncovered == []


def test_frontend_typescript_edits_are_collected():
    edited = ["frontend/src/app/page.tsx", "frontend/src/lib/api.ts", "frontend/node_modules/x/index.ts",
              "frontend/package.json"]
    plan = _plan(edited)
    assert plan.frontend_ts == ["frontend/src/app/page.tsx", "frontend/src/lib/api.ts"]


# ── state and wire format ────────────────────────────────────────────────────

def test_edit_list_is_deduplicated_in_order(tmp_path, monkeypatch):
    monkeypatch.setattr(common, "STATE_DIR", tmp_path)
    for rel in ["a.py", "b.py", "a.py"]:
        common.record_edit("sess/../1", rel)
    assert common.edited_paths("sess/../1") == ["a.py", "b.py"]
    assert common.edits_file("sess/../1").parent == tmp_path


def _hook(name: str, event: dict) -> dict:
    out = subprocess.run([sys.executable, str(HOOKS / f"{name}.py")], input=json.dumps(event),
                         capture_output=True, text=True, timeout=60, cwd=str(ROOT),
                         env={**__import__("os").environ, "CLAUDE_PROJECT_DIR": str(ROOT)})
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout) if out.stdout.strip() else {}


def test_pre_tool_use_answers_in_the_documented_shape():
    answer = _hook("guard_bash", {"tool_name": "Bash", "tool_input": {"command": "cat .env"}})
    spec = answer["hookSpecificOutput"]
    assert spec["hookEventName"] == "PreToolUse" and spec["permissionDecision"] == "deny"
    assert _hook("guard_bash", {"tool_name": "Bash", "tool_input": {"command": "git status"}}) == {}

    answer = _hook("guard_paths", {"tool_name": "Read", "tool_input": {"file_path": str(ROOT / ".env")}})
    assert answer["hookSpecificOutput"]["permissionDecision"] == "deny"


# ── baseline ratchet ─────────────────────────────────────────────────────────

KNOWN = ".claude/hooks/known_failures.txt"


def test_the_baseline_list_cannot_be_edited_by_file_tools():
    for tool in ("Edit", "Write", "MultiEdit"):
        assert guard_paths.check(tool, {}, KNOWN, KNOWN)[0] == "deny"
    assert guard_paths.check("Read", {}, KNOWN, KNOWN) is None


@pytest.mark.parametrize("cmd", [
    f"echo 'tests/test_x.py::test_y' >> {KNOWN}",
    f"sed -i '/test_y/d' {KNOWN}",
    f"Add-Content {KNOWN} 'tests/test_x.py::test_y'",
    f"python -c \"open('{KNOWN}', 'a').write('x')\"",
    f"git checkout -- {KNOWN}",
    f"cp /tmp/list.txt {KNOWN}",
])
def test_the_baseline_list_cannot_be_written_from_the_shell(cmd):
    assert guard_bash.check_command(cmd)[0] == "deny", cmd


@pytest.mark.parametrize("cmd", [f"cat {KNOWN}", f"grep -c :: {KNOWN}", f"git diff -- {KNOWN}"])
def test_the_baseline_list_can_be_read_from_the_shell(cmd):
    assert guard_bash.check_command(cmd) is None, cmd


SUMMARY = """\
..F.E
================================== FAILURES ===================================
___________________________ test_old_breakage ___________________________
tests/test_a.py:3: in test_old_breakage
    assert 1 == 2
E   assert 1 == 2
___________________________ TestThing.test_new_breakage[case 1] ___________________________
tests/test_b.py:9: in test_new_breakage
    assert x
E   AssertionError: new
=========================== short test summary info ===========================
PASSED tests/test_a.py::test_fine
PASSED tests/test_a.py::test_was_broken
FAILED tests/test_a.py::test_old_breakage - assert 1 == 2
FAILED tests/test_b.py::TestThing::test_new_breakage[case 1] - AssertionError: new
ERROR tests/test_c.py - ImportError: cannot import name 'gone'
2 failed, 2 passed, 1 error in 0.10s
"""


def test_known_failures_ignore_comments_and_blanks():
    assert stop_gate.parse_known("# taken 9 Dec\n\ntests/a.py::t\n  tests/b.py::u[x]  \n") == {
        "tests/a.py::t", "tests/b.py::u[x]"}


def test_summary_yields_exact_node_ids():
    passed, failed, errored = stop_gate.parse_summary(SUMMARY)
    assert passed == {"tests/test_a.py::test_fine", "tests/test_a.py::test_was_broken"}
    assert failed == {"tests/test_a.py::test_old_breakage", "tests/test_b.py::TestThing::test_new_breakage[case 1]"}
    assert errored == {"tests/test_c.py"}


def test_only_failures_outside_the_baseline_block():
    known = {"tests/test_a.py::test_old_breakage", "tests/test_a.py::test_was_broken"}
    v = stop_gate.judge(1, SUMMARY, known)
    assert v.new == ["tests/test_b.py::TestThing::test_new_breakage[case 1]", "tests/test_c.py"]
    assert v.skipped == ["tests/test_a.py::test_old_breakage"]
    assert v.fixed == ["tests/test_a.py::test_was_broken"]
    assert not v.unexplained


def test_a_listed_id_never_covers_a_sibling_in_the_same_file():
    v = stop_gate.judge(1, "FAILED tests/test_a.py::test_other - boom\n", {"tests/test_a.py::test_old_breakage"})
    assert v.new == ["tests/test_a.py::test_other"]


def test_everything_blocks_without_a_baseline():
    assert stop_gate.judge(1, SUMMARY, set()).new == [
        "tests/test_a.py::test_old_breakage", "tests/test_b.py::TestThing::test_new_breakage[case 1]", "tests/test_c.py"]


def test_a_red_run_with_no_failing_id_is_not_treated_as_green():
    v = stop_gate.judge(1, "timed out after 600s: python -m pytest ...", {"tests/test_a.py::t"})
    assert v.unexplained and v.new == []
    assert not stop_gate.judge(0, "4 passed in 0.1s", set()).unexplained


def test_feedback_carries_only_the_new_failures_tracebacks():
    text = stop_gate.failure_sections(SUMMARY, ["tests/test_b.py::TestThing::test_new_breakage[case 1]"])
    assert "AssertionError: new" in text and "assert 1 == 2" not in text


def test_the_committed_baseline_lists_exact_ids_of_real_tests():
    path = ROOT / KNOWN
    if not path.exists():
        pytest.skip("no baseline list in this checkout")
    ids = stop_gate.parse_known(path.read_text(encoding="utf-8"))
    for nid in ids:
        file_part, sep, _ = nid.partition("::")
        assert sep, f"{nid}: whole-file entries would hide new failures in that file"
        assert (ROOT / file_part).is_file(), f"{nid}: test file is gone; delete the line"


def test_stop_gate_is_silent_with_no_edits():
    assert _hook("stop_gate", {"session_id": "no-edits-in-this-session", "stop_hook_active": False}) == {}
