"""Antigravity Stop hook: session-scoped lint, contract, test, and typecheck gate.

Reuses planning, baseline-ratchet, and ruff-pin helpers from `.claude/hooks/`.
Checks only files recorded in `.agents/hooks/.state/` for the current conversation:
1. `python -m ruff check --select F,E9` on edited Python files.
2. `scripts/check_model_refs.py` + contract suites when schemas/topics/`Topics.` changed.
3. Targeted `python -m pytest -m "not integration"` (excluding `tests/integration/` and
   `tests/stress/`), applying `.claude/hooks/known_failures.txt` if present.
4. `tsc --noEmit` when TypeScript files under `frontend/` changed.

Outputs strictly `{}` or `{"decision": "continue", "reason": "..."}` on stdout so
Antigravity's strict protojson parser never drops the response; non-blocking notes
go to stderr. Caps retries at `MAX_BLOCKS` (3) and clears session state when green
or once the retry cap is reached.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import (  # noqa: E402
    clear_session,
    edited_paths,
    emit,
    gate_file,
    load_claude,
    read_event,
    repo_root,
    session_id,
    state_dir,
)

HOOK_BUDGET_S = 220
RUFF_TIMEOUT_S = 45
MODEL_REFS_TIMEOUT_S = 60
PYTEST_TIMEOUT_S = 150
TSC_TIMEOUT_S = 90
EXCLUDED_TEST_PREFIXES = ("tests/stress/", "tests/integration/")
IGNORED_STATE_PREFIXES = (".agents/hooks/.state/", ".claude/hooks/.state/")
PYTEST_NO_TESTS_COLLECTED = 5


def _run_cmd(
    cmd: list[str], cwd: Path, timeout: int, env: dict[str, str] | None = None
) -> tuple[int, str]:
    try:
        out = subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            text=True,
            timeout=timeout,
            env=env,
            encoding="utf-8",
            errors="replace",
        )
    except subprocess.TimeoutExpired:
        return 124, f"timed out after {timeout}s: {' '.join(cmd[:6])} ..."
    except OSError as exc:
        return 127, f"could not run {cmd[0]}: {exc}"
    return out.returncode, (out.stdout or "") + (out.stderr or "")


def _budget_for(deadline: float, cap: int) -> int:
    remaining = int(deadline - time.monotonic())
    return min(cap, remaining)


def run_gate(
    root: Path,
    edited: list[str],
    *,
    known_failures_path: Path | None = None,
    budget_s: int = HOOK_BUDGET_S,
) -> tuple[list[str], list[str]]:
    """Run all applicable checks for `edited`. Returns `(failures, notes)`."""
    common = load_claude("_common")
    claude_stop = load_claude("stop_gate")

    deadline = time.monotonic() + budget_s
    exists = {rel: (root / rel).is_file() for rel in edited}
    texts = {rel: claude_stop._read(root / rel) for rel in edited if rel.endswith(".py") and exists[rel]}

    tests_dir = root / "tests"
    test_texts: dict[str, str] = {}
    if tests_dir.is_dir():
        for p in tests_dir.rglob("test_*.py"):
            rel = p.relative_to(root).as_posix()
            if not rel.startswith(EXCLUDED_TEST_PREFIXES):
                test_texts[rel] = claude_stop._read(p)

    plan = claude_stop.plan_for(edited, exists, texts, test_texts)
    selected_tests = [t for t in plan.tests if not t.startswith(EXCLUDED_TEST_PREFIXES)]

    failures: list[str] = []
    notes: list[str] = []
    env = {**os.environ, "PYTHONPATH": str(root), "SENTINEL_ENV": os.environ.get("SENTINEL_ENV", "test")}

    if plan.lint:
        timeout = _budget_for(deadline, RUFF_TIMEOUT_S)
        if timeout <= 0:
            failures.append("ruff F,E9: skipped because stop-gate time budget was exhausted.")
        else:
            problem = common.ruff_problem()
            if problem:
                failures.append(f"ruff F,E9:\n{problem}")
            else:
                rc, out = _run_cmd(
                    [
                        sys.executable,
                        "-m",
                        "ruff",
                        "check",
                        "--select",
                        "F,E9",
                        "--output-format",
                        "concise",
                        "--no-cache",
                        *plan.lint,
                    ],
                    root,
                    timeout,
                    env,
                )
                if rc != 0:
                    failures.append(f"ruff F,E9:\n{common.tail(out, 40)}")

    if plan.contracts:
        timeout = _budget_for(deadline, MODEL_REFS_TIMEOUT_S)
        if timeout <= 0:
            failures.append("scripts/check_model_refs.py: skipped because stop-gate time budget was exhausted.")
        else:
            rc, out = _run_cmd([sys.executable, "scripts/check_model_refs.py"], root, timeout, env)
            if rc != 0:
                failures.append(
                    f"scripts/check_model_refs.py (schema or topic code changed):\n{common.tail(out, 40)}"
                )

    if selected_tests:
        timeout = _budget_for(deadline, PYTEST_TIMEOUT_S)
        if timeout <= 0:
            failures.append(
                f"pytest on {len(selected_tests)} file(s): skipped because stop-gate time budget was exhausted."
            )
        else:
            rc, out = _run_cmd(
                [
                    sys.executable,
                    "-m",
                    "pytest",
                    "-m",
                    "not integration",
                    "-q",
                    "--tb=short",
                    "-rpfE",
                    "-p",
                    "no:cacheprovider",
                    *selected_tests,
                ],
                root,
                timeout,
                env,
            )
            if rc == PYTEST_NO_TESTS_COLLECTED:
                notes.append(f"pytest deselected all tests in {len(selected_tests)} file(s) under `not integration`.")
            else:
                kf_path = known_failures_path if known_failures_path is not None else claude_stop.KNOWN_FAILURES
                verdict = claude_stop.judge(rc, out, claude_stop.parse_known(claude_stop._read(kf_path)))
                if verdict.unexplained:
                    failures.append(
                        f"pytest on {len(selected_tests)} file(s) failed with no test to blame:\n"
                        f"{common.tail(out, 60)}"
                    )
                elif verdict.new:
                    failures.append(
                        f"pytest: {len(verdict.new)} new failure(s) in {len(selected_tests)} file(s) "
                        f"(not in .claude/hooks/known_failures.txt):\n"
                        + "\n".join(verdict.new)
                        + "\n\n"
                        + claude_stop.failure_sections(out, verdict.new)
                    )
                if verdict.skipped:
                    notes.append(f"{len(verdict.skipped)} baseline failure(s) in known_failures.txt were skipped.")
                if verdict.fixed:
                    notes.append(
                        "Now passing, delete from .claude/hooks/known_failures.txt to lock them green: "
                        + ", ".join(verdict.fixed)
                    )

    if plan.uncovered:
        notes.append(
            "No unit test file references: "
            + ", ".join(plan.uncovered)
            + ". Add tests for the pure logic or confirm coverage another way."
        )

    if plan.frontend_ts:
        fe = root / "frontend"
        tsc = fe / "node_modules" / "typescript" / "bin" / "tsc"
        vitest = fe / "node_modules" / "vitest" / "vitest.mjs"
        if not tsc.is_file() or not vitest.is_file():
            failures.append("frontend tooling missing: run `npm ci` in frontend/ (with the user's yes)")
        else:
            timeout = _budget_for(deadline, TSC_TIMEOUT_S)
            if timeout <= 0:
                failures.append("tsc --noEmit (frontend): skipped because stop-gate time budget was exhausted.")
            else:
                rc, out = _run_cmd(["node", str(tsc), "--noEmit"], fe, timeout)
                if rc != 0:
                    failures.append(f"tsc --noEmit (frontend):\n{common.tail(out, 40)}")
            vtimeout = _budget_for(deadline, 90)
            if vtimeout <= 0:
                failures.append("vitest related (frontend): skipped because stop-gate time budget was exhausted.")
            else:
                rel_fe = [r[len("frontend/"):] for r in plan.frontend_ts]
                rc, out = _run_cmd(
                    ["node", str(vitest), "related", "--run", "--passWithNoTests", *rel_fe],
                    fe,
                    vtimeout,
                )
                if rc != 0:
                    failures.append(f"vitest related (frontend):\n{common.tail(out, 40)}")

    return failures, notes


def main() -> int:
    event = read_event()
    termination_reason = str(event.get("terminationReason") or "")
    if termination_reason and termination_reason != "NO_TOOL_CALL":
        emit({})
        return 0

    root = repo_root(event)
    sdir = state_dir(root)
    sid = session_id(event)
    edited = [p for p in edited_paths(sid, sdir) if not p.startswith(IGNORED_STATE_PREFIXES)]
    if not edited:
        emit({})
        return 0

    claude_stop = load_claude("stop_gate")
    max_blocks = int(claude_stop.MAX_BLOCKS)
    gpath = gate_file(sid, sdir)
    attempts = 0
    if event.get("continuationActive") is not False and gpath.is_file():
        try:
            state = json.loads(gpath.read_text(encoding="utf-8"))
            attempts = int(state.get("blocks", 0)) if isinstance(state, dict) else 0
        except (OSError, ValueError, TypeError) as exc:
            print(f"stop_gate: unreadable gate state, restarting count ({exc})", file=sys.stderr)

    failures, notes = run_gate(root, edited)
    if not failures:
        clear_session(sid, sdir)
        if notes:
            print("stop_gate: passed. " + " ".join(notes), file=sys.stderr)
        emit({})
        return 0

    blocks = attempts + 1
    if blocks > max_blocks:
        # Match .claude/hooks/stop_gate.py: clear only the retry counter so edited paths remain tracked.
        gpath.unlink(missing_ok=True)
        summary = "; ".join(f.splitlines()[0] for f in failures)
        print(
            f"stop_gate: still failing after {max_blocks} attempt(s); stopping. Unresolved: {summary}",
            file=sys.stderr,
        )
        emit({})
        return 0

    gpath.parent.mkdir(parents=True, exist_ok=True)
    gpath.write_text(json.dumps({"blocks": blocks}), encoding="utf-8")
    reason = (
        f"Stop gate (attempt {blocks}/{max_blocks}) failed for {len(edited)} file(s) edited this session. "
        f"Fix the root cause; do not weaken tests:\n\n" + "\n\n".join(failures)
    )
    if notes:
        reason += "\n\nNote: " + " ".join(notes)
    emit({"decision": "continue", "reason": reason})
    return 0


if __name__ == "__main__":
    sys.exit(main())
