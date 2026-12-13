"""Stop hook: the definition-of-done gate for the files edited in this session.

1. ruff F,E9 on every edited Python file.
2. pytest on the test files that reference an edited module (plus edited test files themselves).
3. When schemas, topics or Kafka code changed (`shared/models/`, `shared/kafka/`, any file using `Topics.`):
   `scripts/check_model_refs.py` and the producer/consumer contract suites. API routes add the
   frontend contract suites.
4. When TypeScript under `frontend/` changed: `tsc --noEmit` and `vitest related`.

A failure blocks the stop and sends the output back to Claude. After MAX_BLOCKS consecutive blocks the
gate stops blocking and tells the user what is still red. A green run clears the session's edit list.
Only files Claude edited this session are gated, never the rest of the dirty working tree.

Baseline ratchet: test node IDs listed in `known_failures.txt` (exact IDs, never whole files) were already
failing when the list was taken, so they don't block. Any other failing or erroring test does. A listed
test that now passes is reported so its line can be deleted, keeping it green from then on. Claude can't
edit the list (guard_paths/guard_bash deny it); only the owner changes it.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _common import (  # noqa: E402
    edited_paths, edits_file, emit, gate_file, project_dir, read_event, run_ruff, tail,
)

MAX_BLOCKS = 3
KNOWN_FAILURES = Path(__file__).resolve().parent / "known_failures.txt"
SUMMARY_LINE = re.compile(r"^(PASSED|FAILED|ERROR)\s+(\S.*?)\s*$")
SECTION_HEADER = re.compile(r"^_{3,} (.+?) _{3,}$")
PYTEST_TIMEOUT_S = 600
NODE_TIMEOUT_S = 300

CONTRACT_TESTS = [
    "tests/test_kafka_topics_are_used.py",
    "tests/test_telemetry_topic_shapes.py",
    "tests/test_agent_data_contracts.py",
    "tests/test_correlation_payload_sanity.py",
    "tests/test_correlation_topic_routing.py",
    "tests/test_payload_field_semantics.py",
    "tests/test_event_type_producers.py",
    "tests/test_contracts_and_interlocks.py",
]
API_CONTRACT_TESTS = [
    "tests/test_frontend_contract_matches_the_server.py",
    "tests/test_frontend_api_contract.py",
]
FRONTEND_TS = re.compile(r"^frontend/(?!node_modules/|\.next/).+\.(ts|tsx|mts|cts)$")


@dataclass
class Plan:
    """What the gate will run for a set of edited paths."""
    lint: list[str] = field(default_factory=list)
    tests: list[str] = field(default_factory=list)
    contracts: bool = False
    uncovered: list[str] = field(default_factory=list)
    frontend_ts: list[str] = field(default_factory=list)


def module_refs(rel: str) -> list[re.Pattern[str]]:
    """Patterns that show a test file references the Python module at `rel` (a POSIX repo path)."""
    p = PurePosixPath(rel)
    parent, stem = p.parent, p.stem
    pats = [re.compile(re.escape(rel))]
    pats.append(re.compile(r"""["']""" + re.escape(parent.name) + r"""["']""" + r"[^\n]*" + r"""["']""" + re.escape(p.name) + r"""["']"""))
    pats.append(re.compile(re.escape(f"{parent.name}/{p.name}")))
    dotted_parent = ".".join(parent.parts)
    if "-" not in dotted_parent and parent.parts:
        if stem == "__init__":
            pats.append(re.compile(r"\b" + re.escape(dotted_parent) + r"\b(?!\.\w)"))
        else:
            pats.append(re.compile(r"\b" + re.escape(f"{dotted_parent}.{stem}") + r"\b"))
            pats.append(re.compile(
                r"from\s+" + re.escape(dotted_parent) + r"\s+import\s+(?:\([^)]*\b" + re.escape(stem)
                + r"\b[^)]*\)|[^\n]*\b" + re.escape(stem) + r"\b)"
            ))
    return pats


def plan_for(edited: list[str], exists: dict[str, bool], texts: dict[str, str], test_texts: dict[str, str]) -> Plan:
    """Pure planning step. `texts` holds the edited Python files' contents, `test_texts` every test file's."""
    plan = Plan()
    selected: dict[str, None] = {}
    for rel in edited:
        if FRONTEND_TS.match(rel) and exists.get(rel):
            plan.frontend_ts.append(rel)
        if not rel.endswith(".py") or not exists.get(rel):
            continue
        plan.lint.append(rel)
        name = PurePosixPath(rel).name
        if rel.startswith("tests/") and name.startswith("test_"):
            selected.setdefault(rel, None)
            continue
        if rel.startswith(("shared/models/", "shared/kafka/")) or "Topics." in texts.get(rel, ""):
            plan.contracts = True
        if rel.startswith("services/api_gateway/"):
            for t in API_CONTRACT_TESTS:
                if t in test_texts:
                    selected.setdefault(t, None)
        if rel.startswith("tests/") or not rel.startswith(("services/", "shared/", "scripts/")):
            continue
        pats = module_refs(rel)
        hits = [t for t, body in test_texts.items() if any(p.search(body) for p in pats)]
        if hits:
            for t in sorted(hits):
                selected.setdefault(t, None)
        else:
            plan.uncovered.append(rel)
    if plan.contracts:
        for t in CONTRACT_TESTS:
            if t in test_texts:
                selected.setdefault(t, None)
    plan.tests = list(selected)
    return plan


def parse_known(text: str) -> set[str]:
    """Node IDs from known_failures.txt; blank lines and `#` comments ignored."""
    return {s for line in text.splitlines() if (s := line.strip()) and not s.startswith("#")}


def parse_summary(output: str) -> tuple[set[str], set[str], set[str]]:
    """(passed, failed, errored) node IDs from pytest's `-rpfE` short summary."""
    found: dict[str, set[str]] = {"PASSED": set(), "FAILED": set(), "ERROR": set()}
    for line in output.splitlines():
        m = SUMMARY_LINE.match(line)
        if m:
            found[m.group(1)].add(m.group(2).split(" - ", 1)[0].strip().replace("\\", "/"))
    return found["PASSED"], found["FAILED"], found["ERROR"]


@dataclass
class Verdict:
    """How a pytest run compares with the baseline."""
    new: list[str] = field(default_factory=list)      # failing or erroring and not in the baseline: blocks
    skipped: list[str] = field(default_factory=list)  # failing and in the baseline: reported, doesn't block
    fixed: list[str] = field(default_factory=list)    # in the baseline but passing now: delete from the list
    unexplained: bool = False                         # non-zero exit with no failing ID to show for it


def judge(returncode: int, output: str, known: set[str]) -> Verdict:
    passed, failed, errored = parse_summary(output)
    bad = failed | errored
    return Verdict(
        new=sorted(bad - known),
        skipped=sorted(bad & known),
        fixed=sorted(passed & known),
        unexplained=returncode != 0 and not bad,
    )


def failure_sections(output: str, node_ids: list[str]) -> str:
    """The traceback sections of `node_ids` only, so baseline failures don't crowd the feedback."""
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for line in output.splitlines():
        header = SECTION_HEADER.match(line)
        if header:
            current = header.group(1)
            sections[current] = [line]
        elif line.startswith("=") and current is not None:
            current = None
        elif current is not None:
            sections[current].append(line)
    out = []
    for nid in node_ids:
        title = nid.split("::", 1)[1].replace("::", ".") if "::" in nid else nid
        body = sections.get(title)
        out.append("\n".join(body[-40:]) if body else nid)
    return "\n\n".join(out)


def _run(cmd: list[str], cwd: Path, timeout: int, env: dict[str, str] | None = None) -> tuple[bool, str]:
    try:
        out = subprocess.run(cmd, cwd=str(cwd), capture_output=True, text=True, timeout=timeout,
                             env=env, encoding="utf-8", errors="replace")
    except subprocess.TimeoutExpired:
        return False, f"timed out after {timeout}s: {' '.join(cmd[:6])} ..."
    except OSError as exc:
        return False, f"could not run {cmd[0]}: {exc}"
    return out.returncode == 0, (out.stdout or "") + (out.stderr or "")


def _read(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


def run_gate(root: Path, edited: list[str]) -> tuple[list[str], list[str]]:
    """Run every check for `edited`. Returns (failures, notes); each failure is a titled output block."""
    exists = {rel: (root / rel).is_file() for rel in edited}
    texts = {rel: _read(root / rel) for rel in edited if rel.endswith(".py") and exists[rel]}
    # tests/stress is the ~110k-case harness, run deliberately after rule or enricher changes, not per stop.
    test_texts = {
        rel: _read(p)
        for p in (root / "tests").rglob("test_*.py")
        if not (rel := p.relative_to(root).as_posix()).startswith("tests/stress/")
    }
    plan = plan_for(edited, exists, texts, test_texts)

    failures: list[str] = []
    notes: list[str] = []
    env = {**os.environ, "PYTHONPATH": str(root), "SENTINEL_ENV": os.environ.get("SENTINEL_ENV", "test")}

    if plan.lint:
        clean, out = run_ruff(plan.lint, root)
        if not clean:
            failures.append(f"ruff F,E9:\n{tail(out, 40)}")

    if plan.contracts:
        ok, out = _run([sys.executable, "scripts/check_model_refs.py"], root, 300, env)
        if not ok:
            failures.append(f"scripts/check_model_refs.py (schema or topic code changed):\n{tail(out, 40)}")

    if plan.tests:
        ok, out = _run([sys.executable, "-m", "pytest", "-q", "--tb=short", "-rpfE", "-p", "no:cacheprovider",
                        *plan.tests], root, PYTEST_TIMEOUT_S, env)
        # A missing or unreadable list means no baseline: every failure blocks.
        verdict = judge(0 if ok else 1, out, parse_known(_read(KNOWN_FAILURES)))
        if verdict.unexplained:
            failures.append(f"pytest on {len(plan.tests)} file(s) failed with no test to blame:\n{tail(out, 80)}")
        elif verdict.new:
            failures.append(
                f"pytest: {len(verdict.new)} new failure(s) in {len(plan.tests)} file(s) covering the edits "
                f"(not in .claude/hooks/known_failures.txt):\n" + "\n".join(verdict.new)
                + "\n\n" + failure_sections(out, verdict.new)
            )
        if verdict.skipped:
            notes.append(f"{len(verdict.skipped)} baseline failure(s) in known_failures.txt were skipped.")
        if verdict.fixed:
            notes.append("Now passing, delete from .claude/hooks/known_failures.txt to lock them green: "
                         + ", ".join(verdict.fixed))

    if plan.uncovered:
        notes.append("No test file references: " + ", ".join(plan.uncovered)
                     + ". Add tests for the pure logic (CLAUDE.md) or confirm coverage another way.")

    if plan.frontend_ts:
        fe = root / "frontend"
        tsc = fe / "node_modules" / "typescript" / "bin" / "tsc"
        vitest = fe / "node_modules" / "vitest" / "vitest.mjs"
        if not tsc.is_file() or not vitest.is_file():
            failures.append("frontend tooling missing: run `npm ci` in frontend/ (with the user's yes)")
        else:
            ok, out = _run(["node", str(tsc), "--noEmit"], fe, NODE_TIMEOUT_S)
            if not ok:
                failures.append(f"tsc --noEmit (frontend):\n{tail(out, 40)}")
            rel_fe = [r[len("frontend/"):] for r in plan.frontend_ts]
            ok, out = _run(["node", str(vitest), "related", "--run", "--passWithNoTests", *rel_fe], fe, NODE_TIMEOUT_S)
            if not ok:
                failures.append(f"vitest related (frontend):\n{tail(out, 40)}")
    return failures, notes


def main() -> int:
    event = read_event()
    session_id = str(event.get("session_id") or "")
    root = project_dir()
    edited = [p for p in edited_paths(session_id) if not p.startswith(".claude/hooks/.state/")]
    if not edited:
        return 0

    state_path = gate_file(session_id)
    state = {"blocks": 0}
    if event.get("stop_hook_active") and state_path.exists():
        try:
            state = json.loads(state_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            print(f"stop_gate: unreadable gate state, restarting the count ({exc})", file=sys.stderr)

    failures, notes = run_gate(root, edited)

    if not failures:
        edits_file(session_id).unlink(missing_ok=True)
        state_path.unlink(missing_ok=True)
        if notes:
            emit({"systemMessage": "Stop gate passed. " + " ".join(notes)})
        return 0

    blocks = int(state.get("blocks", 0)) + 1
    if blocks > MAX_BLOCKS:
        state_path.unlink(missing_ok=True)
        emit({"systemMessage": (
            f"Stop gate still failing after {MAX_BLOCKS} attempts; not blocking again. Unresolved:\n\n"
            + "\n\n".join(f.splitlines()[0] for f in failures)
        )})
        return 0

    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps({"blocks": blocks}), encoding="utf-8")
    emit({
        "decision": "block",
        "reason": (
            f"Stop gate (attempt {blocks}/{MAX_BLOCKS}) failed for files edited this session "
            f"({len(edited)} file(s)). Fix the cause, don't weaken the test:\n\n" + "\n\n".join(failures)
            + ("\n\nNote: " + " ".join(notes) if notes else "")
        ),
    })
    return 0


if __name__ == "__main__":
    sys.exit(main())
