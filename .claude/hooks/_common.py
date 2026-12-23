"""Shared helpers for the Sentinel Claude Code hooks.

Standard library only: the hooks run on the host Python (3.11), and jq is not installed on this host.
Each hook reads one JSON event on stdin and answers on stdout (JSON) and through its exit code.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

HOOKS_DIR = Path(__file__).resolve().parent
STATE_DIR = HOOKS_DIR / ".state"

# The CI pin (.github/workflows/verify.yml). A different ruff can disagree with CI about F/E9.
RUFF_VERSION = "0.8.4"


def project_dir() -> Path:
    """The repo root: CLAUDE_PROJECT_DIR when Claude Code sets it (worktrees included), else two levels up."""
    env = os.environ.get("CLAUDE_PROJECT_DIR")
    return Path(env).resolve() if env else HOOKS_DIR.parents[1]


def read_event() -> dict[str, Any]:
    """The hook event from stdin. Malformed input is reported on stderr and treated as empty."""
    raw = sys.stdin.buffer.read().decode("utf-8", errors="replace")
    if not raw.strip():
        return {}
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        print(f"hook: unreadable event JSON ({exc})", file=sys.stderr)
        return {}
    return data if isinstance(data, dict) else {}


def emit(payload: dict[str, Any]) -> None:
    """Write the hook's JSON answer; ASCII-only so the Windows console code page cannot mangle it."""
    sys.stdout.write(json.dumps(payload, ensure_ascii=True))
    sys.stdout.flush()


def pre_tool_decision(decision: str, reason: str) -> None:
    """Answer a PreToolUse event with allow / ask / deny."""
    emit({
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": decision,
            "permissionDecisionReason": reason,
        }
    })


def rel_to_project(path_str: str, root: Path) -> str | None:
    """`path_str` as a POSIX path relative to `root`, or None when it lies outside the repo."""
    if not path_str:
        return None
    p = Path(path_str)
    if not p.is_absolute():
        p = root / p
    try:
        return p.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return None


def _session_key(session_id: str) -> str:
    key = re.sub(r"[^A-Za-z0-9_-]", "_", session_id or "")
    return key or "no-session"


def edits_file(session_id: str) -> Path:
    return STATE_DIR / f"{_session_key(session_id)}.edits"


def gate_file(session_id: str) -> Path:
    return STATE_DIR / f"{_session_key(session_id)}.gate.json"


def record_edit(session_id: str, rel_path: str) -> None:
    """Append one edited path. Append-only, so parallel PostToolUse hooks don't overwrite each other."""
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    with edits_file(session_id).open("a", encoding="utf-8") as fh:
        fh.write(rel_path + "\n")


def edited_paths(session_id: str) -> list[str]:
    """Distinct edited paths for the session, in first-edit order."""
    f = edits_file(session_id)
    if not f.exists():
        return []
    seen: dict[str, None] = {}
    for line in f.read_text(encoding="utf-8").splitlines():
        if line.strip():
            seen.setdefault(line.strip(), None)
    return list(seen)


def ruff_problem() -> str | None:
    """None when `python -m ruff` is the pinned version, else what is wrong."""
    try:
        out = subprocess.run(
            [sys.executable, "-m", "ruff", "--version"],
            capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return f"could not run ruff: {exc}"
    version = (out.stdout or out.stderr).strip()
    if out.returncode != 0:
        return f"ruff is not installed for {sys.executable} ({version or 'no output'})"
    if version.split()[-1:] != [RUFF_VERSION]:
        return f"expected ruff {RUFF_VERSION} (the CI pin), found '{version}'"
    return None


def run_ruff(files: list[str], cwd: Path) -> tuple[bool, str]:
    """ruff F,E9 on `files`. Returns (clean, output). A missing or wrong ruff counts as not clean."""
    problem = ruff_problem()
    if problem:
        return False, problem
    out = subprocess.run(
        [sys.executable, "-m", "ruff", "check", "--select", "F,E9", "--output-format", "concise",
         "--no-cache", *files],
        capture_output=True, text=True, timeout=120, cwd=str(cwd),
    )
    return out.returncode == 0, (out.stdout + out.stderr).strip()


def tail(text: str, lines: int = 60) -> str:
    parts = text.strip().splitlines()
    if len(parts) <= lines:
        return "\n".join(parts)
    return "\n".join([f"... ({len(parts) - lines} earlier lines cut)", *parts[-lines:]])
