"""Shared loader and session-state helpers for Antigravity hooks.

Named `_loader.py` (not `_common.py`) so it never shadows `.claude/hooks/_common.py`
when dynamically importing modules from `.claude/hooks/`. Standard library only.
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

HOOKS_DIR = Path(__file__).resolve().parent
REPO_ROOT = HOOKS_DIR.parents[1]
CLAUDE_HOOKS_DIR = REPO_ROOT / ".claude" / "hooks"
STATE_SUBPATH = Path(".agents") / "hooks" / ".state"
STATE_DIR = HOOKS_DIR / ".state"


def load_claude(name: str) -> ModuleType:
    """Import `.claude/hooks/<name>.py` by file path, sharing its pure logic."""
    mod_name = f"sentinel_claude_{name}"
    existing = sys.modules.get(mod_name)
    if existing is not None:
        return existing
    claude_dir_str = str(CLAUDE_HOOKS_DIR)
    if claude_dir_str not in sys.path:
        sys.path.insert(0, claude_dir_str)
    path = CLAUDE_HOOKS_DIR / f"{name}.py"
    spec = importlib.util.spec_from_file_location(mod_name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Could not load shared Claude hook module: {path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    spec.loader.exec_module(mod)
    return mod


def repo_root(event: dict[str, Any] | None = None) -> Path:
    """Resolve the repository root for this hook invocation.

    Prefers `REPO_ROOT` (including when Antigravity opens a multi-root workspace
    containing this repo or a subdirectory of it). Falls back to an explicit
    external `workspacePaths[0]` only when `REPO_ROOT` is unrelated (e.g. an
    isolated test workspace passed on stdin).
    """
    if isinstance(event, dict):
        ws_list = event.get("workspacePaths")
        if isinstance(ws_list, list) and ws_list:
            resolved = [Path(str(w)).resolve() for w in ws_list if w]
            for ws in resolved:
                if ws == REPO_ROOT or ws.is_relative_to(REPO_ROOT):
                    return REPO_ROOT
            if resolved and resolved[0].is_dir():
                return resolved[0]
    return REPO_ROOT


def state_dir(root: Path | None = None) -> Path:
    """Per-workspace directory for Antigravity hook session state."""
    if root is None or root.resolve() == REPO_ROOT:
        return STATE_DIR
    return root / STATE_SUBPATH


def session_id(event: dict[str, Any]) -> str:
    """Antigravity conversation identifier used to isolate per-session state."""
    return str(event.get("conversationId") or "")


def _session_key(sid: str) -> str:
    common = load_claude("_common")
    return str(common._session_key(sid))


def edits_file(sid: str, sdir: Path | None = None) -> Path:
    return (sdir or STATE_DIR) / f"{_session_key(sid)}.edits"


def gate_file(sid: str, sdir: Path | None = None) -> Path:
    return (sdir or STATE_DIR) / f"{_session_key(sid)}.gate.json"


def record_edit(sid: str, rel_path: str, sdir: Path | None = None) -> None:
    """Append one edited POSIX path (append-only for parallel PostToolUse safety)."""
    target_dir = sdir or STATE_DIR
    target_dir.mkdir(parents=True, exist_ok=True)
    with edits_file(sid, target_dir).open("a", encoding="utf-8") as fh:
        fh.write(rel_path + "\n")


def edited_paths(sid: str, sdir: Path | None = None) -> list[str]:
    """Distinct edited paths for the session, preserving first-edit order."""
    path = edits_file(sid, sdir)
    if not path.is_file():
        return []
    seen: dict[str, None] = {}
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        item = line.strip()
        if item:
            seen.setdefault(item, None)
    return list(seen)


def clear_session(sid: str, sdir: Path | None = None) -> None:
    """Remove both the edit list and retry counter for a session."""
    edits_file(sid, sdir).unlink(missing_ok=True)
    gate_file(sid, sdir).unlink(missing_ok=True)


def read_event() -> dict[str, Any]:
    return load_claude("_common").read_event()


def emit(payload: dict[str, Any]) -> None:
    load_claude("_common").emit(payload)
