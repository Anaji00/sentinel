"""Antigravity PreToolUse adapter for file tools.

Reuses `.claude/hooks/guard_paths.check` directly so secret, lockfile, generated-dir,
`known_failures.txt`, and `.claude/` harness rules stay identical across both agents,
and adds `ask` protection for edits to `.agents/hooks/` and `.agents/hooks.json`.
"""
from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import emit, load_claude, read_event, repo_root  # noqa: E402

EDIT_TOOLS = {
    "write_file",
    "edit_file",
    "write_to_file",
    "replace_file_content",
    "multi_replace_file_content",
}
GREP_TOOLS = {"grep_search", "find_by_name"}
PATH_KEYS = (
    "Path",
    "TargetFile",
    "AbsolutePath",
    "File",
    "SearchPath",
    "SearchDirectory",
    "DirectoryPath",
    "file_path",
    "notebook_path",
    "path",
)


def _extract_path(args: dict[str, Any]) -> str:
    for key in PATH_KEYS:
        val = args.get(key)
        if isinstance(val, str) and val.strip():
            return val
    return ""


def _extract_glob(args: dict[str, Any]) -> str:
    parts: list[str] = []
    for key in ("Includes", "Pattern", "glob"):
        val = args.get(key)
        if isinstance(val, list):
            parts.extend(str(item) for item in val if item)
        elif isinstance(val, str) and val.strip():
            parts.append(val)
    return ",".join(parts)


def check_tool_call(tool_name: str, args: dict[str, Any], root: Path) -> tuple[str, str] | None:
    """Return `(decision, reason)` for an Antigravity file tool call, or None to allow."""
    common = load_claude("_common")
    claude_guard = load_claude("guard_paths")

    is_edit = tool_name in EDIT_TOOLS
    if is_edit:
        claude_tool = "Edit"
    elif tool_name in GREP_TOOLS:
        claude_tool = "Grep"
    else:
        claude_tool = "Read"

    raw_path = _extract_path(args)
    rel = common.rel_to_project(raw_path, root) if raw_path else None
    claude_input = {"glob": _extract_glob(args)} if claude_tool == "Grep" else {}

    verdict = claude_guard.check(claude_tool, claude_input, rel, raw_path)
    if verdict is not None:
        return verdict

    if is_edit and rel is not None and (rel.startswith(".agents/hooks/") or rel == ".agents/hooks.json"):
        return "ask", f"{rel} is part of the Antigravity harness; changing it changes the guards themselves."
    return None


def main() -> int:
    event = read_event()
    tool_call = event.get("toolCall")
    if not isinstance(tool_call, dict):
        emit({})
        return 0
    args = tool_call.get("args")
    if not isinstance(args, dict):
        emit({})
        return 0
    tool_name = str(tool_call.get("name") or "")
    verdict = check_tool_call(tool_name, args, repo_root(event))
    if verdict is None:
        emit({})
    else:
        emit({"decision": verdict[0], "reason": verdict[1]})
    return 0


if __name__ == "__main__":
    sys.exit(main())
