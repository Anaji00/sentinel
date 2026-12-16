"""Antigravity PostToolUse adapter that records edited repository files per session.

Appends each successfully edited repo-relative path into `.agents/hooks/.state/`
and immediately returns `{}` so edits stay sub-second. Lint and test checks run
in `stop_gate.py`.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import emit, load_claude, read_event, record_edit, repo_root, session_id, state_dir  # noqa: E402

PATH_KEYS = ("Path", "TargetFile", "AbsolutePath", "file_path", "notebook_path")
IGNORED_PREFIXES = (".agents/hooks/.state/", ".claude/hooks/.state/")


def main() -> int:
    event = read_event()
    if event.get("error"):
        emit({})
        return 0
    tool_call = event.get("toolCall")
    if not isinstance(tool_call, dict):
        emit({})
        return 0
    args = tool_call.get("args")
    if not isinstance(args, dict):
        emit({})
        return 0

    raw_path = ""
    for key in PATH_KEYS:
        val = args.get(key)
        if isinstance(val, str) and val.strip():
            raw_path = val
            break

    if raw_path:
        common = load_claude("_common")
        root = repo_root(event)
        rel = common.rel_to_project(raw_path, root)
        if rel is not None and not rel.startswith(IGNORED_PREFIXES):
            record_edit(session_id(event), rel, state_dir(root))

    emit({})
    return 0


if __name__ == "__main__":
    sys.exit(main())
