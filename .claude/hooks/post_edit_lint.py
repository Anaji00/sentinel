"""PostToolUse hook for Edit, Write, MultiEdit and NotebookEdit.

Records every edited file inside the repo for the session (the Stop gate reads the list), then lints an
edited `.py` file with ruff F,E9. Findings go back to Claude as a block, so they are fixed while the
edit is fresh rather than discovered at the end.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _common import emit, project_dir, read_event, record_edit, rel_to_project, run_ruff, tail  # noqa: E402


def main() -> int:
    event = read_event()
    tool_input = event.get("tool_input") or {}
    if not isinstance(tool_input, dict):
        return 0
    raw = str(tool_input.get("file_path") or tool_input.get("notebook_path") or "")
    root = project_dir()
    rel = rel_to_project(raw, root) if raw else None
    if rel is None or rel.startswith(".claude/hooks/.state/"):
        return 0

    record_edit(str(event.get("session_id") or ""), rel)

    if not rel.endswith(".py") or not (root / rel).is_file():
        return 0
    clean, output = run_ruff([rel], root)
    if not clean:
        emit({
            "decision": "block",
            "reason": f"ruff F,E9 failed on {rel} (fix before moving on):\n{tail(output, 40)}",
        })
    return 0


if __name__ == "__main__":
    sys.exit(main())
