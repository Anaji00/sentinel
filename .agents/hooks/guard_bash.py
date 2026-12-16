"""Antigravity PreToolUse adapter for shell commands (`run_command`).

Reuses `.claude/hooks/guard_bash.check_command` verbatim for parity with Claude Code
(secrets / live Alpaca endpoint -> `deny`; destructive & outward commands -> `ask`),
plus `deny` for PowerShell `env:` provider reads via `Get-Content`/`gc`/`cat`/`type`
and `ask` for shell writes targeting `.agents/hooks` or `.agents/hooks.json`.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _loader import emit, load_claude, read_event  # noqa: E402

_SEP = r"[^|;&\n]*"
PS_ENV_READ = re.compile(r"\b(Get-Content|gc|cat|type)\b" + _SEP + r"\benv:", re.IGNORECASE)
AGENTS_HARNESS_WRITE = re.compile(
    r"(>|\btee\b|\bsed\s+-i|\bmv\b|\bcp\b|\brm\b|Set-Content|Add-Content|Out-File|"
    r"Remove-Item|Move-Item|Copy-Item|Clear-Content)" + _SEP + r"\.agents[/\\]hooks",
    re.IGNORECASE,
)


def check_command(command: str) -> tuple[str, str] | None:
    """Return `(decision, reason)` for a shell command, or None to allow."""
    if not command:
        return None
    claude_guard = load_claude("guard_bash")
    verdict = claude_guard.check_command(command)

    if verdict is not None and verdict[0] == "deny":
        return verdict
    if PS_ENV_READ.search(command):
        return (
            "deny",
            "Blocked by .agents/hooks/guard_bash.py: reading the env: provider exposes environment secrets.",
        )
    if verdict is not None:
        return verdict
    if AGENTS_HARNESS_WRITE.search(command):
        return (
            "ask",
            "Needs the user's yes (AGENTS.md Safety): writing to the Antigravity harness changes the guards themselves.",
        )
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
    command = str(args.get("CommandLine") or args.get("command") or "")
    verdict = check_command(command)
    if verdict is None:
        emit({})
    else:
        emit({"decision": verdict[0], "reason": verdict[1]})
    return 0


if __name__ == "__main__":
    sys.exit(main())
