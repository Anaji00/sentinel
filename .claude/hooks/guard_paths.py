"""PreToolUse guard for file tools (Read, Edit, Write, MultiEdit, NotebookEdit, Grep).

deny: secrets (`.env`, `.env.*` other than the templates, keys, credential files) for any file tool;
      lockfiles and generated output for the editing tools.
ask:  edits to the harness itself (`.claude/settings*.json`, `.claude/hooks/`).

Limit: a Grep over a whole directory is not inspected file by file; ripgrep's ignore rules keep the
gitignored, hidden `.env` out of it.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path, PurePosixPath
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _common import pre_tool_decision, project_dir, read_event, rel_to_project  # noqa: E402

EDIT_TOOLS = {"Edit", "Write", "MultiEdit", "NotebookEdit"}

ENV_TEMPLATES = {"example", "sample", "template"}
SECRET_NAME = re.compile(
    r"""^(
        .+\.(pem|key|p12|pfx|jks|keystore)
      | id_(rsa|dsa|ecdsa|ed25519)(\.pub)?
      | credentials(\.json)?
      | secrets?\.(json|ya?ml|toml|env)
      | service[-_]account.*\.json
      | \.(npmrc|pypirc|netrc|htpasswd|pgpass)
    )$""",
    re.IGNORECASE | re.VERBOSE,
)

LOCKFILES = {"package-lock.json", "yarn.lock", "pnpm-lock.yaml", "tsconfig.tsbuildinfo", "next-env.d.ts"}
GENERATED_DIRS = {".next", "__generated__", "node_modules", "__pycache__"}
KNOWN_FAILURES_NAME = "known_failures.txt"


def is_env_secret(name: str) -> bool:
    """`.env`, `.env.local`, `prod.env`, but not `.env.example` and friends."""
    low = name.lower()
    if low == ".env" or (low.endswith(".env") and len(low) > 4):
        return True
    if low.startswith(".env."):
        return low[len(".env."):] not in ENV_TEMPLATES
    return False


def is_secret_path(path: str) -> bool:
    name = PurePosixPath(path.replace("\\", "/")).name
    return is_env_secret(name) or bool(SECRET_NAME.match(name))


def glob_targets_secret(glob: str) -> bool:
    """A Grep `glob` aimed at env files or keys (e.g. `.env*`, `*.pem`)."""
    for part in re.split(r"[,{}\s]+", glob or ""):
        name = part.rsplit("/", 1)[-1]
        if not name:
            continue
        core = name.lower().lstrip("*")
        if (core.startswith(".env") or core.endswith(".env") or core.endswith(".env*")) and not any(
            core.endswith("." + t) for t in ENV_TEMPLATES
        ):
            return True
        if is_secret_path(name.replace("*", "x")):
            return True
    return False


def check(tool: str, tool_input: dict[str, Any], rel: str | None, raw_path: str) -> tuple[str, str] | None:
    """(decision, reason) for one file-tool call, or None to let normal permissions decide.

    `rel` is the path relative to the repo (None outside it); `raw_path` is the path as given.
    """
    path_for_rules = rel if rel is not None else raw_path.replace("\\", "/")
    if path_for_rules and is_secret_path(path_for_rules):
        return "deny", (
            f"{path_for_rules} holds secrets and is off-limits to Claude (CLAUDE.md: never read or echo .env). "
            "Use .env.example for variable names, or reach the service through the app."
        )
    if tool == "Grep" and glob_targets_secret(str(tool_input.get("glob") or "")):
        return "deny", "Grep glob targets env or key files; secrets are off-limits. Search .env.example instead."

    if tool in EDIT_TOOLS and path_for_rules:
        parts = PurePosixPath(path_for_rules).parts
        if parts and parts[-1] in LOCKFILES:
            return "deny", (
                f"{path_for_rules} is generated; don't hand-edit it. Change the source (package.json, tsconfig) "
                "and let the tool regenerate it."
            )
        if GENERATED_DIRS.intersection(parts):
            return "deny", f"{path_for_rules} is generated build or dependency output; edit the source instead."
        if parts and parts[-1] == KNOWN_FAILURES_NAME:
            return "deny", (
                f"{path_for_rules} is the Stop gate's baseline of pre-existing test failures. Only the owner edits it: "
                "adding a test there would hide a regression. Fix the failing test instead, and tell the user "
                "which lines to delete when a listed test passes."
            )
        if rel is not None and (
            rel.startswith(".claude/hooks/")
            or re.fullmatch(r"\.claude/settings(\.local)?\.json", rel)
            or rel.startswith(".agents/hooks/")
            or rel == ".agents/hooks.json"
        ):
            return "ask", f"{rel} is part of the agent harness; changing it changes the guards themselves."
    return None


def main() -> int:
    event = read_event()
    tool = str(event.get("tool_name") or "")
    tool_input = event.get("tool_input") or {}
    if not isinstance(tool_input, dict):
        return 0
    raw = str(tool_input.get("file_path") or tool_input.get("notebook_path") or tool_input.get("path") or "")
    rel = rel_to_project(raw, project_dir()) if raw else None
    verdict = check(tool, tool_input, rel, raw)
    if verdict:
        pre_tool_decision(*verdict)
    return 0


if __name__ == "__main__":
    sys.exit(main())
