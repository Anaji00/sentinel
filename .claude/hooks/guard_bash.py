"""PreToolUse guard for shell tools (Bash, PowerShell).

deny: commands that would print or leak secrets (`.env` files, `docker inspect` env blocks, unquieted
      `docker compose config`, environment dumps, echoing secret variables) and anything aimed at the live
      Alpaca trading host (paper trading only).
ask:  destructive or outward-facing commands: history-rewriting or discarding git, commit and push,
      recursive deletes, `make nuke`/`clean`, volume and prune commands, `compose down`, DROP/TRUNCATE/DELETE
      and store flushes, Kafka topic deletes, package installs, and writes to the harness itself.

Matching is textual: a pattern quoted inside a commit message also matches, which errs towards asking.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _common import pre_tool_decision, read_event  # noqa: E402

IC = re.IGNORECASE
ENV_TEMPLATES = {"example", "sample", "template"}

# `.env` or `.env.<suffix>` as a word in the command (`cat .env`, `open('.env')`, `foo/.env.local`).
ENV_FILE = re.compile(r"""(?:^|[\s'"=:/\\(<>|;&,])\.env(?:\.([\w-]+))?(?=$|[\s'"|;&)<>,])""")

GIT = r"\bgit(?:\s+-[Cc]\s+\S+)*\s+"
SEP = r"[^|;&\n]*"  # rest of the same simple command

SECRET_VAR = re.compile(
    r"""(\$\{?|\$env:|%|os\.environ(?:\.get)?\(?\[?\s*['"]|getenv\(\s*['"])[A-Za-z_]*(PASSWORD|SECRET|TOKEN|API_KEY|PRIVATE_KEY|_KEY)\b""",
    IC,
)
PRINTS = re.compile(r"\b(echo|printf|print|Write-Output|Write-Host|cat|type)\b", IC)
TALKS_TO_A_STORE = re.compile(r"\b(psql|docker\s+exec|cypher-shell|redis-cli|curl|python|asyncpg|Invoke-WebRequest|Invoke-RestMethod)\b", IC)

DENY: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\bprintenv\b", IC), "printenv dumps the environment, which holds secrets"),
    (re.compile(r"(?:^|[\s;&|(])env\s*(?:$|[|;&>)])", IC), "a bare `env` dumps the environment, which holds secrets"),
    (re.compile(r"\b(Get-ChildItem|gci|Get-Content|gc|dir|ls|Get-Item)\s+(?:-[^\s]+\s+)*env:", IC), "reading env: dumps the environment, which holds secrets"),
    (re.compile(r"GetEnvironmentVariables\b", IC), "dumping environment variables exposes secrets"),
    (re.compile(r"\b(?:print|pprint|json\.dumps)\s*\([^)]*os\.environ\b|\b(?:dict|list)\s*\(\s*os\.environ\b", IC), "dumping os.environ exposes secrets"),
    (re.compile(r"/proc/\S*/environ\b", IC), "/proc/*/environ holds the process's secrets"),
    (re.compile(r"//api\.alpaca\.markets\b", IC), "api.alpaca.markets is the LIVE trading host; Sentinel trades paper only"),
    (re.compile(r"(>|\btee\b|\bsed\s+-i|\bmv\b|\bcp\b|\brm\b|\bgit\s+(checkout|restore)\b|Set-Content|Add-Content|Out-File|"
                r"Remove-Item|Move-Item|Copy-Item|Clear-Content|write_text|write\(|open\()" + SEP + r"known_failures\.txt", IC),
     "known_failures.txt is the Stop gate's baseline; only the owner changes it (adding a test hides a regression)"),
]

SECRET_FILE_TOKEN = re.compile(
    r"""(?:^|[\s'"=:/\\(<>|;&,])([^\s'"<>|;&,()]*?(?:"""
    r"""\.(?:pem|key)|"""
    r"""[\w-]+\.env|"""
    r"""credentials\.json|"""
    r"""\.pgpass|"""
    r"""secrets?\.(?:json|ya?ml|toml|env)"""
    r"""))(?=$|[\s'"|;&)<>,])""",
    IC,
)

ASK: list[tuple[re.Pattern[str], str]] = [
    (re.compile(GIT + r"commit\b", IC), "git commit (CLAUDE.md: commit only when asked)"),
    (re.compile(GIT + r"push\b", IC), "git push publishes to the remote"),
    (re.compile(GIT + r"reset\b" + SEP + r"--hard\b", IC), "git reset --hard discards work"),
    (re.compile(GIT + r"clean\b", IC), "git clean deletes untracked files"),
    (re.compile(GIT + r"(checkout|switch|restore)\b", IC), "git checkout/switch/restore can switch branches or discard uncommitted work"),
    (re.compile(GIT + r"stash\s+(drop|clear)\b", IC), "dropping a stash loses it"),
    (re.compile(GIT + r"branch\b" + SEP + r"(\s-D\b|--delete\b" + SEP + r"--force\b)", IC), "force-deleting a branch"),
    (re.compile(GIT + r"(rebase|filter-branch|filter-repo)\b", IC), "rewriting git history"),
    (re.compile(r"\brm\b" + SEP + r"\s-(-recursive\b|[a-zA-Z]*[rR])", IC), "recursive rm"),
    (re.compile(r"\b(Remove-Item|ri|rm|del|rmdir|rd)\b" + SEP + r"-Recurse\b", IC), "recursive Remove-Item"),
    (re.compile(r"\b(rmdir|rd|del)\s" + SEP + r"/s\b", IC), "recursive delete"),
    (re.compile(r"\bfind\b" + SEP + r"\s-delete\b", IC), "find -delete"),
    (re.compile(r"\bshutil\.rmtree\b", IC), "shutil.rmtree deletes a tree"),
    (re.compile(r"\bmake\s" + SEP + r"\b(nuke|clean)\b", IC), "make nuke/clean removes containers, images or volumes"),
    (re.compile(r"\bdocker\s+volume\s+(rm|prune)\b", IC), "deleting Docker volumes destroys data"),
    (re.compile(r"\bdocker\s+(system|image|container|builder|network)\s+prune\b", IC), "docker prune"),
    (re.compile(r"\bdocker[\s-]+compose\b" + SEP + r"\s(down|rm)\b", IC), "compose down/rm stops the platform (and -v deletes volumes)"),
    (re.compile(r"\bkafka-topics\b" + SEP + r"--delete\b", IC), "deleting a Kafka topic"),
    (re.compile(r"\bkafka-consumer-groups\b" + SEP + r"--(delete|reset-offsets)\b", IC), "changing Kafka consumer offsets"),
    (re.compile(r"\b(pip3?|uv\s+pip)\s+install\b|\bpython3?\s+-m\s+pip\s+install\b|\buv\s+add\b", IC),
     "installing Python packages (no new third-party packages; never into the host Python)"),
    (re.compile(r"\bnpm\s+(install|i|ci|add|uninstall|update|remove)\b|\b(yarn|pnpm)\s+(add|install|remove)\b", IC),
     "npm install rewrites node_modules and package-lock.json"),
    (re.compile(r"(>|\btee\b|\bsed\s+-i|\bmv\b|\bcp\b|\brm\b|Set-Content|Add-Content|Out-File|Remove-Item|Move-Item|Copy-Item)"
                + SEP + r"(\.claude[/\\](settings|hooks)|\.agents[/\\]hooks(\.json|[/\\]|$))", IC),
     "writing to the agent harness changes the guards themselves"),
]

# Destructive only when the command actually reaches a database or store, so `grep "DELETE FROM"` stays quiet.
STORE_ASK: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"\bDROP\s+(TABLE|DATABASE|SCHEMA|VIEW|MATERIALIZED\s+VIEW|INDEX|EXTENSION|FUNCTION)\b", IC), "DROP in SQL"),
    (re.compile(r"\bTRUNCATE\b", IC), "TRUNCATE in SQL"),
    (re.compile(r"\bDELETE\s+FROM\b", IC), "DELETE FROM in SQL (row deletes need a yes)"),
    (re.compile(r"\bALTER\s+TABLE\b" + SEP + r"\bDROP\b", IC), "ALTER TABLE ... DROP"),
    (re.compile(r"\bdrop_chunks\b", IC), "drop_chunks deletes TimescaleDB data"),
    (re.compile(r"\bDETACH\s+DELETE\b", IC), "Neo4j DETACH DELETE"),
    (re.compile(r"\bFLUSH(ALL|DB)\b", IC), "Redis FLUSHALL/FLUSHDB"),
    (re.compile(r"\bdelete_collection\b|-X\s*DELETE\b|-Method\s+Delete\b", IC), "HTTP DELETE / Qdrant collection delete"),
]


def env_file_refs(command: str) -> list[str]:
    """`.env` files named in the command, templates (`.env.example`) excluded."""
    hits = []
    for m in ENV_FILE.finditer(command):
        suffix = (m.group(1) or "").lower()
        if suffix not in ENV_TEMPLATES:
            hits.append(".env" + (f".{suffix}" if suffix else ""))
    return hits


def secret_file_refs(command: str) -> list[str]:
    """Key/credential/secret files named as shell tokens (templates excluded)."""
    hits = []
    for m in SECRET_FILE_TOKEN.finditer(command):
        tok = m.group(1)
        name = tok.rsplit("/", 1)[-1].rsplit("\\", 1)[-1].lower()
        if name in {".env.example", ".env.sample", ".env.template"} or name.endswith((".env.example", ".env.sample", ".env.template")):
            continue
        hits.append(name)
    return hits


def docker_inspect_leaks(command: str) -> bool:
    """`docker inspect` without a --format that avoids the environment block."""
    for m in re.finditer(r"\bdocker\s+(?:container\s+|image\s+)?inspect\b(" + SEP + ")", command, IC):
        rest = m.group(1)
        fmt = re.search(r"(?:--format|-f)(?:\s+|=)(\S.*)", rest)
        if not fmt or re.search(r"\bEnv\b|\{\{\s*json\s+\.\s*\}\}|\{\{\s*\.Config\s*\}\}|\{\{\s*json\s+\.Config\s*\}\}", fmt.group(1), IC):
            return True
    return False


def compose_config_leaks(command: str) -> bool:
    """`docker compose config` prints interpolated secrets unless quieted or limited to names."""
    for m in re.finditer(r"\bdocker[\s-]+compose\b(" + SEP + r")", command, IC):
        rest = m.group(1)
        if re.search(r"\bconfig\b", rest) and not re.search(
            r"(\s--quiet\b|\s-q\b|--services\b|--profiles\b|--volumes\b|--images\b|--networks\b|--hash\b)", rest
        ):
            return True
    return False


def check_command(command: str) -> tuple[str, str] | None:
    """(decision, reason) for a shell command, or None to let normal permissions decide."""
    denies: list[str] = []
    envs = env_file_refs(command)
    if envs:
        denies.append(f"references {', '.join(sorted(set(envs)))}, which holds secrets (use .env.example for names)")
    secrets = secret_file_refs(command)
    if secrets:
        denies.append(f"references secret file(s): {', '.join(sorted(set(secrets)))}")
    if docker_inspect_leaks(command):
        denies.append("docker inspect without a --format that excludes Env prints container secrets")
    if compose_config_leaks(command):
        denies.append("docker compose config without --quiet prints resolved secrets")
    if PRINTS.search(command) and SECRET_VAR.search(command):
        denies.append("prints a secret-looking variable")
    denies += [reason for pat, reason in DENY if pat.search(command)]
    if denies:
        return "deny", "Blocked by .claude/hooks/guard_bash.py: " + "; ".join(denies) + "."

    asks = [reason for pat, reason in ASK if pat.search(command)]
    if TALKS_TO_A_STORE.search(command):
        asks += [reason for pat, reason in STORE_ASK if pat.search(command)]
    if asks:
        return "ask", "Needs the user's yes (CLAUDE.md Safety): " + "; ".join(dict.fromkeys(asks)) + "."
    return None


def main() -> int:
    event = read_event()
    tool_input = event.get("tool_input") or {}
    command = str(tool_input.get("command") or "") if isinstance(tool_input, dict) else ""
    verdict = check_command(command) if command else None
    if verdict:
        pre_tool_decision(*verdict)
    return 0


if __name__ == "__main__":
    sys.exit(main())
