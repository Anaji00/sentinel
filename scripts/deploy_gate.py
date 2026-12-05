"""Test gate for deploys. `python scripts/deploy_gate.py run` lints and tests, then stamps a hash of the deployed code; `check` (called by
scripts/redeploy.sh) passes only while the code still matches that stamp. The result is a file, so piping the run through `tail` cannot turn a
failure into a pass (a deploy once ran past a failing guard test that way)."""
from __future__ import annotations

import hashlib
import json
import os
import signal
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

ROOT = Path(__file__).resolve().parents[1]
HASHED_DIRS = ("services", "shared", "tests")
HASHED_FILES = ("docker-compose.yml", "scripts/healthcheck.py", "requirements-base.txt", "requirements-ml.txt")
STAMP = "logs/deploy_gate.json"
DEFAULT_TIMEOUT_SEC = 1800


def tree_hash(root: Path) -> str:
    files = [p for d in HASHED_DIRS for p in (root / d).rglob("*") if p.is_file() and "__pycache__" not in p.parts and ".pytest_cache" not in p.parts]
    files += [root / f for f in HASHED_FILES if (root / f).is_file()]
    h = hashlib.sha256()
    for p in sorted(files, key=lambda p: p.relative_to(root).as_posix()):
        h.update(p.relative_to(root).as_posix().encode() + b"\0" + hashlib.sha256(p.read_bytes()).digest())
    return h.hexdigest()


def run_limited(cmd: List[str], timeout: float, cwd: Path) -> int:
    """The command's exit code, or 124 after killing its whole process tree at the time limit (children included, so none is left behind)."""
    posix = os.name != "nt"
    proc = subprocess.Popen(cmd, cwd=cwd, start_new_session=posix)
    try:
        return proc.wait(timeout=timeout)
    except BaseException as exc:                    # a time limit or Ctrl-C: either way nothing may keep running
        if posix:
            os.killpg(proc.pid, signal.SIGKILL)
        else:
            subprocess.run(["taskkill", "/T", "/F", "/PID", str(proc.pid)], capture_output=True)
        proc.wait()
        if isinstance(exc, subprocess.TimeoutExpired):
            return 124
        raise


def refusal(root: Path) -> Optional[str]:
    """Why a deploy must not go ahead, or None."""
    try:
        stamp = json.loads((root / STAMP).read_text(encoding="utf-8"))
        passed = stamp["hash"]
    except (OSError, ValueError, KeyError, TypeError):
        return "no passing gate run is recorded"
    if passed != tree_hash(root):
        return f"the code changed after the last passing gate run ({stamp.get('passed_at', 'time unknown')})"
    return None


def run(root: Path, commands: List[List[str]], timeout: float) -> int:
    stamp = root / STAMP
    stamp.unlink(missing_ok=True)                   # a run that fails or dies must not leave an older pass standing
    before = tree_hash(root)
    for cmd in commands:
        code = run_limited(cmd, timeout, root)
        if code != 0:
            print(f"GATE FAILED (exit {code}{', time limit' if code == 124 else ''}): {' '.join(cmd)}", file=sys.stderr)
            return code
    if tree_hash(root) != before:
        print("GATE FAILED: the code changed while the gate ran; run it again", file=sys.stderr)
        return 3
    stamp.parent.mkdir(parents=True, exist_ok=True)
    stamp.write_text(json.dumps({"hash": before, "passed_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}), encoding="utf-8")
    print("GATE PASSED")
    return 0


def main(argv: List[str]) -> int:
    if argv == ["check"]:
        why = refusal(ROOT)
        if why:
            print(f"refusing to deploy: {why}. Run: python scripts/deploy_gate.py run", file=sys.stderr)
            return 4
        return 0
    if argv == ["run"]:
        timeout = float(os.getenv("GATE_TIMEOUT_SEC", str(DEFAULT_TIMEOUT_SEC)))
        # Run-breaking lint only (syntax, undefined names), the same set as CI. Needs ruff on PATH or named in RUFF.
        lint = [os.getenv("RUFF", "ruff"), "check", "--select", "E9,F63,F7,F82", "services", "shared", "tests"]
        tests = [sys.executable, "-m", "pytest", "tests/", "-q", "--tb=short"]
        return run(ROOT, [lint, tests], timeout)
    print("usage: deploy_gate.py run|check", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
