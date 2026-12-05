"""The deploy gate (4 Dec 2026): redeploy needs a passing run over exactly the code being deployed."""
from __future__ import annotations

import importlib.util
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("deploy_gate", ROOT / "scripts" / "deploy_gate.py")
gate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gate)


def _py(code: str) -> list:
    return [sys.executable, "-c", code]


def test_only_a_passing_run_over_unchanged_code_allows_a_deploy(tmp_path) -> None:
    (tmp_path / "services").mkdir()
    (tmp_path / "services" / "a.py").write_text("x = 1\n")
    assert gate.refusal(tmp_path) is not None
    assert gate.run(tmp_path, [_py("pass")], 60) == 0 and gate.refusal(tmp_path) is None
    (tmp_path / "services" / "a.py").write_text("x = 2\n")
    assert "changed" in gate.refusal(tmp_path)
    assert gate.run(tmp_path, [_py("raise SystemExit(1)")], 60) == 1 and gate.refusal(tmp_path) is not None


def test_a_hung_run_is_stopped_and_not_stamped(tmp_path) -> None:
    assert gate.run(tmp_path, [_py("import time; time.sleep(60)")], 2) == 124
    assert gate.refusal(tmp_path) is not None


def test_code_edited_during_the_run_is_not_stamped(tmp_path) -> None:
    (tmp_path / "shared").mkdir()
    assert gate.run(tmp_path, [_py("open('shared/b.py', 'w').write('y')")], 60) == 3
    assert gate.refusal(tmp_path) is not None


def test_redeploy_checks_the_gate_before_it_recreates_anything() -> None:
    src = (ROOT / "scripts" / "redeploy.sh").read_text(encoding="utf-8")
    assert "set -euo pipefail" in src
    assert src.index("scripts/deploy_gate.py check") < src.index("up -d --no-build --force-recreate")
