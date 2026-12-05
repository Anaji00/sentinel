"""The off-drive backup copy (4 Dec 2026): inert until configured, verified before it counts, and it deletes nothing."""
from __future__ import annotations

import hashlib
import importlib.util
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("backup_copy", ROOT / "scripts" / "backup_copy.py")
bc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bc)


def _snapshot(folder: pathlib.Path, name: str, complete: bool = True) -> pathlib.Path:
    snap = folder / name
    (snap / "redis").mkdir(parents=True)
    (snap / "timescale.dump").write_bytes(b"db")
    (snap / "redis" / "a").write_bytes(b"r")
    if complete:
        sums = "".join(f"{hashlib.sha256((snap / n).read_bytes()).hexdigest()} *./{n}\n" for n in ("timescale.dump", "redis/a"))
        (snap / "SHA256SUMS").write_text(sums)
    return snap


def test_unset_or_same_drive_or_missing_folder_copies_nothing(tmp_path) -> None:
    _snapshot(tmp_path / "daily", "2026-12-03T130003Z")
    (tmp_path / "out").mkdir()
    assert bc.copy_newest(tmp_path / "daily", "") == 2
    assert bc.copy_newest(tmp_path / "daily", str(tmp_path / "absent")) == 1 and not (tmp_path / "absent").exists()
    assert bc.copy_newest(tmp_path / "daily", str(tmp_path / "out"), repo=tmp_path) == 1 and not list((tmp_path / "out").iterdir())


def test_the_newest_complete_snapshot_is_copied_and_verified(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(bc, "same_drive", lambda a, b: False)
    _snapshot(tmp_path / "daily", "2026-12-02T130000Z")
    _snapshot(tmp_path / "daily", "2026-12-04T130000Z", complete=False)
    out = tmp_path / "out"
    out.mkdir()
    assert bc.copy_newest(tmp_path / "daily", str(out)) == 0
    assert [p.name for p in out.iterdir()] == ["2026-12-02T130000Z"] and bc.check(str(out)) == 0
    (out / "2026-12-02T130000Z" / "redis" / "a").write_bytes(b"rot")
    assert bc.check(str(out)) == 1 and bc.copy_newest(tmp_path / "daily", str(out)) == 1
    assert (out / "2026-12-02T130000Z" / "redis" / "a").read_bytes() == b"rot"          # a bad copy is reported, never removed


def test_a_snapshot_without_the_database_in_its_checksums_is_damaged(tmp_path) -> None:
    snap = _snapshot(tmp_path, "2026-12-02T130000Z")
    (snap / "SHA256SUMS").write_text("")
    assert "database dump" in bc.damage(snap)
