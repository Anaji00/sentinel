"""Copies the newest complete daily snapshot to a second drive and checks the copy against its checksums. It runs only once the owner has set
BACKUP_COPY_DIR (environment, or that line in .env) to an existing folder on another drive. It deletes nothing, there or here.

  python scripts/backup_copy.py          copy the newest snapshot and verify it
  python scripts/backup_copy.py check    verify the newest copy already there

Checksums show the copy is intact. That its database restores is shown by scripts/restore_drill.sh <copy>."""
from __future__ import annotations

import hashlib
import os
import re
import shutil
import sys
from pathlib import Path
from typing import List, Optional

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
SETTING = "BACKUP_COPY_DIR"
SNAPSHOT = re.compile(r"^20\d\d-\d\d-\d\dT\d{6}Z$")


def snapshots(folder: Path) -> List[Path]:
    """Complete snapshots in a folder, newest first. backup.sh writes SHA256SUMS last, so one without it did not finish."""
    return sorted((p for p in folder.glob("*") if SNAPSHOT.match(p.name) and (p / "SHA256SUMS").is_file()), reverse=True)


def damage(snapshot: Path) -> Optional[str]:
    """What is wrong with a snapshot against its own SHA256SUMS, or None."""
    listed = []
    try:
        for line in (snapshot / "SHA256SUMS").read_text(encoding="utf-8").splitlines():
            digest, name = line.split(maxsplit=1)
            listed.append((digest, name.lstrip("*").removeprefix("./")))
    except (OSError, ValueError) as exc:
        return f"SHA256SUMS cannot be read ({type(exc).__name__})"
    if "timescale.dump" not in [n for _, n in listed]:
        return "SHA256SUMS does not list the database dump"
    for digest, name in listed:
        h = hashlib.sha256()
        try:
            with open(snapshot / name, "rb") as fh:
                for block in iter(lambda: fh.read(1 << 20), b""):
                    h.update(block)
        except OSError:
            return f"missing or unreadable: {name}"
        if h.hexdigest() != digest.lower():
            return f"checksum mismatch: {name}"
    return None


def same_drive(a: Path, b: Path) -> bool:
    return a.stat().st_dev == b.stat().st_dev


def copy_newest(source: Path, destination: str, repo: Path = ROOT) -> int:
    if not destination:
        print(f"not configured: set {SETTING} to a folder on another drive. Nothing was copied.", file=sys.stderr)
        return 2
    dest = Path(destination)
    if not dest.is_dir():                        # never create it: with the drive unplugged that would make a folder somewhere else
        print(f"FAILED: {dest} is not an existing folder (is the drive connected?)", file=sys.stderr)
        return 1
    if same_drive(dest, repo):
        print(f"FAILED: {dest} is on the same drive as the data, so it protects nothing", file=sys.stderr)
        return 1
    found = snapshots(source)
    if not found:
        print(f"FAILED: no complete snapshot in {source}", file=sys.stderr)
        return 1
    newest, target = found[0], dest / found[0].name
    if not target.exists():
        need = sum(p.stat().st_size for p in newest.rglob("*") if p.is_file())
        if shutil.disk_usage(dest).free < need * 1.05:
            print(f"FAILED: {dest} has too little free space for {need / 1e9:.1f} GB", file=sys.stderr)
            return 1
        partial = dest / f"{newest.name}.partial"
        shutil.copytree(newest, partial, dirs_exist_ok=True)
        why = damage(partial)
        if why:
            print(f"FAILED: the copy at {partial} is not intact: {why}", file=sys.stderr)
            return 1
        partial.rename(target)
    else:
        why = damage(target)
        if why:
            print(f"FAILED: {target} already exists and is not intact: {why}. It was left as it is.", file=sys.stderr)
            return 1
    print(f"OK: {target} matches its checksums. Restore test: bash scripts/restore_drill.sh \"{target.as_posix()}\"")
    return 0


def check(destination: str) -> int:
    if not destination or not Path(destination).is_dir():
        print(f"FAILED: {SETTING} is not set to an existing folder", file=sys.stderr)
        return 2
    found = snapshots(Path(destination))
    why = damage(found[0]) if found else "no complete snapshot there"
    print(f"FAILED: {why}" if why else f"OK: {found[0]} matches its checksums", file=sys.stderr if why else sys.stdout)
    return 1 if why else 0


def setting() -> str:
    return (os.getenv(SETTING) or dotenv_values(ROOT / ".env").get(SETTING) or "").strip()


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        sys.exit(check(setting()))
    if sys.argv[1:]:
        print("usage: backup_copy.py [check]", file=sys.stderr)
        sys.exit(2)
    sys.exit(copy_newest(ROOT / "backups" / "daily", setting()))
