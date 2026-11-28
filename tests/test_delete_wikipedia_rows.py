"""Deleting the old Wikipedia page-view rows (owner approval relayed 27 Nov; tracking was removed on 26 Nov). Dry run by default; a verified backup
file comes before any delete; only wikipedia_views rows are touched."""
import asyncio
import importlib.util
import json
import pathlib
from datetime import date, datetime, timezone

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _mod():
    spec = importlib.util.spec_from_file_location("delete_wikipedia_rows_under_test", ROOT / "scripts" / "delete_wikipedia_rows.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _row(ticker, d=12):
    return {"day": date(2026, 11, d), "ticker": ticker, "source": "wikipedia_views", "metrics": {"views": 5},
            "collected_at": datetime(2026, 11, 26, 16, tzinfo=timezone.utc)}


class _Db:
    def __init__(self, rows, others=7):
        self.rows, self.others, self.deletes = list(rows), others, []

    async def query(self, sql, *a):
        if "GROUP BY source" in sql:
            out = [{"source": "adanos_x", "n": self.others}]
            return out + ([{"source": "wikipedia_views", "n": len(self.rows)}] if self.rows else [])
        return list(self.rows)

    async def execute(self, sql, *a):
        self.deletes.append((sql, a))
        self.rows = []


def test_the_dry_run_counts_and_changes_nothing(tmp_path, capsys):
    db = _Db([_row("AAA"), _row("BBB", 13)])
    out = asyncio.run(_mod().run(db, apply=False, backup=tmp_path / "b.jsonl"))
    assert out == {"matched": 2, "backed_up": 0, "deleted": 0} and db.deletes == [] and not (tmp_path / "b.jsonl").exists()
    text = capsys.readouterr().out
    assert "wikipedia_views" in text and "adanos_x" in text and "dry run" in text


def test_apply_writes_the_backup_first_then_deletes_only_that_source(tmp_path):
    db = _Db([_row("AAA"), _row("BBB", 13)])
    path = tmp_path / "b.jsonl"
    out = asyncio.run(_mod().run(db, apply=True, backup=path))
    lines = [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines()]
    assert out == {"matched": 2, "backed_up": 2, "deleted": 2} and [x["ticker"] for x in lines] == ["AAA", "BBB"]
    assert lines[0]["metrics"] == {"views": 5} and lines[0]["day"] == "2026-11-12"
    ((sql, args),) = db.deletes
    assert "source = 'wikipedia_views'" in sql and "collected_at <= $1" in sql and args[0] == _row("AAA")["collected_at"]


def test_a_timestamp_returned_as_text_is_bound_as_a_datetime(tmp_path):
    db = _Db([{**_row("AAA"), "collected_at": "2026-11-26T16:00:00+00:00"}])
    assert asyncio.run(_mod().run(db, apply=True, backup=tmp_path / "b.jsonl"))["deleted"] == 1
    assert db.deletes[0][1][0] == datetime(2026, 11, 26, 16, tzinfo=timezone.utc)


def test_nothing_is_deleted_if_the_backup_cannot_be_written_or_already_exists(tmp_path):
    db = _Db([_row("AAA")])
    (tmp_path / "b.jsonl").write_text("an earlier backup\n", encoding="utf-8")
    with pytest.raises(FileExistsError):
        asyncio.run(_mod().run(db, apply=True, backup=tmp_path / "b.jsonl"))
    with pytest.raises(OSError):
        asyncio.run(_mod().run(db, apply=True, backup=tmp_path / "no" / "such" / "dir" / "b.jsonl"))
    assert db.deletes == [] and len(db.rows) == 1
    assert (tmp_path / "b.jsonl").read_text(encoding="utf-8") == "an earlier backup\n"


def test_no_rows_means_no_backup_and_no_delete(tmp_path):
    db = _Db([])
    out = asyncio.run(_mod().run(db, apply=True, backup=tmp_path / "b.jsonl"))
    assert out == {"matched": 0, "backed_up": 0, "deleted": 0} and db.deletes == [] and not (tmp_path / "b.jsonl").exists()
