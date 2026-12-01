"""The end-of-day option summary job: what it asks for, what it stores, and what stops it. No network, no database."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from tests.test_option_surface_alpaca import NOW, SPOT, TODAY, _chain

ROOT = Path(__file__).resolve().parents[1]


def _load():
    spec = importlib.util.spec_from_file_location("alpaca_surface_under_test", ROOT / "services/collector-tradfi/alpaca_surface.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


job = _load()


class Resp:
    def __init__(self, status, body):
        self.status, self.body = status, body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def json(self):
        return self.body


class Session:
    def __init__(self, status=200):
        self.status, self.asked = status, []
        self.contracts, self.snaps = _chain()

    def get(self, url, params=None, timeout=None):
        self.asked.append((url, params))
        if self.status != 200:
            return Resp(self.status, {})
        if "contracts" in url:                          # two pages, to prove they are joined
            half = len(self.contracts) // 2
            if params.get("page_token"):
                return Resp(200, {"option_contracts": self.contracts[half:], "next_page_token": None})
            return Resp(200, {"option_contracts": self.contracts[:half], "next_page_token": "p2"})
        return Resp(200, {"snapshots": self.snaps, "next_page_token": None})


class Db:
    def __init__(self, stored=(), with_close=True):
        self.stored, self.rows, self.with_close = list(stored), [], with_close

    async def query(self, sql, *args):
        if sql == job.STORED_SQL:
            return [{"ticker": t} for t in self.stored]
        last = TODAY if self.with_close else TODAY - timedelta(days=1)
        return [{"day": last - timedelta(days=k), "close": SPOT * (1 + 0.01 * (k % 3))} for k in range(21)]

    async def execute(self, sql, *args):
        self.rows.append(args)


class Raw:
    def __init__(self, book):
        self.book = book

    async def get(self, key):
        return json.dumps(self.book) if self.book is not None else None


def _client(session):
    return job.Client(session, gap=0)


def test_it_stores_one_row_per_wanted_name_and_skips_those_already_stored():
    db = Db(stored=["SPY"])
    out = asyncio.run(job.run_once(_client(Session()), db, Raw({"long": ["ABC"], "short": ["abc"]}), TODAY, now=NOW))
    assert out == {"wanted": 4, "stored_before": 1, "written": 3, "failed": 0}
    assert sorted(r[0] for r in db.rows) == ["ABC", "IWM", "QQQ"]
    row = dict(zip(("ticker", "day") + job.COLUMNS + job.COVERAGE, db.rows[0]))
    assert row["day"] == TODAY and row["net_gex"] is not None and row["with_iv"] > 0 and row["spot"] == SPOT


def test_the_statement_matches_its_row_and_the_migration():
    assert len(re.findall(r"\$\d+", job.UPSERT_SQL)) == len(("ticker", "day") + job.COLUMNS + job.COVERAGE)
    sql = (ROOT / "shared/db/migrate.py").read_text(encoding="utf-8")
    table = sql[sql.index("CREATE TABLE IF NOT EXISTS option_surface_indicative"):]
    table = table[:table.index(");")]
    # 30 Nov 2026: a column may be created with the table (0110) or added later (0117).
    added = sql[sql.index("ALTER TABLE option_surface_indicative"):]
    added = added[:added.index(";")]
    for column in ("ticker", "day", "source", "fetched_at") + job.COLUMNS + job.COVERAGE:
        assert re.search(rf"^\s+{column}\s", table, re.M) or f"ADD COLUMN IF NOT EXISTS {column} " in added, column
    assert "option_chain_daily" not in job.UPSERT_SQL


def test_no_close_for_the_session_stores_nothing():
    db = Db(with_close=False)
    out = asyncio.run(job.run_once(_client(Session()), db, Raw(None), TODAY, now=NOW))
    assert out["written"] == 0 and out["failed"] == 3 and not db.rows


def test_repeated_refusals_end_the_pass():
    session = Session(status=403)
    with pytest.raises(job.Refused):
        asyncio.run(job.run_once(_client(session), Db(), Raw({"long": [f"N{i}" for i in range(60)], "short": []}), TODAY, now=NOW))
    assert len(session.asked) == job.REFUSAL_STREAK


def test_the_session_is_the_last_one_whose_close_has_passed():
    at = lambda s: datetime.fromisoformat(s).replace(tzinfo=timezone.utc)
    assert job.completed_session(at("2026-11-24T22:00:00")) == date(2026, 11, 24)        # 17:00 New York
    assert job.completed_session(at("2026-11-24T18:00:00")) == date(2026, 11, 23)        # during the session
    assert job.completed_session(at("2026-11-28T04:30:00")) == date(2026, 11, 27)        # Friday night
    assert job.completed_session(at("2026-11-26T23:00:00")) == date(2026, 11, 25)        # Thanksgiving


def test_it_can_be_switched_off(monkeypatch):
    monkeypatch.setenv("OPTION_SURFACE_INDICATIVE", "0")
    assert job.enabled() is False
    asyncio.run(job.run_forever())                       # returns at once
