"""The trader numbers view's nightly job (services/agents/numbers_job.py, 16 Dec 2026): split correction, stale prices left out,
missing caps fall back to the stored universe rather than every company, and one bad chunk does not stop the run."""
import asyncio
from datetime import date, timedelta

from services.agents import numbers_job as nj


def test_share_scale_only_corrects_split_ratios():
    assert nj.share_scale(2000.0, 10.0, 100.0) == 2.0            # a 2-for-1 after the last filing
    assert nj.share_scale(1000.0, 10.0, 100.0) == 1.0
    assert nj.share_scale(1300.0, 10.0, 100.0) == 1.0            # not a split ratio: left alone
    assert nj.share_scale(None, 10.0, 100.0) == 1.0


def _bars(t, last_day, n=300):
    return [{"ticker": t, "day": last_day - timedelta(days=n - 1 - i), "high": 11.0, "low": 9.0, "close": 10.0, "volume": 1e6}
            for i in range(n)]


def _facts(t):
    out = []
    for k, e in enumerate([date(2025, 12, 31), date(2026, 3, 31), date(2026, 6, 30), date(2026, 9, 30)]):
        f = e + timedelta(days=30)
        for c, val in (("Revenues", 100.0), ("NetIncomeLoss", 10.0), ("WeightedAverageNumberOfDilutedSharesOutstanding", 50.0)):
            out.append({"ticker": t, "concept": c, "period_start": e - timedelta(days=91), "period_end": e, "value": val,
                        "filed": f, "accn": f"{t}-{k}"})
        out.append({"ticker": t, "concept": "Assets", "period_start": None, "period_end": e, "value": 900.0, "filed": f, "accn": f"{t}-{k}"})
    return out


def test_a_stock_whose_last_bar_is_stale_gets_no_card():
    session = date(2026, 12, 15)
    cards = nj.build_cards(_facts("AAA") + _facts("BBB"), _bars("AAA", session) + _bars("BBB", session - timedelta(days=5)),
                           {}, [], {}, session)
    assert set(cards) == {"AAA"}
    assert cards["AAA"]["valuation"]["pe"] == 12.5                 # 10 x 50 shares / 40 earned


class _DB:
    def __init__(self, stored, fail_chunk=False):
        self.stored, self.fail_chunk, self.writes = stored, fail_chunk, []

    async def query(self, sql, *args):
        if "max(day) FROM stock_numbers_daily)" in sql:
            return [{"ticker": t} for t in self.stored]
        if sql == nj._ISSUERS_SQL:
            return [{"ticker": t} for t in args[0]]
        if "fundamental_facts" in sql:
            if self.fail_chunk and "AAA" in args[0]:
                raise RuntimeError("chunk failed")
            return [r for t in args[0] for r in _facts(t)]
        if "FROM daily_bars" in sql and "ANY" in sql:
            return [r for t in args[0] for r in _bars(t, date(2026, 12, 15))]
        return []

    async def execute_many(self, sql, rows):
        self.writes.append((sql, rows))

    async def execute(self, sql, *args):
        self.writes.append((sql, args))


class _Redis:
    def __init__(self, table):
        self.table = table

    async def hgetall(self, key):
        return self.table


def test_missing_caps_use_the_stored_universe_never_everything(monkeypatch):
    monkeypatch.setattr(nj, "CHUNK", 1)
    db = _DB(stored=["BBB"])
    n = asyncio.run(nj.NumbersJob(db, _Redis({})).run_once(date(2026, 12, 15)))
    assert n == 1 and [r[1] for r in db.writes[0][1]] == ["BBB"]
    empty = _DB(stored=[])
    assert asyncio.run(nj.NumbersJob(empty, _Redis({})).run_once(date(2026, 12, 15))) == 0 and not empty.writes


def test_one_failing_chunk_does_not_stop_the_run(monkeypatch):
    monkeypatch.setattr(nj, "CHUNK", 1)
    db = _DB(stored=[], fail_chunk=True)
    caps = {b"AAA": b"5e9", b"BBB": b"5e9", b"TINY": b"1e8"}
    n = asyncio.run(nj.NumbersJob(db, _Redis(caps)).run_once(date(2026, 12, 15)))
    assert n == 1 and [r[1] for r in db.writes[0][1]] == ["BBB"]


def test_sector_medians_need_five_members():
    cards = {f"T{i}": {"flat": {"pe": float(i)}} for i in range(6)}
    meds = nj.sector_medians(cards, {**{f"T{i}": "Tech" for i in range(5)}, "T5": "Energy"})
    assert meds["Tech"][0] == 5 and meds["Tech"][1]["pe"] == 2.0 and meds["Energy"][1]["pe"] is None


def test_screener_sorts_by_a_score_part_with_unscored_last():
    from shared.utils import screener as sc
    rows = [sc.build_row(t, {}, [], None, None, None, 2e9, numbers=n) for t, n in
            (("A", {"score": {"value": 20.0}}), ("B", {"score": {"value": 90.0}}), ("C", None))]
    assert [r["ticker"] for r in sc.select(rows, "value_score", "desc", 10, None)] == ["B", "A", "C"]
    assert [r["ticker"] for r in sc.select(rows, "value_score", "asc", 10, None)] == ["A", "B", "C"]


def test_the_route_says_when_a_stock_is_not_covered_and_merges_its_sector():
    from services.api_gateway.routes import stock_numbers as route

    class _RouteDB:
        def __init__(self, row):
            self.row = row

        async def query_one(self, sql, *args):
            if "stock_numbers_daily" in sql:
                return self.row
            return {"members": 40, "medians": {"pe": 18.0}}

    none = asyncio.run(route.numbers("ZZZZ", db=_RouteDB(None), redis=None, user={}))
    assert none["available"] is False and "not a forecast" in none["note"]
    row = {"day": date(2026, 12, 15), "sector": "Technology", "card": {"as_of": "2026-12-15", "valuation": {"pe": 20.0}},
           "score": {"value": 40.0}, "sector_score": {"value": 55.0}, "updated_at": "2026-12-16T16:56:47+00:00"}   # as the client returns it
    got = asyncio.run(route.numbers("aapl", db=_RouteDB(row), redis=None, user={}))
    assert got["ticker"] == "AAPL" and got["valuation"]["pe"] == 20.0 and got["sector_medians"] == {"members": 40, "pe": 18.0}


def test_warrants_are_left_out_and_a_run_replaces_its_session():
    sql = nj._ISSUERS_SQL
    assert "right(i.ticker, 1) IN ('W', 'U', 'R')" in sql and "r.ticker = left(i.ticker, 4)" in sql, \
        "RVMDW beside RVMD (16 Dec): a warrant's price times the company's shares is no market cap"
    db = _DB(stored=["BBB"])
    asyncio.run(nj.NumbersJob(db, _Redis({})).run_once(date(2026, 12, 15)))
    prune = [w for w in db.writes if w[0] == nj._PRUNE_SQL]
    assert prune and prune[0][1] == (date(2026, 12, 15), ["BBB"])
