"""One symbol Alpaca cannot read must not cost the other forty-nine their bars (30 and 31 Dec 2026: 20 of about 46 groups lost)."""
import asyncio
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
for p in (str(ROOT), str(ROOT / "services" / "collector-tradfi")):
    if p not in sys.path:
        sys.path.insert(0, p)

import historical_backfill as hb  # noqa: E402

BAR = {"t": "2026-10-01T14:00:00Z", "o": 10, "h": 11, "l": 9, "c": 10, "v": 100}


class _Db:
    def __init__(self):
        self.rows = []

    async def execute_many(self, sql, rows):
        self.rows += rows


class _Response:
    def __init__(self, status, body):
        self.status, self._body = status, body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def text(self):
        return str(self._body)

    async def json(self):
        return self._body


class _Alpaca:
    """Refuses the whole request, naming the first symbol it does not know, as the real endpoint does."""

    def __init__(self, unreadable=(), status=400, message='{"message":"invalid symbol: %s"}'):
        self.unreadable, self.status, self.message, self.asked = set(unreadable), status, message, []

    def get(self, url, params, headers, timeout):
        names = params["symbols"].split(",")
        self.asked.append(names)
        bad = next((n for n in names if n in self.unreadable), None)
        if bad:
            return _Response(self.status, self.message % bad if "%s" in self.message else self.message)
        return _Response(200, {"bars": {n: [BAR] for n in names}})

    async def close(self):
        pass


@pytest.fixture(autouse=True)
def quiet(monkeypatch):
    async def now(*_a, **_k):
        return None

    async def flushed(_db):
        return {}

    monkeypatch.setattr(hb, "_credentials", lambda: {"k": "v"})
    monkeypatch.setattr(hb, "INTER_REQUEST_SLEEP_SEC", 0)
    monkeypatch.setattr(hb.api_pace, "slot", now)
    monkeypatch.setattr(hb, "save_refresh_state", now)
    monkeypatch.setattr(hb, "mark_refresh_window", lambda *a: None)
    monkeypatch.setattr(hb, "flush_aggregate_refresh", flushed)
    monkeypatch.setattr(hb, "_REFUSED", set())


@pytest.mark.parametrize("load", [hb.backfill_bars, hb.backfill_daily_bars])
def test_the_rest_of_the_group_is_loaded(load):
    alpaca, db = _Alpaca({"QQZZ", "BRK-B"}), _Db()
    names = ["aapl", "Z AND ZG", "N/A", "(CALX)", "ASX:LNW", "CL=F", "", "600036", "BA.", "AAVEUSD", "QQZZ", "BRK-B", "BRK.B", "MSFT"]
    report = asyncio.run(load(db, names, lookback_days=5, session=alpaca))
    assert {r[0] for r in db.rows} == {"AAPL", "BRK.B", "MSFT"} and report["tickers_with_data"] == 3
    assert report["errors"] == [] and report["refused_symbols"] == ["QQZZ", "BRK-B"]
    assert alpaca.asked[0] == ["AAPL", "QQZZ", "BRK-B", "BRK.B", "MSFT"], "a name no symbol can look like is never sent"
    asyncio.run(load(db, names, lookback_days=5, session=alpaca))
    assert alpaca.asked[-1] == ["AAPL", "BRK.B", "MSFT"] and len(alpaca.asked) == 4, "a refused name is not sent again"


def test_a_group_of_nothing_but_bad_names_ends():
    alpaca = _Alpaca({"QQZZ"})
    report = asyncio.run(hb.backfill_bars(_Db(), ["QQZZ", "N/A"], lookback_days=5, session=alpaca))
    assert len(alpaca.asked) == 1 and report["errors"] == [] and report["bars_written"] == 0


@pytest.mark.parametrize("status, message", [(400, "invalid symbol: NOTASKED"), (500, "server error"), (429, "too many requests")])
def test_any_other_refusal_stays_an_error_and_is_not_repeated(status, message):
    alpaca = _Alpaca({"AAPL"}, status, message)
    report = asyncio.run(hb.backfill_bars(_Db(), ["AAPL", "MSFT"], lookback_days=5, session=alpaca))
    assert len(alpaca.asked) == 1 and len(report["errors"]) == 1 and report["refused_symbols"] == []


def test_refusals_are_bounded(monkeypatch):
    monkeypatch.setattr(hb, "MAX_REFUSED_PER_RUN", 2)
    alpaca = _Alpaca({"AA", "BB", "CC"})
    report = asyncio.run(hb.backfill_bars(_Db(), ["AA", "BB", "CC", "DD"], lookback_days=5, session=alpaca))
    assert len(alpaca.asked) == 3 and len(report["errors"]) == 1


def test_a_report_names_what_was_not_answered(monkeypatch):
    alpaca = _Alpaca({"AAPL"}, 500, "server error")
    monkeypatch.setattr(hb, "SYMBOLS_PER_REQUEST", 2)
    for load in (hb.backfill_bars, hb.backfill_daily_bars):
        report = asyncio.run(load(_Db(), ["AAPL", "MSFT", "KO", "PEP"], lookback_days=5, session=alpaca))
        assert report["failed_tickers"] == ["AAPL", "MSFT"] and report["tickers_with_data"] == 2


def test_bars_that_could_not_be_stored_are_not_history(monkeypatch):
    async def lost(_db, _rows):
        return 0

    monkeypatch.setattr(hb, "_write_rows", lost)
    assert asyncio.run(hb.backfill_bars(_Db(), ["KO"], lookback_days=5, session=_Alpaca()))["failed_tickers"] == ["KO"]


def test_new_requests_go_first_and_the_missed_ones_follow_a_few_at_a_time():
    done = {"AA", "BB", "CC", "DD", "Z AND ZG", "N/A"}
    pick = hb.names_to_load({"ZZ", "AA", "TSX:ENB"}, done, {"BB"}, {}, room=2)
    assert pick == ["ZZ", "AA", "CC"]
    assert hb.names_to_load(set(), done, {"AA", "BB", "CC"}, {}, room=2) == ["DD"]
    assert hb.names_to_load({"ZZ"}, done, {"BB"}, {"AA": hb.HISTORY_MAX_TRIES, "ZZ": hb.HISTORY_MAX_TRIES}, room=9) == ["CC", "DD"]


class _Sets:
    """The Redis sets the loop keeps."""

    def __init__(self, **sets):
        self.sets = {k: set(v) for k, v in sets.items()}

    async def smembers(self, key):
        return set(self.sets.get(key, ()))

    async def sadd(self, key, *names):
        self.sets.setdefault(key, set()).update(names)

    async def expire(self, *_a):
        return True

    async def zrange(self, *_a):
        return []


def test_the_loop_gives_the_missed_names_their_history(monkeypatch):
    """Two names marked as done: one holds old bars, the other's request failed. Only the second is asked for again, and a name that fails stays open."""
    import importlib.util
    from types import SimpleNamespace

    from shared.utils import signal_store as store

    spec = importlib.util.spec_from_file_location("tradfi_main_history", ROOT / "services" / "collector-tradfi" / "main.py")
    main = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(main)
    raw = _Sets(**{store.BARS_BACKFILLED_KEY: {"KO", "PEP"}, store.NEEDS_BARS_KEY: {"NEWA", "DOWN"}})
    asked = []

    class Db:
        async def query(self, sql, *args):
            return [{"ticker": "KO"}] if sql == hb._OLD_BARS_SQL else []

    async def bars(_db, names, timeframe, lookback_days):
        asked.append((lookback_days, list(names)))
        return {"pages": 1, "bars_written": 1, "tickers_with_data": 1, "failed_tickers": ["DOWN"] if "DOWN" in names else []}

    async def daily(_db, names, lookback_days):
        return {"pages": 1, "failed_tickers": ["PEP"], "errors": ["x"]}

    async def nothing(*_a, **_k):
        return set()

    class Stop(BaseException):
        pass

    async def sleep(seconds):
        if seconds == main.SIGNAL_BACKFILL_INTERVAL_SEC:
            raise Stop

    async def db():
        return Db()

    monkeypatch.setattr(hb, "backfill_bars", bars)
    monkeypatch.setattr(hb, "backfill_daily_bars", daily)
    monkeypatch.setattr("shared.db.get_timescale", db)
    for name in ("refresh_rollups", "_breadth_backfill", "_delisted_backfill", "_tracked_daily_names"):
        monkeypatch.setattr(main, name, nothing)
    monkeypatch.setattr(main, "asyncio", SimpleNamespace(sleep=sleep))
    with pytest.raises(Stop):
        asyncio.run(main._signal_backfill_loop(raw))
    assert asked[0] == (hb.DEFAULT_LOOKBACK_DAYS, ["DOWN", "NEWA", "PEP"])
    assert raw.sets[store.BARS_HISTORY_KEY] == {"KO", "NEWA", "PEP"}, "the one that failed is asked for again"
    assert "KO" in raw.sets[store.DAILY_DEEP_KEY] and "PEP" not in raw.sets[store.DAILY_DEEP_KEY], "one failed group holds back only its own names"
