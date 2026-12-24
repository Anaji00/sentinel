"""24 Dec 2026: only the first 1,000 contracts were read, so an active name's put/call volume covered its nearest expiries only."""
import asyncio

from tests.collection_fakes import Redis, Resp, Session, load

tradfi = load("services/collector-tradfi/main.py", "tradfi_option_chain_test")


def _pages(monkeypatch, *pages):
    monkeypatch.setattr(tradfi, "OPTION_PAGE_GAP_SEC", 0)
    queue = list(pages)
    session = Session(lambda _u, _p: queue.pop(0))
    return session, asyncio.run(tradfi.read_option_chain(session, "NVDA"))


def test_every_page_is_followed_to_the_end(monkeypatch):
    session, got = _pages(monkeypatch, Resp(js={"snapshots": {"a": 1}, "next_page_token": "x=="}), Resp(js={"snapshots": {"b": 2}}))
    assert got == (200, {"a": 1, "b": 2}, True, "")
    assert session.calls[1][0].endswith("&page_token=x%3D%3D")


def test_a_failed_later_page_keeps_what_was_read_and_says_so(monkeypatch):
    _, (status, chain, complete, _text) = _pages(
        monkeypatch, Resp(js={"snapshots": {"a": 1}, "next_page_token": "x"}), Resp(status=429, text="slow down"))
    assert (status, chain, complete) == (200, {"a": 1}, False)


def test_a_refused_first_page_reports_its_status(monkeypatch):
    _, got = _pages(monkeypatch, Resp(status=403, text="no"))
    assert got == (403, {}, False, "no")


def test_the_page_cap_reads_as_incomplete(monkeypatch):
    monkeypatch.setattr(tradfi, "OPTION_CHAIN_MAX_PAGES", 2)
    session, got = _pages(monkeypatch, *[Resp(js={"snapshots": {str(i): i}, "next_page_token": "x"}) for i in range(3)])
    assert got[2] is False and len(session.calls) == 2


def test_the_poller_records_positioning_from_whole_chains_only(monkeypatch):
    class Stop(BaseException):
        pass

    async def chain(_session, ticker):
        return 200, {"c": {}}, ticker == "AAA", ""
    recorded, shares = [], []

    async def positioning(_redis, ticker, _snapshots):
        recorded.append(ticker)

    async def share(_redis, source, read, total, complete=None):
        shares.append((source, read, total))
        raise Stop
    redis = Redis()

    async def symbols(*_a):
        return ["AAA", "BBB"]
    redis.zrevrange = symbols
    for name, value in (("read_option_chain", chain), ("_record_option_positioning", positioning), ("record_share", share),
                        ("_dns_cached_connector", lambda: None), ("safe_create_task", lambda coro, **_k: coro.close())):
        monkeypatch.setattr(tradfi, name, value)
    monkeypatch.setenv("ALPACA_API_KEY", "k")
    monkeypatch.setenv("ALPACA_SECRET_KEY", "s")

    async def go():
        try:
            await tradfi.poll_options(None, redis)
        except Stop:
            pass
    asyncio.run(go())
    assert recorded == ["AAA"]
    assert shares == [("option_chains", 1, 2)]


def test_a_whole_chain_ratio_is_never_measured_against_first_page_days():
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    dossier = (root / "services/agents/dossier_engine.py").read_text(encoding="utf-8")
    query = dossier[dossier.index("_OPTION_DAILY_SQL = "):]
    assert "whole_chain" in query[:query.index("ORDER BY")]
    assert tradfi._OPTION_DAILY_UPSERT.count("whole_chain") == 2
