"""Record-only retail attention and sentiment (26 Nov 2026, owner yes): ApeWisdom mention counts and Adanos bullish/bearish figures for Reddit and X.
Nothing may read them into trading, alerts or a model until a test written in advance passes."""
import asyncio
import importlib.util
import pathlib
from datetime import date, datetime, timezone

import pytest

from shared.utils import retail_attention as ra

ROOT = pathlib.Path(__file__).resolve().parents[1]
JOB = ROOT / "services" / "collector-social" / "retail_attention.py"


def _job(name):
    spec = importlib.util.spec_from_file_location(name, JOB)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_trade_prints_and_page_views_are_not_tracked():
    """Owner, 26 Nov 2026: only sentiment and what traders talk about."""
    for p in (JOB, ROOT / "shared" / "utils" / "retail_attention.py"):
        src = p.read_text(encoding="utf-8").lower()
        for gone in ("stocks/trades", "sip_retail_flow", "retailflow", "bjzz", "alpaca", "wikipedia_views", "wikidata", "pageviews"):
            assert gone not in src, f"{p.name} still has {gone}"


def test_apewisdom_rows_keep_stock_tickers_and_numbers():
    page = {"results": [{"rank": 1, "ticker": "NVDA", "mentions": "373", "upvotes": "900", "rank_24h_ago": "1", "mentions_24h_ago": "627"},
                        {"rank": 2, "ticker": "BTC.X", "mentions": 11}, {"rank": 3, "ticker": "GME", "mentions": "x"},
                        {"rank": 4, "ticker": "MU", "mentions": 88, "mentions_24h_ago": None}]}
    rows = ra.parse_apewisdom(page)
    assert [r[0] for r in rows] == ["NVDA", "MU"]
    assert rows[0][1]["mentions"] == 373 and rows[0][1]["mentions_24h_ago"] == 627 and rows[1][1]["mentions_24h_ago"] is None


def test_adanos_rows_keep_sentiment_and_drop_unusable_entries():
    body = [{"ticker": "nvda", "mentions": 2346, "unique_posts": 348, "sentiment_score": -0.033, "bullish_pct": 13, "bearish_pct": 20,
             "buzz_score": 86.1, "trend": "falling", "trend_history": [1, 2, 3], "company_name": "NVIDIA"},
            {"ticker": "", "mentions": 3}, {"ticker": "AAA", "mentions": None}, "junk"]
    ((ticker, m),) = ra.parse_adanos(body)
    assert ticker == "NVDA" and m["bullish_pct"] == 13 and m["bearish_pct"] == 20 and m["sentiment_score"] == -0.033
    assert m["mentions"] == 2346 and m["trend"] == "falling" and "trend_history" not in m and m["scorer"] == "adanos"
    assert ra.parse_adanos({"detail": "error"}) == []


def test_the_days_asked_for_are_completed_utc_days():
    at = lambda h: datetime(2026, 11, 27, h, 0, tzinfo=timezone.utc)
    assert ra.completed_days(at(3), 3) == [date(2026, 11, 24), date(2026, 11, 25), date(2026, 11, 26)]
    assert ra.completed_days(at(0), 1) == [date(2026, 11, 25)], "just after midnight the day is not settled yet"


class _Resp:
    def __init__(self, status, body, headers=None):
        self.status, self._body, self.headers = status, body, headers or {}

    async def json(self, content_type=None):
        return self._body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class _Session:
    def __init__(self, *responses):
        self.responses, self.calls = list(responses), []

    def get(self, url, headers=None, params=None, timeout=None):
        self.calls.append((url, headers, params))
        return self.responses.pop(0)


class _Db:
    def __init__(self):
        self.rows = []

    async def execute_many(self, sql, rows):
        self.rows += rows


def test_adanos_sends_the_key_only_as_a_header_and_stores_one_day(monkeypatch):
    job = _job("retail_job_adanos")
    monkeypatch.setenv("ADANOS_API_KEY", "sk_test_secret")
    session = _Session(_Resp(200, [{"ticker": "AAPL", "mentions": 5, "bullish_pct": 27}], {"X-RateLimit-Remaining-Monthly": "200"}))
    db = _Db()
    n = asyncio.run(job.collect_adanos(session, db, "adanos_reddit", date(2026, 11, 26), backfilled=False))
    url, headers, params = session.calls[0]
    assert n == 1 and url.endswith("/reddit/stocks/v1/trending")
    assert headers["X-API-Key"] == "sk_test_secret" and "sk_test_secret" not in url + str(params)
    assert params == {"from": "2026-11-26", "to": "2026-11-26", "limit": "100"}
    day, ticker, source, metrics = db.rows[0]
    assert (day, ticker, source) == (date(2026, 11, 26), "AAPL", "adanos_reddit")
    assert metrics["backfilled"] is False and "sk_test_secret" not in str(metrics)


def test_a_rate_limit_stops_without_a_retry_and_a_low_allowance_stops_before_it_is_spent(monkeypatch):
    job = _job("retail_job_adanos_limits")
    monkeypatch.setenv("ADANOS_API_KEY", "k")
    session = _Session(_Resp(429, None, {"Retry-After": "60"}))
    with pytest.raises(RuntimeError, match="429"):
        asyncio.run(job.collect_adanos(session, _Db(), "adanos_x", date(2026, 11, 26), backfilled=False))
    assert len(session.calls) == 1
    low = _Session(_Resp(200, [{"ticker": "A", "mentions": 1}], {"X-RateLimit-Remaining-Monthly": str(job.ADANOS_RESERVE)}))
    asyncio.run(job.collect_adanos(low, _Db(), "adanos_x", date(2026, 11, 26), backfilled=False))
    assert job.allowance_exhausted()
    with pytest.raises(RuntimeError, match="allowance"):
        asyncio.run(job.collect_adanos(low, _Db(), "adanos_x", date(2026, 11, 25), backfilled=False))
    assert len(low.calls) == 1, "no request is made once the reserve is reached"


def test_without_a_key_nothing_is_requested(monkeypatch):
    job = _job("retail_job_nokey")
    monkeypatch.delenv("ADANOS_API_KEY", raising=False)
    session = _Session()
    with pytest.raises(RuntimeError, match="ADANOS_API_KEY"):
        asyncio.run(job.collect_adanos(session, _Db(), "adanos_reddit", date(2026, 11, 26), backfilled=False))
    assert session.calls == []


def test_rows_are_inserted_once_and_never_overwritten():
    src = JOB.read_text(encoding="utf-8")
    assert "ON CONFLICT (day, ticker, source) DO NOTHING" in src and "DO UPDATE" not in src


def test_record_only_nothing_outside_the_collector_reads_the_table():
    readers = []
    for base in ("services", "shared"):
        for p in (ROOT / base).rglob("*.py"):
            if p.name in ("retail_attention.py", "migrate.py"):
                continue
            if "retail_attention_daily" in p.read_text(encoding="utf-8", errors="replace"):
                readers.append(str(p))
    assert readers == [], "a consumer needs a pre-registered test first"
    job = JOB.read_text(encoding="utf-8")
    for forbidden in ("producer.send", "SentinelProducer", "ollama", "hosted_llm", "REDDIT_PASS", "REDDIT_EMAIL"):
        assert forbidden not in job


def test_a_part_that_keeps_failing_is_parked_after_a_few_attempts():
    job = _job("retail_job_parts")

    class Raw:
        def __init__(self):
            self.kv = {}

        async def get(self, k):
            return self.kv.get(k)

        async def set(self, k, v, **kw):
            self.kv[k] = v

        async def incr(self, k):
            self.kv[k] = int(self.kv.get(k, 0)) + 1
            return self.kv[k]

        async def expire(self, k, s):
            return True

    calls = []

    async def failing():
        calls.append(1)
        raise ConnectionError("down")

    async def empty():
        return 0

    raw = Raw()
    for _ in range(6):
        asyncio.run(job.run_part(raw, "apewisdom", date(2026, 11, 26), failing))
    assert len(calls) == job.MAX_ATTEMPTS
    asyncio.run(job.run_part(raw, "adanos_x", date(2026, 11, 26), empty))
    assert raw.kv.get(job.done_key("adanos_x", date(2026, 11, 26))) is None, "nothing stored is not success"
