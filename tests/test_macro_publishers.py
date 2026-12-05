"""Live macro releases read from their publishers instead of FRED (4 Dec 2026). Fixtures follow what each publisher returned that day."""
import asyncio
import importlib.util
import pathlib
import sys
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from shared.utils import altdata_publishers as pub
from shared.utils import macro_publishers as mp

MACRO = pathlib.Path(__file__).resolve().parents[1] / "services" / "collector-macro"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(f"publishers_test_{name}", MACRO / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


fred, releases, cal = _load("fred_releases"), _load("publisher_releases"), _load("economic_calendar")

STATEMENT = ("<div><p>The Federal Open Market Committee approved the following statement by a 10 – 2 vote: The Committee decided to maintain "
             "the target range for the federal funds rate at 3‑3/4 to 4 percent, in support of its mandate.</p><p>Voting against were two "
             "members, who preferred to raise the target range for the federal funds rate by 1/4 percentage point.</p></div>")
FEED = ("﻿<rss><channel><item><title>Minutes of the Federal Open Market Committee</title><link>https://x/m.htm</link>"
        "<pubDate>Wed, 18 Nov 2026 19:00:00 GMT</pubDate></item><item><title>Federal Reserve issues FOMC statement</title>"
        "<link>https://x/s.htm</link><pubDate>Wed, 9 Dec 2026 19:00:00 GMT</pubDate></item></channel></rss>")
CURVE = ('Date,"1 Mo","3 Mo","2 Yr","10 Yr"\n12/03/2026,4.00,3.90,3.60,4.10\n12/02/2026,4.00,3.90,3.55,4.12\n12/01/2026,4.00,,3.50,4.00\n')


def _series(sid):
    return next(s for s in fred.FRED_SERIES if s.series_id == sid)


def test_every_series_is_either_published_or_named_as_still_on_fred():
    live = {s.series_id for s in fred.FRED_SERIES} | {s.series_id for s in fred.FRED_CONTEXT_SERIES}
    assert live - mp.PUBLISHED == {"ICSA", "BAMLH0A0HYM2", "BAMLC0A0CM", "NFCI"}


def test_the_bea_scanner_reads_lines_split_across_chunks():
    body = (b'%SeriesCode,Period,Value\r\nA015RC,2026M10,"22,068"\r\nDPCERG,2026M09,"132.283"\r\nDPCCRG,2026M10,"131.312"\r\n'
            b'DPCERG,2026M10,"132.703"\r\n')
    scanner = mp.BeaScanner(mp.BEA_FILES["NipaDataM.txt"])
    for i in range(0, len(body), 7):
        scanner.feed(body[i:i + 7])
    obs = mp.observations(scanner.values(), "PCEPI", 5)
    assert obs == [{"date": "2026-10-01", "value": "132.703"}, {"date": "2026-09-01", "value": "132.283"}]


def test_a_quarter_is_dated_by_its_first_month_and_a_missing_series_is_an_error():
    scanner = mp.BeaScanner(mp.BEA_FILES["NipaDataQ.txt"])
    scanner.feed(b'A191RL,2026Q3,"4.3"\n')
    assert scanner.values()[0].period.isoformat() == "2026-07-01"
    with pytest.raises(ValueError):
        mp.BeaScanner(mp.BEA_FILES["NipaDataM.txt"]).values()


def test_the_curve_is_long_less_short_and_skips_a_blank_day():
    two = mp.curve_observations([CURVE], "T10Y2Y", 10)
    assert two[0] == {"date": "2026-12-03", "value": "0.5"} and len(two) == 3
    assert [o["date"] for o in mp.curve_observations([CURVE], "T10Y3M", 10)] == ["2026-12-03", "2026-12-02"]
    with pytest.raises(ValueError):
        mp.curve_observations(["<html></html>"], "T10Y2Y", 10)


@pytest.mark.parametrize("sentence, upper", [
    ("decided to maintain the target range for the federal funds rate at 3-3/4 to 4 percent", 4.0),
    ("decided to lower the target range for the federal funds rate by 1/4 percentage point to 3-1/2 to 3-3/4 percent", 3.75),
    ("decided to raise the target range for the federal funds rate by 1/2 percentage point to 4-1/4 to 4-1/2 percent", 4.5),
    ("decided to lower the target range for the federal funds rate by 1 percentage points to 0 to 1/4 percent", None),
    ("decided to maintain the target range for the federal funds rate at 0 to 1/4 percent", 0.25),
])
def test_statement_wordings(sentence, upper):
    page = f"<p>The Committee {sentence}.</p>"
    if upper is None:                       # a wording the reader does not know is refused, not guessed
        with pytest.raises(ValueError):
            mp.statement_upper(page)
    else:
        assert mp.statement_upper(page) == upper


def test_the_decision_is_read_and_not_the_dissent():
    assert mp.statement_upper(STATEMENT) == 4.0
    assert mp.newest_statement(FEED) == ("https://x/s.htm", datetime(2026, 12, 9, 19, tzinfo=timezone.utc))


def test_the_statement_leads_only_until_the_new_york_fed_reports_that_day():
    published = datetime(2026, 12, 9, 19, tzinfo=timezone.utc)
    behind = [{"date": "2026-12-09", "value": "4.0"}]
    merged, ahead = mp.with_statement(behind, published, 3.75)
    assert ahead and merged[0] == {"date": "2026-12-10", "value": "3.75"}
    caught = [{"date": "2026-12-10", "value": "3.75"}] + behind
    assert mp.with_statement(caught, published, 3.75) == (caught, False)


def test_bls_is_asked_often_only_around_the_release_hour():
    release_hour = datetime(2026, 12, 4, 13, 30, tzinfo=timezone.utc)       # a Friday
    night = datetime(2026, 12, 4, 3, 0, tzinfo=timezone.utc)
    assert mp.bls_due(night, None, False)
    assert mp.bls_due(release_hour, release_hour - timedelta(minutes=10), False)
    assert not mp.bls_due(night, night - timedelta(hours=1), False)
    assert mp.bls_due(night, night - timedelta(minutes=10), True)
    # a day without a restart stays inside the keyless allowance
    day, last, asked = datetime(2026, 12, 4, tzinfo=timezone.utc), None, 0
    for step in range(0, 24 * 60, 10):
        now = day + timedelta(minutes=step)
        if mp.bls_due(now, last, False):
            last, asked = now, asked + 1
    assert asked <= mp.BLS_DAILY_CAP


class _Store:
    def __init__(self):
        self.data = {}

    async def get(self, key):
        return self.data.get(key)

    async def set(self, key, value):
        self.data[key] = value

    async def incr(self, key):
        self.data[key] = int(self.data.get(key, 0)) + 1
        return self.data[key]

    async def expire(self, key, seconds):
        return True


def test_the_allowance_is_counted_across_restarts(monkeypatch):
    # The unregistered allowance. A full run loads `.env`, and a key there raised the cap and let this test through to the network path.
    monkeypatch.setattr(releases, "BLS_API_KEY", None)
    store = _Store()
    now = datetime(2026, 12, 4, 13, 30, tzinfo=timezone.utc)
    store.data[releases.BLS_CALLS_KEY.format(day="2026-12-04")] = mp.BLS_DAILY_CAP
    feeds = releases.ReleaseFeeds()
    feeds.redis = store
    with pytest.raises(RuntimeError, match="allowance"):
        asyncio.run(feeds.read(MagicMock(), "PAYEMS", 26, now))
    assert asyncio.run(feeds.read(MagicMock(), "PAYEMS", 26, now + timedelta(minutes=1))) is None


def test_a_forgotten_statement_cannot_announce_the_old_range(monkeypatch):
    """The feed fails after a decision was read: the stored statement still leads, so the New York Fed's older range is not re-announced."""
    store = _Store()
    published = datetime(2026, 12, 9, 19, tzinfo=timezone.utc)
    store.data[releases.FOMC_STATEMENT_KEY] = releases.Statement(link="https://x/s.htm", published=published, upper=3.75).model_dump_json()

    async def broken(session, url):
        raise RuntimeError("down")

    monkeypatch.setattr(releases, "_text", broken)
    feeds = releases.ReleaseFeeds()
    feeds.redis = store

    class _Resp:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def json(self, content_type=None):
            return {"refRates": [{"effectiveDate": "2026-12-09", "targetRateTo": 4.0}]}

    session = MagicMock()
    session.get = MagicMock(return_value=_Resp())
    reading = asyncio.run(feeds.read(session, pub.FED_TARGET, 26, published + timedelta(days=1)))
    assert reading.source == "federalreserve" and reading.observations[0]["value"] == "3.75"


def test_a_source_that_lags_neither_announces_nor_rewinds():
    release = {"period": "2026-09-01", "actual": 1.0, "previous": 0.9}
    assert fred.is_behind(release, "period:2026-10-01")
    assert not fred.is_behind(release, "period:2026-09-01") and not fred.is_behind(release, None)
    assert not fred.is_behind(release, "value:4.0")
    c = cal.EconomicCalendarCollector(producer=MagicMock(), redis_client=MagicMock())
    c.producer.send = AsyncMock()
    c.redis.raw.hget = AsyncMock(return_value="period:2026-10-01")
    c.redis.raw.hset = AsyncMock()
    c._get_session = AsyncMock(return_value=MagicMock())

    async def read(session, series, limit, now):
        if series.series_id != "UNRATE":
            return None
        return [{"date": "2026-09-01", "value": "4.2"}, {"date": "2026-08-01", "value": "4.1"}], None, "bls"

    c._read = read
    assert asyncio.run(c.poll_releases()) == []
    c.redis.raw.hset.assert_not_awaited()


def test_a_published_series_is_never_read_from_fred(monkeypatch):
    async def forbidden(session, series):
        raise AssertionError(f"FRED asked for {series.series_id}")

    monkeypatch.setattr(cal.fred, "fetch_series", forbidden)
    monkeypatch.setattr(cal.fred, "FRED_API_KEY", "k")
    c = cal.EconomicCalendarCollector()
    c.feeds.read = AsyncMock(return_value=None)
    for series in [_series("CPIAUCSL"), _series("PCEPI"), _series("DFEDTARU")]:
        assert asyncio.run(c._read(MagicMock(), series, 26, datetime.now(timezone.utc))) is None


def test_enrichment_stores_a_release_from_each_publisher():
    from services.enrichment.enrichers.tradfi import PASSTHROUGH_SOURCES

    assert {"bls", "bea", "nyfed", "federalreserve", "treasury", "fred"} <= PASSTHROUGH_SOURCES
