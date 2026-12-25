"""Conflict zones read from GDELT's bulk files (25 Dec 2026: its search API refused five requests in six)."""
from __future__ import annotations

import asyncio
import gzip
import importlib.util
import io
import json
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from shared.utils import gdelt_files as gf
from shared.utils.conflict_zones import GDELT_COUNTS_KEY, ZONE_LIVE_KEY, assess_status

ROOT = Path(__file__).resolve().parents[1]
NEWEST = datetime(2026, 12, 25, 20, 15, tzinfo=timezone.utc)


def _row(url: str, root: str = "19", place: str = "Ukraine", lat: str = "49", lon: str = "32") -> str:
    cells = [""] * 61
    cells[28], cells[52], cells[56], cells[57], cells[60] = root, place, lat, lon, url
    return "\t".join(cells)


def _events(*rows: str) -> bytes:
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        z.writestr("x.export.CSV", "\n".join(rows) + "\n")
    return out.getvalue()


def _list(*rows: dict) -> bytes:
    return gzip.compress("\n".join(json.dumps(r) for r in rows).encode())


def test_an_article_counts_once_in_each_zone_its_events_are_placed_in():
    found = gf.zone_articles(_events(
        _row("a"), _row("a", root="20"), _row("b", root="18"), _row("c", root="03"),
        _row("d", place="Helsinki, Finland", lat="60.2", lon="24.9"),
        _row("e", place="Tehran, Tehran, Iran", lat="35.75", lon="51.5"),        # named, outside the Gulf box
        _row("f", place="", lat="", lon="")))
    assert found == {"ukraine": {"a"}, "baltic": {"d"}, "gulf_hormuz": {"e"}}


@pytest.mark.parametrize("blob", [b"<html>", _events("one\ttwo", "three")])
def test_a_file_that_is_not_events_is_refused(blob):
    with pytest.raises(gf.FileError):
        gf.zone_articles(blob)


def test_headlines_are_english_recent_and_about_the_zone():
    base = {"lang": "en", "url": "https://x.example/1", "date": "2026-12-25T19:00:00.000Z", "domain": "x.example"}
    found = gf.zone_headlines(_list(
        {**base, "title": "Drone strikes hit Ukraine power plant"}, {**base, "title": "Ukraine wins song contest"},
        {**base, "title": "Drone strikes in Ukraine", "date": "2026-01-07T00:00:00.000Z"},
        {**base, "title": "Drone strikes in Ukraine", "lang": "de"}), NEWEST)
    assert [a["title"] for a in found["ukraine"]] == ["Drone strikes hit Ukraine power plant"]
    assert found["ukraine"][0]["seendate"] == "20261225T201500Z"


def _counts(days: float, last_day: int, before: int, keep=lambda n: True):
    return {NEWEST - n * gf.SLOT: {"ukraine": last_day if n < 96 else before} for n in range(int(days * 96)) if keep(n)}


def test_a_day_is_compared_with_the_days_before_it():
    out = gf.zone_volumes(_counts(8, 3, 1), "ukraine")
    assert (out["volume_24h"], out["baseline_daily"]) == (288.0, 96.0)
    assert len(out["volume_series"]) >= 168 and out["volume_series"][-1] == 12
    assert assess_status("flashpoint", out["volume_24h"], out["baseline_daily"])["status"] == "escalating"
    assert gf.zone_volumes(_counts(8, 3, 1), "korea")["volume_24h"] == 0.0


def test_missing_files_are_scaled_for_and_not_read_as_quiet():
    """GDELT answered 17 points for a week, the code took them all as the last day, and the zone stayed unmeasured."""
    gaps = gf.zone_volumes(_counts(8, 3, 1, keep=lambda n: n % 5 != 1), "ukraine")
    assert (gaps["volume_24h"], gaps["baseline_daily"]) == (288.0, 96.0)
    assert gf.zone_volumes(_counts(8, 3, 1, keep=lambda n: n % 2), "ukraine")["volume_24h"] is None
    assert gf.zone_volumes(_counts(3, 3, 1), "ukraine")["baseline_daily"] == 0.0, "two days are not a usual level"
    assert gf.zone_volumes({}, "ukraine")["volume_24h"] is None


# -- the collector -----------------------------------------------------------

class _Redis:
    def __init__(self):
        self.data, self.hashes = {}, {}
        self.raw = self

    async def get(self, key):
        return self.data.get(key)

    async def set(self, key, value, ex=None):
        self.data[key] = value

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    async def hset(self, key, field, value):
        self.hashes.setdefault(key, {})[field] = value

    async def hdel(self, key, *fields):
        for f in fields:
            self.hashes[key].pop(f)

    async def expire(self, key, seconds):
        return True


class _Resp:
    def __init__(self, status, body=b""):
        self.status, self._body = status, body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def read(self):
        return self._body


class _Session:
    def __init__(self, answer):
        self.answer, self.asked = answer, []

    def get(self, url, **_):
        self.asked.append(url)
        return _Resp(*self.answer(url))


@pytest.fixture()
def news(monkeypatch):
    spec = importlib.util.spec_from_file_location("conflict_gdelt", ROOT / "services" / "collector-news" / "conflict.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "GDELT_PAUSE_SEC", 0)
    return mod


def _published(url):
    if "gal" in url:
        now = datetime.now(timezone.utc).isoformat()
        return 200, _list({"lang": "en", "url": "https://x.example/1", "title": "Missile attack on Ukraine", "date": now})
    return 200, _events(_row(url.split("/")[-1]))


def test_a_first_pass_measures_every_zone_and_the_next_asks_only_for_what_is_new(news):
    redis, session = _Redis(), _Session(_published)
    assert asyncio.run(news.poll_gdelt(session, redis)) == 768
    reading = json.loads(redis.data[ZONE_LIVE_KEY.format(zone_id="ukraine")])
    assert (reading["volume_24h"], reading["baseline_daily"], reading["trend"]) == (192.0, 192.0, "steady")
    assert [a["title"] for a in reading["articles"]] == ["Missile attack on Ukraine"]
    assert json.loads(redis.data[ZONE_LIVE_KEY.format(zone_id="korea")])["volume_24h"] == 0.0
    assert len([u for u in session.asked if "gal" in u]) < 60, "article lists only for the last hours"
    again = _Session(_published)
    assert asyncio.run(news.poll_gdelt(again, redis)) <= 1 and len(again.asked) <= 4


def test_half_a_quarter_hour_is_not_counted_and_is_asked_for_again(news):
    late = gf.slot_key(gf.slots_due(datetime.now(timezone.utc))[0])
    redis = _Redis()
    asyncio.run(news.poll_gdelt(_Session(lambda u: (404,) if f"{late}.translation" in u else _published(u)), redis))
    assert late not in redis.hashes[GDELT_COUNTS_KEY]


def test_a_file_that_never_came_is_given_up_and_leaves_the_day_measured(news):
    lost = gf.slot_key(gf.slots_due(datetime.now(timezone.utc))[40])
    redis = _Redis()
    asyncio.run(news.poll_gdelt(_Session(lambda u: (404,) if lost in u else _published(u)), redis))
    assert redis.hashes[GDELT_COUNTS_KEY][lost] == "null"
    assert json.loads(redis.data[ZONE_LIVE_KEY.format(zone_id="ukraine")])["volume_24h"] == 192.0


def test_old_counts_are_dropped(news):
    redis = _Redis()
    old = gf.slot_key(datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0) - timedelta(days=9))
    asyncio.run(redis.hset(GDELT_COUNTS_KEY, old, "{}"))
    asyncio.run(news.poll_gdelt(_Session(_published), redis))
    assert old not in redis.hashes[GDELT_COUNTS_KEY]


def test_an_outage_is_a_failure_and_keeps_what_was_read(news):
    redis, asked = _Redis(), []

    def answer(url):
        asked.append(url)
        return _published(url) if len(asked) < 40 else (503, b"down")
    with pytest.raises(news.FeedError, match="503"):
        asyncio.run(news.poll_gdelt(_Session(answer), redis))
    assert redis.hashes[GDELT_COUNTS_KEY] and ZONE_LIVE_KEY.format(zone_id="ukraine") in redis.data
    with pytest.raises(news.FeedError, match="no file could be read"):
        asyncio.run(news.poll_gdelt(_Session(lambda u: (404,)), _Redis()))
