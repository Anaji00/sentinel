"""A feed that refuses every request reads as failing, not as a quiet world (25 Dec 2026)."""
from __future__ import annotations

import asyncio
import importlib.util
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from shared.utils import aviation_findings
from shared.utils.feed_status import failing_feeds, http_reason, next_status
from shared.utils.h3_cells import cell_centre
from shared.utils.heartbeat import _work_impediment
from shared.utils.infra_assets import get_asset_index
from shared.utils.nga_memos import MemoError, parse_memo
from shared.utils.osint_feeds import parse_gpsjam_daily_csv, parse_ioda_alerts
from shared.utils.user_intel import ASSET_COUNTRY_ISO3, compute_physical_disruption_beta

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 12, 25, 18, 0, tzinfo=timezone.utc)


def _load(name: str, path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Redis:
    def __init__(self):
        self.data = {}
        self.raw = self

    async def get(self, key):
        return self.data.get(key)

    async def set(self, key, value, ex=None):
        self.data[key] = value


class _Resp:
    def __init__(self, status, text):
        self.status, self._text = status, text

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def text(self, errors=None):
        return self._text

    async def json(self, content_type=None):
        return json.loads(self._text)


class _Session:
    """Answers by the first matching part of the address; everything else is refused."""

    def __init__(self, answers):
        self.answers, self.asked = answers, []

    def get(self, url, params=None, **_):
        self.asked.append((url, params))
        return next((_Resp(*a) for part, a in self.answers.items() if part in url), _Resp(503, "<title>MSI</title> UNDER MAINTENANCE"))


# -- status ------------------------------------------------------------------

def test_status_keeps_when_a_failure_began_and_when_it_last_worked():
    ok = next_status(None, NOW)
    first = next_status(ok, NOW + timedelta(hours=1), error="HTTP 400")
    second = next_status(first, NOW + timedelta(hours=2), error="HTTP 400")
    assert (second["state"], second["failures"], second["since"], second["last_ok_at"]) == (
        "failing", 2, first["since"], ok["last_ok_at"])
    assert failing_feeds({"a": first}) == {} and failing_feeds({"a": second}) == {"a": "HTTP 400"}
    assert next_status(second, NOW)["failures"] == 0


def test_a_feed_that_is_not_set_up_is_not_failing():
    status = next_status(None, NOW, not_set_up="no app name")
    assert status["state"] == "not_set_up" and failing_feeds({"a": status}) == {}


def test_the_heartbeat_names_the_failing_feed():
    assert _work_impediment({"failing_feeds": {}}) is None
    assert _work_impediment({"failing_feeds": {"ioda": "HTTP 400"}}) == "feeds failing: ioda (HTTP 400)"


def test_the_refusal_is_quoted_without_markup():
    assert http_reason(503, "<html><style>a{}</style><b>MSI IS CURRENTLY\n UNDER MAINTENANCE</b>") == (
        "HTTP 503: MSI IS CURRENTLY UNDER MAINTENANCE")
    assert http_reason(400) == "HTTP 400"


# -- collector-geo -----------------------------------------------------------

def test_a_refused_geo_feed_counts_as_unknown_and_not_as_zero(monkeypatch):
    geo = _load("geo_failing", "services/collector-geo/main.py")
    monkeypatch.setattr(geo, "RELIEFWEB_APPNAME", "")
    redis, session = _Redis(), _Session({"ioda": (400, '{"error": "from is required"}')})
    for _ in range(2):
        snap = asyncio.run(geo.poll_global_osint_feeds(session, redis_client=redis))
    assert snap["counts"]["ioda"] is None and snap["ioda_outages"] == []
    assert snap["feeds"]["ioda"]["state"] == "failing" and "from is required" in snap["feeds"]["ioda"]["reason"]
    assert snap["feeds"]["ioda"]["failures"] == 2
    assert snap["feeds"]["reliefweb"]["state"] == "not_set_up"
    assert not [u for u, _ in session.asked if "reliefweb" in u], "an unapproved name is not sent"


def test_ioda_reads_on_while_pages_are_full(monkeypatch):
    geo = _load("geo_pages", "services/collector-geo/main.py")
    monkeypatch.setattr(geo, "IODA_PAGE_ROWS", 1)
    monkeypatch.setattr(geo, "IODA_MAX_PAGES", 3)
    row = {"level": "critical", "datasource": "bgp", "time": 1, "entity": {"type": "country", "code": "IR", "name": "Iran"}}
    session = _Session({"ioda": (200, json.dumps({"data": [row]}))})
    snap = asyncio.run(geo.poll_global_osint_feeds(session, redis_client=None))
    assert [p["page"] for u, p in session.asked if "ioda" in u] == ["0", "1", "2"]
    assert snap["counts"]["ioda"] == 1


def test_gps_totals_count_every_cell_and_no_red_cell_is_cut(monkeypatch):
    geo = _load("geo_gps", "services/collector-geo/main.py")
    monkeypatch.setattr(geo, "GPSJAM_CELLS_KEPT", 100)
    cells = "\n".join(f"84{n:05x}ffffffff,10,20" for n in range(150)) + "\n" + "\n".join(f"85{n:05x}ffffffff,95,5" for n in range(70))
    session = _Session({"manifest": (200, "date\n2026-12-24\n"), "h3_4": (200, "hex,count_good_aircraft,count_bad_aircraft\n" + cells)})
    gps = asyncio.run(geo.poll_global_osint_feeds(session, redis_client=None))["gpsjam"]
    assert (gps["red_count"], gps["yellow_count"], len(gps["elevated_hexes"])) == (150, 70, 150)
    assert {"lat", "lon", "tier", "good_aircraft", "bad_aircraft", "bad_pct"} <= set(gps["elevated_hexes"][0])


# -- parsers -----------------------------------------------------------------

def test_an_outage_that_recovered_is_not_an_outage():
    def row(level, at, source="bgp"):
        return {"level": level, "time": at, "datasource": source, "entity": {"type": "country", "code": "SY", "name": "Syria"}}
    assert parse_ioda_alerts({"data": [row("critical", 100), row("normal", 200)]}) == []
    assert len(parse_ioda_alerts({"data": [row("normal", 100), row("critical", 200), row("warning", 50, "gtr")]})) == 2
    worse = parse_ioda_alerts({"data": [row("critical", 300), row("warning", 200), row("normal", 100), row("warning", 50)]})[0]
    assert worse["level"] == "critical" and worse["started_at"] == "1970-01-01T00:03:20+00:00"


def test_gps_ranking_prefers_evidence_over_a_bare_percentage():
    rows = parse_gpsjam_daily_csv("hex,count_good_aircraft,count_bad_aircraft\n84431e5ffffffff,0,5\n841f739ffffffff,10,80\n")
    assert [r["total_aircraft"] for r in rows] == [90, 5]
    assert (rows[0]["lat"], rows[0]["lon"]) == (55.131, 20.9063)


@pytest.mark.parametrize("cell, lat, lon", [
    # From h3 4.5.1: the Gulf, Sydney, the Arctic, and two pentagons.
    ("84431e5ffffffff", 26.6883, 56.4528), ("84be0e3ffffffff", -33.7411, 151.2858), ("8403243ffffffff", 88.8623, 13.5142),
    ("8408001ffffffff", 64.7, 10.5362), ("841c001ffffffff", 50.1032, -143.4785),
])
def test_h3_cell_centres(cell, lat, lon):
    assert cell_centre(cell) == pytest.approx((lat, lon), abs=1e-3)


@pytest.mark.parametrize("bad", ["", "x", None, "84", "85431e5ffffffff", "8f" + "f" * 13])
def test_what_is_not_an_even_cell_has_no_centre(bad):
    assert cell_centre(bad) is None


MEMO = """HYDROPAC IN FORCE AS OF 241440Z DEC.

091347Z DEC 26
HYDROPAC 1234/26(62).
PERSIAN GULF.
1. MISSILE FIRING IN AREA BOUND BY
   26-30.0N 052-00.0E, 26-40.0N 052-10.0E.
2. CANCEL
HYDROPAC 1200/26.

241200 DEC 26.
HYDROPAC 1240/26(GEN).
SHIPPING.
GNSS INTERFERENCE.
MSGID/GENADMIN/NGA NAVSAFETY WASHINGTON DC//
RMKS/
HYDROPAC 87/25(63).
ARABIAN SEA.
DERELICT.
"""


def test_a_daily_list_reads_as_the_api_would_give_it():
    as_of, rows = parse_memo(MEMO, "PAC", NOW)
    assert as_of == datetime(2026, 12, 24, 14, 40, tzinfo=timezone.utc)
    assert [(r["navArea"], r["msgNumber"], r["msgYear"]) for r in rows] == [("P", 1234, 2026), ("P", 1240, 2026), ("P", 87, 2025)]
    assert rows[0]["issueDate"] == "091347Z DEC 2026" and rows[2]["issueDate"] is None
    assert rows[0]["text"].startswith("PERSIAN GULF.") and rows[0]["text"].endswith("HYDROPAC 1200/26.")
    assert rows[1]["text"].endswith("GNSS INTERFERENCE.")


def test_a_heading_without_a_full_stop_starts_its_own_warning():
    """111 of 420 live warnings were joined to the one before, a Massachusetts notice among Venezuela's (25 Dec 2026)."""
    text = """NAVAREA IV IN FORCE AS OF 241440Z DEC.
201200Z DEC 26
NAVAREA IV 2039/26(24).
VENEZUELA.
CANCEL NAVAREA IV 2001/26 AND

NAVAREA IV 2002/26
NAVAREA IV 2003/26 IN 11-00N 065-00W.
201300Z DEC 26
NAVAREA IV 2040/26
MASSACHUSETTS.
201400Z DEC 26
NAVAREA IV 2041/26 (GEN)
SHIPPING.
"""
    _, rows = parse_memo(text, "IV", NOW)
    assert [r["msgNumber"] for r in rows] == [2039, 2040, 2041], "a number quoted in a warning starts nothing"
    assert rows[0]["text"].endswith("NAVAREA IV 2003/26 IN 11-00N 065-00W.")
    assert (rows[1]["text"], rows[2]["text"]) == ("MASSACHUSETTS.", "SHIPPING.")


@pytest.mark.parametrize("text, file, now", [
    ("<html>maintenance</html>", "PAC", NOW), (MEMO, "LAN", NOW), (MEMO, "PAC", NOW + timedelta(days=5)),
    ("HYDROPAC IN FORCE AS OF 241440Z DEC.\n", "PAC", NOW),
])
def test_a_list_that_cannot_be_trusted_is_refused(text, file, now):
    with pytest.raises(MemoError):
        parse_memo(text, file, now)


def test_the_new_year_does_not_make_a_list_a_year_old():
    assert parse_memo(MEMO, "PAC", datetime(2026, 12, 26, tzinfo=timezone.utc))[0].year == 2026
    late = MEMO.replace("241440Z DEC", "311440Z DEC")
    assert parse_memo(late, "PAC", datetime(2027, 1, 1, tzinfo=timezone.utc))[0].year == 2026


# -- collector-news ----------------------------------------------------------

def _memo_for(area: str) -> str:
    return MEMO.replace("HYDROPAC", area).replace("241440Z DEC", f"{datetime.now(timezone.utc):%d%H%MZ %b}".upper())


def test_sea_warnings_come_from_the_daily_lists_while_the_api_is_down():
    news, redis = _load("conflict_nav", "services/collector-news/conflict.py"), _Redis()
    lists = {f"DailyMem{f}.txt": (200, _memo_for(a)) for f, (a, _) in news.MEMO_AREAS.items()}
    assert asyncio.run(news.poll_nav_warnings(_Session(lists), redis)) == 5
    stored = json.loads(redis.data[news.NAV_WARNINGS_KEY])
    assert stored["source"] == "daily lists" and stored["warnings"][0]["area"] == "PERSIAN GULF"
    assert news.FEED_STATUS["nga_warnings"]["state"] == "ok"


def test_sea_warnings_say_why_they_are_missing():
    news, redis = _load("conflict_nav_down", "services/collector-news/conflict.py"), _Redis()
    assert asyncio.run(news.poll_nav_warnings(_Session({}), redis)) == -1
    assert news.NAV_WARNINGS_KEY not in redis.data
    status = json.loads(redis.data[news.FEED_STATUS_KEY])["nga_warnings"]
    assert status["state"] == "failing" and "UNDER MAINTENANCE" in status["reason"]


def test_every_zone_gets_its_volume_before_any_is_asked_twice():
    news = _load("conflict_order", "services/collector-news/conflict.py")
    tried, order = {}, []
    for clock in range(1, 2 * len(news.ZONES) + 1):
        reading = news.next_reading(tried)
        order.append(reading)
        tried[reading] = float(clock)
    assert len(set(order)) == 2 * len(news.ZONES)
    assert {k for _, k in order[:len(news.ZONES)]} == {news.VOLUME}
    assert news.next_reading(tried) == order[0]


def test_a_refused_zone_is_asked_again_and_requests_stay_apart(monkeypatch):
    """429, then an answer: the same zone is asked after the back-off, and a restart goes on from what is stored."""
    news, redis = _load("conflict_loop", "services/collector-news/conflict.py"), _Redis()
    waits, asked = [], []

    async def _sleep(seconds):
        waits.append(seconds)
        if len(waits) > 3:
            raise asyncio.CancelledError

    async def _answer(session, url):
        asked.append(url)
        if len(asked) == 1:
            raise news.RateLimited("HTTP 429")
        return {"timeline": [{"data": [{"date": f"202612{d:02d}T{h:02d}0000Z", "value": 5} for d in range(18, 25) for h in range(24)]}]}

    monkeypatch.setattr(news.asyncio, "sleep", _sleep)
    monkeypatch.setattr(news, "_get_json", _answer)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(news._watch_zones(None, redis))
    assert waits == [news.GDELT_SPACING_SEC, news.BACKOFF_START_SEC, news.GDELT_SPACING_SEC, news.GDELT_SPACING_SEC]
    assert asked[0] == asked[1] != asked[2]
    first = json.loads(redis.data[news.ZONE_LIVE_KEY.format(zone_id=news.ZONES[0].zone_id)])
    assert first["volume_24h"] == 120 and first["trend"] == "steady" and first["volume_updated_at"]
    assert news.next_reading(asyncio.run(news._read_times(redis))) == (news.ZONES[2].zone_id, news.VOLUME)


# -- what the readings are used for ------------------------------------------

def test_an_outage_elsewhere_says_nothing_about_a_company():
    outages = [{"entity_code": "SY", "entity_name": "Syria", "level": "critical"}, {"entity_code": "TW", "entity_name": "Taiwan", "level": "warning"}]
    assert compute_physical_disruption_beta("KO", ioda_outages=outages)["disruption_score"] == 0.0
    assert compute_physical_disruption_beta("TSM", assets=[{"iso3": "TWN"}], ioda_outages=outages)["active_internet_outages"] == ["Taiwan"]
    assert {a.iso3 for a in get_asset_index().assets} <= set(ASSET_COUNTRY_ISO3.values())


def _orbit(lat, lon, zone="Global"):
    return aviation_findings.parse_finding({"anomaly_kind": "orbit_loitering", "zone_name": zone, "orbit": {
        "icao24": "ae1234", "center_lat": lat, "center_lon": lon, "cumulative_turn_deg": 720, "duration_sec": 3600}})


def test_an_orbit_says_where_it_was_and_its_stored_region_waits_for_the_switch(monkeypatch):
    baltic, nevada = _orbit(58.5, 20.0), _orbit(36.1, -115.2)
    assert "over Baltic Sea" in baltic.headline and "near 36.1N 115.2W" in nevada.headline
    assert baltic.region == nevada.region == "Global"
    monkeypatch.setattr(aviation_findings, "ORBIT_REGION_FROM_POSITION", True)
    assert _orbit(58.5, 20.0).region == "Baltic Sea" and _orbit(36.1, -115.2).region is None
    assert _orbit(43.0, 34.0, "Black Sea").region == "Black Sea"


def test_snapshot_without_redis_still_polls():
    geo = _load("geo_no_redis", "services/collector-geo/main.py")
    snap = asyncio.run(geo.poll_global_osint_feeds(_Session({}), redis_client=SimpleNamespace(raw=_Redis())))
    assert snap["feeds"]["gpsjam"]["state"] == "failing"
