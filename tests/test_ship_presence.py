"""Ships heard by day in Hormuz and the other watched waters, from Global Fishing Watch reports."""

import asyncio
import importlib.util
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "services" / "collector-ships"))

from shared.utils import ship_presence as sp                    # noqa: E402
from shared.utils.ship_areas import AREAS, BY_KEY               # noqa: E402

D = date(2026, 12, 18)


def _line(**over):
    return {"date": "2026-12-18", "hours": 5, "mmsi": "538001234", "imo": "9074729", "shipName": "TEST ONE", "flag": "MHL",
            "vesselType": "CARGO", "vesselId": "a", **over}


def _body(*lines):
    return {"total": 1, "entries": [{"public-global-presence:v4.0": list(lines)}]}


def test_the_request_is_the_box_and_one_day_more():
    params, body = sp.report_request(BY_KEY["hormuz"].box, D, D)
    assert params["date-range"] == "2026-12-18,2026-12-19" and params["group-by"] == "VESSEL_ID" and params["spatial-aggregation"] == "true"
    ring = body["geojson"]["coordinates"][0]
    assert ring[0] == ring[-1] == [55.70, 26.13] and [56.95, 26.85] in ring, "longitude comes first in GeoJSON"


def test_one_ship_under_two_identities_is_one_ship_and_a_day_has_24_hours():
    heard, bad = sp.read_report(_body(_line(), _line(vesselId="b", hours=22, shipName=""), _line(date="2026-12-19")), D, D, {})
    assert bad == 0 and len(heard) == 1
    assert (heard[0].ship_key, heard[0].hours, heard[0].name, heard[0].vessel_type) == ("IMO:9074729", 24.0, "TEST ONE", "Cargo")


def test_a_hull_number_many_ships_send_names_none_of_them():
    lines = [_line(mmsi=f"53800123{i}") for i in range(4)]
    heard, _ = sp.read_report(_body(*lines), D, D, {"538001230": "9319466"})
    assert sorted(h.ship_key for h in heard) == ["IMO:9319466", "MMSI:538001231", "MMSI:538001232", "MMSI:538001233"]


def test_lines_that_name_no_ship_are_counted_and_another_shape_is_an_error():
    heard, bad = sp.read_report(_body(_line(mmsi="12", imo=None), {"hours": "x"}, _line()), D, D, {})
    assert len(heard) == 1 and bad == 2
    for body in ({"error": "x"}, [], None, {"entries": ["x"]}, {"entries": [{"set": "x"}]}):
        with pytest.raises(ValueError):
            sp.read_report(body, D, D, {})
    assert sp.read_report({"entries": [{"set": None}]}, D, D, {}) == ([], 0)


def test_every_day_of_the_window_is_asked_once_and_no_request_is_long():
    today = date(2026, 12, 25)
    spans = sp.days_to_read([date(2026, 12, 15)], today)
    days = [first + timedelta(days=i) for first, last in spans for i in range((last - first).days + 1)]
    assert spans[0] == (date(2026, 12, 16), date(2026, 12, 20)) and date(2026, 12, 15) not in days
    assert len(days) == len(set(days)) == sp.WINDOW_DAYS - 1
    assert all((last - first).days < sp.DAYS_PER_REQUEST for first, last in spans)


def test_a_recent_day_without_ships_is_asked_for_again_and_an_old_one_is_believed():
    today = date(2026, 12, 25)
    done = sp.finished_days([], date(2026, 12, 14), date(2026, 12, 18), today)
    assert sorted(done) == [date(2026, 12, 14), date(2026, 12, 15), date(2026, 12, 16)] and set(done.values()) == {0}


class _Answer:
    def __init__(self, status, body):
        self.status, self.body = status, body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return False

    def raise_for_status(self):
        if self.status >= 400:
            raise RuntimeError(str(self.status))

    async def json(self, content_type=None):
        return self.body


class _Session:
    def __init__(self, answer):
        self.answer, self.asked = answer, []

    def post(self, url, **kw):
        self.asked.append(kw)
        return self.answer(kw)


class _Db:
    def __init__(self):
        self.writes = []

    async def query(self, sql, *args):
        return []

    async def execute(self, *args):
        return None

    async def execute_together(self, writes):
        self.writes += writes


class _Sources:
    class store:
        saved, moved = [], []

        @classmethod
        async def save_ships(cls, ships):
            cls.saved += ships

        @classmethod
        async def rename(cls, moves):
            cls.moved += moves

    async def imo_by_mmsi(self):
        return {}


def _reader(answer):
    import ship_presence_reader as mod
    session, db = _Session(answer), _Db()
    return mod.PresenceReader(session, db, _Sources()), session, db


def test_without_a_token_nothing_is_asked(monkeypatch):
    for value in ("", "your_token_here"):
        monkeypatch.setenv("GFW_API_TOKEN", value)
        reader, session, _ = _reader(lambda kw: _Answer(200, _body()))
        asyncio.run(reader.read())
        assert session.asked == []


def test_a_refused_token_stops_the_round_and_a_slow_area_does_not(monkeypatch):
    monkeypatch.setenv("GFW_API_TOKEN", "a-token")
    reader, session, db = _reader(lambda kw: _Answer(401, None))
    asyncio.run(reader.read())
    assert len(session.asked) == 1 and db.writes == []
    reader, session, db = _reader(lambda kw: _Answer(524, None))
    asyncio.run(reader.read())
    assert len(session.asked) == len(AREAS) and db.writes == []


def test_ships_and_finished_days_are_stored_together(monkeypatch):
    monkeypatch.setenv("GFW_API_TOKEN", "a-token")
    day = (datetime.now(timezone.utc).date() - timedelta(days=sp.DELAY_DAYS)).isoformat()
    reader, session, db = _reader(lambda kw: _Answer(200, _body(_line(date=day)) if kw["params"]["date-range"].split(",")[0] <= day else _body()))
    asyncio.run(reader.read())
    assert len(session.asked) == len(AREAS) * sp.WINDOW_DAYS // sp.DAYS_PER_REQUEST
    ships = [rows for sql, rows in db.writes if "INTO ship_presence (" in sql]
    assert len(ships) == len(AREAS) and ships[0][0][2:] == ("IMO:9074729", 5.0)
    assert (AREAS[0].key, date.fromisoformat(day), 1) in [r for sql, rows in db.writes if "presence_days" in sql for r in rows]


def test_the_page_lists_who_was_heard_on_the_newest_day_read_and_says_nothing_before_one_is():
    from services.api_gateway.routes import ships as route

    class _PageDb:
        def __init__(self, days):
            self.days = days

        async def query(self, sql, *args):
            if "FROM ship_presence_days" in sql:
                return self.days
            if "FROM ship_presence p" in sql:
                assert args == ("taiwan_kinmen", date(2026, 12, 27))
                return [{"ship_key": f"MMSI:{i}", "name": f"S{i}", "hours": 3.0, "warned": i == 0, "fishing": i > 50} for i in range(80)]
            if "FROM ship_marks" in sql:
                return [{"ship_key": "MMSI:0", "mark": "sanctioned", "why": "listed", "source": "ofac", "url": None, "since": datetime.now(timezone.utc)}]
            return []

    def page(days):
        return asyncio.run(route.ship_area("taiwan_kinmen", _PageDb(days), None, {})).heard_last

    assert page([]) is None
    last = page([{"day": "2026-12-27", "ships": 80}, {"day": "2026-12-26", "ships": 70}])
    assert (last.total, last.fishing, last.marked, len(last.ships)) == (80, 29, 1, route.HEARD_SHOWN)
    assert last.ships[0].marks[0].mark == "sanctioned" and last.ships[0].hours == 3.0


def test_the_token_alone_does_not_switch_on_what_feeds_alerts(monkeypatch):
    """collector-sar turns the same service's gaps and meetings into events, and its platforms into a scored count."""
    monkeypatch.setenv("GFW_API_TOKEN", "a-token")
    for name in ("GFW_EVENTS_LIVE", "EOG_USERNAME", "EOG_PASSWORD", "EOG_CLIENT_SECRET"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.syspath_prepend(str(ROOT / "services" / "collector-sar"))
    spec = importlib.util.spec_from_file_location("sar_for_presence", ROOT / "services" / "collector-sar" / "main.py")
    sar = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sar)
    asked = []

    async def fetch(*_a, **_k):
        asked.append(1)
        return []

    monkeypatch.setattr(sar, "fetch_gfw_infrastructure_mask", fetch)
    asyncio.run(asyncio.wait_for(sar.run_vessel_feeds(None, None), 2))          # returns: nothing is switched on
    assert asyncio.run(sar.seed_gfw_fixed_structures()) == 0 and asked == []
    monkeypatch.setenv("GFW_EVENTS_LIVE", "1")
    asyncio.run(sar.seed_gfw_fixed_structures())
    assert asked == [1]
