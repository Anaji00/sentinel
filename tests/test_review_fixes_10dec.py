"""Faults found by the 10 December 2026 code review, one test each."""
import asyncio
import importlib.util
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
from fastapi import HTTPException

from services.api_gateway.routes import civic
from tests.test_domain_retirement import _Producer, _adsb

ROOT = Path(__file__).resolve().parents[1]


def _load(name: str, relative: str):
    folder = (ROOT / relative).parent
    if str(folder) not in sys.path:
        sys.path.append(str(folder))
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_settled_forecasts_are_matched_by_outcome_name():
    cp = _load("prediction_10dec", "services/collector-prediction/main.py")
    closed = {"closed": True, "outcomes": '["Yes","No"]', "outcomePrices": '["1","0"]'}
    assert cp.settled_forecast_outcome("Yes", [closed]) == 1
    assert cp.settled_forecast_outcome("no", [closed]) == 0
    assert cp.settled_forecast_outcome("yes", [{**closed, "closed": False}]) is None
    legs = [{**closed, "groupItemTitle": "Newsom"},
            {**closed, "groupItemTitle": "Shapiro", "outcomePrices": '["0","1"]'},
            {**closed, "groupItemTitle": "Beshear", "closed": False}]
    assert cp.settled_forecast_outcome("newsom", legs) == 1
    assert cp.settled_forecast_outcome("Shapiro", legs) == 0
    assert cp.settled_forecast_outcome("Beshear", legs) is None
    assert cp.settled_forecast_outcome("Nobody", legs) is None


def test_failed_military_feeds_skip_the_surge_check_but_not_the_corridors():
    adsb = _adsb()
    judged = []

    class _Seen:
        polygons = {"Strait of Hormuz": []}

        def evaluate_sweep(self, aircraft, ts, not_heard=()):
            judged.append("surge")
            return []

        def evaluate_corridor(self, corridor, flights, ts, update_baseline=True):
            judged.append("corridor")
            return None

    adsb.THEATER_SURGE_DETECTOR = adsb.AIRSPACE_DIVERSION_DETECTOR = _Seen()
    swept = type("Swept", (), {"aircraft": {}, "commercial": {}, "server_time": 10.0})()
    asyncio.run(adsb.check_full_sweep(_Producer(), [swept], mil_read=False))
    assert judged == ["corridor"]


class _Db:
    def __init__(self, rows):
        self.rows, self.queries = rows, []

    async def query(self, sql, *args):
        self.queries.append((sql, args))
        return next((r for key, r in self.rows.items() if key in sql), [])

    async def execute_many(self, sql, rows):
        self.stored = rows


def test_agency_scorecard_uses_the_portal_columns_and_the_state_law():
    db = _Db({"FROM flock_portals": [{"shared_with": ["Reno NV PD", "Napa CA PD"], "public_search_audit": True}]})
    card = asyncio.run(civic.agency_scorecard(agency="Oakland Police Department", state="CA", db=db, user={"role": "viewer"}))
    assert card["audit_log_present"] is True and card["out_of_state_shares"] == 1
    assert any(f.startswith("CA has no statutory") for f in card["flags"])


def test_vendor_bridge_refuses_a_ticker_it_does_not_track():
    db = _Db({})
    with pytest.raises(HTTPException) as exc:
        asyncio.run(civic.surveillance_vendor_bridge("T", db=db, user={"role": "viewer"}))
    assert exc.value.status_code == 404 and db.queries == []


def test_an_unread_sec_release_is_retried_then_parked(monkeypatch):
    feeds = _load("regulatory_10dec", "services/collector-civic/regulatory_feeds.py")
    item = feeds.se.EnforcementItem(kind="litigation_release", doc_id="lr-1", title="SEC v. Acme", link="https://sec.gov/lr-1",
                                    published=datetime(2026, 12, 1, tzinfo=timezone.utc), parties=["Acme"])
    pages = []

    async def get_text(session, url, headers, *, sec):
        if url == item.link:
            pages.append(url)
            raise asyncio.TimeoutError()
        return ""

    monkeypatch.setenv("SEC_USER_AGENT", "test agent")
    monkeypatch.setattr(feeds, "_get_text", get_text)
    monkeypatch.setattr(feeds.se, "FEEDS", {"litigation_release": "feed"})
    monkeypatch.setattr(feeds.se, "parse_feed", lambda text, kind: ([item], 0))
    monkeypatch.setattr(feeds.se, "candidate", lambda parties, resolver: type("C", (), {"ticker": "ACME"})())
    db = _Db({})
    for _ in range(5):
        asyncio.run(feeds.sec_enforcement_pass(db, None, resolver=object()))
    assert len(pages) == feeds.MAX_PAGE_ATTEMPTS
    assert "page_checked OR candidate_ticker IS NULL" in db.queries[0][0]
