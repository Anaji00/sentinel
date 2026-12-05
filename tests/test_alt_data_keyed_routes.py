from datetime import date, datetime, timezone

import pytest

from services.api_gateway.routes import alt_data as route

SEEN = datetime(2026, 12, 4, 3, 41, tzinfo=timezone.utc)


class _Db:
    def __init__(self, ports, fires, releases):
        self.rows = {"census_port_imports": ports, "firms_area_daily": fires, "macro_release": releases}

    async def query(self, sql, *args):
        return next(rows for key, rows in self.rows.items() if key in sql)


@pytest.mark.asyncio
async def test_keyed_feeds_give_the_newest_month_and_fire_days():
    db = _Db([{"month": date(2023, 12, 1), "port": "2704", "port_name": "Los Angeles, CA", "value_usd": 5, "vessel_kg": None, "first_seen_at": SEEN}],
             [{"area": "hormuz", "day": date(2026, 12, 3), "detections": 4, "frp_total": 12.5, "first_seen_at": SEEN}], [])
    out = await route.alt_data_keyed(db=db, redis=None)
    assert out["port_month"] == "2023-12-01" and out["ports"][0]["port_name"] == "Los Angeles, CA"
    assert out["fires"][0]["detections"] == 4 and "not a confirmed fire" in out["notes"]["nasa_fires"]


@pytest.mark.asyncio
async def test_empty_keyed_tables_say_nothing_is_stored():
    out = await route.alt_data_keyed(db=_Db([], [], []), redis=None)
    assert out["port_month"] is None and out["ports"] == [] and out["fires"] == []


@pytest.mark.asyncio
async def test_macro_sources_list_the_newest_release_first():
    db = _Db([], [], [{"primary_entity_id": "MACRO:HY_OAS", "source": "fred", "occurred_at": "2026-11-27T17:35:44+00:00"},
                      {"primary_entity_id": "MACRO:NFP", "source": "bls", "occurred_at": "2026-12-04T13:39:33+00:00"}])
    out = await route.alt_data_macro_sources(db=db, redis=None)
    assert [(r["indicator"], r["source"]) for r in out["latest"]] == [("NFP", "bls"), ("HY_OAS", "fred")]
    assert "UNRATE" in out["from_publishers"]
