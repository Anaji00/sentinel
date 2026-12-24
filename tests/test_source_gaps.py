"""A stock page names the sources that were frozen or read in part, so an empty section is not read as "nothing happened" (24 Dec 2026)."""
import asyncio
import json
import time
from datetime import datetime, timedelta, timezone

from services.api_gateway.routes import stock_changes as route
from shared.utils.source_coverage import NEWEST_KEY, SHARE_KEY
from shared.utils.source_gaps import FEED_NAMES, gaps, late_feeds
from shared.utils.source_report import STOCK_SECTIONS

DAY = 86400


class _Redis:
    def __init__(self, newest, shares):
        self.maps = {NEWEST_KEY: newest, SHARE_KEY: shares}

    async def hgetall(self, key):
        return self.maps[key]


def test_a_frozen_feed_and_a_part_read_source_reach_the_page() -> None:
    now = time.time()
    redis = _Redis({"wsj_markets": now - 700 * DAY, "bbc_world": now - 3600}, {"option_chains": json.dumps({"read": 40, "total": 60, "complete": False})})
    out = asyncio.run(route.source_gaps(redis, None))["sections"]
    assert out["news"]["recorded"] == 2 and [f["source"] for f in out["news"]["frozen"]] == ["wsj markets"]
    assert out["options"]["partly_read"] == [{"source": "option chains", "read": 40, "total": 60}] and out["options"]["frozen"] == []


def test_nothing_recorded_is_told_apart_from_nothing_wrong() -> None:
    assert gaps([])["news"]["recorded"] == 0
    assert asyncio.run(route.source_gaps(None, None))["sections"]["options"]["recorded"] == 0


NOW = datetime(2026, 12, 28, 12, tzinfo=timezone.utc)


def _row(source, days):
    return {"source": source, "newest_at": None if days is None else (NOW - timedelta(days=days)).isoformat()}


def test_a_feed_with_nothing_new_is_named_on_each_section_it_feeds() -> None:
    out = late_feeds([_row("daily_bars", 9), _row("short_interest", 28), _row("option_daily", 3), _row("congress_trades", None)], NOW)
    assert out["The numbers"]["late"] == [{"source": "daily prices", "newest_item_age_days": 9.0}] == out["Options & Short Positioning"]["late"]
    assert out["Public data"]["late"] == [{"source": "congress trades", "newest_item_age_days": None}]
    assert out["News"] == {"recorded": 0, "frozen": [], "partly_read": [], "late": []}, "a feed without a report is not known, not late"


def test_every_feed_behind_a_section_has_a_readers_name() -> None:
    assert {f for feeds in STOCK_SECTIONS.values() for f in feeds} <= set(FEED_NAMES)


def test_a_missing_report_table_leaves_the_rest_and_says_so() -> None:
    class Db:
        async def query(self, _sql):
            raise RuntimeError("relation does not exist")
    out = asyncio.run(route.source_gaps(_Redis({"bbc_world": time.time()}, {}), Db()))
    assert out["report"] is False and out["sections"]["news"]["recorded"] == 1 and "News" not in out["sections"]
