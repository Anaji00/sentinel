"""A stock page names the sources that were frozen or read in part, so an empty section is not read as "nothing happened" (24 Dec 2026)."""
import asyncio
import json
import time

from services.api_gateway.routes import stock_changes as route
from shared.utils.source_coverage import NEWEST_KEY, SHARE_KEY
from shared.utils.source_gaps import gaps

DAY = 86400


class _Redis:
    def __init__(self, newest, shares):
        self.maps = {NEWEST_KEY: newest, SHARE_KEY: shares}

    async def hgetall(self, key):
        return self.maps[key]


def test_a_frozen_feed_and_a_part_read_source_reach_the_page() -> None:
    now = time.time()
    redis = _Redis({"wsj_markets": now - 700 * DAY, "bbc_world": now - 3600}, {"option_chains": json.dumps({"read": 40, "total": 60, "complete": False})})
    out = asyncio.run(route.source_gaps(redis))["sections"]
    assert out["news"]["recorded"] == 2 and [f["source"] for f in out["news"]["frozen"]] == ["wsj markets"]
    assert out["options"]["partly_read"] == [{"source": "option chains", "read": 40, "total": 60}] and out["options"]["frozen"] == []


def test_nothing_recorded_is_told_apart_from_nothing_wrong() -> None:
    assert gaps([])["news"]["recorded"] == 0
    assert asyncio.run(route.source_gaps(None))["sections"]["options"]["recorded"] == 0
