"""18 Dec 2026 fact-check: day moves measured from the right close, stamped only on their own session, and block tags served.

The radar loaded the official previous close at 19:00 New York, when it was still the session before, so the next session's
moves were two-day moves (155 of 17 Dec's 211 day-move alerts were really under 8%). Before the open the snapshot's move is
the last session's. The events list dropped tags, so every block's side read "Not known"."""

import asyncio
import pathlib
import sys
from datetime import datetime, timezone
from typing import Any, List, Tuple

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.utils import session_move as sm  # noqa: E402


def test_the_official_close_is_used_only_for_the_live_previous_session() -> None:
    # Loaded at 19:00 on the 17th: the official close is the 16th's; on the 18th the live previous bar is the 17th's.
    assert sm.reference_close(("2026-12-16", 326.57), "2026-12-17", 328.70) == 328.70
    assert sm.reference_close(("2026-12-17", 328.73), "2026-12-17", 328.70) == 328.73
    assert sm.reference_close(None, "2026-12-17", 328.70) == 328.70
    assert sm.reference_close(("2026-12-17", 0.0), "2026-12-17", 328.70) == 328.70


def test_a_stale_official_close_asks_for_a_reload_and_a_newer_one_does_not() -> None:
    assert sm.official_is_behind("2026-12-16", "2026-12-17")
    assert not sm.official_is_behind("2026-12-17", "2026-12-17")
    # Pre-market: the delayed feed has rolled over and the live one has not. A reload would load the same thing.
    assert not sm.official_is_behind("2026-12-17", "2026-12-16")
    assert not sm.official_is_behind("", "2026-12-17")


def test_bar_day_reads_the_new_york_date_of_a_daily_bar() -> None:
    assert sm.bar_day({"t": "2026-12-17T05:00:00Z", "c": 1.0}) == "2026-12-17"
    assert sm.bar_day({}) == ""
    assert sm.bar_day(None) == ""


def test_ny_day_crosses_midnight_utc_on_the_new_york_side() -> None:
    assert sm.ny_day(datetime(2026, 12, 18, 2, 30, tzinfo=timezone.utc)) == "2026-12-17"
    assert sm.ny_day(datetime(2026, 12, 18, 14, 30, tzinfo=timezone.utc)) == "2026-12-18"
    assert sm.ny_day(datetime(2026, 12, 18, 14, 30)) == "2026-12-18"
    assert sm.ny_day(None) == ""


def test_a_move_is_today_s_only_when_its_session_is_the_event_s_day() -> None:
    snap = {"day_pct": "11.76", "gap_pct": "2.1", "session_day": "2026-12-17", "prev_close": "123.28"}
    assert sm.todays_move(snap, "2026-12-17") == {"day_pct": 11.76, "gap_pct": 2.1}
    # Pre-market on the 18th: yesterday's whole move is not today's.
    assert sm.todays_move(snap, "2026-12-18") == {}
    # Written before session_day existed, or a ticker that stopped reporting: unknown, not today's.
    assert sm.todays_move({"day_pct": "11.76"}, "2026-12-17") == {}
    assert sm.todays_move({}, "2026-12-17") == {}
    assert sm.todays_move(None, "2026-12-17") == {}
    assert sm.todays_move({"day_pct": "nan", "session_day": "2026-12-17"}, "2026-12-17") == {}
    assert sm.todays_move({"day_pct": 3.0, "session_day": "2026-12-17"}, "2026-12-17") == {"day_pct": 3.0}


class _DB:
    def __init__(self) -> None:
        self.calls: List[Tuple[str, Tuple[Any, ...]]] = []

    async def query(self, sql: str, *params: Any) -> list:
        self.calls.append((sql, params))
        return []


def _events_sql(domain: str) -> str:
    from services.api_gateway.routes.events import get_domain_events

    db = _DB()
    asyncio.run(get_domain_events(domain, db=db, limit=40, region_spread=0, min_anomaly=0.0, start_time=None,
                                  end_time=None, types="equity_block"))
    return db.calls[0][0]


def test_the_events_list_returns_tags_for_one_domain_and_for_all() -> None:
    for domain in ("tradfi", "all"):
        sql = _events_sql(domain)
        assert "COALESCE(tags, '{}') AS tags" in sql, domain
    # The domain branch carries tags through every layer to the outer select.
    tradfi = _events_sql("tradfi")
    assert tradfi.count("source, tags, domain") == 2


def test_the_radar_snapshot_and_its_reader_keep_the_session() -> None:
    from services.enrichment.enrichers.tradfi import _read_day_move

    class _Raw:
        async def hgetall(self, key: str) -> dict:
            return {b"day_pct": b"4.07", b"session_day": b"2026-12-17"}

    got = asyncio.run(_read_day_move(_Raw(), "MSFT"))
    assert got == {"day_pct": "4.07", "session_day": "2026-12-17"}
    assert sm.todays_move(got, "2026-12-17") == {"day_pct": 4.07}
