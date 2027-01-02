"""The public tracker goes silent inside one strait while its list as a whole looks well: said on that water's page, and nowhere else."""
import asyncio
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from services.api_gateway.routes import ships as route  # noqa: E402
from shared.utils import tracker_watch as tw  # noqa: E402

NOW = 1_800_000_000.0


def _days(today: Optional[int], *before: int) -> List[tw.DayInside]:
    """Ships inside per day, the last 24 hours first. 0 or None is a day without a row, as the database gives it."""
    at = datetime.fromtimestamp(NOW, tz=timezone.utc)
    return [tw.DayInside(ago=i, ships=n, last=at - timedelta(days=i, hours=1)) for i, n in enumerate((today, *before)) if n]


def _record(looks: int = 48, now: float = NOW) -> tw.TrackerRecord:
    return tw.TrackerRecord(looked_at=now, lists={tw.RED_SEA: tw.ListState(counts=[(now - i * 1800, 480) for i in range(looks)], now=480, usual=480)})


def _low(days: List[tw.DayInside], record: Optional[tw.TrackerRecord] = None) -> Optional[tw.InsideLow]:
    return tw.inside_low(days, record or _record(), tw.RED_SEA, NOW)


def test_a_strait_that_falls_silent_is_named_with_its_last_ship() -> None:
    low = _low(_days(None, 15, 21, 43, 45, 44))
    assert low is not None and (low.ships, low.good_day) == (0, 44)
    assert low.last == datetime.fromtimestamp(NOW, tz=timezone.utc) - timedelta(days=1, hours=1)


def test_an_ordinary_quiet_day_is_not_silence() -> None:
    assert _low(_days(20, 45, 44, 43, 21, 40)) is None                       # under half of usual
    assert _low(_days(None, 6, 7, 5, 6, 7)) is None                          # so few ships that an empty day is chance
    assert _low(_days(None, 9, 8, 10, 9, 9)) is not None
    assert _low(_days(2, 9, 8, 10, 9, 9)) is None                            # a few, where ten are a good day, is chance too
    assert _low(_days(2, 20, 21, 25, 22, 20)) is not None
    assert _low(_days(None, 40, 40)) is None                                 # too short a history to know


def test_the_first_week_of_stored_days_warns_of_bab_el_mandeb_and_kharg_only() -> None:
    """Ships a day from 26 December 2026 to 1 January 2027, as stored. Our collector was down for parts of 30 and 31 December."""
    stored = {"bab_el_mandeb": [10, 25, 28, 40, 39, 11, 7], "fujairah": [343, 387, 404, 378, 382, 325, 274], "hormuz": [28, 55, 39, 31, 26, 30, 24],
              "kharg": [13, 9, 1, 0, 0, 0, 0], "suez": [31, 64, 44, 57, 43, 30, 40]}
    warned = {(area, 26 + i) for area, n in stored.items() for i in range(len(n)) if _low(_days(n[i], *reversed(n[:i])))}
    assert warned == {("bab_el_mandeb", 32), ("kharg", 29), ("kharg", 30), ("kharg", 31), ("kharg", 32)}


def test_weeks_of_silence_do_not_become_the_usual_state() -> None:
    assert _low(_days(None, *[0] * 70, 45, 44, 43, 40, 42)) is not None
    assert _low(_days(3, *[3] * 5, *[45] * 12)) is not None


def test_our_own_downtime_is_not_the_tracker_s_silence() -> None:
    days = _days(None, 45, 44, 43, 40)
    assert _low(days, _record(looks=20)) is None
    assert tw.inside_low(days, None, tw.RED_SEA, NOW) is None                # the tracker is off, or its record can't be read
    assert tw.inside_low(days, _record(), tw.GULF, NOW) is None


def test_the_page_gives_one_warning_and_only_where_the_tracker_reaches() -> None:
    class _Redis:
        def __init__(self, record: tw.TrackerRecord) -> None:
            self.blob = record.model_dump_json()

        async def get(self, _key: str) -> str:
            return self.blob

    class _Db:
        async def query(self, sql: str, *_: Any) -> List[Dict[str, Any]]:
            return [json.loads(d.model_dump_json()) for d in _days(None, 45, 44, 43, 40)] if "AS ago" in sql else []

    now = time.time()

    def page(area: str, record: tw.TrackerRecord) -> route.AreaDetail:
        return asyncio.run(route.ship_area(area, _Db(), _Redis(record), {}))

    strait = page("bab_el_mandeb", _record(now=now))
    assert strait.tracker_low is None and strait.inside_low is not None and strait.inside_low.good_day == 45
    assert page("taiwan_kinmen", _record(now=now)).inside_low is None
    gone = _record(now=now)
    gone.lists[tw.RED_SEA].low_since = now - 3 * 3600
    whole = page("bab_el_mandeb", gone)
    assert whole.tracker_low is not None and whole.inside_low is None


def test_nothing_that_alerts_or_writes_scenarios_reads_it() -> None:
    root = Path(__file__).resolve().parents[1]
    users = {p.relative_to(root).as_posix() for top in ("services", "shared", "scripts") for p in (root / top).rglob("*.py")
             if "inside_low" in p.read_text(encoding="utf-8")}
    assert users == {"services/api_gateway/routes/ships.py", "shared/utils/tracker_watch.py"}
