"""SHIP_ALERTS_BY_AREA: one line a day for each stretch of water, set off only by a ship worth naming, counted against normal (1 Jan 2027)."""
import asyncio
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

from services.correlation import main as corr
from shared.utils import ship_area_line as sal, switches
from tests.test_alert_titles import _ship
from tests.test_correlation_switches import _clean  # noqa: F401
from tests.test_news_then_move import _store

ROOT = Path(__file__).resolve().parents[1]
ROWS = [{"number": "352978150", "name": "GOYA", "flags": ["sanctioned_kw:goya"], "kind": "Tanker", "knots": "0.2"},
        {"number": "412000001", "name": "MIN YU", "flags": [], "kind": "Fishing", "knots": "0.1"},
        {"number": "412000002", "name": None, "flags": None, "kind": "Unknown(0)", "knots": "9.4"}]
FIRST = date(2027, 1, 4)
DAYS = [FIRST + timedelta(days=n) for n in range(10)]


class _Db:
    def __init__(self, days):
        self.days, self.asked = days, []

    async def query(self, sql, *args):
        self.asked.append(sql)
        return [{"day": d, "silent": n} for d, n in zip(DAYS, self.days)] if sql == sal.DAILY_SQL else [{**r, "at": datetime.now(timezone.utc)} for r in ROWS] if sql == sal.SILENT_SQL else []


@pytest.fixture(autouse=True)
def _on(monkeypatch):
    monkeypatch.setenv(switches.SHIP_ALERTS_BY_AREA, "1")


def _dark(name, number="412000009", **vessel):
    return _ship("vessel_dark", number, name, 24.0, 119.0, f"Ship '{name}' went dark in Taiwan Strait after 13h of AIS silence", gap_hours=13.0, **vessel)


def _run(trigger, days=(4,) * 8, no_data_since=None, again=()):
    corr._dynamic_rules_cache.clear()
    corr._dynamic_rules_cache[sal.RULE_ID] = next(r for r in corr.SHIPPED_RULES if r["rule_id"] == sal.RULE_ID)

    async def hearing(*_a):
        return DAYS[:len(days)], no_data_since

    async def heard(*_a):
        return set(again)

    corr._area_hearing, corr._heard_again, kept = hearing, heard, (corr._area_hearing, corr._heard_again)

    async def go():
        store = _store(_Db(list(days)))
        for number in ("412000010", "412000011"):                 # the rule still needs two other ships, as before
            await store.add_event(_dark(f"OTHER {number}", number, vessel_type="Fishing", speed_knots=0.1))
        return await corr.evaluate_dynamic_rules(trigger, store)

    try:
        return asyncio.run(go())
    finally:
        corr._area_hearing, corr._heard_again = kept


def test_the_line_counts_every_ship_and_names_those_worth_a_look() -> None:
    [alert] = _run(_dark("GOYA", vessel_type="Tanker", speed_knots=0.2))
    assert alert.summary_headline == ("Taiwan Strait: 3 ships went silent in the last 24 hours, normal is 4. Worth a look: Tanker GOYA (PA, sanctions list), "
                                      "Ship 412000002 (CN)")
    assert _run(_dark("GOYA", vessel_type="Tanker"), days=(4,) * 6)[0].summary_headline.startswith("Taiwan Strait: 3 ships went silent in the last 24 hours, normal is not known yet.")


@pytest.mark.parametrize("fires, ship", [(1, {"vessel_type": "Tanker"}), (1, {"vessel_type": "CargoVessel", "speed_knots": 0.0}), (1, {"vessel_type": "Unknown", "speed_knots": 9.0}), (0, {"vessel_type": "Fishing", "speed_knots": 9.0}),
                                         (0, {"vessel_type": "PleasureCraft", "speed_knots": 4.8}), (0, {"vessel_type": "Sailing", "speed_knots": 4.9}),
                                         (0, {"vessel_type": "Fishing", "speed_knots": 0.3}), (0, {"vessel_type": "Unknown(0)"})])
def test_only_a_ship_worth_naming_sets_it_off(fires, ship) -> None:
    assert len(_run(_dark("X", **ship))) == fires


def test_a_listed_ship_counts_and_a_flag_state_alone_does_not() -> None:
    assert sal.worth_naming("Fishing", "X", ["sanctioned_id:imo:1:x"], 0) and not sal.worth_naming("Fishing", "X", ["sanctions_adjacent_flag_state"], 0)


def test_one_a_day_and_the_model_written_copy_is_silent(monkeypatch) -> None:
    assert corr._episode_window(sal.RULE_ID) == 86400 and "syn_9ad9c726d6" in corr._silent_rules()
    monkeypatch.delenv(switches.SHIP_ALERTS_BY_AREA)
    assert corr._episode_window(sal.RULE_ID) == 6 * 3600 and "syn_9ad9c726d6" not in corr._silent_rules()
    assert len(_run(_dark("X", vessel_type="Fishing", speed_knots=0.3))) == 1, "off, every silent ship still raises it"
    assert "\nSHIP_ALERTS_BY_AREA=\n" in (ROOT / ".env.example").read_text(encoding="utf-8")


def test_a_failed_count_costs_the_figures_not_the_alert(monkeypatch) -> None:
    class Broken(_Db):
        async def query(self, *_a):
            raise RuntimeError("down")

    monkeypatch.setitem(globals(), "_Db", Broken)
    [alert] = _run(_dark("GOYA", vessel_type="Tanker"))
    assert alert.summary_headline.startswith("Chokepoint AIS Evasion")


def test_ships_heard_again_and_an_area_without_data_are_said() -> None:
    since = datetime(2026, 12, 31, 23, 55, tzinfo=timezone.utc).timestamp()
    [alert] = _run(_dark("GOYA", vessel_type="Tanker"), no_data_since=since, again=("352978150",))
    assert alert.summary_headline == ("Taiwan Strait: 3 ships went silent in the last 24 hours, normal is 4. 1 was heard again. "
                                      "No ship data from here since 31 Dec 23:55 UTC. Worth a look: Ship 412000002 (CN)")


def test_a_day_without_data_is_no_part_of_normal() -> None:
    """Taiwan Strait, 1 January 2027: 0 messages after 121,316 the day before."""
    messages = {d: 100_000 for d in DAYS}
    messages[DAYS[3]], messages[DAYS[6]] = 0, 30_000
    heard = sal.heard_days(messages)
    assert heard == [d for n, d in enumerate(DAYS) if n not in (3, 4, 6, 7)], "nor is the day after, when a silence across the gap is not reported"
    assert sal.normal([{"day": DAYS[0], "silent": 9}], DAYS) == 0.0, "a heard day without a silent ship is a real 0"
    assert sal.normal([{"day": d, "silent": 9} for d in DAYS], heard) is None and sal.heard_days({d: 0 for d in DAYS}) == []


class _AreaRedis:
    """The collector's record and counts: the Bosporus delivers, the Taiwan Strait stopped 15 hours ago."""
    def __init__(self, now):
        from shared.utils.ais_areas import OPEN_WATERS, AreaRecord, AreaState
        stamp = now.timestamp()
        self.raw, self.now = self, now
        self.record = AreaRecord(source="openwaters", needs_area_check=True, areas={
            "Taiwan Strait": AreaState(box=OPEN_WATERS.areas["Taiwan Strait"], delivering_since=stamp - 90_000, last_message_at=stamp - 54_000),
            "Bosporus": AreaState(box=OPEN_WATERS.areas["Bosporus"], delivering_since=stamp - 90_000, last_message_at=stamp - 5)})

    async def get(self, _key):
        return self.record.model_dump_json()

    async def mget(self, keys):
        return [json.dumps({"ts": (self.now + timedelta(hours=h)).isoformat()}) if h is not None else None for h in (1, -1, None)][:len(keys)]

    def pipeline(self, transaction=False):
        return _Pipe()


class _Pipe:
    def __init__(self):
        self.answers = []

    def hgetall(self, _key):
        self.answers.append({b"Taiwan Strait": b"500", b"Bosporus": b"900"})

    def pfcount(self, _key):
        self.answers.append(7)

    async def execute(self):
        return self.answers


def test_hearing_is_read_for_the_waters_the_ship_lies_in() -> None:
    now = datetime.now(timezone.utc)
    redis, since = _AreaRedis(now), now.date() - timedelta(days=3)
    event = _dark("X", vessel_type="Tanker")
    days, stopped = asyncio.run(corr._area_hearing(redis, event, since))
    assert days == [since + timedelta(days=n) for n in range(3)] and stopped == pytest.approx(now.timestamp() - 54_000)
    assert asyncio.run(corr._area_hearing(redis, event.model_copy(update={"latitude": 41.0, "longitude": 29.0}), since)) == (days, None)
    assert asyncio.run(corr._area_hearing(redis, event.model_copy(update={"latitude": 0.0, "longitude": 0.0}), since)) == ([], None)
    ships = [{"number": n, "at": now} for n in ("1", "2", "3")]
    assert asyncio.run(corr._heard_again(redis, ships)) == {"1"}
