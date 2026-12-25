"""
scripts/mark_feed_outage_events.py: the marks hide the false ship events from every count, and --undo restores each value.

The SQL is run on a real Postgres when SENTINEL_TEST_PG names one (an empty scratch database); the rest needs no server.
"""
import asyncio
import json
import os
import sys
import uuid
from datetime import date, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import mark_feed_outage_events as m  # noqa: E402

DSN = os.getenv("SENTINEL_TEST_PG")
STOP = m.FEED_STOPPED
SCHEMA = """
    DROP SCHEMA public CASCADE; CREATE SCHEMA public;
    CREATE TABLE events (event_id UUID, type TEXT NOT NULL, occurred_at TIMESTAMPTZ, collected_at TIMESTAMPTZ, source TEXT, region TEXT,
        primary_entity_id TEXT, primary_entity_name TEXT, headline TEXT, tags TEXT[], anomaly_score FLOAT, vessel_data JSONB,
        PRIMARY KEY (event_id, occurred_at));
    CREATE TABLE signal_event_archive (event_id TEXT, type TEXT NOT NULL, created_at TIMESTAMPTZ, headline TEXT, tags TEXT[], PRIMARY KEY (event_id, created_at));
    CREATE TABLE correlations (correlation_id UUID PRIMARY KEY, rule_id TEXT, rule_name TEXT, alert_tier INT, detected_at TIMESTAMPTZ,
        trigger_event_id UUID, supporting_event_ids UUID[], tags TEXT[], status TEXT, summary_headline TEXT, primary_entity_name TEXT);
    CREATE TABLE correlation_rarity (correlation_id UUID PRIMARY KEY, rule_id TEXT NOT NULL, rule_name TEXT NOT NULL);
    CREATE TABLE rule_placebo_daily (day DATE, rule_id TEXT, rule_name TEXT NOT NULL, triggers INT, PRIMARY KEY (day, rule_id));
    CREATE TABLE subject_readings (day DATE, subject TEXT, kind TEXT, events INT, PRIMARY KEY (day, subject, kind));
    CREATE TABLE oil_flow_daily (day DATE, site TEXT, metric TEXT, value FLOAT NOT NULL, n INT, source TEXT, PRIMARY KEY (day, site, metric));
    CREATE TABLE scenarios (scenario_id UUID PRIMARY KEY, correlation_id UUID);
"""
TABLES = ("events", "signal_event_archive", "correlations", "correlation_rarity", "rule_placebo_daily", "subject_readings", "oil_flow_daily", "scenarios")
D23 = date(2026, 12, 23)


class _Redis:
    """Lists and hashes, with a pipeline that applies its commands together."""

    def __init__(self, lists):
        self.lists, self.hashes = {k: [str(x) for x in v] for k, v in lists.items()}, {}

    async def lrange(self, key, a, b):
        return self.lists.get(key, [])[a:b + 1]

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    def pipeline(self):
        return _Pipe(self)


class _Pipe:
    def __init__(self, r):
        self.r, self.todo = r, []

    def hset(self, key, field, value):
        self.todo.append(lambda: self.r.hashes.setdefault(key, {}).__setitem__(field, value))

    def hdel(self, key, field):
        self.todo.append(lambda: self.r.hashes[key].pop(field))

    def ltrim(self, key, a, b):
        assert b == -1
        self.todo.append(lambda: self.r.lists.__setitem__(key, self.r.lists[key][a:]))

    def lpush(self, key, *values):
        self.todo.append(lambda: self.r.lists.__setitem__(key, [str(v) for v in reversed(values)] + self.r.lists.get(key, [])))

    async def execute(self):
        for step in self.todo:
            step()


def test_apply_needs_the_counts_and_never_runs_with_undo():
    for argv in (["--apply"], ["--apply", "--events", "152"], ["--apply", "--undo", "--events", "1", "--alerts", "1"]):
        with pytest.raises(SystemExit):
            m.parse(argv)
    assert m.parse([]).apply is False and m.parse([]).undo is False and m.parse([]).hours == 24.0


def test_gap_samples_are_removed_only_when_they_are_exactly_the_false_ones():
    assert m.false_samples([4.312, 4.051, 9.9], [4.1, 4.3]) == 2
    assert m.false_samples([4.312, 6.0, 9.9], [4.1, 4.3]) is None
    assert m.false_samples([4.312], [4.1, 4.3]) is None


def test_the_detector_still_names_its_gap_list_the_same():
    from services.enrichment.anomaly_scorer import _VESSEL_GAP_SAMPLES_KEY

    assert m.GAP_SAMPLES_KEY == _VESSEL_GAP_SAMPLES_KEY


def test_nothing_counts_a_marked_event():
    """The new type is one no signal study, rule or baseline of ships reads."""
    from services.agents.signal_engine import SIGNAL_EVENT_TYPES
    from shared.utils.source_health import RETIRED
    from shared.utils.subject_readings import _ENTITY_KINDS

    assert "infrastructure_degraded" not in SIGNAL_EVENT_TYPES and "infrastructure_degraded" not in _ENTITY_KINDS
    assert "infrastructure_degraded" in RETIRED, "its silence would be reported as a dead source"
    rules = (ROOT / "services" / "correlation" / "main.py").read_text(encoding="utf-8")
    assert "infrastructure_degraded" not in rules


async def _connect():
    import asyncpg

    conn = await asyncpg.connect(DSN)
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")      # as the app's pool does
    return conn


async def _seed(conn):
    await conn.execute(SCHEMA)
    ids = [uuid.UUID(int=i) for i in range(1, 6)]
    # Before the stop, three inside the window, one after it.
    when = [STOP - timedelta(hours=2), STOP + timedelta(hours=4), STOP + timedelta(hours=5), STOP + timedelta(hours=20), STOP + timedelta(hours=30)]
    region = ["Taiwan Strait", "Taiwan Strait", "Taiwan Strait", "unknown waters", "unknown waters"]
    for i, (eid, at, where) in enumerate(zip(ids, when, region)):
        await conn.execute("INSERT INTO events VALUES ($1,'vessel_dark',$2,$2,'gap_detector',$3,$4,'Ship',$5,$6,0.6,$7)", eid, at, where, f"41200000{i}",
                           None if i == 3 else f"went dark {i}", None if i == 3 else ["dark_vessel", "ais_gap"],
                           {"gap_hours": 4.0 + i / 10, "vessel_type": "Tanker" if i == 1 else "Cargo"})
        await conn.execute("INSERT INTO signal_event_archive VALUES ($1,'vessel_dark',$2,$3,$4)", str(eid), at, f"went dark {i}", ["ais_gap"])
    # A satellite's own finding in the same hours is real and stays.
    await conn.execute("INSERT INTO events VALUES ($1,'vessel_dark',$2,$2,'global_fishing_watch','Red Sea','1','Real','real',NULL,0.7,$3)",
                       uuid.UUID(int=9), when[1], {"gap_hours": 20})
    for n, (trigger, support, rule) in enumerate([(ids[1], [ids[2]], "rule_maritime_chokepoint_evasion"), (ids[2], [], "syn_9ad9c726d6"),
                                                  (uuid.UUID(int=9), [ids[1]], "rule_maritime_chokepoint_evasion"), (ids[0], [], "syn_9ad9c726d6")]):
        await conn.execute("INSERT INTO correlations VALUES ($1,$2,$2,3,$3,$4,$5,$6,'active','headline','Ship')",
                           uuid.UUID(int=100 + n), rule, STOP + timedelta(hours=5), trigger, support, None if n == 0 else ["agent_input"])
        await conn.execute("INSERT INTO correlation_rarity VALUES ($1,$2,$2)", uuid.UUID(int=100 + n), rule)
    await conn.execute("INSERT INTO scenarios VALUES ($1,$2)", uuid.UUID(int=200), uuid.UUID(int=100))
    for day in (D23 - timedelta(days=1), D23, D23 + timedelta(days=1)):
        for rule in ("rule_maritime_chokepoint_evasion", "rule_other"):
            await conn.execute("INSERT INTO rule_placebo_daily VALUES ($1,$2,$2,9)", day, rule)
        for kind in ("shipping", "news"):
            await conn.execute("INSERT INTO subject_readings VALUES ($1,'all',$2,7)", day, kind)
        await conn.execute("INSERT INTO oil_flow_daily VALUES ($1,'taiwan_strait','dark_events',5,4,'ais_behaviour')", day)
        await conn.execute("INSERT INTO oil_flow_daily VALUES ($1,'taiwan_strait','dark_tanker_events',2,4,'ais_behaviour')", day)


async def _dump(conn):
    return {t: sorted(repr(tuple(r)) for r in await conn.fetch(f"SELECT * FROM {t}")) for t in TABLES}


@pytest.mark.skipif(not DSN, reason="SENTINEL_TEST_PG is not set")
def test_marks_the_window_and_undo_restores_every_value(capsys):
    async def scenario():
        conn = await _connect()
        try:
            await _seed(conn)
            before = await _dump(conn)
            key = m.GAP_SAMPLES_KEY.format(region="Taiwan Strait")
            redis = _Redis({key: [4.201, 4.099, 1.5], m.GAP_SAMPLES_KEY.format(region="Default"): [30.0, 2.0]})
            lists = {k: list(v) for k, v in redis.lists.items()}

            assert await m.run(conn, redis, m.parse([])) == 0
            assert "FOUND 3 events and 2 alerts" in capsys.readouterr().out
            assert await _dump(conn) == before and redis.lists == lists, "a dry run changes nothing"

            assert await m.run(conn, redis, m.parse(["--apply", "--events", "152", "--alerts", "61"])) == 1
            assert "REFUSED" in capsys.readouterr().out
            assert await _dump(conn) == before
            assert not await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", m.SAVED)

            assert await m.run(conn, redis, m.parse(["--apply", "--events", "3", "--alerts", "2"])) == 0
            out = capsys.readouterr().out
            assert "1 more gap detector events" in out and "{'rule_maritime_chokepoint_evasion': 1}" in out and "not marked: 1" in out
            types = {r["event_id"].int: r["type"] for r in await conn.fetch("SELECT event_id, type FROM events")}
            assert [k for k, v in sorted(types.items()) if v == "infrastructure_degraded"] == [2, 3, 4]
            assert await conn.fetchval("SELECT count(*) FROM signal_event_archive WHERE type = 'vessel_dark'") == 2
            assert await conn.fetchval("SELECT count(*) FROM correlations WHERE rule_id NOT LIKE 'void:%' AND status = 'active'") == 2
            assert await conn.fetchval("SELECT count(*) FROM correlation_rarity WHERE rule_id LIKE 'void:%'") == 2
            assert {r["day"] for r in await conn.fetch("SELECT day FROM rule_placebo_daily WHERE rule_id LIKE 'void:%'")} == {D23, D23 + timedelta(days=1)}
            assert await conn.fetchval("SELECT count(*) FROM subject_readings WHERE kind = 'void:shipping'") == 2
            oil = {(r["day"], r["metric"]): (r["value"], r["n"]) for r in await conn.fetch("SELECT * FROM oil_flow_daily")}
            assert oil[(D23, "dark_events")] == (3, 2) and oil[(D23, "dark_tanker_events")] == (1, 2)
            assert oil[(D23 - timedelta(days=1), "dark_events")] == (5, 4)
            assert redis.lists[key] == ["1.5"]
            assert redis.lists[m.GAP_SAMPLES_KEY.format(region="Default")] == ["30.0", "2.0"], "not the false gaps: left alone"

            marked = await _dump(conn)
            assert await m.run(conn, redis, m.parse(["--apply", "--events", "3", "--alerts", "2"])) == 1, "a second run does not mark twice"
            assert await _dump(conn) == marked

            assert await m.run(conn, redis, m.parse(["--undo"])) == 0
            assert await _dump(conn) == before and redis.lists == lists
            assert await m.run(conn, redis, m.parse(["--undo"])) == 0
        finally:
            await conn.close()

    asyncio.run(scenario())


@pytest.mark.skipif(not DSN, reason="SENTINEL_TEST_PG is not set")
def test_a_failed_mark_leaves_the_database_as_it_was(monkeypatch):
    async def scenario():
        conn = await _connect()
        try:
            await _seed(conn)
            before = await _dump(conn)
            monkeypatch.setattr(m, "MARK_READINGS", "UPDATE subject_readings SET kind = $2::text || kind WHERE day = ANY($1::date[]) AND kind = 'none'")
            with pytest.raises(RuntimeError, match="subject_readings"):
                await m.run(conn, _Redis({}), m.parse(["--apply", "--events", "3", "--alerts", "2"]))
            assert await _dump(conn) == before
        finally:
            await conn.close()

    asyncio.run(scenario())
