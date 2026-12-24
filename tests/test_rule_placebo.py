"""A rule's matches against the same triggers with evidence from a week or more earlier (24 Dec 2026)."""
import asyncio
import json
import uuid
from datetime import date, datetime, timedelta, timezone

from services.correlation import main as corr
from services.correlation import placebo_job as pj
from shared.utils import code_version, correlation_switches as sw, feed_lateness, rule_placebo as rp

DAY = date(2026, 12, 22)
AT = datetime(2026, 12, 22, 15, tzinfo=timezone.utc)
RULE = next(r for r in corr.SHIPPED_RULES if r["rule_id"] == "rule_news_financial_impact")


def test_the_earlier_window_never_overlaps_the_real_one() -> None:
    for rule in corr.SHIPPED_RULES:
        longest = max((float(c.get("hours") or 48) for c in rule["correlations"]), default=0)
        assert rp.shift_days(rule) * 24 >= longest and rp.shift_days(rule) % 7 == 0


def test_the_sign_test_and_the_verdicts() -> None:
    assert rp.one_sided_p(0, 0) == 1.0 and rp.one_sided_p(5, 5) > 0.5 and abs(rp.one_sided_p(10, 0) - 1 / 1024) < 1e-12

    def row(rule_id, matched, placebo, both):
        return {"rule_id": rule_id, "rule_name": rule_id, "triggers": 60, "matched": matched, "matched_placebo": placebo,
                "matched_both": both, "unread": 0}

    got = {t["rule_id"]: t for t in rp.summary([row("real", 20, 2, 1), row("real", 20, 2, 1), row("busy", 30, 28, 10), row("rare", 3, 0, 0)])}
    assert got["real"]["verdict"] == "more than chance" and got["real"]["days"] == 2 and got["real"]["times_chance"] == 10.0
    assert got["busy"]["verdict"] == "no more than chance"
    assert got["rare"]["verdict"] == "too few" and got["rare"]["times_chance"] is None


def test_only_events_that_arrived_in_time_are_read() -> None:
    assert feed_lateness.admitted_sql(900, False) == "collected_at - occurred_at <= make_interval(secs => 900)"
    late = feed_lateness.admitted_sql(900, True)
    assert "WHEN 'alpaca_options' THEN 1800" in late and "ELSE 900" in late


class _Db:
    """Answers the job's reads from rows in memory: evidence by time window, as the events table would."""

    def __init__(self, evidence, broken: bool = False) -> None:
        self.evidence, self.broken, self.rows, self.reads = evidence, broken, [], 0

    async def query(self, sql, *params):
        if "rule_placebo_daily" in sql:
            return [{"rule_id": r[1]} for r in self.rows]
        if "DISTINCT ON" in sql:
            return [_row("headline", t, AT, tags=["news", f"exposes:{t}"]) for t in ("AAA", "BBB", "CCC")]
        self.reads += 1
        if self.broken:
            raise ConnectionError("down")
        lo, hi = params[0], params[1]
        return [{**e, "entity_id": e["primary_entity_id"], "entity_name": e["primary_entity_id"], "entity_type": "company",
                 "occurred_at_epoch": e["occurred_at"].timestamp(), "move_pct": None}
                for e in self.evidence if lo <= e["occurred_at"] < hi]

    async def execute(self, _sql, *params):
        self.rows.append(params)


def _row(kind, ticker, at, tags=(), score=0.8):
    return {"event_id": str(uuid.uuid4()), "type": kind, "occurred_at": at, "collected_at": at, "source": kind, "primary_entity_id": ticker,
            "primary_entity_name": ticker, "primary_entity_type": "company", "headline": "h", "summary": None, "region": None,
            "latitude": None, "longitude": None, "tags": list(tags), "named_entities": [ticker], "anomaly_score": score,
            "financial_data": json.dumps({"ticker": ticker}) if kind != "headline" else None, "crypto_data": None}


def _evidence(ticker, at):
    return [_row(k, ticker, at, tags=[ticker.lower()]) for k in ("equity_block", "market_anomaly")]


def _job(db):
    return pj.PlaceboJob(db, corr.evaluate_dynamic_rules, lambda: [RULE])


def test_the_two_sides_differ_only_in_when_the_evidence_happened(monkeypatch) -> None:
    monkeypatch.setattr(pj, "PAUSE_SEC", 0)
    for name in sw.ALL:
        monkeypatch.delenv(name, raising=False)
    before = AT - timedelta(minutes=30)
    db = _Db([*_evidence("AAA", before), *_evidence("BBB", before), *_evidence("BBB", before - timedelta(days=7))])

    async def go():
        job = _job(db)
        assert (await job.run_once(DAY))["rules"] == 1
        reads = db.reads
        assert (await job.run_once(DAY))["rules"] == 0 and db.reads == reads            # a counted day is not counted again

    asyncio.run(go())
    (day, rule_id, _name, shift, triggers, matched, placebo, both, unread, settings, version), = db.rows
    assert (day, rule_id, shift, settings) == (DAY, RULE["rule_id"], 7, "none")
    assert (triggers, matched, placebo, both, unread) == (3, 2, 1, 1, 0)
    assert version == code_version.of_rule(RULE)               # the row says which code and rule text counted it


def test_a_database_that_does_not_answer_is_not_a_quiet_day(monkeypatch) -> None:
    monkeypatch.setattr(pj, "PAUSE_SEC", 0)
    db = _Db([], broken=True)

    async def go():
        job = _job(db)
        for _ in range(pj.MAX_TRIES + 2):
            assert (await job.run_once(DAY))["rules"] == 0

    asyncio.run(go())
    assert db.rows == [] and db.reads <= pj.MAX_TRIES * 3 * 2 * len(RULE["correlations"]) * 2      # parked after its tries


def test_a_probe_raises_no_alert_and_claims_nothing() -> None:
    from services.correlation.event_store import EventStore

    class NoRedis:
        def __getattr__(self, name):
            raise AssertionError(f"a probe touched Redis: {name}")

    class Store(EventStore):
        async def get_recent(self, **_):
            return [{**e, "entity_id": "AAA", "entity_name": "AAA", "occurred_at_epoch": AT.timestamp()} for e in _evidence("AAA", AT)]

    async def go():
        matched: list = []
        event = pj.to_event(_row("headline", "AAA", AT, tags=["news", "exposes:AAA"]))
        store = Store(NoRedis(), None)
        assert await corr.evaluate_dynamic_rules(event, store, rules=[RULE], matched=matched) == []
        assert matched == [RULE["rule_id"]]

    asyncio.run(go())
