"""Scenario gates of 15 Dec 2026: one living scenario per subject, and the peer rule only when corroborated."""
import asyncio
from datetime import datetime, timezone

from services.agents.subject_board import BOARD_KEY
from shared.utils import scenario_gates as gates


def test_the_board_key_matches_the_board_job():
    assert gates.BOARD_KEY == BOARD_KEY


def test_a_family_already_cited_adds_nothing_new():
    assert gates.adds_nothing_new("A", {"A", "B"}) and not gates.adds_nothing_new("C", {"A"})
    assert gates.subject_of(" nvda ") == "NVDA" and gates.subject_of(None) == ""


def test_the_peer_rule_needs_another_family_or_the_board():
    now = 1_000_000.0
    peer = gates.PEER_FAMILY
    assert not gates.corroborated(peer, "ACME", {peer: now}, [], now)
    assert gates.corroborated(peer, "ACME", {peer: now, "Options": now - 3600}, [], now)
    assert not gates.corroborated(peer, "ACME", {"Options": now - 2 * 86400}, [], now)
    assert gates.corroborated(peer, "ACME", {}, ["stock:ACME"], now)


class _Raw:
    def __init__(self):
        self.h, self.s, self.kv = {}, {}, {}

    async def hset(self, k, f, v):
        self.h.setdefault(k, {})[f] = str(v)

    async def hgetall(self, k):
        return self.h.get(k, {})

    async def sadd(self, k, v):
        self.s.setdefault(k, set()).add(v)

    async def smembers(self, k):
        return self.s.get(k, set())

    async def expire(self, k, s):
        return True

    async def get(self, k):
        return self.kv.get(k)


def test_the_refusal_reads_both_gates(monkeypatch):
    from services.reasoning import main
    from shared.models import AlertTier, CorrelationCluster

    raw = _Raw()
    monkeypatch.setattr(main, "tier_warrants_synthesis", lambda tier: False)
    monkeypatch.setattr("shared.utils.producer_grades.move_flagging_families", lambda grades: {gates.PEER_FAMILY, "Options Flow"})
    monkeypatch.setattr("shared.utils.producer_grades.is_uninformative", lambda name, retired: False)
    monkeypatch.setattr(main.synthesis_priority, "evidence", lambda c: (5,))

    async def retired(_):
        return set()

    monkeypatch.setattr(main, "retired_rules", retired)

    def cluster(name):
        return CorrelationCluster(rule_id="r", rule_name=name, alert_tier=AlertTier.ALERT, trigger_event_id="e",
                                  description="d", primary_entity_id="ACME", detected_at=datetime.now(timezone.utc))

    peer = cluster(gates.PEER_FAMILY)
    asyncio.run(main.note_family(peer, raw))
    assert asyncio.run(main.scenario_refusal(peer, raw)) == "peer_uncorroborated"
    asyncio.run(main.note_family(cluster("Options Flow"), raw))
    assert asyncio.run(main.scenario_refusal(peer, raw)) is None
    asyncio.run(main.note_scenario(peer, raw))
    assert asyncio.run(main.scenario_refusal(peer, raw)) == "scenario_nothing_new"
    assert asyncio.run(main.scenario_refusal(cluster("Options Flow"), raw)) is None


def test_board_subjects_with_an_alert_become_scenario_candidates():
    from services.reasoning.wider_sources import BOARD_KEY as wider_key
    from shared.utils import scenario_sources as src

    assert wider_key == BOARD_KEY
    row = src.AlertRow(correlation_id="c1", rule_id="r", rule_name="Options Flow", tier=2,
                       detected_at=datetime.now(timezone.utc), subject="ACME", headline="h", domain="tradfi",
                       trigger_event_id="e", supporting_event_ids=[], has_scenario=False)
    board = [{"subject": "stock:ACME", "readings": [{"kind": "options_flow"}, {"kind": "filing"}]},
             {"subject": "stock:NOALERT", "readings": []}, {"subject": "coin:BTC", "readings": []}]
    got = src.board_candidates(board, [row], set(), set())
    assert [(s, k) for s, k, _ in got] == [("ACME", ["options_flow", "filing"])]
    assert src.board_candidates(board, [row], set(), {"ACME"}) == []


def test_the_writer_is_told_what_stored_data_can_settle():
    from services.reasoning.scenario_generator import SCENARIO_SYSTEM_PROMPT as SYSTEM_PROMPT
    assert "stored daily data can settle" in SYSTEM_PROMPT


def test_the_same_subject_shadow_counts_kinds_the_writer_is_not_shown(monkeypatch):
    from services.reasoning.context_builder import ContextBuilder
    from shared.models import AlertTier, CorrelationCluster

    class Db:
        async def query(self, sql, *args):
            return [{"type": "options_flow"}, {"type": "filing"}]

    class Raw:
        def __init__(self):
            self.h = {}

        async def hincrby(self, k, f, n):
            self.h[f] = self.h.get(f, 0) + n

        async def expire(self, k, s):
            return True

    raw = Raw()

    async def redis():
        class R:
            pass
        r = R()
        r.raw = raw
        return r

    monkeypatch.setattr("shared.db.get_redis", redis)
    cluster = CorrelationCluster(rule_id="r", rule_name="n", alert_tier=AlertTier.ALERT, trigger_event_id="e", description="d",
                                 primary_entity_id="ACME")
    asyncio.run(ContextBuilder(Db())._same_subject_shadow(cluster, [{"type": "filing"}]))
    assert raw.h == {"built": 1, "with_extra": 1, "extra_kinds": 1}


def test_a_busy_day_counts_once_in_the_by_day_table():
    from shared.utils import producer_grades as pg

    rows = [("Peer", f"T{i}", "2026-12-01", 3.0) for i in range(200)]
    rows += [("Peer", "A", f"2026-11-{d:02d}", 1.0 + 0.01 * (d % 3)) for d in range(1, 13)]
    per_alert = pg.ratio_table([(g, r) for g, _, _, r in rows])
    by_day = pg.clustered_ratio_table(rows)
    assert per_alert[0]["verdict"] == "moves more"
    assert by_day[0]["days"] == 13 and by_day[0]["verdict"] == "no difference"
    assert pg.verdict_flips(per_alert, by_day) == [{"group": "Peer", "per_alert": "moves more", "by_day": "no difference"}]


def test_a_family_seen_on_few_days_is_pulled_toward_no_effect():
    from shared.utils import producer_grades as pg

    rows = [{"group": "A", "lift": 1.24}, {"group": "B", "lift": 1.24}, {"group": "C", "lift": None}]
    got = pg.shrunk_weights(rows, {"A": 60, "B": 5})
    assert got["A"] == round(0.24 * 60 / 90, 4) and got["B"] < got["A"] and "C" not in got
