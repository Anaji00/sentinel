"""13 Dec 2026: three more sources, the scout reading Watch alerts, and a family's places going to its strongest alert."""
import asyncio
from datetime import datetime, timezone

from shared.utils import scenario_sources as src
from shared.utils.family_window import MAX_PER_FAMILY, FamilyWindow

NOW = datetime(2026, 12, 13, tzinfo=timezone.utc)
PEER = "Stock Moving Against Its Peers, No News"


def row(n: int, subject: str, rule: str, tier: int = 2) -> src.AlertRow:
    return src.AlertRow(correlation_id=f"00000000-0000-0000-0000-{n:012d}", rule_id="r", rule_name=rule, tier=tier,
                        detected_at=NOW, subject=subject, headline=f"{subject} {rule}", trigger_event_id=f"t{n}")


def test_the_strongest_of_a_window_goes_first_and_the_rest_wait() -> None:
    w = FamilyWindow(600)
    for key, rank in (("first", 1), ("best", 3), ("mid", 2)):
        assert w.offer("peers", key, key, rank, now=0)
    assert w.release(599) == []
    assert w.release(600) == ["best"] and len(w) == 2
    assert w.release(900) == [] and w.release(1200) == ["mid"] and w.release(1800) == ["first"] and len(w) == 0
    full = [w.offer("f", str(n), n, n, now=0) for n in range(MAX_PER_FAMILY + 2)]
    assert full.count(False) == 2 and w.release(600) == [MAX_PER_FAMILY + 1]


def test_a_peer_group_needs_three_flagged_stocks_that_move_together() -> None:
    rows = [row(1, "AAA", PEER), row(2, "BBB", PEER), row(3, "CCC", PEER), row(4, "DDD", PEER), row(5, "EEE", "Other")]
    pairs = [("AAA", "BBB"), ("AAA", "CCC"), ("AAA", "EEE")]
    (group, alerts), = src.peer_groups(rows, set(), set(), pairs)
    assert group[0] == "AAA" and sorted(group) == ["AAA", "BBB", "CCC"] and len(alerts) == 3
    assert src.peer_groups(rows, set(), {"BBB"}, pairs) == []


def test_ahead_needs_a_report_due_and_two_kinds_of_alert() -> None:
    rows = [row(1, "AAA", PEER), row(2, "AAA", "Headline", 1), row(3, "BBB", PEER), row(4, "CCC", PEER), row(5, "CCC", "Headline")]
    found = src.ahead_candidates(rows, set(), set(), {"AAA": "2026-12-14", "BBB": "2026-12-14"})
    assert [(s, d) for s, d, _ in found] == [("AAA", "2026-12-14")]


def test_a_follow_up_goes_to_peers_with_their_own_alerts() -> None:
    rows = [row(1, "BBB", PEER), row(2, "CCC", PEER, 1)]
    (source, headline, peers, alerts), = src.followups(rows, set(), set(), [("AAA", "a story")],
                                                       [("AAA", "BBB"), ("AAA", "CCC"), ("AAA", "ZZZ")])
    assert source == "AAA" and headline == "a story" and peers == ["BBB"] and [r.subject for r in alerts] == ["BBB"]
    assert src.followups(rows, set(), {"BBB"}, [("AAA", "a story")], [("AAA", "BBB")]) == []


def test_the_scout_reads_watch_alerts_but_needs_one_above_watch() -> None:
    rows = [row(1, "AAA", "Filing Then News", 1), row(2, "BBB", "Headline", 1), row(3, "CCC", PEER, 2)]
    _, refs = src.scout_prompt(rows, set())
    assert len(refs) == 3
    ref = {v.subject: k for k, v in refs.items()}
    mechanism = "A shared supplier carries the problem from one to the other."
    out = src.ScoutOutput(proposals=[
        {"title": "Watch alerts only", "mechanism": mechanism, "alert_refs": [ref["AAA"], ref["BBB"]]},
        {"title": "Carried by one alert", "mechanism": mechanism, "alert_refs": [ref["AAA"], ref["CCC"]]}])
    assert [p.title for p, _, _ in src.accept_proposals(out, refs, set())] == ["Carried by one alert"]


def test_a_subject_keeps_its_stored_spelling() -> None:
    rows = [row(1, "Strait of Hormuz", "Cluster")]
    cluster = src.merged_cluster(src.SCOUT_RULE_ID, "Scouted Connection", rows, ["STRAIT OF HORMUZ"], "a connection")
    assert cluster.primary_entity_id == "Strait of Hormuz" and not [t for t in cluster.tags if t.startswith("exposes:")]


def test_the_new_passes_write_from_the_rows_the_database_returns(monkeypatch) -> None:
    monkeypatch.setenv("SCENARIO_LABELS_TEACH", "1")      # off by default since 24 Dec 2026: this covers the path behind the switch
    from services.reasoning import wider_sources as ws

    class Db:
        async def query(self, sql, *_a):
            if sql == ws._COVERED_SQL:
                return []
            if sql == ws._PAIRS_SQL:
                return [{"ticker": "AAA", "peer": "BBB"}, {"ticker": "AAA", "peer": "CCC"}]
            if sql == ws._REPORTS_SQL:
                return [{"ticker": "AAA", "report_date": datetime.now(timezone.utc).date().isoformat()}]
            if sql == ws._CONFIRMED_SQL:
                return [{"subject": "AAA", "headline": "a story"}]
            rows = [row(1, "AAA", PEER), row(2, "BBB", PEER), row(3, "CCC", PEER), row(4, "AAA", "Headline")]
            return [r.model_dump(mode="json") for r in rows]

    class Raw:
        store: dict = {}

        async def get(self, k):
            return self.store.get(k)

        async def set(self, k, v, ex=None, nx=False):
            if nx and k in self.store:
                return None
            self.store[k] = v
            return True

        async def incr(self, k):
            self.store[k] = int(self.store.get(k) or 0) + 1
            return self.store[k]

        async def expire(self, *_a):
            return True

        async def delete(self, k):
            self.store.pop(k, None)

    class Budget:
        async def is_available(self):
            return True

        async def try_acquire(self, **_kw):
            return True

        async def finish(self):
            return None

    async def reach(*_a):
        return True

    monkeypatch.setattr(ws, "cluster_reaches_instrument", reach)
    ran = []

    async def run(cluster, origin):
        ran.append((origin, cluster.primary_entity_id, [t for t in cluster.tags if t.startswith("exposes:")]))
        return object()

    for job in (ws.peers_pass, ws.ahead_pass, ws.followup_pass):
        Raw.store = {}
        assert asyncio.run(job(Db(), Raw(), Budget(), run)) == 1, job.__name__
    assert [o for o, _, _ in ran] == ["peers", "ahead", "followup"] and all(tags for _, _, tags in ran)
