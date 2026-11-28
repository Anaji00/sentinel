"""Edge survival stamping (shared/utils/edge_stamping.py): which verdicts become stamps, and that the write only ever sets two properties."""
import asyncio
import json
import re

from services.correlation.edge_survival import VERDICTS_KEY, EdgeRegistration, EdgeSurvivalTracker
from shared.utils import edge_stamping as es


def test_stamp_row_maps_methods_and_skips_the_unreadable():
    r = es.stamp_row("pearson:AAPL:MSFT", json.dumps({"survived": False, "at": 1.5}))
    assert r == {"relation": "STATISTICALLY_CORRELATED_WITH", "source": "AAPL", "target": "MSFT", "replicated": False, "checked_at": 1500}
    assert es.stamp_row("granger:A:B", b'{"survived": true, "at": 2}')["relation"] == "GRANGER_CAUSES"
    for bad in ("hawkes:A:B", "pearson:A", "nonsense"):
        assert es.stamp_row(bad, '{"survived": true, "at": 1}') is None
    assert es.stamp_row("pearson:A:B", "not json") is None
    assert es.stamp_row("pearson:A:B", '{"at": 1}') is None                       # no verdict is not a failure
    assert es.stamp_row("pearson:A:B", '{"survived": "yes", "at": 1}') is None


def test_the_write_matches_existing_edges_and_only_sets_the_two_stamps():
    cypher = es.STAMP_CYPHER % "GRANGER_CAUSES"
    assert "MERGE" not in cypher and "CREATE" not in cypher and "DELETE" not in cypher
    sets = re.findall(r"r\.(\w+)\s*=", cypher)
    assert sets == ["replicated", "last_survival_check"]
    assert es.by_relation([{"relation": "X"}, {"relation": "Y"}, {"relation": "X"}])["X"].__len__() == 2


class _Pipe:
    def __init__(self, store):
        self.store, self.ops = store, []

    def __getattr__(self, name):
        def add(*a, **k):
            self.ops.append((name, a))
            return self
        return add

    async def execute(self):
        for name, a in self.ops:
            if name == "hset":
                self.store.setdefault(a[0], {})[a[1]] = a[2]


class _Redis:
    def __init__(self):
        self.store = {"sentinel:edges:cohort": {}}

    async def hget(self, key, field):
        return self.store.get(key, {}).get(field)

    def pipeline(self):
        return _Pipe(self.store)


def test_a_failed_retest_is_kept_per_edge():
    redis = _Redis()
    tracker = EdgeSurvivalTracker(redis)
    reg = EdgeRegistration(edge_id="pearson:A:B", source="A", target="B", relation="STATISTICALLY_CORRELATED_WITH", method="pearson",
                           coefficient=0.6, p_value=0.01)
    from dataclasses import asdict

    from services.correlation import edge_survival as mod

    redis.store.setdefault(mod.COHORT_KEY, {})[reg.edge_id] = json.dumps(asdict(reg))
    verdict = asyncio.run(tracker.evaluate("pearson:A:B", coefficient=-0.5, p_value=0.01))
    assert verdict.survived is False
    stored = json.loads(redis.store[VERDICTS_KEY]["pearson:A:B"])
    assert stored["survived"] is False and stored["reason"] == "sign_reversed"
    assert es.stamp_row("pearson:A:B", redis.store[VERDICTS_KEY]["pearson:A:B"])["replicated"] is False
