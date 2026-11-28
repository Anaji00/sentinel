"""A non-company subject ("AI", a feed name) is dropped once per event, however many dynamic rules would have matched it (13 Nov review: the counter
overstated events by the rule count)."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

from services.correlation import main as cm


def _rule(i: int) -> dict:
    return {"rule_id": f"r{i}", "rule_name": f"Rule {i}", "trigger_event_type": ["headline"], "conditions": {}, "correlations": [], "expires_at": 4102444800}


def test_dropped_once_per_event(monkeypatch):
    seen = []
    monkeypatch.setattr(cm, "dropped", lambda *a, **k: seen.append(a[0]))
    cm._dynamic_rules_cache.clear()
    cm._dynamic_rules_cache.update({f"r{i}": _rule(i) for i in range(5)})
    event = SimpleNamespace(type="headline", anomaly_score=0.9, region=None, occurred_at=datetime.now(timezone.utc),
                            primary_entity=SimpleNamespace(id="AI"), tags=[])
    try:
        assert asyncio.run(cm.evaluate_dynamic_rules(event, store=None)) == []
    finally:
        cm._dynamic_rules_cache.clear()
    assert seen == ["correlation.non_company_subject"]
