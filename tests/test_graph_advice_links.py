"""The quant advisory chooses its graph links by age and name, not by a weight that is 1.0 on hundreds of them (4 Dec 2026)."""
from pathlib import Path

ENGINE = Path(__file__).resolve().parents[1] / "services" / "agents" / "quant_trading_engine.py"


def test_the_advisory_reads_update_times_and_selects_before_wording() -> None:
    src = ENGINE.read_text(encoding="utf-8")
    assert "ORDER BY coalesce(weight, confidence) DESC" not in src
    assert "r.confidence IS NOT NULL AS rated" in src and 'cypher_recency("updated")' in src
    # Two-way lead-lag links are merged before selection since 15 Dec 2026 (shared/utils/graph_reads.py).
    assert src.index("rows = select_advice_links(undirect_lead_lag(rows or []), time.time())") < src.index("graph_correlations = relationship_lines(rows, ticker)")
    assert 'graph_context["link_rule"] = ADVICE_LINK_RULE' in src
