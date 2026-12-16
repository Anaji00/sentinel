"""Agent downstream items, 15 Dec 2026 (reports/Agent downstream pre-registration - 15 Dec.md)."""
from shared.utils import case_file as cf
from shared.utils import signal_matrix as sm
from shared.utils import subject_readings as sr
from services.agents.stock_correlation_agent import agreement_count, worth_a_slot


def _rows(*items):
    return [{"subject": s, "day": d, "kind": k, "events": n, "surprise": x} for s, d, k, n, x in items]


def test_subject_fact_needs_two_independent_groups():
    rows = _rows(("stock:AAA", "2026-12-14", "filing", 3, 3.0), ("stock:AAA", "2026-12-14", "options_flow", 2, 2.5),
                 ("stock:BBB", "2026-12-14", "headline", 5, 4.0), ("stock:BBB", "2026-12-14", "market_anomaly", 5, 4.0))
    got = cf.subject_groups(rows, sr.GROUPS, sr.ECHO, sr.MIN_SURPRISE, sr.MIN_COUNT)
    assert got["AAA"]["groups"] == ["filings", "options"]
    assert "BBB" not in got            # a story and the price it moved count once


def test_subject_fact_ignores_weak_or_thin_readings_and_non_stocks():
    rows = _rows(("stock:AAA", "2026-12-14", "filing", 1, 3.0), ("stock:AAA", "2026-12-14", "options_flow", 2, 1.0),
                 ("coin:ETH", "2026-12-14", "filing", 3, 3.0), ("coin:ETH", "2026-12-14", "options_flow", 3, 3.0))
    assert cf.subject_groups(rows, sr.GROUPS, sr.ECHO, sr.MIN_SURPRISE, sr.MIN_COUNT) == {}


def test_case_file_carries_subject_fact_only_when_given():
    case = cf.build("AAA", subject={"day": "2026-12-14", "groups": ["filings", "options"]})
    assert [f["kind"] for f in case["facts"]] == ["subject"]
    assert cf.build("AAA")["facts"] == []


def test_agreement_count_is_largest_group():
    assert agreement_count(["up", "up"]) == 2
    assert agreement_count(["up", "down"]) == 1
    assert agreement_count(["up", None]) == 1
    assert agreement_count([None, None]) == 0


def test_slot_goes_to_disagreement_or_board():
    assert worth_a_slot("up", "down", False)
    assert not worth_a_slot("up", "up", False)
    assert not worth_a_slot("up", None, False)
    assert worth_a_slot("up", "up", True)


def test_agent_signal_is_context_and_never_votes():
    m = sm.Matrix("AAA")
    sm.agent_signals(m, {"baseline": "up", "evidence": "up", "count": 2}, "2026-12-15")
    sm.agent_signals(m, None)
    assert [(s.group, s.status, s.direction) for s in m.signals] == [("agents", "context", 0)]
    assert m.tally()["net"] == 0
    from shared.utils.analyst import MATRIX_GROUPS
    assert "agents" not in MATRIX_GROUPS


def test_review_fixes_16_dec():
    """16 Dec 2026 review: per-pair agreement, a verdict word, the stronger direction, $ under $1K, South Sudan."""
    import json as _json

    from shared.utils import rule_agreement as ra
    from shared.utils.graph_reads import undirect_lead_lag
    from shared.utils.insider_history import dollars
    from shared.utils.market_entities import entities_in

    raw = {ra.field("nvda", "SOX"): _json.dumps(ra.record("up", "up", "SOX", 1.0)),
           ra.field("NVDA", "DXY"): _json.dumps(ra.record("down", "up", "DXY", 2.0)), "bad": "{"}
    got = ra.latest_by_ticker(raw)
    assert set(got) == {"NVDA"} and got["NVDA"]["macro"] == "DXY" and got["NVDA"]["count"] == 1
    assert ra.verdict({"baseline": "up", "evidence": "down"}) == "disagree"
    assert ra.verdict({"baseline": "up"}) == "one named"
    rows = [{"correlated_entity": "MSFT", "predicate": "GRANGER_CAUSES", "toward_ticker": True, "confidence": 0.4},
            {"correlated_entity": "MSFT", "predicate": "GRANGER_CAUSES", "toward_ticker": False, "confidence": 0.9}]
    merged = undirect_lead_lag(rows)
    assert len(merged) == 1 and merged[0]["confidence"] == 0.9 and merged[0]["toward_ticker"] is None
    assert [dollars(x) for x in (250, 0, 17_000, 999_600, 1_250_000)] == ["$250", "$0", "$17K", "$1.0M", "$1.2M"]
    assert entities_in("Will South Sudan hold elections?", "x", {}) == ["South Sudan"]
