"""Layer audit 18 Nov, findings 12, 14 and 10: contradiction flags, flat-bar report, narrative confidence refresh. All report or text only."""
from datetime import date, timedelta

from shared.utils import call_contradictions as cc
from shared.utils import flat_bars as fb
from shared.utils import llm_output_checks as lo

# 27 Nov 2026: moved after the claim-key fix. Sibling disagreements made before it are recording artifacts and are no longer counted (see the test below).
D = date(2026, 11, 30)


def _c(i, agent, direction, ticker="AAA"):
    return {"id": i, "agent_name": agent, "ticker": ticker, "day": D, "direction": direction}


def test_sibling_and_self_contradictions_are_flagged_not_removed() -> None:
    calls = [_c(1, "stock_correlation_agent.baseline", "up"), _c(2, "stock_correlation_agent.evidence", "down"),
             _c(3, "quant", "up"), _c(4, "quant", "down"), _c(5, "other", "up", "BBB"), _c(6, "macro", "flat")]
    f = cc.flag_contradictions(calls)
    assert f[1] == ["sibling_contradiction"] and f[2] == ["sibling_contradiction"]
    assert f[3] == ["self_contradiction"] and f[4] == ["self_contradiction"]
    assert 5 not in f and 6 not in f
    s = cc.summarize(f, len(calls))
    assert s["calls"] == 6 and s["flagged"] == 4 and s["self_contradiction"] == 2 and s["sibling_contradiction"] == 2


def test_sibling_pairs_from_before_the_claim_fix_are_marked_not_counted() -> None:
    before, after = cc.CLAIM_FIX_AT - timedelta(minutes=1), cc.CLAIM_FIX_AT + timedelta(minutes=1)

    def at(i, agent, direction, when):
        return {"id": i, "agent_name": agent, "ticker": "AAA", "day": when.date(), "at": when, "direction": direction}

    old = cc.flag_contradictions([at(1, "a.baseline", "up", before), at(2, "a.evidence", "down", after)])
    assert old == {1: ["sibling_pre_fix_artifact"], 2: ["sibling_pre_fix_artifact"]}
    assert cc.summarize(old, 2)["flagged"] == 0 and cc.summarize(old, 2)["sibling_contradiction"] == 0
    new = cc.flag_contradictions([at(1, "a.baseline", "up", after), at(2, "a.evidence", "down", after)])
    assert new == {1: ["sibling_contradiction"], 2: ["sibling_contradiction"]}
    no_time = cc.flag_contradictions([{**_c(1, "a.x", "up"), "day": date(2026, 11, 22)}, {**_c(2, "a.y", "down"), "day": date(2026, 11, 22)}])
    assert no_time[1] == ["sibling_pre_fix_artifact"]


def test_agreeing_siblings_and_other_tickers_are_not_flagged() -> None:
    assert cc.flag_contradictions([_c(1, "a.x", "up"), _c(2, "a.y", "long"), _c(3, "a.z", "down", "ZZZ")]) == {}


def test_flat_share_counts_zero_volume_and_carried_closes() -> None:
    bars = [(10.0, 100.0), (10.0, 0.0), (10.5, 50.0), (10.5, 0.0), (11.0, 0.0)]
    assert fb.flat_share(bars) == 3 / 4
    assert fb.flat_share([(1.0, 5.0)]) == 0.0
    r = fb.flat_report({"A": bars, "B": [(1.0, 1.0), (2.0, 1.0)]}, ["A", "B", "C"], threshold=0.5)
    assert r["names"] == 2 and r["no_bars"] == 1 and r["over_threshold"] == 1 and r["worst"][0][0] == "A"


def test_the_narrative_confidence_sentence_follows_the_stored_field() -> None:
    text = "Leading hypothesis: X (71%). Overall confidence 85%. Significance."
    assert lo.with_confidence(text, 62) == "Leading hypothesis: X (71%). Overall confidence 62%. Significance."
    assert lo.confidence_mismatch(lo.with_confidence(text, 62), 62) is None
    assert lo.with_confidence("no sentence here", 50) == "no sentence here"


def test_the_tracker_refreshes_the_narrative_after_an_update() -> None:
    import pathlib
    src = (pathlib.Path(__file__).resolve().parents[1] / "services" / "reasoning" / "scenario_tracker.py").read_text(encoding="utf-8")
    assert "_REFRESH_NARRATIVE_SQL, new_confidence, scenario_id" in src
