"""Owner approval, 27 Nov: re-grade calls whose bars changed; rebuild scorecards only where exactly reproducible."""
import pathlib

from shared.utils import regrade_compare as rc

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_only_a_computable_disagreement_marks_a_grade() -> None:
    stored = {"stock_return": 0.02, "spy_return": 0.01, "sector_return": None, "beta_126d": 1.2}
    assert rc.changed_fields(stored, {"stock_return": 0.02 + 1e-12, "spy_return": 0.01, "sector_return": None, "beta_126d": 1.2}) == []
    assert rc.changed_fields(stored, {"stock_return": 0.025, "spy_return": None, "sector_return": None, "beta_126d": 1.3}) == ["stock_return", "beta_126d"]
    assert rc.changed_fields(stored, {"stock_return": None, "spy_return": None, "sector_return": None, "beta_126d": None}) == []      # cannot compute: leave it
    assert rc.changed_fields({"stock_return": 0.02, "beta_126d": None}, {"stock_return": 0.02, "beta_126d": 0.9}) == []              # no stored beta to disagree with


def test_a_card_is_reproduced_only_when_counts_and_scores_match() -> None:
    from services.agents.prediction_scoring import AgentScorecard, fold_outcome

    live = AgentScorecard(agent_name="a")
    for ok, conv in ((True, 0.7), (False, 0.6), (True, 0.55)):
        fold_outcome(live, ok, conv)
    import scripts.rebuild_scorecards as rs  # noqa: PLC0415

    rows = [{"outcome_correct": True, "confidence": 0.7}, {"outcome_correct": False, "confidence": 0.6}, {"outcome_correct": True, "confidence": 0.55}]
    assert rc.card_mismatches(live.model_dump(), rs.rebuild("a", rows).model_dump()) == []
    assert "predictions_made" in rc.card_mismatches(live.model_dump(), rs.rebuild("a", rows[:2]).model_dump())
    assert "brier_score" in rc.card_mismatches(live.model_dump(), rs.rebuild("a", [dict(rows[0], confidence=0.9)] + rows[1:]).model_dump())


def test_both_scripts_are_dry_runs_by_default_and_save_before_they_write() -> None:
    regrade = (ROOT / "scripts" / "regrade_repaired_calls.py").read_text(encoding="utf-8")
    cards = (ROOT / "scripts" / "rebuild_scorecards.py").read_text(encoding="utf-8")
    for src in (regrade, cards):
        assert 'add_argument("--apply", action="store_true")' in src and "if not apply" in src
    # 27 Nov 2026 (code review): backups open with "x", so a rerun can never replace the originals.
    assert regrade.index('with open(backup, "x"') < regrade.index("await db.execute(")
    assert 'open(backup, "x"' in cards and 'open(backup, "w"' not in regrade + cards
    assert cards.index("json.dump(saved, fh)") < cards.index("await raw.set(")
    assert "outcome_correct" not in regrade.split('_UPDATE = """')[1].split('"""')[0]                   # re-grading never rewrites an outcome


def test_a_grade_written_under_the_older_window_is_not_mistaken_for_a_repaired_bar() -> None:
    # Found on the first dry run (27 Nov): 30-day calls graded on the calendar window differed by 11 points of SPY from the session-aligned window.
    stored = {"stock_return": -0.14, "spy_return": -0.056, "sector_return": None, "beta_126d": None}
    cands = {"aligned": {"stock_return": -0.38, "spy_return": -0.114}, "call_window": {"stock_return": -0.14, "spy_return": -0.056}}
    assert rc.matching_rule(stored, cands, ("aligned", "call_window"))[::2] == ("call_window", "agrees")
    repaired = dict(cands, call_window={"stock_return": -0.20, "spy_return": -0.056})
    assert rc.matching_rule(stored, repaired, ("aligned", "call_window"))[::2] == ("call_window", "spy_matches")       # same window, the stock's bars changed
    assert rc.matching_rule(stored, {"aligned": cands["aligned"]}, ("aligned", "call_window"))[2] == "current_rule"
    assert rc.matching_rule(stored, {}, ("aligned",))[0] is None
