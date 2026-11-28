"""The deflated Sharpe is recorded beside the nightly model choice and changes nothing about it (owner, 27 Nov 2026: record only, not a gate)."""
import pathlib

from shared.utils import champion_gate as cg

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_the_held_over_model_is_the_candidate_when_the_margin_kept_the_incumbent():
    r = cg.promotion_record("lgbm_rank", "lgbm_rank", 0.20, "gbm", 0.97, 6)
    assert r["candidate"] == "gbm" and r["dsr_would_allow"] is True and r["switched"] is False
    assert r["chosen_dsr"] == 0.20 and r["held_over_dsr"] == 0.97 and r["nightly_trials"] == 6 and r["record_only"] is True


def test_a_switch_is_marked_and_judged_on_the_new_choice():
    r = cg.promotion_record("gbm", "lgbm_rank", 0.057, None, None, 6)
    assert r["switched"] is True and r["candidate"] == "lgbm_rank" and r["dsr_would_allow"] is False
    assert "0.057" in r["dsr_reason"]


def test_an_unknown_ratio_is_recorded_as_a_no_not_a_pass():
    r = cg.promotion_record(None, "gbm", None, None, None, 0)
    assert r["dsr_would_allow"] is False and r["dsr_reason"] == "deflated Sharpe ratio unknown" and r["switched"] is False


def test_nothing_chooses_a_model_from_the_record():
    readers = [p for d in ("shared", "services") for p in (ROOT / d).rglob("*.py")
               if "promotion_record" in p.read_text(encoding="utf-8", errors="ignore")]
    assert sorted(p.name for p in readers) == ["champion_gate.py", "factor_model.py"]
    src = (ROOT / "shared/utils/factor_model.py").read_text(encoding="utf-8")
    assert src.count('"promotion_record": promotion_record(') == 1 and '["promotion_record"]' not in src
    assert "promotion_record" not in (ROOT / "shared/utils/model_choice.py").read_text(encoding="utf-8")
