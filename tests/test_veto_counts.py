"""B2 (27 Nov): the veto report counts each name once per type and per side, and the script reads only."""
from shared.utils import auto_trade as at
from shared.utils import veto_counts as vc


def test_each_name_counts_once_per_side_and_type() -> None:
    out = vc.count_by_side({"aaa": "8-K item 3.01", "BBB": "adverse peer divergence 3.0 sigma", "ZZZ": "adverse peer divergence 4.0 sigma", "OUT": "8-K item 4.02"},
                           ["AAA", "BBB"], ["ZZZ"])
    assert out == {"long": {"8-K": 1, "divergence": 1}, "short": {"8-K": 0, "divergence": 1}, "neither": {"8-K": 1, "divergence": 0}}


def test_the_replay_uses_the_traders_rule_and_counts_a_name_hit_twice_under_both_types() -> None:
    item = sorted(at.VETO_8K_ITEMS)[0]
    eight = [{"ticker": "AAA", "items": [item]}, {"ticker": "AAA", "items": [item]}, {"ticker": "ZZZ", "items": ["9.99"]}]
    divs = [{"ticker": "AAA", "ret": -0.1, "z": 5.0}, {"ticker": "ZZZ", "ret": 0.1, "z": 5.0}, {"ticker": "ZZZ", "ret": 0.2, "z": 6.0}]
    out = vc.replay_counts(["AAA"], ["ZZZ"], eight, divs)
    assert out["long"] == {"8-K": 1, "divergence": 1} and out["short"] == {"8-K": 0, "divergence": 1}
    assert at.veto_names(["AAA"], ["ZZZ"], eight, divs) == {**at.veto_names(["AAA"], ["ZZZ"], eight, []), **{k: v for k, v in at.veto_names(["AAA"], ["ZZZ"], [], divs).items() if k != "AAA"}}


def test_the_script_writes_nothing_and_never_imports_the_trader() -> None:
    src = open("scripts/report_veto_counts.py", encoding="utf-8").read()
    low = src.lower()
    assert "auto_trader" not in src and not any(w in low for w in ("insert ", "update ", "delete ", ".set(", "submit_order"))
