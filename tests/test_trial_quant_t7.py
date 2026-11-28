import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import trial_quant_t7_five as t7  # noqa: E402


def fit(sharpe, sharpe_s0=0.30, dd=-0.22, worst=-0.09):
    return {"sharpe": sharpe, "sharpe_s0": sharpe_s0, "max_dd": dd, "max_dd_s0": -0.30, "worst": worst, "worst_s0": -0.15}


def test_bar_is_judged_on_the_five_fit_mean_and_needs_all_three_parts():
    good = t7.summarise({f"f{i}": fit(0.28) for i in range(5)})
    assert good["met"] is True and good["fits_passing_alone"] == 5
    mixed = t7.summarise({"a": fit(0.22), "b": fit(0.29), "c": fit(0.29), "d": fit(0.29), "e": fit(0.29)})
    assert abs(mixed["sharpe_diff"] - (-0.024)) < 1e-9 and mixed["met"] is True and mixed["fits_passing_alone"] == 4
    costly = t7.summarise({f"f{i}": fit(0.24) for i in range(5)})
    assert costly["sharpe_ok"] is False and costly["met"] is False
    small = t7.summarise({f"f{i}": fit(0.30, dd=-0.27) for i in range(5)})
    assert small["dd_ok"] is False and small["met"] is False
    assert t7.summarise({f"f{i}": fit(0.30, worst=-0.14) for i in range(5)})["worst_ok"] is False
