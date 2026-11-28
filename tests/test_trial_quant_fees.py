import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import trial_quant_common as qc  # noqa: E402
import trial_quant_t1_pername as t1  # noqa: E402

from shared.utils import book_strategies as bs  # noqa: E402


def panel():
    rng = np.random.default_rng(11)
    T, N = 900, 120
    spy = rng.normal(0.0003, 0.008, T)
    latent = rng.normal(0, 1, (T, N))
    ret = 0.6 * spy[:, None] + rng.normal(0, 0.012, (T, N))
    fwd = np.zeros((T, N))
    for t in range(T - 21):
        fwd[t] = ret[t + 1: t + 22].sum(axis=0)
    score = 0.35 * (fwd - fwd.mean(axis=1, keepdims=True)) / fwd.std(axis=1, keepdims=True) + latent
    close = (50 * np.cumprod(1 + ret, axis=0)).astype(np.float32)
    inp = qc.Inputs([str(np.datetime64("2018-01-01") + i) for i in range(T)], [f"T{i}" for i in range(N)], close, ret, spy, np.full((T, N), 5e7),
                    rng.integers(10, 16, N), None, np.ones(N, dtype=bool), np.full(N, 5e9), np.zeros((T, N), dtype=bool), np.ones((T, N), dtype=bool))
    scores = {r: (np.arange(N), score[r].astype(np.float32)) for r in range(400, T - 22)}
    return inp, qc.Market(inp).provider(scores)


def test_a_uniform_per_name_fee_equals_the_flat_fee_and_dear_names_cost_more():
    inp, prov = panel()
    N = len(inp.tickers)
    flat = qc.run_cell("S0", bs.S0, prov, inp, 400, offsets=[0, 7], fee_bps=qc.FEE_BPS["2.0%"])
    same = qc.run_cell("S0", bs.S0, prov, inp, 400, offsets=[0, 7], name_fee_bps=np.full(N, qc.FEE_BPS["2.0%"]))
    for o in flat.offsets:
        assert np.allclose(flat.results[o].block_returns, same.results[o].block_returns)
    dear = qc.run_cell("S0", bs.S0, prov, inp, 400, offsets=[0, 7], name_fee_bps=np.full(N, 44.0))
    assert np.mean(dear.results[0].block_returns) < np.mean(flat.results[0].block_returns)


def test_fee_vector_converts_percent_a_year_to_bps_a_block_and_counts_the_fallback():
    fees = {"AAA": 3.0, "BBB": None, "CCC": 12.0}
    vec, fell = t1.fee_vector(["AAA", "BBB", "CCC", "DDD"], fees)
    assert np.allclose(vec, [3.0 * 100 / 12, 2.0 * 100 / 12, 12.0 * 100 / 12, 2.0 * 100 / 12])      # the 2.0% fallback for a missing quote, never zero
    assert fell == 2


def test_coverage_check_refuses_below_ninety_five_percent_of_the_shorts():
    ok = t1.coverage({"A", "B", "C", "D"}, {"A", "B", "C", "D", "E"}, min_share=0.95)
    assert ok["ready"] is True and ok["share"] == 1.0
    bad = t1.coverage({"A", "B", "C", "D"}, {"A", "B", "C"}, min_share=0.95)
    assert bad["ready"] is False and bad["missing"] == ["D"]


def test_verdict_uses_the_registered_bar_and_the_noise_band():
    per_fit = {"base": {str(o): 0.35 for o in range(8)}, "seed8": {str(o): 0.33 for o in range(8)}}
    v = t1.verdict(per_fit)
    assert v["mean"] > 0.30 and v["all_calendars_positive"] is True and v["met"] is True and v["within_noise_of_bar"] is True
    low = t1.verdict({"base": {str(o): (0.45 if o else -0.05) for o in range(8)}})
    assert low["all_calendars_positive"] is False and low["met"] is False
    far = t1.verdict({"base": {str(o): 0.60 for o in range(8)}})
    assert far["met"] is True and far["within_noise_of_bar"] is False
