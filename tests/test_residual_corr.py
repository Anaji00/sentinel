"""Market-neutral daily correlation with FDR control (shared/utils/residual_corr.py)."""

import pathlib
import sys

import numpy as np

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from shared.utils import residual_corr as rc  # noqa: E402


def _closes(returns):
    return list(100.0 * np.cumprod(1.0 + np.asarray(returns)))


def test_benjamini_hochberg_rejects_the_small_p_values_and_keeps_input_order() -> None:
    p = [0.9, 0.001, 0.04, 0.0004, 0.5]
    assert rc.benjamini_hochberg(p, 0.05) == [False, True, False, True, False] or rc.benjamini_hochberg(p, 0.05) == [False, True, True, True, False]
    assert rc.benjamini_hochberg([0.5, 0.6], 0.05) == [False, False] and rc.benjamini_hochberg([], 0.05) == []


def test_a_shared_market_factor_is_significant_raw_but_not_after_removing_it() -> None:
    rng = np.random.default_rng(1)
    n = 300
    mkt = rng.normal(0, 0.01, n)
    names = {f"S{i}": _closes(1.0 * mkt + rng.normal(0, 0.01, n)) for i in range(8)}          # every stock = market + own noise
    out = rc.market_neutral_pairs(names, _closes(mkt))
    assert out["tested"] == 28 and out["raw_significant"] >= 20            # all pairs look related through the market
    assert out["neutral_significant"] <= 2                                 # and almost none once it is removed


def test_a_real_pair_link_survives_market_neutralisation() -> None:
    rng = np.random.default_rng(2)
    n = 300
    mkt = rng.normal(0, 0.01, n)
    shared = rng.normal(0, 0.012, n)                                       # a common non-market driver (an industry move)
    names = {"A": _closes(mkt + shared + rng.normal(0, 0.004, n)), "B": _closes(mkt + shared + rng.normal(0, 0.004, n))}
    for i in range(6):
        names[f"N{i}"] = _closes(mkt + rng.normal(0, 0.012, n))
    out = rc.market_neutral_pairs(names, _closes(mkt))
    assert out["pairs"] and out["pairs"][0][:2] == ("A", "B") and out["pairs"][0][2] > 0.5


def test_short_or_flat_series_are_skipped_not_scored() -> None:
    assert rc.corr_p(np.zeros(200), np.arange(200.0)) == (0.0, 1.0)
    assert rc.corr_p(np.arange(50.0), np.arange(50.0)) == (0.0, 1.0)
    out = rc.market_neutral_pairs({"A": [1, 2, 3], "B": [1, 2, 3]}, [1, 2, 3])
    assert out["tested"] == 0


def test_stable_pairs_keep_a_persistent_link_and_drop_one_that_appeared_in_one_half_only() -> None:
    rng = np.random.default_rng(3)
    n = 300
    mkt = rng.normal(0, 0.01, n)
    shared = rng.normal(0, 0.012, n)
    a = mkt + shared + rng.normal(0, 0.004, n)
    b = mkt + shared + rng.normal(0, 0.004, n)
    c = mkt + rng.normal(0, 0.012, n)
    d = mkt + rng.normal(0, 0.012, n)
    c[:150] += 1.0 * shared[:150]                       # linked to A and B only in the first half
    d[:150] += 1.0 * shared[:150]
    names = {"A": _closes(a), "B": _closes(b), "C": _closes(c), "D": _closes(d)}
    for i in range(4):
        names[f"N{i}"] = _closes(mkt + rng.normal(0, 0.012, n))
    out = rc.stable_pairs(names, _closes(mkt))
    got = {(x, y) for x, y, *_ in out["stable"]}
    assert ("A", "B") in got                              # holds in both halves
    assert ("C", "D") not in got and "_residuals" not in out


def test_a_correlation_with_a_broad_market_index_is_a_market_link_not_a_company_link() -> None:
    for a, b in (("IONQ", "SPY"), ("QQQ", "MU"), ("ES=F", "SPY"), ("spy", "AAPL")):
        assert rc.is_market_beta_pair(a, b)
    for a, b in (("CVX", "XOM"), ("CL=F", "XLE"), ("TLT", "AAPL"), ("GC=F", "NEM")):
        assert not rc.is_market_beta_pair(a, b)                    # cross-asset anchors and peer pairs stay


def test_the_discovery_engine_skips_market_beta_pearson_links_and_counts_them() -> None:
    src = (ROOT / "services/correlation/statistical_discovery.py").read_text(encoding="utf-8")
    assert "beta_link = is_market_beta_pair(ticker_a, ticker_b)" in src and "and not beta_link" in src
    assert "correlation.statistical_discovery.market_beta_link" in src


def test_a_held_index_pair_is_not_published_when_its_retest_survives(monkeypatch):
    """Seven index-beta pairs (QQQ-VXX, SPY-TSLA...) were published on 12 Nov by the hourly retest, which released held proposals
    without the beta check the discovery path had."""
    import asyncio
    from types import SimpleNamespace

    from services.correlation import statistical_discovery as sd

    sent = []

    class Producer:
        async def send(self, topic, proposal, key=None):
            sent.append(proposal["pair"])

    class Survival:
        def __init__(self, regs):
            self.regs = regs

        async def due_for_retest(self, limit=50):
            return self.regs

        async def evaluate(self, edge_id, coefficient, p_value):
            return SimpleNamespace(survived=True)

        async def release(self, edge_id):
            return {"proposal": {"pair": edge_id}, "key": edge_id}

    def run(pairs, method="pearson"):
        sent.clear()
        eng = sd.StatisticalDiscoveryEngine.__new__(sd.StatisticalDiscoveryEngine)
        eng.survival = Survival([SimpleNamespace(edge_id=f"{a}-{b}", source=a, target=b, method=method) for a, b in pairs])
        eng.producer = Producer()

        async def aligned(a, b):
            return [float(i) for i in range(40)], [float(i) for i in range(40)]

        eng.fetch_aligned_pair = aligned
        real = sd.retest_statistic
        sd.retest_statistic = lambda m, a, b: (0.9, 0.001)
        try:
            asyncio.run(eng.retest_due_edges())
        finally:
            sd.retest_statistic = real
        return list(sent)

    assert run([("SPY", "IONQ"), ("TSLA", "NVDA"), ("QQQ", "VXX")]) == ["TSLA-NVDA"]
    # A lead-lag edge is a different claim, and was kept until 24 Dec 2026: the re-test passed 19% to 61% of pairs with no lead.
    assert run([("SPY", "IONQ")], method="granger") == []
    monkeypatch.setenv("CORRELATION_PUBLISH_GRANGER", "1")
    assert run([("SPY", "IONQ")], method="granger") == ["SPY-IONQ"]
