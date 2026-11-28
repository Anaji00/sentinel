"""Peer-set replay core (shared/utils/peer_replay.py): the gap detector, signed references, peer-set builders."""
import numpy as np

from shared.utils import peer_replay as pr


def _series(n=200, seed=1):
    rng = np.random.default_rng(seed)
    ref = rng.normal(0, 0.01, n)
    stock = 1.0 * ref + rng.normal(0, 0.004, n)
    return stock, ref


def test_detector_finds_a_planted_gap_and_not_noise():
    stock, ref = _series()
    stock[150] -= 0.08                                   # a stock 8% below its peers on one session
    gap, z = pr.gap_z(stock, ref)
    assert 150 in pr.events(gap, z)
    assert z[150] < 0                                    # below peers -> negative
    quiet, qref = _series(seed=2)
    g2, z2 = pr.gap_z(quiet, qref)
    assert pr.events(g2, z2) == []                       # no planted gap, no 2% moves against peers


def test_window_ends_before_the_session():
    stock, ref = _series()
    base_gap, base_z = pr.gap_z(stock, ref)
    changed = stock.copy()
    changed[100] += 0.05                                 # a later change must not alter earlier sessions
    g, z = pr.gap_z(changed, ref)
    assert np.allclose(g[:100], base_gap[:100], equal_nan=True) and np.allclose(z[:100], base_z[:100], equal_nan=True)


def test_nan_until_a_window_exists():
    stock, ref = _series(n=100)
    gap, z = pr.gap_z(stock, ref)
    assert np.isnan(z[: pr.WINDOW]).all()


def test_peer_reference_uses_signs():
    rets = {"A": np.array([0.01, 0.02]), "B": np.array([0.03, -0.02])}
    ref = pr.peer_reference(rets, [("A", 1), ("B", -1)])
    assert np.allclose(ref, [(0.01 - 0.03) / 2, (0.02 + 0.02) / 2])
    assert np.isnan(pr.peer_reference({"A": np.array([np.nan])}, [("A", 1)])).all()


def test_peers_from_stable_orders_by_strength_and_caps():
    stable = [("X", "Y", 0.9, 0.9, 0.9), ("X", "Z", -0.5, -0.5, -0.5), ("X", "W", 0.7, 0.7, 0.7)]
    peers = pr.peers_from_stable(stable, k=2)
    assert peers["X"] == [("Y", 1), ("W", 1)]
    assert pr.peers_from_stable(stable)["Z"] == [("X", -1)]
    assert pr.peers_from_top([("A", "B", 0.5, 100)]) == {"A": [("B", 1)]}
