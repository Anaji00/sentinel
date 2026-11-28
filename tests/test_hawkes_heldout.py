"""The held-out check scores a fit on events it did not see, against independent Poisson. It records and never gates."""
from __future__ import annotations

import json
import random

import pytest

from services.correlation.hawkes_correlator import HawkesMLE, heldout_check, loglik_after

DOMAINS = ["tradfi", "news"]


def _poisson(rng, rate, span, start=0.0):
    t, out = start, []
    while True:
        t += rng.expovariate(rate)
        if t > span:
            return out
        out.append(t)


def test_with_no_excitation_the_likelihood_is_poissons():
    streams = [[1.0, 4.0, 9.0], [2.0]]
    got = loglik_after([0.5, 0.25], [[0.0, 0.0], [0.0, 0.0]], 1.0, streams, 3.0, 10.0, [0, 1])
    import math
    assert got == pytest.approx(2 * math.log(0.5) - 0.5 * 7 - 0.25 * 7)


def test_an_excitation_integral_matches_a_numerical_one():
    import math
    streams = [[1.0, 2.0], [6.0]]
    mu, alpha, beta = [0.1, 0.1], [[0.0, 0.4], [0.0, 0.0]], 0.7
    got = loglik_after(mu, alpha, beta, streams, 3.0, 10.0, [1])
    lam = lambda u: 0.1 + sum(0.4 * math.exp(-beta * (u - s)) for s in streams[0] if s < u)
    step = 1e-4
    integral = sum(lam(3.0 + (k + 0.5) * step) for k in range(int(7.0 / step))) * step
    assert got == pytest.approx(math.log(lam(6.0)) - integral, abs=1e-4)


def test_real_excitation_beats_poisson_on_unseen_events():
    rng = random.Random(3)
    leader = _poisson(rng, 0.05, 6000.0)
    follower = sorted(t + rng.expovariate(1.0) for t in leader for _ in range(2) if t < 5990)
    got = heldout_check({"tradfi": leader, "news": follower}, 6000.0, DOMAINS)
    assert got["beats_poisson"] is True and got["hawkes_ll_per_event"] > got["poisson_ll_per_event"] + 0.2
    json.dumps(got)                          # it is stored with the fitted parameters: a numpy bool here failed the whole refit


def test_independent_streams_do_not_show_a_material_gain():
    rng = random.Random(4)
    got = heldout_check({"tradfi": _poisson(rng, 0.05, 6000.0), "news": _poisson(rng, 0.05, 6000.0)}, 6000.0, DOMAINS)
    assert got["hawkes_ll_per_event"] - got["poisson_ll_per_event"] < 0.05


def test_too_few_unseen_events_gives_no_verdict():
    assert heldout_check({"tradfi": [1.0, 2.0, 3.0], "news": []}, 10.0, DOMAINS) is None
    assert HawkesMLE(domains=DOMAINS).domains == DOMAINS
