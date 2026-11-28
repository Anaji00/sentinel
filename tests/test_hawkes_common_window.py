"""The refit measures time from the start of one window that every domain shares.

`maybe_refit` called `fit` without `T`, so Unix timestamps were integrated from 1970: the `mu_j * T` term drove every
baseline to zero (live on 27 Nov: baselines near 0, decay 16,938 per second). Each domain was also cut to its own latest
250 events, so a fast stream covered under a minute and a quiet one covered days.
"""
import asyncio
import pathlib
import random
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from services.correlation.hawkes_correlator import CrossDomainHawkesCorrelator, HawkesMLE  # noqa: E402

EPOCH = 1_700_000_000.0


def _poisson(rng, rate, start, seconds):
    t, out = start, []
    while True:
        t += rng.expovariate(rate)
        if t > start + seconds:
            return out
        out.append(t)


def _refit(streams):
    correlator = CrossDomainHawkesCorrelator()

    async def _load():
        return {d: list(s) for d, s in streams.items()}

    correlator._load_historical_events = _load
    result = asyncio.run(correlator.maybe_refit(force=True))
    return correlator, result


def _capture_fit_input(streams):
    correlator = CrossDomainHawkesCorrelator()
    seen = {}

    async def _load():
        return {d: list(s) for d, s in streams.items()}

    def _fit(event_streams, T=None):
        seen["streams"], seen["T"] = event_streams, T
        return {"mu": {}, "alpha": {}, "beta": 1.0, "branching_ratios": {}, "spectral_radius": 0.0}

    correlator._load_historical_events = _load
    correlator._mle.fit = _fit
    asyncio.run(correlator.maybe_refit(force=True))
    return seen


def test_epoch_scale_poisson_streams_recover_their_baselines():
    rng = random.Random(7)
    streams = {d: _poisson(rng, 0.07, EPOCH, 3600.0) for d in ("crypto", "news", "cyber")}
    _, result = _refit(streams)
    for domain in streams:
        assert 0.04 < result["mu"][domain] < 0.10, (domain, result["mu"][domain])
    assert result["beta"] < 100


def test_all_streams_share_one_window_starting_at_zero():
    fast = [EPOCH + i * 0.2 for i in range(5000)]                  # 1,000s of a 5/s stream
    slow = [EPOCH + i * 10.0 for i in range(100)]                  # the same 1,000s at 0.1/s
    seen = _capture_fit_input({"crypto": fast, "news": slow})
    cap = CrossDomainHawkesCorrelator.MAX_EVENTS_PER_DOMAIN_FOR_FIT
    start = fast[-cap - 1]
    assert abs(seen["T"] - (fast[-1] - start)) < 1e-6
    assert len(seen["streams"]["crypto"]) == cap
    assert len(seen["streams"]["news"]) == sum(t > start for t in slow)
    assert all(0.0 <= t <= seen["T"] for s in seen["streams"].values() for t in s)
    # Spacing across domains survives the rebase.
    assert abs((seen["streams"]["news"][-1] + start) - slow[-1]) < 1e-6


def test_under_the_cap_the_window_runs_from_the_first_event_to_the_last():
    a = [EPOCH + 100.0 + i * 7.0 for i in range(60)]
    b = [EPOCH + i * 11.0 for i in range(60)]
    seen = _capture_fit_input({"crypto": a, "news": b})
    assert abs(seen["T"] - (b[-1] - b[0])) < 1e-6
    assert len(seen["streams"]["crypto"]) == 60 and len(seen["streams"]["news"]) == 60
    assert seen["streams"]["news"][0] == 0.0


def test_events_stamped_in_the_future_do_not_stretch_the_window():
    a = [EPOCH + i * 7.0 for i in range(60)]
    seen = _capture_fit_input({"crypto": a, "news": [4_000_000_000.0]})
    assert abs(seen["T"] - (a[-1] - a[0])) < 1e-6
    assert seen["streams"]["news"] == []


def test_a_batch_stamp_larger_than_the_cap_cannot_unbound_the_fit_or_leave_an_empty_window():
    batch = [EPOCH] * 1000
    assert _capture_fit_input({"news": batch}) == {}


def test_a_domain_with_no_events_in_the_window_gets_no_excitation():
    rng = random.Random(3)
    result = HawkesMLE(domains=["crypto", "news", "cyber"]).fit(
        {"crypto": _poisson(rng, 0.5, 0.0, 400.0), "news": _poisson(rng, 0.2, 0.0, 400.0)}, T=400.0)
    assert result["mu"]["cyber"] == 0.0
    assert not [k for k in result["branching_ratios"] if "cyber" in k]


def test_an_unestimated_baseline_does_not_overwrite_the_trackers_seed():
    correlator = CrossDomainHawkesCorrelator()
    seed = correlator._tracker._baselines["cyber"]
    correlator._apply_params_to_tracker({"mu": {"cyber": 0.0, "news": 0.5}})
    assert correlator._tracker._baselines["cyber"] == seed
    assert correlator._tracker._baselines["news"] == 0.5
