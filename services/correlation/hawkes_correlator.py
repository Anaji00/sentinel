"""
services/correlation/hawkes_correlator.py

MULTIVARIATE HAWKES PROCESS — Cross-Domain Excitation Engine
=============================================================
Extends the HawkesIntensityTracker (shared/utils/streaming_detectors.py) with:

1. MLE-based parameter estimation from historical event timestamps
2. Branching ratio matrix computation (R_ij = α_ij / β)
3. Human-readable excitation forecast generation
4. Periodic batch refitting against TimescaleDB/Redis history

The HawkesIntensityTracker in streaming_detectors.py handles real-time
intensity tracking with fixed priors. This module adds the statistical
backbone: fitting those priors from data, computing formal branching ratios,
and generating the "news before the news" excitation forecasts.

Theory:
    λ_j(t) = μ_j + Σ_i Σ_{t_k < t} α_ij * exp(-β * (t - t_k))

    Branching ratio R_ij = α_ij / β
    When R_ij > 0 for pair (i, j), anomalies in domain i measurably
    raise near-term event intensity in domain j.

    Spectral radius ρ(R) < 1 guarantees stationarity (process won't
    explode). We enforce this during fitting.
"""

import asyncio
from shared.models.events import event_domain as canonical_domain
import bisect
from collections import OrderedDict
import json
import logging
from shared.utils.agent_conclusions import (
    HAWKES_BRANCHING_RATIOS_KEY,
)
import math
import time

import numpy as np
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from shared.utils.quiet_failures import swallowed

logger = logging.getLogger("correlation.hawkes")

# Exponential-kernel truncation, in units of 1/beta. exp(-25) = 1.4e-11, so
# events further back than this contribute nothing measurable to the intensity.
KERNEL_CUTOFF_LOG = 25.0

# All Sentinel domains
SENTINEL_DOMAINS = [
    "maritime", "aviation", "tradfi", "crypto",
    "macro", "cyber", "news", "prediction",
]

_CRYPTO_SOURCE_TOKENS = ("binance", "coinbase", "kraken", "bybit", "okx", "crypto")


def _db_row_domain(row: Dict[str, Any]) -> str:
    """Resolve canonical domain for a DB row, disambiguating `market_anomaly`."""
    event_type = str(row.get("event_type", "") or "").strip().lower()
    if event_type == "market_anomaly":
        entity_type = str(row.get("primary_entity_type", "") or "").strip().lower()
        tags = {str(t).strip().lower() for t in (row.get("tags") or [])}
        source = str(row.get("source", "") or "").strip().lower()
        if (
            entity_type in {"crypto", "crypto_asset"}
            or "crypto" in tags
            or any(tok in source for tok in _CRYPTO_SOURCE_TOKENS)
        ):
            return "crypto"
    return canonical_domain(event_type)



# Members fetched per round trip when loading history for the Hawkes fit.
HAWKES_SCAN_BATCH = 2000


def common_window(
    event_streams: Dict[str, List[float]], cap: int, now: float
) -> Tuple[Dict[str, List[float]], float]:
    """Cuts sorted timestamp streams to one shared window, rebased to zero; returns (streams, window length).

    The window ends at the latest event not after `now`. It starts at the first event, unless a domain holds more
    than `cap` events: then it starts just after the latest point that leaves every domain at most `cap`, so the
    busiest domain sets the length for all of them. The start is exclusive in that case, which keeps the bound
    when many events carry one batch stamp.
    """
    past = {d: ts[:bisect.bisect_right(ts, now)] for d, ts in event_streams.items()}
    present = [ts for ts in past.values() if ts]
    if not present:
        return past, 0.0
    end = max(ts[-1] for ts in present)
    overflow = [ts[-cap - 1] for ts in present if len(ts) > cap]
    if overflow:
        start, first_kept = max(overflow), bisect.bisect_right
    else:
        start, first_kept = min(ts[0] for ts in present), bisect.bisect_left
    rebased = {d: [t - start for t in ts[first_kept(ts, start):]] for d, ts in past.items()}
    return rebased, end - start


SEEN_STAMPS = 5000             # how many recent event times per domain the live tracker remembers


def collapse_bursts(timestamps: List[float]) -> List[float]:
    """One arrival per domain per exact event time. Events carrying the very same stamp are one collector flush or batch, not a
    self-exciting burst: fed in singly they teach the model that events cause events. A genuine fast stream has its own times, even several
    within a second, and every one is kept (tests/test_diurnal_and_contagion.py)."""
    return sorted(set(timestamps))


HELDOUT_SHARE = 0.2            # the last fifth of the window is kept back from a second fit and used to score it
MIN_HELDOUT_EVENTS = 20


def loglik_after(mu: List[float], alpha: List[List[float]], beta: float, streams: List[List[float]], cut: float, end: float,
                 use: List[int]) -> float:
    """Hawkes log-likelihood of the events in (cut, end] for the domains in `use`, conditioning on every earlier event.
    alpha[i][j] is the excitation of domain j by an event in domain i."""
    total = 0.0
    for j in use:
        total -= mu[j] * (end - cut)
        for t_k in streams[j][bisect.bisect_right(streams[j], cut):]:
            lam = mu[j]
            for i, source in enumerate(streams):
                if alpha[i][j] > 0:
                    hi = bisect.bisect_left(source, t_k)
                    lo = bisect.bisect_left(source, t_k - KERNEL_CUTOFF_LOG / beta)
                    lam += alpha[i][j] * sum(math.exp(-beta * (t_k - s)) for s in source[lo:hi])
            total += math.log(max(lam, 1e-12))
        for i, source in enumerate(streams):
            if alpha[i][j] > 0:
                total -= alpha[i][j] / beta * sum(math.exp(-beta * max(0.0, cut - s)) - math.exp(-beta * (end - s))
                                                  for s in source[:bisect.bisect_left(source, end)])
    return total


def heldout_check(windowed: Dict[str, List[float]], window_sec: float, domains: List[str]) -> Optional[Dict[str, Any]]:
    """Does excitation predict events the fit has not seen? Fits the first part of the window on its own, then scores the rest
    against independent Poisson processes at the training rates. RECORD ONLY: nothing gates or publishes on it (the owner
    chose on 27 Nov 2026 to keep publishing forecasts). Domains with no training event are left out of both sides. None
    when too few held-out events remain."""
    cut = window_sec * (1.0 - HELDOUT_SHARE)
    train = {d: ts[:bisect.bisect_right(ts, cut)] for d, ts in windowed.items()}
    model = HawkesMLE(domains=list(domains))
    streams = [sorted(windowed.get(d, [])) for d in model.domains]
    use = [j for j, d in enumerate(model.domains) if train.get(d)]
    held = sum(len(streams[j]) - bisect.bisect_right(streams[j], cut) for j in use)
    if cut <= 0 or held < MIN_HELDOUT_EVENTS:
        return None
    model.fit(train, cut)
    hawkes = loglik_after(model.mu, model.alpha, model.beta, streams, cut, window_sec, use)
    poisson = 0.0
    for j in use:
        rate = len(train[model.domains[j]]) / cut
        n = len(streams[j]) - bisect.bisect_right(streams[j], cut)
        poisson += n * math.log(rate) - rate * (window_sec - cut)
    hawkes, poisson = float(hawkes), float(poisson)          # the fit's arrays give numpy scalars, which json cannot write
    return {"events": held, "hawkes_ll_per_event": round(hawkes / held, 4), "poisson_ll_per_event": round(poisson / held, 4),
            "beats_poisson": bool(hawkes > poisson)}


class HawkesMLE:
    """
    Maximum Likelihood Estimator for a multivariate exponential Hawkes process.

    Given historical event timestamps grouped by domain, estimates:
        μ_j     — baseline intensity per domain
        α_ij    — cross-excitation magnitude from domain i → j
        β       — shared exponential decay rate

    Uses projected gradient descent on the log-likelihood with a
    spectral-radius constraint (ρ(branching_matrix) < 1) for stationarity.
    """

    def __init__(
        self,
        domains: Optional[List[str]] = None,
        learning_rate: float = 1e-3,
        max_iter: int = 200,
        convergence_tol: float = 1e-6,
        spectral_radius_cap: float = 0.95,
    ):
        self.domains = domains or SENTINEL_DOMAINS
        self.D = len(self.domains)
        self.domain_idx = {d: i for i, d in enumerate(self.domains)}
        self.lr = learning_rate
        self.max_iter = max_iter
        self.tol = convergence_tol
        self.spectral_radius_cap = spectral_radius_cap

        # Parameters: μ (D,), α (D x D), β (scalar)
        self.mu: List[float] = [0.01] * self.D
        self.alpha: List[List[float]] = [[0.01] * self.D for _ in range(self.D)]
        self.beta: float = 0.1

    def fit(self, event_streams: Dict[str, List[float]], T: Optional[float] = None) -> Dict[str, Any]:
        """
        Fit Hawkes parameters via MLE with gradient ascent.

        Args:
            event_streams: {domain_name: [sorted times, in seconds from the start of the observation window]}
            T: window length. The compensator integrates from 0 to T, so raw Unix times must be rebased first
               (see common_window). Default: the latest time across all streams.

        Returns:
            {
                "mu": {domain: baseline_intensity},
                "alpha": {(src, tgt): excitation_coeff},
                "beta": decay_rate,
                "branching_ratios": {(src, tgt): ratio},
                "spectral_radius": float,
                "log_likelihood": float,
                "iterations": int,
            }
        """
        # Validate and index the streams
        streams: List[List[float]] = [[] for _ in range(self.D)]
        for domain, timestamps in event_streams.items():
            if domain in self.domain_idx:
                streams[self.domain_idx[domain]] = sorted(timestamps)

        if T is None:
            all_ts = [t for s in streams for t in s]
            T = max(all_ts) if all_ts else time.time()

        total_events = sum(len(s) for s in streams)
        if total_events < 10:
            logger.warning(f"Hawkes MLE: only {total_events} events — too few for reliable estimation")
            return self._current_params_dict()

        # Initialize parameters from empirical rates
        for j in range(self.D):
            n_j = len(streams[j])
            self.mu[j] = max(1e-6, n_j / max(1.0, T - (min(streams[j]) if streams[j] else T)))

        # Solved with a bounded quasi-Newton method, not hand-rolled ascent.
        #
        # The likelihood and its gradients are correct, and projected gradient
        # ascent with a fixed learning rate still could not optimise them: the
        # compensator term runs three orders of magnitude larger than the
        # log-intensity term at the initial parameters, so a single step drives
        # every alpha negative and the max(0.0, .) clamp pins it there. The
        # previous code hid that by omitting the compensator derivative
        # entirely, which turned the ascent into a one-way ratchet -- alpha rose
        # every iteration and the stationarity projection clipped it back, so
        # the "estimate" was always the cap.
        #
        # L-BFGS-B handles the scale difference natively and enforces the
        # non-negativity bounds as constraints rather than as a post-hoc clamp.
        from scipy.optimize import minimize

        D = self.D

        def _unpack(v):
            mu = list(v[:D])
            alpha = [[float(v[D + i * D + j]) for j in range(D)] for i in range(D)]
            beta = float(v[-1])
            return mu, alpha, beta

        def _nll_and_grad(v):
            mu, alpha, beta = _unpack(v)
            beta = max(1e-8, beta)
            # How far back the exponential kernel is still worth summing.
            #
            # Derived from the current beta rather than fixed, because the
            # optimiser moves beta by orders of magnitude: a horizon computed
            # from the initial value would truncate the kernel in the middle of
            # its mass once beta fell. exp(-25) is 1.4e-11, so nothing material
            # is dropped.
            cutoff_window = KERNEL_CUTOFF_LOG / beta
            ll = 0.0
            g_mu = [0.0] * D
            g_alpha = [[0.0] * D for _ in range(D)]
            g_beta = 0.0

            for j in range(D):
                stream_j = streams[j]
                if not stream_j:
                    continue

                ll -= mu[j] * T
                g_mu[j] -= T

                for t_k in stream_j:
                    lam = mu[j]
                    contribs = []
                    for i in range(D):
                        stream_i = streams[i]
                        if not stream_i:
                            continue
                        idx_end = bisect.bisect_left(stream_i, t_k)
                        idx_start = bisect.bisect_left(stream_i, t_k - cutoff_window)
                        for t_prev in stream_i[idx_start:idx_end]:
                            dt = t_k - t_prev
                            kern = math.exp(-beta * dt)
                            lam += alpha[i][j] * kern
                            contribs.append((i, dt, kern))
                    if lam <= 1e-12:
                        continue
                    ll += math.log(lam)
                    inv = 1.0 / lam
                    g_mu[j] += inv
                    for i, dt, kern in contribs:
                        g_alpha[i][j] += inv * kern
                        g_beta -= inv * alpha[i][j] * dt * kern

                # Compensator and its exact derivatives.
                for i in range(D):
                    integral_sum = 0.0
                    decay_sum = 0.0
                    for t_prev in streams[i]:
                        u = T - t_prev
                        if u <= 0:
                            continue
                        e = math.exp(-beta * u)
                        integral_sum += (1.0 - e)
                        decay_sum += u * e
                    ll -= alpha[i][j] / beta * integral_sum
                    g_alpha[i][j] -= integral_sum / beta
                    g_beta += (
                        alpha[i][j] / (beta ** 2) * integral_sum
                        - alpha[i][j] / beta * decay_sum
                    )

            grad = np.concatenate([
                np.asarray(g_mu, dtype=float),
                np.asarray(g_alpha, dtype=float).reshape(-1),
                np.asarray([g_beta], dtype=float),
            ])
            # minimise the negative log-likelihood
            return -ll, -grad

        x0 = np.concatenate([
            np.asarray(self.mu, dtype=float),
            np.asarray(self.alpha, dtype=float).reshape(-1),
            np.asarray([self.beta], dtype=float),
        ])
        bounds = [(1e-8, None)] * D + [(0.0, None)] * (D * D) + [(1e-4, None)]

        try:
            opt = minimize(
                _nll_and_grad, x0, jac=True, method="L-BFGS-B",
                bounds=bounds, options={"maxiter": self.max_iter, "ftol": self.tol},
            )
            self.mu, self.alpha, self.beta = _unpack(opt.x)
            self.beta = max(1e-4, self.beta)
            ll = -float(opt.fun)
            iteration = int(opt.nit)
            logger.info(
                "Hawkes MLE finished in %s iterations (%s), LL=%.4f",
                iteration, "converged" if opt.success else "iteration limit", ll,
            )
        except Exception as e:
            logger.warning("Hawkes MLE optimisation failed: %s", e)
            ll = 0.0
            iteration = 0

        # A domain with no events in the window has nothing to estimate: its likelihood terms are skipped (or its
        # kernel never fires), so its coefficients would otherwise stay at their starting values and read as
        # excitation. A baseline of 0 here means "not estimated".
        for d in range(D):
            if not streams[d]:
                self.mu[d] = 0.0
                for other in range(D):
                    self.alpha[d][other] = 0.0
                    self.alpha[other][d] = 0.0

        # Stationarity still enforced after the solve: the likelihood does not
        # know that a branching matrix with spectral radius above 1 describes a
        # process that explodes.
        self._project_stationarity()

        result = self._current_params_dict()
        result["log_likelihood"] = round(ll, 4)
        result["iterations"] = iteration + 1
        return result

    def _spectral_radius(self, matrix, iterations: int = 50, tol: float = 1e-9) -> float:
        """Dominant eigenvalue magnitude of a non-negative matrix, by power iteration.

        The branching matrix has non-negative entries (excitation is never
        inhibitory here), so Perron-Frobenius guarantees a real non-negative
        dominant eigenvalue and power iteration converges to it.
        """
        n = self.D
        if n == 0:
            return 0.0

        v = [1.0 / n] * n
        eigenvalue = 0.0
        for _ in range(iterations):
            w = [sum(matrix[i][j] * v[j] for j in range(n)) for i in range(n)]
            norm = math.sqrt(sum(x * x for x in w))
            if norm < 1e-15:
                return 0.0  # nilpotent / zero matrix: no excitation at all
            w = [x / norm for x in w]
            if max(abs(w[i] - v[i]) for i in range(n)) < tol:
                v = w
                eigenvalue = norm
                break
            v = w
            eigenvalue = norm
        return eigenvalue

    def _project_stationarity(self):
        """Scale α so the branching matrix has spectral radius below the cap.

        Stationarity of a multivariate Hawkes process requires ρ(R) < 1, where
        R_ij = α_ij / β is the expected number of type-i events triggered by one
        type-j event.

        This previously used the Frobenius norm as a proxy. That is *safe* --
        ρ(A) ≤ ‖A‖_F always -- but loose: for a dense DxD matrix the Frobenius
        norm can exceed the spectral radius by up to a factor of √D, so the
        projection scaled α down far more than stationarity required and the
        model systematically understated contagion. Power iteration gives the
        true ρ in a few dozen cheap passes over an 11x11 matrix.
        """
        if self.beta < 1e-10:
            return

        branching = [
            [self.alpha[i][j] / self.beta for j in range(self.D)]
            for i in range(self.D)
        ]
        rho = self._spectral_radius(branching)

        if rho > self.spectral_radius_cap:
            scale = self.spectral_radius_cap / rho
            for i in range(self.D):
                for j in range(self.D):
                    self.alpha[i][j] *= scale

    def _current_params_dict(self) -> Dict[str, Any]:
        """Package current parameters into a result dict."""
        mu_dict = {self.domains[j]: round(self.mu[j], 6) for j in range(self.D)}
        alpha_dict = {}
        branching = {}
        for i in range(self.D):
            for j in range(self.D):
                if self.alpha[i][j] > 1e-8:
                    key = f"{self.domains[i]}->{self.domains[j]}"
                    alpha_dict[key] = round(self.alpha[i][j], 6)
                    branching[key] = round(self.alpha[i][j] / max(1e-10, self.beta), 4)

        spectral = self._compute_spectral_radius()

        return {
            "mu": mu_dict,
            "alpha": alpha_dict,
            "beta": round(self.beta, 6),
            "branching_ratios": branching,
            "spectral_radius": round(spectral, 4),
        }

    def _compute_spectral_radius(self) -> float:
        """Compute spectral radius of the branching matrix via power iteration."""
        if self.beta < 1e-10:
            return 0.0
        # Build branching matrix
        R = [[self.alpha[i][j] / self.beta for j in range(self.D)] for i in range(self.D)]
        # Power iteration for dominant eigenvalue
        v = [1.0 / self.D] * self.D
        for _ in range(100):
            w = [sum(R[i][j] * v[j] for j in range(self.D)) for i in range(self.D)]
            norm = math.sqrt(sum(x * x for x in w))
            if norm < 1e-15:
                return 0.0
            v = [x / norm for x in w]
        # Rayleigh quotient
        Rv = [sum(R[i][j] * v[j] for j in range(self.D)) for i in range(self.D)]
        eigenvalue = sum(Rv[i] * v[i] for i in range(self.D))
        return abs(eigenvalue)


class CrossDomainHawkesCorrelator:
    """
    Production Hawkes correlation layer for the Sentinel correlation engine.

    Wraps:
    - Real-time intensity tracking (via HawkesIntensityTracker from streaming_detectors)
    - Periodic MLE refitting from historical event logs
    - Excitation forecast generation ("news before the news")
    - Branching ratio surface for all domain pairs

    Usage in correlation/main.py:
        hawkes = CrossDomainHawkesCorrelator(redis_client)
        await hawkes.initialize()
        ...
        # On each event:
        state = hawkes.record_event(domain, timestamp)
        forecasts = hawkes.get_excitation_forecasts(timestamp)
    """

    # Refit interval: 6 hours (in seconds)
    # Sized from measurement, not preference: at 250 per domain the fit takes
    # ~86s, which is 0.4% of a six-hour interval. Raising it is quadratic.
    MAX_EVENTS_PER_DOMAIN_FOR_FIT = 250
    REFIT_INTERVAL = 6 * 3600
    # History window for fitting: 7 days
    FIT_WINDOW_HOURS = 168
    # Minimum events required to trigger MLE refit
    MIN_EVENTS_FOR_FIT = 50

    def __init__(self, redis_client=None, db_client=None):
        self._redis = redis_client
        self._db = db_client
        self._last_refit: float = 0.0
        self._seen_stamps: Dict[str, "OrderedDict[float, None]"] = {}

        # Import the real-time tracker
        from shared.utils.streaming_detectors import HawkesIntensityTracker
        self._tracker = HawkesIntensityTracker()
        self._mle = HawkesMLE()

        # Cached branching ratios and fit result
        self._fit_result: Optional[Dict[str, Any]] = None
        self._branching_ratios: Dict[str, float] = {}

    async def initialize(self):
        """Load last fitted parameters from Redis if available."""
        if not self._redis:
            return
        try:
            cached = await self._redis.raw.get("sentinel:hawkes:fitted_params")
            if cached:
                params = json.loads(cached)
                self._fit_result = params
                self._branching_ratios = params.get("branching_ratios", {})
                self._apply_params_to_tracker(params)
                logger.info(f"Loaded cached Hawkes parameters (spectral radius: {params.get('spectral_radius', '?')})")
        except Exception as e:
            logger.warning(f"Failed to load cached Hawkes params: {e}")

    def record_event(self, domain: str, timestamp: float) -> Dict[str, Any]:
        """
        Record an event arrival and return intensity state.
        Delegates to the streaming HawkesIntensityTracker.

        A second event of one domain with the very same stamp adds no excitation (collapse_bursts): nothing is recorded and the domain's
        current excitation is returned.
        """
        if not math.isfinite(timestamp):
            return self._tracker.record_event(domain, timestamp)          # the tracker counts and refuses it
        seen = self._seen_stamps.setdefault(domain, OrderedDict())
        if timestamp in seen:
            return {"excitation_ratio": self._tracker.get_excitation_ratio(domain, timestamp), "cross_intensities": {},
                    "burst_collapsed": True}
        seen[timestamp] = None
        while len(seen) > SEEN_STAMPS:
            seen.popitem(last=False)
        return self._tracker.record_event(domain, timestamp)

    def get_excitation_ratio(self, domain: str, timestamp: float) -> float:
        """Get intensity / baseline for a domain. >1.0 = excited state."""
        return self._tracker.get_excitation_ratio(domain, timestamp)

    def get_excitation_forecasts(
        self,
        timestamp: float,
        threshold: float = 1.5,
    ) -> List[Dict[str, Any]]:
        """
        Generate excitation forecasts for all domain pairs where current
        intensity significantly exceeds baseline.

        Returns list of forecast dicts:
        [
            {
                "source_domain": "news",
                "target_domain": "tradfi",
                "excitation_ratio": 3.2,
                "branching_ratio": 0.45,
                "narrative": "Given current elevated news-domain intensity, ..."
            },
            ...
        ]
        """
        forecasts = []
        now = timestamp

        for source in SENTINEL_DOMAINS:
            # A ratio against a seeded guess is not a measurement.
            #
            # Until a domain's rate has actually been observed, the divisor is
            # the constant seeded before this system ever ran. Prediction is
            # seeded at 0.005 events/second and arrives in bursts, so every
            # burst read as astronomical and pinned to the reporting cap --
            # published as "prediction-domain intensity (100.0x baseline)",
            # which is the cap announcing it gave up, dressed as a finding.
            if not self._tracker.is_baseline_established(source):
                continue

            source_ratio = self._tracker.get_excitation_ratio(source, now)
            if source_ratio < threshold:
                continue

            for target in SENTINEL_DOMAINS:
                if target == source:
                    continue

                # Check if there's a meaningful cross-excitation path
                br_key = f"{source}->{target}"
                branching = self._branching_ratios.get(br_key, 0.0)

                # Also check current target intensity
                target_ratio = self._tracker.get_excitation_ratio(target, now)

                # Only forecast if branching ratio is non-trivial
                if branching < 0.05:
                    continue

                # And only for a target the model can actually move.
                #
                # DEFAULT_EXCITATION carries terms only into tradfi and crypto,
                # so prediction, news, maritime, aviation and cyber have an
                # empty excitation sum: their intensity equals their baseline
                # and their ratio is exactly 1.0 whatever arrives. Forecasting
                # one of them produced "prediction-domain anomaly intensity is
                # forecast Nx above baseline" -- a sentence about a quantity
                # that cannot vary, published at tier 4.
                #
                # Filling the matrix in would invent coefficients nobody has
                # estimated. Declining to forecast what the model cannot
                # represent is the honest half of that, and is what happens here.
                if not self._tracker.has_excitation_path(target):
                    continue

                # Compute expected excess intensity multiplier
                # The expected number of secondary events per primary is the branching ratio
                # With source_ratio elevated, the expected excess is branching * (source_ratio - 1)
                excess_multiplier = 1.0 + branching * (source_ratio - 1.0)

                if excess_multiplier < 1.1:
                    continue

                # No time horizon: none is calculated. The text said "over the next 24 hours" until 29 Nov 2026; the fitted effect fades in seconds.
                narrative = (
                    f"Given current elevated {source}-domain intensity "
                    f"({source_ratio:.1f}x baseline), the fitted model puts {target}-domain anomaly intensity "
                    f"at about {excess_multiplier:.1f}x its baseline "
                    f"(branching ratio {source}→{target}: {branching:.2f}). It gives no time horizon."
                )

                forecasts.append({
                    "source_domain": source,
                    "target_domain": target,
                    "source_excitation_ratio": round(source_ratio, 3),
                    "target_current_ratio": round(target_ratio, 3),
                    "excess_multiplier": round(excess_multiplier, 3),
                    "branching_ratio": round(branching, 4),
                    "narrative": narrative,
                    "generated_at": datetime.now(timezone.utc).isoformat(),
                })

        # Sort by excess multiplier descending
        forecasts.sort(key=lambda f: f["excess_multiplier"], reverse=True)
        return forecasts

    async def maybe_refit(self, force: bool = False) -> Optional[Dict[str, Any]]:
        """
        Periodically refit Hawkes parameters from historical event data.
        Called from the correlation engine's main loop or a scheduled task.

        Returns fit result if refitting occurred, None otherwise.
        """
        now = time.time()
        if not force and (now - self._last_refit) < self.REFIT_INTERVAL:
            return None

        self._last_refit = now

        try:
            event_streams = await self._load_historical_events()
            total = sum(len(v) for v in event_streams.values())
            if total < self.MIN_EVENTS_FOR_FIT:
                logger.info(f"Hawkes refit skipped: only {total} events (need {self.MIN_EVENTS_FOR_FIT})")
                return None

            # Bound the input. The fit is O(n^2) in events and was handed the
            # entire 7-day history, which only grows: measured at 800 events it
            # takes 16s, at 3,200 it takes 218s, and at the 23,055 it was
            # actually given, roughly three hours. With a six-hour refit
            # interval that is half the service's life spent inside one call.
            #
            # Every domain is cut to the same window, measured from its start.
            # Keeping each domain's own latest 250 gave a fast stream under a
            # minute and a quiet one days, so cross-excitation could not be
            # identified; Unix times with no T integrated every baseline from
            # 1970 and drove it to zero.
            windowed, window_sec = common_window(event_streams, self.MAX_EVENTS_PER_DOMAIN_FOR_FIT, now)
            kept = sum(len(v) for v in windowed.values())
            if kept < self.MIN_EVENTS_FOR_FIT or window_sec <= 0:
                logger.info(
                    f"Hawkes refit skipped: the shared window holds {kept} events over {window_sec:.1f}s "
                    f"(need {self.MIN_EVENTS_FOR_FIT} over a positive span)"
                )
                return None
            logger.info(
                f"Hawkes MLE refit starting with {kept} of {total} events in a shared {window_sec:.0f}s window "
                f"({sum(1 for v in windowed.values() if v)} domains present, "
                f"capped at {self.MAX_EVENTS_PER_DOMAIN_FOR_FIT}/domain)"
            )

            # Off the event loop. This is several seconds to minutes of pure
            # Python arithmetic; run inline it stopped the correlation engine
            # consuming altogether -- zero events a minute, no log output, and
            # 250,000 messages of backlog while the CPU sat pinned at 93%.
            result = await asyncio.to_thread(self._mle.fit, windowed, window_sec)
            try:
                result["heldout"] = await asyncio.to_thread(heldout_check, windowed, window_sec, list(self._mle.domains))
            except Exception as exc:
                swallowed("correlation.hawkes_heldout", exc, logger)
                result["heldout"] = None
            self._fit_result = result
            self._branching_ratios = result.get("branching_ratios", {})

            # Apply fitted params to the real-time tracker
            self._apply_params_to_tracker(result)

            # Cache to Redis
            fit_summary = self.get_fit_summary() or result
            if self._redis:
                await self._redis.raw.set(
                    "sentinel:hawkes:fitted_params",
                    json.dumps(fit_summary),
                    ex=86400,  # 24h TTL
                )
                # Also publish branching ratios for dashboard consumption
                await self._redis.raw.set(
                    HAWKES_BRANCHING_RATIOS_KEY,
                    json.dumps(self._branching_ratios),
                    ex=86400,
                )

            logger.info(
                f"Hawkes MLE refit complete: spectral_radius={result.get('spectral_radius', '?')}, "
                f"non-zero branching pairs={len(self._branching_ratios)}, held-out check={result.get('heldout')}"
            )
            return result

        except Exception as e:
            logger.error(f"Hawkes MLE refit failed: {e}", exc_info=True)
            return None

    # Event types that are derived and written in batches by an agent, not arrivals in the world: earnings_reaction rows are computed
    # after the fact (66% were stored over an hour after the release; one batch stamped 422 in a second, 12 Nov measurement). Counted as
    # arrivals they inflate the financial domain's self-excitation. Fast genuine streams (crypto at about 4.7 a second) are not touched.
    DERIVED_TYPES = frozenset({"earnings_reaction"})

    async def _load_historical_events(self) -> Dict[str, List[float]]:
        """
        Load event timestamps from Redis event cache or TimescaleDB.
        Groups by top-level domain.
        """
        streams: Dict[str, List[float]] = {d: [] for d in SENTINEL_DOMAINS}

        try:
            # Try Redis sorted set first (fast path)
            if self._redis:
                cutoff = time.time() - (self.FIT_WINDOW_HOURS * 3600)
                # Batched for the same reason as EventStore.get_recent: a single
                # ZRANGE over this set makes Redis build a 98.7 MB reply, which
                # takes used_memory to the eviction ceiling and costs the anomaly
                # baselines. This one runs every six hours rather than per event,
                # so it was the smaller half of the same problem.
                #
                # Every member is still read -- the fit needs the whole history,
                # and only the peak buffer changes.
                raw_results = []
                offset = 0
                while True:
                    batch = await self._redis.raw.zrange(
                        "events:recent_window",
                        "+inf",
                        cutoff,
                        desc=True,
                        byscore=True,
                        offset=offset,
                        num=HAWKES_SCAN_BATCH,
                        withscores=True,
                    )
                    if not batch:
                        break
                    raw_results.extend(batch)
                    offset += len(batch)
                for entry in raw_results:
                    try:
                        if isinstance(entry, (tuple, list)) and len(entry) == 2:
                            raw, score = entry
                        else:
                            raw, score = entry, None
                        e = json.loads(raw)
                        # Stored domain first, canonical lookup as the
                        # fallback. Reconstructing it from a prefix here would
                        # rebuild the pseudo-domains from history even after the
                        # live recording path was corrected.
                        if str(e.get("type", "")) in self.DERIVED_TYPES:
                            continue
                        domain = e.get("domain") or canonical_domain(e.get("type", ""))
                        if domain in streams:
                            # Extract timestamp from the event, falling back to the sorted-set score
                            ts = e.get("timestamp") or e.get("occurred_at")
                            if ts is None:
                                ts = score
                            if isinstance(ts, str):
                                ts = datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
                            elif isinstance(ts, (int, float)):
                                pass
                            else:
                                continue
                            streams[domain].append(float(ts))
                    except (json.JSONDecodeError, KeyError, ValueError, TypeError):
                        continue

        except Exception as e:
            logger.warning(f"Redis event history load failed, falling back to TimescaleDB: {e}")

        # Fallback: TimescaleDB if Redis didn't yield enough data
        total = sum(len(v) for v in streams.values())
        if total < self.MIN_EVENTS_FOR_FIT and self._db:
            try:
                rows = await self._db.query(
                    """
                    SELECT type AS event_type, occurred_at, source, tags, primary_entity_type
                    FROM events
                    WHERE occurred_at > NOW() - ($1::integer * INTERVAL '1 hour')
                    ORDER BY occurred_at ASC
                    """,
                    int(self.FIT_WINDOW_HOURS)
                )

                streams = {d: [] for d in SENTINEL_DOMAINS}
                for row in rows:
                    if str(row.get("event_type", "")) in self.DERIVED_TYPES:
                        continue
                    domain = _db_row_domain(row)
                    if domain in streams:
                        ts = row.get("occurred_at")
                        if isinstance(ts, str):
                            try:
                                ts_dt = datetime.fromisoformat(ts)
                                streams[domain].append(ts_dt.timestamp())
                            except Exception as _exc:
                                swallowed("correlation.hawkes_correlator._load_historical_events", _exc, logger)
                        elif hasattr(ts, "timestamp"):
                            streams[domain].append(ts.timestamp())
            except Exception as db_err:
                logger.error(f"TimescaleDB event history load failed: {db_err}")

        # Sorted, one arrival per exact event time per domain, so a flush is not fitted as self-excitation
        for d in streams:
            streams[d] = collapse_bursts(streams[d])

        return streams

    def _apply_params_to_tracker(self, params: Dict[str, Any]):
        """Apply fitted MLE parameters to the real-time HawkesIntensityTracker."""
        try:
            if "mu" in params:
                for domain, mu_val in params["mu"].items():
                    # 0 is "not estimated" (or at the fit's floor): the tracker keeps what it has, since a zero
                    # divisor would read any event in that domain as maximally excited.
                    if domain in self._tracker._baselines and mu_val > 0:
                        self._tracker._baselines[domain] = mu_val

            if "beta" in params:
                self._tracker._decay = params["beta"]

            if "alpha" in params:
                new_excitation = {}
                for key, val in params["alpha"].items():
                    parts = key.split("->")
                    if len(parts) == 2:
                        new_excitation[(parts[0], parts[1])] = val
                if new_excitation:
                    self._tracker._excitation = new_excitation

        except Exception as e:
            logger.warning(f"Failed to apply fitted params to tracker: {e}")

    def get_branching_ratio_matrix(self) -> Dict[str, float]:
        """Return the current branching ratio matrix as {src->tgt: ratio}."""
        return dict(self._branching_ratios)

    def get_fit_summary(self) -> Optional[Dict[str, Any]]:
        """Return the last fit result summary."""
        return self._fit_result
