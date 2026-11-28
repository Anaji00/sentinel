"""
shared/utils/champion_gate.py

When an automated refit may replace the model that is live.

Two refits overwrote the live news models on weaker evidence than the models they replaced:
`services/correlation/news_model_job.py` stored every walk-forward report in the live key, including an unvalidated one
that switched live scoring off; `services/agents/news_model_refit.py` replaced the weights whenever the new fit cleared an
absolute bar (rank IC 0.02, t 2), however far below the incumbent it was.

A challenger replaces a champion only when it is validated, and its out-of-sample rank IC is not distinguishably worse:
at least the champion's less one standard error of the champion's own estimate (IC over its t). That is the same
reasoning as the 0.10 switch margin on the stock model (shared/utils/model_choice.py): two models inside each other's
noise are the same model, so the live one stays unless the newer is at least as good. A champion with no recorded IC is
replaced by any validated challenger. Brier skill (shared/utils/forecast_skill.py) applies to probability forecasts; these
models forecast returns, so rank IC is the comparison.

Pure: numbers in, a verdict and a reason out.
"""
from __future__ import annotations

import math
from typing import Dict, Iterator, List, Optional, Sequence, Tuple


def _ok(x: Optional[float]) -> bool:
    return x is not None and isinstance(x, (int, float)) and math.isfinite(x)


def challenger_may_replace(champion_ic: Optional[float], champion_t: Optional[float],
                           challenger_ic: Optional[float], challenger_validated: bool) -> Tuple[bool, str]:
    """(replace, reason)."""
    if not challenger_validated:
        return False, "challenger did not pass its own gate"
    if not _ok(challenger_ic):
        return False, "challenger has no out-of-sample IC"
    if not _ok(champion_ic):
        return True, "no champion IC on record"
    # Without a usable t the champion's error is unknown, so no tolerance is given: the challenger must match it.
    se = abs(champion_ic) / champion_t if _ok(champion_t) and champion_t and champion_t > 0 else 0.0
    if challenger_ic >= champion_ic - se:
        return True, f"challenger IC {challenger_ic:.4f} is within one standard error ({se:.4f}) of the champion's {champion_ic:.4f} or better"
    return False, f"challenger IC {challenger_ic:.4f} is more than one standard error ({se:.4f}) below the champion's {champion_ic:.4f}"


DSR_MIN = 0.95
EULER_GAMMA = 0.5772156649015329


def _norm_cdf(x: float) -> float:
    return 0.5 * math.erfc(-x / math.sqrt(2.0))


def _norm_ppf(p: float) -> float:
    """Inverse normal CDF by bisection on erfc (no scipy: this module is imported by services that do not carry it)."""
    lo, hi = -10.0, 10.0
    for _ in range(80):
        mid = 0.5 * (lo + hi)
        if _norm_cdf(mid) < p:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def expected_max_sharpe(n_trials: int, sr_variance: float) -> float:
    """Expected maximum Sharpe ratio among `n_trials` independent zero-skill trials whose Sharpe estimates have
    variance `sr_variance` (Bailey & Lopez de Prado 2014): the bar a strategy picked as the best of N must clear."""
    if n_trials < 2 or sr_variance <= 0:
        return 0.0
    sd = math.sqrt(sr_variance)
    return sd * ((1.0 - EULER_GAMMA) * _norm_ppf(1.0 - 1.0 / n_trials)
                 + EULER_GAMMA * _norm_ppf(1.0 - 1.0 / (n_trials * math.e)))


def deflated_sharpe_ratio(sharpe: float, n_obs: int, skew: float, kurtosis: float, n_trials: int,
                          trials_sr_variance: float) -> Optional[float]:
    """P(true Sharpe > 0) after deflating for the number of strategies tried and for non-normal returns
    (Bailey & Lopez de Prado, "The Deflated Sharpe Ratio", 2014). `sharpe` is per observation (not annualised),
    `kurtosis` is raw (3 for a normal), `trials_sr_variance` the variance of the per-observation Sharpe ratios of all
    the strategies tried. None with under 3 observations or a non-positive variance term."""
    if n_obs < 3 or not all(math.isfinite(x) for x in (sharpe, skew, kurtosis)):
        return None
    var_term = 1.0 - skew * sharpe + (kurtosis - 1.0) / 4.0 * sharpe * sharpe
    if var_term <= 0:
        return None
    # The one deflated Sharpe in the code (factor_model.deflated_sharpe calls it). The trial variance is floored at 1 / n_obs,
    # the sampling variance of one Sharpe ratio: trials sharing one panel are correlated, so their observed spread understates
    # what independent tries would show. This is the form the live gate has always used (MODEL_TRIALS.md, gate policy).
    bench = expected_max_sharpe(n_trials, max(trials_sr_variance, 1.0 / n_obs))
    return _norm_cdf((sharpe - bench) * math.sqrt(n_obs - 1) / math.sqrt(var_term))


def promotion_allowed(dsr: Optional[float], threshold: float = DSR_MIN) -> Tuple[bool, str]:
    """(allow, reason): a strategy is promoted only if its deflated Sharpe ratio exceeds `threshold`; unknown is a no."""
    if dsr is None:
        return False, "deflated Sharpe ratio unknown"
    if dsr > threshold:
        return True, f"DSR {dsr:.3f} > {threshold}"
    return False, f"DSR {dsr:.3f} <= {threshold}"


def promotion_record(incumbent: Optional[str], chosen: Optional[str], chosen_dsr: Optional[float], held_over: Optional[str],
                     held_over_dsr: Optional[float], nightly_trials: int) -> Dict[str, object]:
    """What a deflated-Sharpe gate would have said about tonight's model choice. A record only: nothing reads it to choose (owner, 27 Nov 2026).

    The candidate is the model held off by the switch margin when there is one, else the model chosen. `nightly_trials` is the count the
    deflated Sharpe was computed with (models x horizons fitted tonight), not the research trials run by hand, so the figure flatters."""
    candidate, dsr = (held_over, held_over_dsr) if held_over else (chosen, chosen_dsr)
    allowed, why = promotion_allowed(dsr)
    return {"incumbent": incumbent, "chosen": chosen, "chosen_dsr": chosen_dsr, "held_over": held_over, "held_over_dsr": held_over_dsr,
            "switched": bool(incumbent and chosen and incumbent != chosen), "candidate": candidate, "nightly_trials": int(nightly_trials),
            "dsr_would_allow": allowed, "dsr_reason": why, "record_only": True}


def purged_walk_forward(n: int, n_splits: int, horizon: int, embargo: int = 0,
                        min_train: int = 0) -> Iterator[Tuple[List[int], List[int]]]:
    """Walk-forward (train, test) index lists over `n` ordered observations whose labels span `horizon` steps. Train
    is everything before the test block, less the last `horizon + embargo` steps: those labels overlap the test period
    (purging), so no training label has seen the test window. Blocks with an empty or under-`min_train` train are
    skipped, not padded."""
    if n_splits < 1 or n < n_splits + 1:
        return
    size = n // (n_splits + 1)
    for k in range(1, n_splits + 1):
        start, stop = k * size, (k + 1) * size if k < n_splits else n
        train = list(range(0, max(0, start - horizon - embargo)))
        if len(train) > 0 and len(train) >= min_train:
            yield train, list(range(start, stop))


def purged_train_indices(label_start: Sequence[float], label_end: Sequence[float], test_start: float,
                         embargo: float = 0.0) -> List[int]:
    """Walk-forward training rows for labels with their OWN end times (a triple-barrier label ends when it is touched,
    so a fixed horizon cannot purge it): row i is usable only if its label had ended more than `embargo` before the test
    block starts. Times are any one ordered unit (session numbers, timestamps). A label that ends before it starts is
    rejected: it would slip through the purge."""
    if len(label_start) != len(label_end):
        raise ValueError("label_start and label_end differ in length")
    if any(e < s for s, e in zip(label_start, label_end)):
        raise ValueError("a label ends before it starts")
    return [i for i, end in enumerate(label_end) if end + embargo < test_start]


__all__ = ["purged_train_indices", "DSR_MIN", "challenger_may_replace", "deflated_sharpe_ratio", "expected_max_sharpe", "promotion_allowed",
           "promotion_record", "purged_walk_forward"]
