"""
shared/utils/equity_regime.py

The stock market's own regime, read from inside it. The macro layer reads rates
and credit; between 5 and 15 October 2026 it rated risk LOW while chips fell
12.7% and last year's winners lagged last year's losers on eight of nine
sessions. This gauge reads what that week was made of. Pure; the factor engine
computes it nightly from its panel and the model portfolio sizes its overlay by
it.

  momentum factor  the daily return of the top minus the bottom fifth of
                   12-1 momentum among tradable names, ranked on the day before
  drawdown         that factor's fall from its high of the last quarter
  vol ratio        its last month's volatility against its last year's
  dispersion       the cross-section's daily spread of returns, month against year
  bear             SPY below where it was two years ago (Daniel & Moskowitz's
                   "panic state" begins after market declines)

Momentum crashes are partly forecastable: they follow market declines in high
volatility and arrive with a rebound in last year's losers (Daniel & Moskowitz,
"Momentum Crashes", 2016). The levels below are rules, set before testing; the
portfolio lab measures on history whether they separate good months from bad.
"""
from __future__ import annotations

import math
from typing import Any, Dict, List, Optional, Tuple

import numpy as np

EQUITY_REGIME_KEY = "sentinel:regime:equity"     # the latest gauge, written by the factor engine
DRAWDOWN_DAYS = 63
VOL_SHORT, VOL_LONG = 21, 252
BEAR_DAYS = 504
# Chosen on the monthly and weekly walk-forwards of the live ridge model (16 Oct
# 2026), against the first settings (-5%, x1.5). Those flagged 42% of days and
# the book earned *more* in them, so scaling down cost Sharpe (monthly 1.47 ->
# 1.45, weekly 0.44 -> 0.39). At -8% and x1.75 (22% of days) the book earned
# 118 against 254 bps a month and -20 against +30 a week, and scaling by the
# gauge raised Sharpe to 1.50 and 0.56 and cut the worst month from -7.8% to
# -4.7%. The best of three settings tried on the same history, on four stressed
# months: modest evidence, re-measured weekly in the portfolio lab.
STRESS_DRAWDOWN = -0.08         # the momentum factor 8% below its quarter's high
STRESS_VOL_RATIO = 1.75         # its month's volatility three-quarters again its year's
PANIC_SPY_VOL_PCTILE = 0.8      # SPY's month's volatility in the top fifth of its year
MULTIPLIER = {"calm": 1.0, "stressed": 0.6, "panic": 0.35}
HISTORY_SHOWN = 63


def momentum_12_1(close: np.ndarray) -> np.ndarray:
    """[T, N] the factor model's mom_12_1 (shared/utils/factor_model.py): the
    return from 12 months to 1 month ago. Computed here from closes so the
    gauge does not need the whole feature set in memory."""
    out = np.full(close.shape, np.nan, dtype=np.float32)
    with np.errstate(all="ignore"):
        out[252:] = close[231:-21] / close[:-252] - 1.0
    return out


def momentum_factor(close: np.ndarray, mom: np.ndarray, mask: np.ndarray) -> np.ndarray:
    """[T] daily top-minus-bottom-fifth return, ranked on the day before.

    `close` [T, N], `mom` [T, N] the momentum feature, `mask` [T, N] tradable."""
    T = close.shape[0]
    out = np.full(T, np.nan)
    with np.errstate(all="ignore"):
        r = close[1:] / close[:-1] - 1.0
    for i in range(1, T):
        m, ri = mom[i - 1], r[i - 1]
        ok = mask[i - 1] & np.isfinite(m) & np.isfinite(ri)
        n = int(ok.sum())
        if n < 50:
            continue
        idx = np.flatnonzero(ok)
        order = idx[np.argsort(m[ok], kind="stable")]
        q = n // 5
        out[i] = float(ri[order[-q:]].mean() - ri[order[:q]].mean())
    return out


def dispersion(close: np.ndarray, mask: np.ndarray) -> np.ndarray:
    """[T] cross-sectional standard deviation of tradable names' daily returns."""
    T = close.shape[0]
    out = np.full(T, np.nan)
    with np.errstate(all="ignore"):
        r = close[1:] / close[:-1] - 1.0
    for i in range(1, T):
        ri = r[i - 1]
        ok = mask[i - 1] & np.isfinite(ri) & (np.abs(ri) < 0.5)
        if ok.sum() >= 50:
            out[i] = float(np.std(ri[ok]))
    return out


def _vol(x: np.ndarray) -> Optional[float]:
    x = x[np.isfinite(x)]
    return float(np.std(x, ddof=1)) if len(x) > 5 else None


def level_at(i: int, mom_ls: np.ndarray, spy: np.ndarray) -> Optional[Dict[str, Any]]:
    """The gauge at row i from data up to row i, or None without a year of history."""
    if i < VOL_LONG or not np.isfinite(spy[i]):
        return None
    f = np.nan_to_num(mom_ls[: i + 1], nan=0.0)
    cum = np.cumsum(np.log1p(f))
    window = cum[max(0, i - DRAWDOWN_DAYS): i + 1]
    drawdown = float(math.expm1(window[-1] - window.max()))
    v_s, v_l = _vol(mom_ls[i - VOL_SHORT + 1: i + 1]), _vol(mom_ls[i - VOL_LONG + 1: i + 1])
    vol_ratio = v_s / v_l if v_s and v_l else None
    with np.errstate(all="ignore"):
        spy_r = np.diff(np.log(spy[: i + 1]))
    spy_vols = [_vol(spy_r[j - VOL_SHORT: j]) for j in range(max(VOL_SHORT, len(spy_r) - VOL_LONG), len(spy_r) + 1)]
    spy_vols = [v for v in spy_vols if v is not None]
    spy_hot = bool(spy_vols) and spy_vols[-1] >= float(np.quantile(spy_vols, PANIC_SPY_VOL_PCTILE))
    bear = bool(i >= BEAR_DAYS and np.isfinite(spy[i - BEAR_DAYS]) and spy[i] < spy[i - BEAR_DAYS])
    if bear and spy_hot:
        level = "panic"
    elif drawdown <= STRESS_DRAWDOWN or (vol_ratio is not None and vol_ratio >= STRESS_VOL_RATIO):
        level = "stressed"
    else:
        level = "calm"
    return {"level": level, "multiplier": MULTIPLIER[level], "momentum_drawdown": round(drawdown, 4),
            "momentum_vol_ratio": round(vol_ratio, 2) if vol_ratio is not None else None,
            "bear_market": bear, "spy_vol_top_fifth": spy_hot}


def gauge(panel: Any, mask: np.ndarray, market: str = "SPY") -> Dict[str, Any]:
    """Today's gauge with the last quarter of its inputs, for the page."""
    if market not in panel.tickers:
        return {"level": None, "note": "no market series"}
    spy = panel.close[:, panel.tickers.index(market)]
    mom_ls = momentum_factor(panel.close, momentum_12_1(panel.close), mask)
    disp = dispersion(panel.close, mask)
    i = len(panel.dates) - 1
    now = level_at(i, mom_ls, spy) or {"level": None}
    d_s, d_l = np.nanmean(disp[i - VOL_SHORT + 1: i + 1]), np.nanmean(disp[i - VOL_LONG + 1: i + 1])
    now["dispersion_ratio"] = round(float(d_s / d_l), 2) if np.isfinite(d_s) and np.isfinite(d_l) and d_l > 0 else None
    start = max(1, i - HISTORY_SHOWN + 1)
    now["history"] = [{"day": str(panel.dates[j])[:10],
                       "momentum": round(float(mom_ls[j]), 5) if np.isfinite(mom_ls[j]) else None,
                       "dispersion": round(float(disp[j]), 5) if np.isfinite(disp[j]) else None}
                      for j in range(start, i + 1)]
    # Barroso & Santa-Clara's continuous scale for the overlay, applied when
    # the lab adopts it (portfolio_lab.adoptions).
    from shared.utils.portfolio_lab import momentum_vol_scale, sentiment_tilt
    now["momentum_vol_scale"] = round(float(momentum_vol_scale(mom_ls)[i]), 3)
    # The short leg's weight from market news tone, applied if the lab adopts it.
    tone = panel.extra.get("ctx_news_tone")
    if tone is not None:
        now["short_tilt"] = round(float(sentiment_tilt(np.asarray(tone, dtype=float))[i]), 3)
    # Record-only: nothing sizes by these until the Phase 5 covariance design is approved.
    with np.errstate(all="ignore"):
        spy_ret = np.diff(np.log(spy[max(0, i - VOL_LONG): i + 1]))
    cp = changepoint_probability(spy_ret)
    now["changepoint_p3"] = round(cp, 3) if cp is not None else None
    now["cov_halflife_mult"] = covariance_halflife_multiplier(cp)
    now["as_of"] = str(panel.dates[i])[:10]
    return now


CP_HAZARD = 1.0 / 100.0
CP_MAX_RUN = 250
CP_RECENT_RUN = 3
CP_TRIGGER = 0.65
MIN_CP_OBS = 30


def _student_t_logpdf(x: float, df: np.ndarray, loc: np.ndarray, scale2: np.ndarray) -> np.ndarray:
    z2 = (x - loc) ** 2 / scale2
    lg = np.vectorize(math.lgamma)
    return (lg(0.5 * (df + 1.0)) - lg(0.5 * df) - 0.5 * np.log(df * math.pi * scale2)
            - 0.5 * (df + 1.0) * np.log1p(z2 / df))


def _run_lengths(x: np.ndarray, hazard: float, max_run: int) -> Optional[np.ndarray]:
    """P(run length = r) after the last row of `x` [T, K], already standardised. Each of the K series has its own Normal-Gamma model
    and the predictives are multiplied, which treats them as independent given the run."""
    K = x.shape[1]
    mu, kappa, alpha, beta = np.zeros((1, K)), np.array([1.0]), np.array([1.0]), np.ones((1, K))
    r = np.array([1.0])
    for row in x:
        log_pred = np.zeros(len(r))
        for k in range(K):
            scale2 = beta[:, k] * (kappa + 1.0) / (alpha * kappa)
            log_pred = log_pred + _student_t_logpdf(float(row[k]), 2.0 * alpha, mu[:, k], scale2)
        # Relative to the largest, which the normalising below cancels. Exponentiated as they were, an extreme day made every one
        # zero and the gauge returned nothing on exactly the days it is for.
        pred = np.exp(log_pred - np.max(log_pred))
        growth = r * pred * (1.0 - hazard)
        cp = float(np.sum(r * pred * hazard))
        r = np.concatenate(([cp], growth))
        total = float(r.sum())
        if not total > 0 or not math.isfinite(total):
            return None
        r = r / total
        mu_n = (kappa[:, None] * mu + row) / (kappa[:, None] + 1.0)
        beta_n = beta + (kappa / (2.0 * (kappa + 1.0)))[:, None] * (row - mu) ** 2
        mu = np.vstack([np.zeros(K), mu_n])
        kappa = np.concatenate(([1.0], kappa + 1.0))
        alpha = np.concatenate(([1.0], alpha + 0.5))
        beta = np.vstack([np.ones(K), beta_n])
        if len(r) > max_run + 1:                 # fold the oldest runs into the last bucket
            r[max_run] += r[max_run + 1:].sum()
            r, mu, kappa, alpha, beta = (a[: max_run + 1] for a in (r, mu, kappa, alpha, beta))
    return r


def changepoint_probability(returns: np.ndarray, hazard: float = CP_HAZARD, max_run: int = CP_MAX_RUN) -> Optional[float]:
    """P(run length <= 3 | returns so far) from Bayesian online changepoint detection (Adams & MacKay 2007) with a
    constant hazard and a Normal-Gamma conjugate model of unknown mean and variance (Student-t predictive). The series
    is standardised by its own spread first, so the weak prior is scale-free. A high value says the regime changed in
    the last few observations. None under MIN_CP_OBS finite points or on a flat series.

    With a constant hazard P(run length = 0) is the hazard itself on every step, so the signal is in runs 1 to 3."""
    x = np.asarray(returns, dtype=float)
    x = x[np.isfinite(x)]
    if len(x) < MIN_CP_OBS:
        return None
    sd = float(np.std(x, ddof=1))
    if not sd > 0:
        return None
    r = _run_lengths(((x - float(np.mean(x))) / sd)[:, None], hazard, max_run)
    return None if r is None else float(r[: CP_RECENT_RUN + 1].sum())


SCALE_SKIP = 63          # the newest sessions are left out of the scale, so a break cannot widen the yardstick it is measured with
SCALE_WINDOW = 441       # sessions t-504 to t-64


def run_length_posterior(series: np.ndarray, hazard: float = CP_HAZARD, max_run: int = CP_MAX_RUN) -> Optional[np.ndarray]:
    """The full run-length distribution for one series [T] or several [T, K] together (market return, momentum factor, log
    dispersion). Rows with any gap are dropped. Each series is centred on the median and scaled by the median absolute deviation
    of the sessions BEFORE the newest SCALE_SKIP. None under MIN_CP_OBS rows for the scale, or a flat series. Record only."""
    x = np.asarray(series, dtype=float)
    x = x[:, None] if x.ndim == 1 else x
    x = x[np.isfinite(x).all(axis=1)]
    past = x[: -SCALE_SKIP][-SCALE_WINDOW:] if len(x) > SCALE_SKIP else x[:0]
    if len(past) < MIN_CP_OBS:
        return None
    centre = np.median(past, axis=0)
    scale = 1.4826 * np.median(np.abs(past - centre), axis=0)
    if not np.all(scale > 0):
        return None
    return _run_lengths((x - centre) / scale, hazard, max_run)


def covariance_halflife_multiplier(p_recent_change: Optional[float]) -> float:
    """Factor for every covariance lookback half-life: 0.5 (halve it, forget faster) when a changepoint in the last
    three observations is more likely than CP_TRIGGER, else 1.0. Unknown (None) is 1.0: no evidence, no change."""
    return 0.5 if p_recent_change is not None and p_recent_change > CP_TRIGGER else 1.0



# -- Statistical Jump Model -------------------------------------------------------------------------------------------
# Nystrup, Lindstrom & Madsen (2020): states fitted by minimising sum ||z_t - mu_{s_t}||^2 + penalty x (number of state changes). The penalty is
# what an unconstrained hidden Markov model lacks: without it states flicker, and each flicker is a trade. A challenger only
# (reports/Phase 4 pre-registration - 30 Nov.md): nothing sizes by it.

SJM_STATES = 2
SJM_PENALTY = 50.0
SJM_ITERATIONS = 50
SJM_MIN_SESSIONS = 252
SJM_RESTARTS = 4


def jump_path(cost: np.ndarray, penalty: float) -> np.ndarray:
    """The state sequence minimising the summed state costs [T, K] plus `penalty` for each change of state (dynamic programming)."""
    T, K = cost.shape
    value = cost[0].copy()
    back = np.zeros((T, K), dtype=int)
    for t in range(1, T):
        move = value[None, :] + penalty * (1.0 - np.eye(K))          # [to, from]
        back[t] = np.argmin(move, axis=1)
        value = cost[t] + move[np.arange(K), back[t]]
    out = np.zeros(T, dtype=int)
    out[-1] = int(np.argmin(value))
    for t in range(T - 1, 0, -1):
        out[t - 1] = back[t, out[t]]
    return out


def fit_jump_model(z: np.ndarray, states: int = SJM_STATES, penalty: float = SJM_PENALTY, seed: int = 7
                   ) -> Tuple[np.ndarray, np.ndarray, float]:
    """(centres [K, F], path [T], objective) by alternating the best path for fixed centres with the centres of that path, from several starts."""
    rng = np.random.default_rng(seed)
    starts = [np.array_split(np.argsort(z[:, min(1, z.shape[1] - 1)]), states)]       # ordered by the second feature (volatility)
    centres_list = [np.array([z[idx].mean(axis=0) for idx in starts[0]])]
    centres_list += [z[rng.choice(len(z), states, replace=False)] for _ in range(SJM_RESTARTS - 1)]
    best: Optional[Tuple[np.ndarray, np.ndarray, float]] = None
    for centres in centres_list:
        centres = centres.copy()
        path = None
        for _ in range(SJM_ITERATIONS):
            cost = ((z[:, None, :] - centres[None, :, :]) ** 2).sum(axis=2)
            new = jump_path(cost, penalty)
            if path is not None and np.array_equal(new, path):
                break
            path = new
            for k in range(states):
                if (path == k).any():
                    centres[k] = z[path == k].mean(axis=0)
        cost = ((z[:, None, :] - centres[None, :, :]) ** 2).sum(axis=2)
        objective = float(cost[np.arange(len(z)), path].sum() + penalty * (np.diff(path) != 0).sum())
        if best is None or objective < best[2]:
            best = (centres, path, objective)
    return best  # type: ignore[return-value]


def regime_features(spy: np.ndarray, high_yield: np.ndarray, grade: np.ndarray) -> np.ndarray:
    """[T, 3]: SPY's 21-session return and daily volatility, and high-yield less investment-grade 21-session return (credit). NaN until a month of
    history. Row t uses closes up to t only."""
    T = len(spy)
    out = np.full((T, 3), np.nan)
    with np.errstate(all="ignore"):
        daily = np.r_[np.nan, spy[1:] / spy[:-1] - 1.0]
        for t in range(VOL_SHORT, T):
            out[t, 0] = spy[t] / spy[t - VOL_SHORT] - 1.0
            out[t, 1] = np.nanstd(daily[t - VOL_SHORT + 1:t + 1], ddof=1)
            out[t, 2] = (high_yield[t] / high_yield[t - VOL_SHORT]) - (grade[t] / grade[t - VOL_SHORT])
    return out


def stressed_online(features: np.ndarray, penalty: float = SJM_PENALTY, refit_every: int = VOL_SHORT,
                    min_sessions: int = SJM_MIN_SESSIONS) -> np.ndarray:
    """For each session, whether the jump model places it in the stressed state, using that session and earlier ones only: refitted every
    `refit_every` sessions on everything seen (standardised on it); between refits the day's state is the cheaper of staying and paying the
    penalty to switch. 1.0 stressed, 0.0 not, NaN before `min_sessions`. Stressed is the state whose centre has the higher volatility."""
    T = len(features)
    out = np.full(T, np.nan)
    rows = [t for t in range(T) if np.isfinite(features[t]).all()]
    model = None
    value = None
    for n, t in enumerate(rows):
        if n + 1 < min_sessions:
            continue
        if model is None or (n + 1 - min_sessions) % refit_every == 0:
            seen = features[rows[:n + 1]]
            mean, sd = seen.mean(axis=0), seen.std(axis=0, ddof=1)
            sd = np.where(sd > 0, sd, 1.0)
            z = (seen - mean) / sd
            centres, path, _ = fit_jump_model(z, penalty=penalty)
            model = (mean, sd, centres, int(np.argmax(centres[:, 1])))
            value = np.full(len(centres), penalty)
            value[path[-1]] = 0.0
        else:
            mean, sd, centres, _ = model
            cost = (((features[t] - mean) / sd - centres) ** 2).sum(axis=1)
            value = cost + np.minimum(value, value.min() + penalty)
            value -= value.min()
        out[t] = 1.0 if int(np.argmin(value)) == model[3] else 0.0
    return out


def labels(mom_ls: np.ndarray, spy: np.ndarray) -> List[Optional[str]]:
    """The level at every row, each from data up to that row (for the lab)."""
    return [(level_at(i, mom_ls, spy) or {}).get("level") for i in range(len(spy))]


__all__ = ["fit_jump_model", "jump_path", "regime_features", "stressed_online", "EQUITY_REGIME_KEY", "MULTIPLIER", "changepoint_probability", "run_length_posterior", "covariance_halflife_multiplier", "dispersion", "gauge", "labels", "level_at", "momentum_12_1",
           "momentum_factor"]
