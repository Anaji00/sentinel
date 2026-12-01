# Volatility figure: test rules, written before any result (30 Nov 2026, about 04:40 UTC)

## What is being tested
`quant_calc.garch_volatility` as the radar agent uses it: up to 120 closes of hourly bars (15- or 5-minute bars when hourly are too
few), settings fixed at omega 0.000002, alpha 0.08, beta 0.90. The only live reader is the regime line in that agent's prompt
(`garch_volatility_cone` is called by tests only). No order, size or score reads it.

Seen before writing these rules (by reading the code, no data): omega is a per-bar variance floor. With these settings the variance can
never fall below omega / (1 - beta) = 0.00002, about 0.45% per bar, whatever the bar length.

## Candidates
- A (current): the fixed settings.
- B: the same alpha and beta; omega = (1 - alpha - beta) x the window's own variance. Nothing fitted.
- C: alpha and beta fitted by Gaussian likelihood on each window (scipy), omega targeted as in B; refitted every 20 bars.
- D (reference only, not eligible): exponentially weighted variance, lambda 0.94.

## Data and method
- Stocks on the live watch list. Hourly and 5-minute closes from the stored bar views, 1 October 2026 to the run time.
- Returns between consecutive stored closes, as the agent computes them (overnight gaps included).
- Walk forward: each forecast uses only the 119 returns before the bar it forecasts.
- A stock counts on a timeframe if it has at least 200 forecasts. A window with zero variance is skipped for all candidates alike.
- Main measure: QLIKE, log(h) + r^2 / h, averaged per stock (lower is better).
- Also reported, deciding nothing: share of |r| above 1.96 x sqrt(h) (a calibrated figure gives about 5%); the median of forecast
  volatility divided by the root mean square of that stock's returns (1 is on scale).

## Decision rules
1. B replaces A only if, on BOTH timeframes, B has the lower mean QLIKE in at least 60% of stocks and the median difference (B - A) is
   below zero.
2. C replaces B only if, on BOTH timeframes, C beats B in at least 60% of stocks AND the median difference (C - B) is -0.01 or lower.
3. If B fails rule 1, nothing changes and the result is reported.
4. No other candidate, window, threshold or period is tried after seeing results.

---

# Results (30 Nov 2026, about 04:41 UTC)

Rules above were saved before the run (file sha1 a9339842ef28fe95e9e06a3dda1577fee193d0d2) and not changed. Script and bar copy: session scratchpad (`vol_test.py`, `vol_bars.jsonl`).
Lower QLIKE is better. "Beyond 1.96 sd" should be about 5%. "Scale" is forecast volatility over actual; 1 is on scale.

| Timeframe | Candidate | Median QLIKE | Beyond 1.96 sd | Scale |
|---|---|---|---|---|
| 1 hour (84 stocks, 34,250 forecasts) | A current | -8.3726 | 5.90% | 0.87 |
| | B window variance | -8.2036 | 7.20% | 0.87 |
| | C fitted | -8.1761 | 7.18% | 0.88 |
| | D reference | -8.2050 | 7.24% | 0.88 |
| 5 minutes (85 stocks, 374,199 forecasts) | A current | -10.1974 | 1.14% | 1.47 |
| | B window variance | -10.5644 | 5.12% | 0.72 |
| | C fitted | -10.5655 | 5.66% | 0.68 |
| | D reference | -10.2269 | 5.70% | 0.73 |

| Comparison | 1 hour | 5 minutes |
|---|---|---|
| B lower than A (share of stocks; median difference) | 34.5%; +0.0217 | 80.0%; -0.3198 |
| C lower than B | 64.3%; -0.0284 | 61.2%; -0.0223 |

**Verdict by the rules: nothing changes.** B had to win on both timeframes and lost on hourly bars (rule 1), so by rule 3 nothing is adopted, although C met rule 2 against B.

**What the result does show.** On 5-minute bars the current figure is far too high: 47% above the actual scale, with 1.1% of moves beyond a band meant to hold out 5%.
That fits the fixed floor read in the code before the run. On hourly bars the current settings did better than either replacement.
A per-timeframe choice was not one of the registered candidates (rule 4), so it was not tried. It would need new rules and later data.
The only live reader is one line in the radar agent's prompt; it reaches 5-minute bars only when the hourly, 30-minute and 15-minute series are all too short.
How often that happens was not measured.
