# Pre-registrations for the Frontier report's offline tests (written 28 November 2026, about 04:15 UTC)

Owner: "build the rest". Written **before any outcome of these tests was computed or looked at**. A separate file because
`Upgrade pre-registrations - 12 Nov.md` is being edited by other sessions. All three tests are read-only and offline. None
changes a score, size, gate, order or alert. A pass earns a candidate or a further registered step, never a live use.

Containers do not mount `scripts/`, and the live services are too small for these loads (a counts-only check of CP-1 inside the
512 MB API container was killed for memory on 28 Nov before it printed anything; no outcome was seen). Run each in a container of
its own, with the repository code and a memory limit of several GB. Neither script has completed against real data yet.

Runs must be outside 22:00-06:00 UTC, one heavy job at a time. A failed or unfinished run is reported as such. Changing any rule
below needs a dated note here written before the data that prompts it is read.

## CP-1: does changepoint-weighted covariance forecast risk better? (`scripts/run_cp1.py`)

- **Data:** `daily_bars` closes and volume from 2016. At each month's last session `t`, the universe is the 400 names with the
  highest mean dollar volume over the 63 sessions to `t` among those with a close on each of the 127 sessions to `t`.
- **Baskets:** 200 per month, 40 long and 40 short drawn without replacement, each leg equal-weighted at 0.5, seed
  `20261128 + month index`. Realised variance: mean squared daily basket return over the next 21 sessions. A name with a missing
  forward close contributes zero that day (counted). Months without 21 forward sessions are not used.
- **Forecasts,** both from simple returns over the 126 sessions to `t`: (A) Ledoit-Wolf, equal weights; (B) weighted
  Ledoit-Wolf with `truncation_weights` (floor 0.1, half-life 126, minimum effective sample 40) from `run_length_posterior`
  of SPY return, momentum-factor return and log dispersion over the 504 sessions to `t`.
- **Loss:** QLIKE, `v/f - ln(v/f) - 1`, averaged over baskets. **One unit per month.**
- **Bar, all three:** (1) mean loss of B below A; (2) one-sided circular block bootstrap of the monthly differences (block 6,
  10,000 draws, seed 20261128) p below 0.05; (3) in calm months, where the posterior puts at most 0.5 on a run of 21 or fewer,
  B's mean loss is no more than 2% above A's.
- **Reading:** better variance forecasts do not imply better returns. A pass earns a registered book replay, nothing more.

## EB-1: do four levels of shrinkage predict a cell's next quarter better? (`scripts/run_eb1_halflife.py`)

- **Episodes:** the reaction study's own loader and `measure` (as `scripts/shadow_cap_cells.py`), daily horizons only,
  aligned abnormal return less `COST_BPS_EQUITY`. A cell is (domain, family, size band, regime). Domain by mechanism
  (`research_core.domain_of`). Regime, known at entry: `stressed` when SPY's 21-session realised volatility to the session
  before entry is above its median over the 252 sessions before that, else `calm`. **Unit:** the mean of a cell's episodes in
  one entry session. One tree per horizon; overlap = horizon in sessions less one.
- **Walk-forward:** 13-week test blocks, on eight calendars (block edges shifted by 0 to 7 weeks), starting once 104 weeks of
  history exist. Fit only on units whose horizon had ended before the block starts. A cell is scored in a block when it has at
  least 5 test sessions.
- **Compared:** (T) the four-level tree; (R) the cell's raw mean (0 with no history); (H) `hier_bayes.shrink`
  (family, horizon, band); (P) the tree's posterior for the cell's parent (domain, family, band).
- **Scores per cell-block:** Gaussian log score of the block mean with predictive variance = posterior variance + the block
  mean's own sampling variance (the same sampling variance for every method), and squared error weighted by test sessions.
- **Bar, per horizon:** T has a higher mean log score and a lower weighted squared error than each of R, H and P on at least 6
  of the 8 calendars, and T's 90% predictive intervals cover 85% to 95% of block means on average. If P matches T on both,
  the regime level is reported as carrying nothing.

## HL-1: do event families have a measurable half-life? (same script; descriptive, no bar to pass)

- Same episodes, measured at 1, 2, 3, 5, 10, 15 and 20 calendar days after the event's entry. Curve `A(u)` is the mean over
  entry sessions of the session-mean aligned return, **gross of cost**.
- Fit `A(u) = A_inf (1 - 2^(-u/H))`, `H` from 0.25 to 60 days, weighted by the inverse bootstrap variance at each `u`
  (sessions resampled, 2,000 draws, seed 20261128); and a straight line through the origin for comparison.
- **A half-life is reported only if** the family has at least 100 entry sessions, the lower 95% bound of `A(20)` is above zero,
  and the exponential's weighted squared error is below the line's. Otherwise "unknown".
- No exit rule follows. B1's exits stay rejected on their earlier trials.

## Not registered here

The event-level dislocation / drift / impairment-trap regression (Evidence §4.2) and the leveraged-fund and buyback studies are
not built, so they are not registered.

## Note added 5 December 2026, about 01:35 UTC, before any real data was read for these tests

Owner: "build what you recommend and test other theories". So far all three runners have only run on synthetic data. No rule or bar changes.
- **How EB-1/HL-1 read prices:** the runner now asks the study's price loader for its 5-minute aggregate (`study=True`), as the live study does today, with
  its own coverage check and fall-back to raw bars. The runner as written read raw bars for every instrument, which is the load that has crashed the database.
- **CP-1's loader, not stated above:** it considers only the 2,500 names with the highest mean dollar volume over the whole period (and above 10 million
  dollars) before picking each month's 400. That uses later volume to narrow the field. Both forecasts see the same universe; read the result with that.
- **Code run:** a frozen export of commit `0aef3d7` plus the change above, because other chats are editing the shared folder.
- **Not blind in general:** the same price history has carried many earlier trials.
