# OSINT trial features: registration (5 December 2026, about 20:10 UTC)

Quant-research, at the coordinating session's request. Written **before any return was read** for either feature: `scripts/audit_osint_alpha.py` has not
been run for this note and no price was joined to these values. At writing, each feature holds one date (5 December, a Saturday): `osint_fedreg_exposure_5d`
83 tickers, `osint_litigation_shock_5d` 5 tickers.

## Why a separate registration
The audit script's own bar (30 observations, a cross-section of 5, 3 folds, t of 2, no count of dates) could call a feature "promote" or "retire" on a few
days of data. **Its verdicts on these two features do not count.** Only the readings below do.

## Shared terms
- **Forward only:** feature dates from 5 December 2026. Values are not back-filled for this test. If a stored value is later recomputed, the first value
  written is the one used; whether first values are preserved has not been checked and must be checked before the reading (if not, snapshot them).
- **Timing:** a value dated day d is used from the **first session after d** (entry at that session's close), held 5 sessions. Weekend and holiday dates
  roll to the next session, and two dates rolling to one session keep the later value.
- **Return:** the stock's 5-session return less its 126-session beta times SPY's, betas from data up to the entry.
- **Names:** point-in-time trailing dollar volume of at least $3m a day; no index funds.
- **No early look:** counts of dates, names and coverage may be read at any time; returns only at the reading.
- **Multiple testing:** two tests, Benjamini-Hochberg at q 0.10 across them; each counts as one new trial.

## F: `osint_fedreg_exposure_5d` (rank test)
- **Question:** among names with a value, does a higher value go with a different 5-session return? Two-sided (no direction is claimed in advance).
- **Statistic:** Spearman rank correlation per date, dates with at least **30** valued names; then non-overlapping 5-session blocks (every fifth
  session from the first), t over blocks.
- **Sample:** at least **25 blocks** (about 126 sessions).
- **Bar (all):** absolute mean correlation at least 0.025, absolute t at least **2.5**, the same sign in both halves.

## L: `osint_litigation_shock_5d` (event study, because about 5 names a day cannot be ranked)
- **Event:** a name's value is above zero and it had none on the previous 5 sessions (one event per name and episode).
- **Question:** is the mean 5-session beta-adjusted return after the event different from zero? Two-sided.
- **Statistic:** mean over events, t clustered by entry date.
- **Sample:** at least **100 events on at least 40 dates**.
- **Bar (all):** absolute mean at least 50 bps, absolute t at least **2.5**, the same sign in both halves.

## Reading dates
Not before **1 June 2027** for either, and not before the sample is reached. If the sample is not reached by 31 December 2027, report "not judgeable".

## What a pass would mean
Nothing live. A passing feature may be proposed as a model input through the existing walk-forward gate, with the owner's approval; sizing and the book are
unaffected by this file.
