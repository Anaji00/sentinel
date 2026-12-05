# Delisted-company coverage probe: results (4 December 2026 UTC)

Rules: [Delisted coverage pre-registration - 4 Dec.md](Delisted%20coverage%20pre-registration%20-%204%20Dec.md). Read-only: no table or Redis key was written.

## Verdict

**Free data, as probed, cannot repair this history. The model rerun was not run.** Both probes fail the registered coverage bar (70% of departures,
2018 to 2025, and 55% in each year).

| | Probe 1 (asset lists) | Probe 2 (asset lists + SEC filing symbols) | Bar |
|---|---|---|---|
| Departures 2018 to 2025 | 3,219 | 3,219 | |
| Matched to a symbol | 661 (20.5%) | 2,044 (63.5%) | |
| Covered by stored bars | 523 (16.2%) | 858 (26.7%) | |
| Obtainable, not stored | 6 (0.2%) | **694 (21.6%)** | at least 100 and 5%: Probe 2 passes |
| Covered, stored or obtainable | 16.4% | **48.2%** | 70%: **fails** |
| Placebo (dates moved back 24 months) | 0.1% | 0.3% | below 5%: passes |

Probe 2 by departure year:

| Year | Departures | Matched | Stored | Obtainable, not stored | Covered |
|---|---|---|---|---|---|
| 2018 | 296 | 95 | 3 | 63 | 22% |
| 2019 | 322 | 128 | 32 | 57 | 28% |
| 2020 | 269 | 205 | 142 | 30 | 64% |
| 2021 | 292 | 237 | 178 | 23 | 69% |
| 2022 | 470 | 334 | 158 | 116 | 58% |
| 2023 | 617 | 383 | 112 | 203 | 51% |
| 2024 | 476 | 322 | 91 | 128 | 46% |
| 2025 | 477 | 340 | 142 | 74 | 45% |

Also: 1,836 departures got a symbol from filings; 251 departures have stored bars that start more than 12 months after the feed's (stored, but short);
2,174 of 2,629 symbols not reused today were served bars; 230 symbols trade again today; no symbol was refused. Over all departure years there are 797
recoverable entries (list SHA-256 `5bef8a7113c790cf50e39a7248062b582eff82190d73923940e305bdfae1a3c3`).

## What this establishes

- **The existing delisted loader has a blind spot.** It takes symbols only from Alpaca's asset lists. Twitter (TWTR) is on neither list, yet the feed serves
  its bars and `daily_bars` does not cover its departure. 694 departures of 2018 to 2025 are in that position.
- **The shortfall is not shown to be missing prices.** Of 1,552 covered departures, all are among the 2,044 matched; 1,175 departures got no symbol at all, and
  nothing was asked of the feed for them. Red Hat (2019) is one: its bars exist, but it has an empty name on the asset list and its filings do not name the symbol.

## Limits (seen after the run; no bar was changed)

- The denominator includes companies the model would never rank: debt-only subsidiaries filing a Form 25 for notes (for example American Express Credit,
  Caterpillar Financial), blank-check shells, and reorganisations whose ticker kept trading (the covering test rejects those). This pushes coverage down.
- It also misses some real failures: Signature Bank and First Republic are not departures here (not found by the SEC filing rules).
- Probe 2 was registered after Probe 1 and seven hand-picked cases had been seen. It is not blind.
- Name matching is equality only; no figure for wrong matches beyond the placebo.

## Not done

- The rerun (arms B0, B0n, R1, R2, R3) and its research-file panel loader.
- No change to `collector-tradfi`: adding the filing-symbol source to the loader would change what the live model trains on, so it needs the owner's decision.
- A third symbol source or a narrower, equity-only denominator would need a new registration before running.

## Files and checks

New and uncommitted: `shared/utils/delisting_coverage.py`, `scripts/probe_delisted_coverage.py`, `tests/test_delisting_coverage.py` (10 pass, ruff F,E9 clean),
the registration and this file. Guard tests run after the first build: 776 passed, 2 failed in frontend checks on other chats' uncommitted edits; not rerun
after the Probe 2 edits, and the full suite was not run. Nothing deployed, migrated or committed.
