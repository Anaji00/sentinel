# Alternative data: registered test results - 3 Dec 2026

Tests as written in `Alternative data pre-registration - 2 Dec.md` (with Amendment 1, a mapping fix made before any run). Script:
`scripts/study_altdata.py`, run once on 3 Dec in its own container; prices to 2 Dec.

## None of the five passed

| Test | Feature | Sample | Result | Needed | Smallest effect it could detect | Verdict |
|---|---|---|---|---|---|---|
| T-A | Census retail sales by kind of store -> retail and restaurant stocks, next 21 sessions (point in time) | 52 releases, median 136 names | mean rank correlation **-0.029**, t -1.67; halves -0.051, -0.006; top-minus-bottom third -0.90% (t -1.65) | >= +0.02, t >= 2.6 | 0.044 | **Fail** (wrong sign, not significant) |
| T-B | Global chokepoint transits by vessel class -> shipping stocks, next week (revised history) | 915 group-weeks, 305 weeks, Jan 2021 - Nov 2026 | +0.02% per standard deviation, t 0.10; halves -0.23%, +0.15% | t >= 2.6, both halves positive | 0.50% | **Fail** |
| T-C | Change in NY Fed supply-chain pressure, as first published -> retailers against SPY, 21 sessions | 54 vintages | +0.43% per standard deviation, t 0.87 (registered sign negative); halves +0.79%, -0.35% | t <= -2.6 | 1.28% | **Fail** |
| T-D | US port container imports, year on year -> retailers against SPY, 21 sessions (revised history) | 81 months | +0.22% per standard deviation, t 0.41; halves +0.06%, +0.74% | t >= 2.6 | 1.43% | **Fail** |

Also reported for T-A: without removing the price controls, rank correlation -0.037, t -2.04. It is below the bar, of the opposite sign to the one
registered, and one of several figures looked at, so it is not evidence of a reversal.

## What this does and does not show

- No tested alternative-data feature adds to price in these samples. Nothing is proposed for the model, alerts or trading.
- These are small samples. T-C and T-D could only have seen an effect above about 1.3% a month; "not found" is not "absent".
- T-A has only about a dozen distinct signal values per release (one per kind of store), so its 136 names carry far less information than the count suggests.
- T-B and T-D use history the IMF has since rewritten; even a pass could not have promoted them.
- All use today's company list and industry codes (survivorship).
- Not tried: other horizons, other mappings, other transforms. Trying them now and reporting the best would be the search the registration exists to prevent.

## T-E, Wikipedia attention -> next week (Amendment 2; run 3 Dec after the history load): **Fail**

800 companies, 2.16 million daily rows from Jan 2019, 360 signal weeks from Jan 2020, median 678 names a week.

| | Result | Needed |
|---|---|---|
| Mean rank correlation after price and volume controls | +0.0007, t 0.21 | >= +0.01, t >= 2.8 |
| Halves | +0.0037, -0.0022 | both positive |
| Top minus bottom tenth, per week | +0.09% (t 1.23) | >= 0.20% |
| Without the controls | +0.0008, t 0.19 | reported only |
| Smallest correlation it could detect | 0.0099 | |

Unlike the other four, this test had the size to see an effect of the registered minimum, and found essentially none: in this universe, rising
Wikipedia attention says nothing useful about the next week once price and volume are known (or even without them). The universe is the 800 most
traded mapped companies, so it does not speak to small stocks, where the attention literature places the effect.

## T-F to T-I (Amendment 3; run once on 3 Dec, evening): **all four fail**

Bar: |t| >= 2.9, registered sign, both halves.

| Test | Feature | Sample | Result | Smallest effect it could detect |
|---|---|---|---|---|
| T-F | npm downloads, year on year -> 13 software stocks, next week | 308 weeks | mean rank correlation -0.002, t -0.09; halves +0.017, -0.020 (needed >= +0.03) | 0.048 |
| T-G | Indeed job postings -> retailers vs SPY, 21 sessions (revised) | 68 months | -0.30% per standard deviation, t -0.74 (registered positive); halves -0.19%, +0.84% | 1.18% |
| T-H | Truck crossings -> trucking and rail vs SPY, 21 sessions (revised) | 82 months | -0.51% per standard deviation, t -1.63 (registered positive) | 0.91% |
| T-I | Drought, change on a year earlier -> 10 farm-linked stocks vs SPY, next week | 360 weeks | +0.30% per standard deviation, t 2.11 (registered negative); halves +0.44%, -0.06% | 0.42% |

T-I leans the opposite way to the one registered, below the bar and only in the first half: not a finding. **Nine tests, nine fails.**
