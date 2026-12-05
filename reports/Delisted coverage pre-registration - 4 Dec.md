# Delisted-company coverage probe, and the model rerun on repaired history (registered 4 December 2026 UTC)

Written before the probe fetched or counted anything. Build assignment relayed by the coordinating chat (owner: "coordinate all to build all"). Paper only,
free data only. The probe is read-only: it writes nothing to any table or Redis key.

**Seen before registering.** The existing loader (`collector-tradfi/main.py _delisted_backfill`, since 24 October) requests listed, inactive common stocks with a
plain symbol not trading today, plus bankrupt "Q" roots; its docstring says Alpaca serves history for about four in ten. P-A (29 Nov) found 636 terminal
columns in the model panel, 635 not on today's borrow list. No Form 25 count, name match or coverage figure had been computed.

## Part 1: the probe

**Departures (the denominator).** From EDGAR's quarterly `master` indexes, 2014 Q1 to the present: one row per CIK that
1. filed form `25` or `25-NSE` from 1 January 2016 to 31 August 2026 (later ones cannot yet show that trading stopped);
2. filed a `10-K`, `20-F` or `40-F` in the 730 days up to its **latest** such Form 25 (an operating company, not a fund or a note issuer);
3. has no NYSE, Nasdaq or CBOE ticker in SEC's current `company_tickers_exchange.json` (a company still listed filed the Form 25 for some other security, or
   moved exchange).
The departure date is that latest Form 25.

**Matching.** Alpaca's asset lists (active and inactive) carry names; the index carries every name a CIK filed under. Names are reduced by one fixed rule
(`shared/utils/delisting_coverage.name_key`) and matched on equality only. A listed symbol is a candidate; a five-letter OTC symbol ending in Q also offers its
root. A departure with no match counts as **not covered**.

**Covered.** A candidate symbol covers a departure if it has bars in at least 12 distinct months before the departure month, a bar in the departure month or one
of the two before it, and **no** bar from the 4th to the 12th month after. The same test is applied to (a) `daily_bars` (stored) and (b) Alpaca monthly SIP bars
from 2016, asked with `asof` = the departure date where the symbol trades again today (obtainable).

**Placebo.** The same test with every departure date moved back 24 months. It should almost never pass.

**Bars (fixed).** Yearly figures use departure years 2018 to 2025 (2016 and 2017 cannot show 12 months of earlier bars reliably, 2026 is partial).
- **Reliable:** placebo coverage below 5% of departures.
- **Coverage:** stored or obtainable is at least **70%** of departures 2018 to 2025, and at least **55%** in each of those years.
- **Something to repair:** obtainable but not stored is at least **100** departures **and** at least 5% of departures.
The rerun may proceed only if all three hold. If coverage fails, the finding is "free data cannot repair this history". If coverage holds but there is nothing to
add, the finding is "the stored history already holds what free data has". Neither is a reason to change the bars.

**Reported without a bar:** counts at each step, match rate, stored-only coverage, coverage by year, symbols reused today, unmatched examples.

**Known weaknesses, stated now.** Name matching misses renames the index does not show and merges namesakes. The 10-K rule drops companies that stopped filing
more than two years before leaving. The current-ticker rule drops a departed company whose CIK was reused by a successor. Names that never passed the model's
price and volume floor are counted although the model would never rank them, so coverage of what matters may differ.

## Part 2: the rerun (do not run unless Part 1 passes)

**Question.** Does adding the recoverable departed companies change B1's replayed result?

**Data.** The model panel as `FactorEngine._panel()` builds it, cut by `tradable_subset` (arm B0), and the same panel with the recovered symbols' daily SIP bars
(adjustment as `daily_bars`) added **from a research file only**. Nothing is written to `daily_bars`: the live model reads it. Recovered symbols are those the
probe marked obtainable and not stored, frozen as a list with its hash before any score is computed. They get price and volume features; features from other
tables are absent as the panel code leaves them. A reused symbol is stored under `SYMBOL~YYYYMM` so it never splices two companies.

**Model and book (fixed).** `lgbm_rank`, spec `monthly_daily` as in P-A, one walk-forward per arm (training changes when names are added), book S0 = B1, calendars
0, 5, 10, 15, 2, 7, 12, 17, 10 bps a side, short fee 44 bps per 21 sessions, 16.67 bps beside it. Live cross-section (no forward-price filter), returns bridged
across holes of at most 21 sessions, as P-A.

**Arms.**
- **B0:** current panel.
- **B0n (noise control):** B0 again with the model's random seed changed and nothing else.
- **R1:** repaired panel; recovered names are never shorted (not on today's borrow list), as every departed name is today.
- **R2:** R1, and a performance delisting (P-A's definition) loses a further 30% on the first session after its last bar.
- **R3 (bound, no reading):** R2 with every departed name, stored or recovered, treated as borrowable. It shows how much the short leg could depend on borrow
  history that does not exist.

**Reading.** Paired net-Sharpe differences R1 - B0 and R2 - B0, mean over the 8 calendars, with each calendar, range, count below zero, long and short legs.
A difference is material if its mean is at least **0.05** in size **and** larger than twice the size of the B0n - B0 mean. If material, every B1 backtest figure
must be restated on the repaired panel. If R1 - B0 is below that line, say the recovered names did not move B1, not that survivorship is small.
**Also reported:** recovered names entering each leg per rebuild, how many performance delistings were held, and rank IC for B0 and R1.

**Not blind:** P-A and the Phase 4 results have been seen. These are measurements: they adopt nothing, add no cell to the deflated-Sharpe count, and change no
trading, sizing or model.

**Run conditions.** Own capped container, outside 22:00 to 06:00 UTC, no other heavy job, database read month by month, exit code captured.

## Probe 1 result (run 4 December 19:54 UTC) and Probe 2 (registered after it, before Probe 2 ran)

**Probe 1, as registered:** 3,219 departures 2018 to 2025; matched 20.5%; stored 16.2%; obtainable and not stored 6; coverage 16.4% (yearly 1% to 59%);
placebo 0.1%. Verdict: **free data cannot repair this history.** That verdict stands for Probe 1.

**What was then seen (7 hand-picked cases).** TWTR, SPLK, ATVI, VMW, RHT, PXD and HES all have Alpaca monthly bars that end at their departure. All but RHT are
on neither asset list, and RHT is listed with an empty name. So Probe 1 measured the asset list's omissions, not what prices the free feed holds. This is a
fault in my design: candidates should not have come from that list alone.

**Probe 2. One change: where symbols come from.** Candidates are the Probe 1 asset-list symbols **plus**, for each departure, from SEC's submissions record
of that CIK (`data.sec.gov/submissions`):
1. the primary document names of its `10-K`, `10-Q`, `20-F` and `40-F` filings in the 730 days up to the departure date, where the name has the form
   `symbol-yyyymmdd`, `symbol-10k_yyyymmdd`, `symbol-10q_yyyymmdd` or `symbol-yyyymmddx10k` / `x10q` (symbol of 1 to 5 letters);
2. the record's own `tickers` field.
Older filing pages are fetched only when the recent page has none of those forms in the window. Departures, the covering test, the placebo and **all bars are
unchanged**. A symbol is asked as of the departure date if it trades again today.

**Also reported, no bar:** departures whose stored bars start more than 12 months after the feed's (stored, but short).

**Status of Probe 2.** It was prompted by a result, so it is not blind to Probe 1. The bars were fixed before either. Whether a passing Probe 2 opens the
rerun is the owner's call; the rerun is not run in either case.

**Expected shortfall, stated now:** before mid-2019 most primary documents are not named after the symbol, so 2018 and early 2019 may stay low.

## Probe 3 (registered 5 December 2026, 01:10 UTC, before it ran; the owner asked for it)

**Seen first, so not blind.** Both results above, Probe 2's unmatched and matched-but-uncovered examples, and one format check: the removal filings of Red Hat,
Twitter, SVB Financial and Splunk each carry a `descriptionClassSecurity` field, and Red Hat's 2018 and 2019 10-K say `under the symbol "RHT."`. No count
by security class and no yield of the new symbol source had been computed.

**Scope.** Departure years 2018 to 2025 only. Departure dates, the covering test, the placebo and the bars are **unchanged** (placebo below 5%; coverage at
least 70% overall and 55% in each year; obtainable and not stored at least 100 departures and 5%, now of the stock departures).

**Change 1: the denominator counts stock issuers.** For each departure, every `25` / `25-NSE` of that CIK filed in the 30 days up to and including the latest one
is read. A class description is split into clauses at commas, semicolons and "and". A clause is **equity** if it names common stock, common shares, ordinary
shares, American depositary, capital stock, common units, shares of beneficial interest or class A/B/C stock or shares, and does not also name a warrant, right,
note, debenture, preferred or convertible. A departure is **dropped** only if at least one filing states a class, no stated class has an equity clause, or the
CIK's SEC record gives SIC code 6770 (blank check). A departure whose filings state no readable class **stays in** (this cannot flatter coverage); its count is
reported.

**Change 2: one more symbol source,** used for stock departures that Probe 2's symbols leave uncovered: the main document of the latest `10-K`, `20-F` or `40-F`
filed in the 730 days up to the departure. A symbol is taken from (a) the phrase `under the [ticker | trading | stock] symbol[s]` followed by 1 to 5 capitals
(optionally `.X`), quoted or not, or (b) the inline XBRL field `dei:TradingSymbol`. At most the first three distinct symbols per document.

**Verdict.** Stock departures, all three symbol sources. Also reported without a bar, so each change can be seen alone: all departures and stock departures, each
with Probe 2's symbols and with all three.

**Stopping rule.** This is the last probe of this series. If it fails, the finding stays "free data, as probed, cannot repair this history", and no further
denominator or symbol change is registered under these bars. If it passes, whether the rerun (Part 2) is run is still the owner's call.

**Known gaps that remain.** Banks that file with their bank regulator instead of SEC are absent. Reorganisations whose ticker kept trading stay in the
denominator and count against coverage.

**Run conditions.** Own capped container; no database read before 06:00 UTC on 5 December (the nightly model run is using the database); SEC requests through
`sec_slot()` with an extra pause so the live collectors keep their share.
