# Alternative data: tests registered before any return was looked at - 2 Dec 2026

Written after checking source formats, row counts and release dates, and which tickers have daily bars. No feature had been compared with any return.
Script: `scripts/study_altdata.py`. Nothing here changes the live model, alerts or trading whatever the result.

## Common rules

- Prices: `daily_bars` (split and dividend adjusted), loaded for the needed tickers only. Entry and exit at closes.
- Thresholds: four primary tests, so each needs **|t| >= 2.6** (about 0.05/4 two-sided at these sample sizes), the **registered sign**, and the
  **same sign in both halves** of its sample. A significant result of the wrong sign is reported and does not pass.
- Each test reports its sample size and the smallest effect it could have detected (`2.6 x standard error`). "No effect found" in a small sample
  is not "no effect".
- Known limits for all: today's company list (survivorship), today's SIC codes.

## T-A. Census retail sales by kind of business -> retail and restaurant stocks (primary, point-in-time)

- Data: the Census advance-release files as published (`rsYYMM.xlsx`). A release is used only if its file date is 10 to 75 days after its month end;
  the file date is the date it was known.
- Mapping: stock SIC code -> NAICS category (`shared/utils/altdata_map.py`, fixed before the run).
- Signal: category seasonally adjusted year-on-year growth minus total retail and food services growth, both from the same release; the advance
  month, or the preliminary prior month where the release prints no advance figure for that category.
- Universe at entry: mapped tickers with close >= $3 and median 63-session dollar volume >= $2m.
- Entry at the close of the first session after the release date; hold 21 sessions. Outcome: stock return minus the universe mean.
- Statistic: per release, the rank correlation between the signal and the outcome **after removing the cross-sectional fit on the stock's 21-session
  return and 12-1 month momentum** (so it must add something beyond price). Mean over releases, with a Newey-West t (1 lag).
- Pass: mean rank correlation >= +0.02, t >= 2.6, both halves positive, at least 30 releases.
- Also reported, not deciding: raw rank correlation; top-minus-bottom third spread in percent.

## T-B. PortWatch global chokepoint transits by vessel class -> shipping stocks (revised data)

- Groups: tankers FRO STNG DHT TNK INSW NAT; dry bulk SBLK GNK; container ZIM DAC CMRE MATX.
- Signal per group and week: log of (mean daily transits of that vessel class over all 28 chokepoints, 28 days ending the previous Sunday) over the
  same window 364 days earlier, standardised on that group's earlier weeks only (at least 52).
- Entry at Wednesday's close (the release is Tuesday), exit the next Wednesday. Outcome: group equal-weight return minus SPY.
- Statistic: pooled slope of the outcome on the signal, controlling for the group's prior 21-session return over SPY, standard errors clustered by week.
- Registered sign: positive. Pass: t >= 2.6, both halves positive.
- **Cannot promote.** The history is revised (see the feasibility report). A pass would only justify a forward test on rows collected from now on.

## T-C. NY Fed supply chain pressure, as first known -> retailers against SPY (point-in-time, small sample)

- Signal per vintage: the newest month's value minus the month before it, both from that vintage.
- Known on the 6th weekday of the vintage month (the Fed states the 4th business day; two days of margin). Entry at that close, 21 sessions.
- Outcome: T-A's universe equal-weight return minus SPY.
- Statistic: slope of outcome on signal, Newey-West t (1 lag). Registered sign: negative. Pass: t <= -2.6, both halves negative, at least 30 vintages.
- About 50 observations: only a large effect is detectable.

## T-D. US port container imports -> retailers against SPY (revised data)

- Signal per month: log of (container import tonnage summed over the 15 collected US ports, 28 days ending 10 days before entry) over the same window
  364 days earlier.
- Entry at the close of the first session on or after the 15th of each month, 21 sessions. Outcome: as T-C.
- Statistic: slope, Newey-West t (1 lag). Registered sign: positive. Pass: t >= 2.6, both halves positive. **Cannot promote** (revised data).

## After the results

A pass on T-A or T-C earns a proposal to the owner for a model trial; nothing is wired in without their approval. A pass on T-B or T-D earns only a
forward test. A fail is reported and the feed stays as context on the dashboard.

## Amendment 1 (3 Dec, before any test was run)

Department stores (SIC 5311) were mapped to NAICS 4521. Releases from 2025 on print them as 4522, so the code list now reads 4521, then 4522. Found
while fixing two unreadable spreadsheets; no feature had been compared with any return.

## Amendment 2 (3 Dec): T-E, Wikipedia attention, registered before any page-view history was fetched

Added after wider research (`reports/Alternative data research - wider - 3 Dec.md`). Only the source's availability was probed (a few days of one
article). Because it is a fifth test added later, its bar is **|t| >= 2.8**.

- Data: Wikimedia daily page views by people (`user` agent class, CC0), from 1 Jan 2019. Article for each ticker from Wikidata (NYSE or Nasdaq
  listing with no end date, English article; tickers pointing at two articles are dropped). The 800 mapped tickers with the highest median dollar
  volume over the 63 sessions before 3 Dec 2026. That choice uses today's liquidity and listings (survivorship and some look-ahead in membership).
- Signal, each Friday close: log of (mean daily views over the 7 days ending that Wednesday + 1) over (median daily views of the 56 days before
  those + 1). The median must be at least 20 views.
- Universe at entry: close >= $5, median 63-session dollar volume >= $5m, at least 100 names that week.
- Outcome: return to the next week's last close, minus the universe mean, **after removing the fit on the past 5-session return, 12-1 momentum and
  abnormal dollar volume (5-session mean over 63-session median)**, so it must add to price and volume.
- Sample: signal weeks from January 2020. Statistic: weekly rank correlation, mean with a Newey-West t (1 lag).
- Registered sign: positive (rising attention, higher next week), following the 2024 Economics Letters result.
- Pass: mean rank correlation >= +0.01, t >= 2.8, both halves positive, and top-minus-bottom tenth of the residual outcome at least 0.20% a week
  (a rough round-trip cost). A significant negative result is reported as a reversal and does not pass.

## Amendment 3 (3 Dec, evening): four more feeds, registered before their history was fetched

Only each source's address, format and a few rows had been seen. With nine tests in all, these four need **|t| >= 2.9**, the registered sign and
the same sign in both halves. Script: `scripts/study_altdata.py --test series`.

- **T-F, npm downloads -> software stocks (point in time).** Companies and packages fixed in `shared/utils/altdata_series.py`. Each Friday: log of
  (downloads, 28 days ending Wednesday) over (the same 364 days earlier), minus the week's median. Outcome: next week's return minus the group
  mean, after the fit on the past 5-session return and 12-1 momentum. Weekly rank correlation, Newey-West (1 lag), weeks from 2021. Positive.
  Pass also needs mean >= +0.03. About a dozen names: only a large effect is detectable.
- **T-G, Indeed US job postings -> retail and restaurant stocks against SPY (revised history, cannot promote).** On the first session on or after
  the 15th: log of the mean total-postings index over the 28 days ending 10 days earlier over the same 364 days before. 21 sessions. Positive.
- **T-H, BTS truck crossings -> trucking and rail stocks against SPY (revised history, cannot promote).** Month m treated as known on the first
  session 75 days after its first day. Signal: log of US inbound truck crossings of month m over the same month a year earlier. 21 sessions. Positive.
- **T-I, US drought -> farm-linked stocks against SPY (point in time).** Each Friday: share of the contiguous US in severe drought or worse (D2+) on
  that week's map minus the share 52 weeks earlier. Outcome: next week, group equal weight minus SPY. Slope, Newey-West (1 lag), weeks from 2020.
  Negative.
