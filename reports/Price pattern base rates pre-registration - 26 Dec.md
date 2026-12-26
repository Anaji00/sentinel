# How often do stocks fall after a gap, a jump or a volume spike? Pre-registration, 26 December 2026

Written before any count was read. The owner asked for sayings of the kind "88% of stocks drift down after a gap up of x". Papers give the direction;
this counts it on the platform's own `daily_bars` (from January 2016, delisted names included), so a page or an alert can state a rate that is true here.
Read only. Script: `scripts/study_price_base_rates.py`. Nothing live reads the result.

**Which days.** A company's stock (no funds) that closed at $5 or more the day before and traded at least $5M a day over the 20 sessions before. "Large" is
$50M or more. Days that look like an unadjusted split, bars with an open outside their own range, and the first day back after a week without a price are left out.

**What is measured.** From the close of the day itself to the close 1, 5 and 20 sessions later: how often the stock was lower, how often it did worse than
SPY, the median against SPY, and the mean against the average eligible stock of the same day. A stock that stopped trading earns its last price. For
gaps, also the open to the close of the same day. A single gain counts for at most +100% in a mean.

**Patterns.** Gaps of 2-5, 5-10, 10-20 and 20%+ either way, and whether a 5% gap held; days of 5-8, 8-15 and 15%+; three times usual volume on an up, down
or flat day; a 25% week; five days in a row; a first new 52-week high or low; a second 8% fall in six weeks (as in `rule_trial_second_leg`); the seven
trend labels of the stock page, exactly as coded; days to cover of 5 and 10; the page's insider clusters, dated when filed. The 5% gaps and 8% days are
also split by whether the company filed earnings, another 8-K, or nothing between the closes. The split uses only years with at least 30,000 stored 8-K rows.

**When a pattern counts as real ("supported").** All of: false-discovery rate of 0.10 over every cell in the run; at least 100 separate days; the same sign before
and after 1 July 2021; a mean difference larger than 0.20%, the cost of a round trip. The t is on daily means (Newey-West), so a day with 500 gaps counts once.

**Expected from the papers.** Falls after jumps without news reverse; moves with news carry on; high volume helps; days to cover hurts; the largest
one-day winners do worse after. After 2006 most are weaker in large stocks.

**What follows.** A supported pattern may be shown as a base rate, with its count and dates. An unsupported one may be shown only as "no reliable difference".
Neither becomes a trade, a score or an alert without its own registration. The lean's votes are the owner's to change (a change starts a new `LEAN_VERSION`).

**Known limits.** Free consolidated bars; the delisted list is incomplete, so the worst outcomes are under-counted; no 8-K stored is not proof of no news;
no borrow costs; the patterns overlap; the thresholds are round numbers and are not tuned afterwards.

## Correction before the second run (26 December 2026, after the first run was partly read)

The first run (commit 3cdf1a5) has a fault, so its figures are not used. The $5 floor was applied to stored prices, which are adjusted for later splits. A
$0.50 stock that later did a 1-for-100 reverse split reads $50 and passed; a winner that later split 10-for-1 could fail. Both let the future choose the
sample, and both push the later returns down. The registered rule ("closed at $5 or more the day before") does not change; it is now applied to the
price of the day, rebuilt from the vendor's split list.

Two additions, made after seeing the first run and so not part of the original registration:

- **Equally volatile stocks.** Each pattern is also compared with eligible stocks of the same day whose daily volatility over the 60 sessions before was in
  the same of six bands (under 1.5%, 2.5%, 3.5%, 5%, 8%, and above). A stock that jumps 15% is usually a volatile one, and volatile stocks do worse anyway. A pattern
  is called a pattern only if it also clears this: |t| of 3 or more and the same sign in both halves. "Supported" alone keeps its registered meaning.
- **How much the fault matters.** Stock-days that pass a $3 or $5 floor only on the adjusted price, and only on the price of the day, are counted
  apart. The stock model applies a $3 floor to the same adjusted prices (`factor_model.MIN_PRICE`), so this also measures that.

## The stock model's price floor (registered 26 December 2026, before this count was run)

`STUDY=model_floor`, same script, read only. The monthly model's universe is rebuilt twice for every session: the $3 floor on the stored close, as
`factor_model.tradable` applies it, and on the price of that day. Both keep the 1,000 most traded stocks. Reported: how many stock-days a year each rule alone
lets in, what those stocks did over the next 21 sessions, and how far the floor moves the average return of two plain rankings the model also uses
(12-month momentum without the last month, 60-day volatility). It does not refit the model.

Rule: if the floor moves neither ranking's top-less-bottom spread by 0.10% or more per 21 sessions, the flaw is recorded as immaterial and the model stays as it
is. If it moves one by that much, a full refit on the price of the day is proposed to the owner. The floor itself changes only with the owner's yes.

## Results of the corrected count (run 26 December 2026, 09:34 to 09:39 UTC, on NAJITOP)

7,531 stocks, 1,834 no longer listed, 4 January 2016 to 24 December 2026, 109 patterns. "Against alike" is the mean against equally volatile stocks of the same day,
with its t and its value before and after 1 July 2021. Twenty sessions unless stated.

| Pattern | Cases | Fell | Against alike | t | Before / after |
|---|---|---|---|---|---|
| Any stock | 5.85M | 46.8% | | | |
| Gap up 5-10% | 38,885 | 48.3% | -0.67% | -2.7 | -0.24 / -1.07 |
| Gap up 10-20% | 8,695 | 52.2% | -3.39% | -7.9 | -1.38 / -4.93 |
| Gap up 20%+ | 2,575 | 58.3% | -6.93% | -8.1 | -6.50 / -7.16 |
| Gap up 5%+, earnings | 10,669 | 45.1% | +0.19% | 0.8 | -0.25 / +0.58 |
| Gap up 5%+, other 8-K | 2,776 | 52.8% | -2.78% | -4.6 | -2.31 / -3.06 |
| Gap up 5%+, no 8-K | 36,710 | 50.5% | -2.47% | -8.0 | -1.41 / -3.44 |
| Gap down 5%+, earnings | 10,048 | 50.3% | -0.03% | -0.1 | +0.16 / -0.18 |
| Gap down 5%+, other 8-K | 2,541 | 53.7% | -3.31% | -5.0 | -1.07 / -4.71 |
| Gap down 5%+, no 8-K | 34,365 | 48.1% | -3.55% | -9.9 | -1.98 / -4.91 |
| Day up 15%+ | 15,219 | 54.4% | -4.85% | -11.2 | -3.58 / -5.82 |
| Day down 15%+ | 13,051 | 53.3% | -5.28% | -9.7 | -2.55 / -7.27 |
| Volume 3x+, up day | 37,193 | 49.4% | -1.24% | -6.3 | -0.85 / -1.62 |
| Second 8% fall in six weeks | 42,450 | 51.4% | -3.22% | -8.0 | -1.39 / -4.77 |
| Page label: breakout_accumulation | 25,685 | 49.3% | -0.13% | -0.5 | +0.02 / -0.27 |
| Page label: uptrend_steady | 471,829 | 48.5% | -0.19% | -1.0 | -0.38 / 0.00 |
| Page label: distribution_breakdown | 24,424 | 45.0% | +0.23% | 0.7 | +0.44 / +0.05 |
| Page label: downtrend_steady | 343,711 | 45.3% | +0.03% | 0.2 | +0.28 / -0.21 |
| Page label: parabolic_exhaustion | 26,652 | 54.9% | -3.00% | -6.5 | -2.47 / -3.47 |
| Insider cluster buying | 2,007 | 47.2% | +0.29% | 0.8 | +0.22 / +0.35 |
| Insider cluster selling | 20,234 | 47.0% | +0.14% | 0.8 | +0.27 / 0.00 |
| Days to cover 5+ | 71,700 | 46.6% | +0.53% | 4.7 | +0.68 / +0.44 |
| Days to cover 5+, large stocks | 33,966 | 46.3% | +0.24% | 2.0 | +0.56 / +0.02 |

- The highest share of falls in any pattern was 58.3%. Nothing is near 88%.
- Large moves lag in both directions unless earnings came with them. After earnings there is no drift either way.
- Of the seven trend and insider labels that vote in the stock lean, only `parabolic_exhaustion` clears the bar, and its vote (-8) is the smallest.
- The expected fall after days to cover of 5 or more did not appear; the sign is the other way. No vote is supported in either direction.
- The adjusted-price floor matters across all stocks: names that pass $3 only on the adjusted price (85,684 stock-days) earned 7.28% less than other stocks over 20 sessions,
  and 4.68% less than equally volatile ones (t -6.2). Names it wrongly leaves out (6,849) earned 1.53% more. How many reach the model's 1,000 names: next section's count.

## Company filings and the five-day swing (registered 26 December 2026, before this count was run)

`STUDY=filings`, same script, same days, floors and horizons, read only. Two questions.

**What follows each kind of 8-K.** One pattern per item number the platform labels (`shared/utils/filing_items.py`). An item filed on the same session as a results
release (2.02) is left out, so the release does not stand in for it. The bar is the one above: false-discovery rate 0.10 over the cells of this run, 100 separate days, the same
sign in both halves, more than 0.20%, and |t| of 3 or more against equally volatile stocks. Expected from papers: falls after 4.01 (auditor change), 4.02, 3.01, 3.02 and 1.05;
nothing reliable after 1.01, 5.02, 7.01 or 8.01. This repeats part of `Event backtest scope.md`, where 4.01 failed in liquid stocks and 3.01 and 3.02 held at 30 days,
so it is a check with a stricter comparison and not independent evidence. Reverse splits from the vendor's list are
counted beside them, from the session after they take effect, because only then is the price of the day before in new shares; expected: falls. Late-filing notices are not
in it: the daily list of them has been read only since 24 December 2026.

**Does the page's five-day swing hold?** The stock page shows a range from 20 days of realised volatility and, where there is one, the options' own. Past option
prices are not stored for this, so only the realised part is graded: the share of stock-days whose close five sessions later was inside one such move, by volatility band, and
the multiple that would have held 68% and 90%. A normal distribution holds 68%. Rule: if the share is outside 63 to 73% overall, or outside 58 to 78% in any
band, a corrected multiple is proposed; otherwise the page may state the share. The hand-set widening for skew and crises is not graded by this and stays called an estimate.

## Results: the stock model's price floor (run 26 December 2026, 16:12 to 16:15 UTC)

The rule is met: one ranking moves by 0.10% or more, so a full refit on the price of the day is proposed to the owner. The floor has not been changed.

| Mean return over 21 sessions | Floor on the stored close (now) | Floor on the price of the day | Difference | t |
|---|---|---|---|---|
| Momentum, top less bottom tenth | 1.340% | 1.281% | +0.059% | 1.6 |
| Volatility, low less high tenth | 0.958% | 0.817% | +0.140% | 2.9 |
| All 1,000 names | 0.915% | 0.930% | -0.015% | -3.0 |

- 5,857 of 2.49M stock-days are in the 1,000 only because of a later split (0.24%, most in 2020 and 2021). They earned 7.9% less than the rest over 21 sessions (t -4.1).
- 521 stock-days are wrongly left out. They earned 6.5% more, but on 498 days with t 1.2, so that is not reliable.
- The fault is in the history the model learns from and is tested on. Today's prices have no later split yet, so today's universe is right.

## Results: company filings and the five-day swing (run 26 December 2026, 16:15 to 16:20 UTC)

Mean against equally volatile stocks over 20 sessions unless stated. "Passes" needs every condition above, including |t| of 3 and the same sign in both halves.

| Filing | Cases | Fell | Against alike | t | Before / after July 2021 | Passes |
|---|---|---|---|---|---|---|
| 3.02 unregistered share sale | 3,179 | 55.3% | -2.09% | -4.7 | -1.09 / -2.86 | yes |
| 3.02, large stocks | 1,523 | 53.6% | -2.26% | -3.7 | -0.93 / -3.05 | yes |
| 1.01 material agreement | 24,452 | 48.0% | -0.41% | -4.0 | -0.23 / -0.58 | yes |
| 1.01, large stocks | 11,808 | 47.0% | -0.50% | -3.3 | -0.15 / -0.84 | yes |
| 1.02 agreement ended, 5 sessions | 2,446 | 50.0% | -0.46% | -3.0 | -0.75 / -0.20 | yes, barely |
| 8.01 other event | 42,935 | 47.5% | -0.39% | -5.0 | -0.38 / -0.39 | yes |
| 7.01 disclosure | 38,154 | 47.9% | -0.29% | -3.1 | -0.26 / -0.32 | yes |
| Reverse split | 188 | 68.1% | -11.88% | -3.4 | +2.49 / -16.16 | no: the halves disagree |
| 3.01 delisting notice | 460 | 53.5% | -2.17% | -1.5 | +0.03 / -3.71 | no |
| 4.01 auditor change | 572 | 55.8% | -1.04% | -1.1 | -1.21 / -0.95 | no |
| 4.02 accounts withdrawn, 1 session | 117 | 54.7% | -1.37% | -2.8 | -1.54 / -1.25 | no |
| 1.05 cyber incident | 27 | 48.1% | -0.64% | -0.4 | none before | no, too few |
| 5.02 officer change | 37,458 | 47.4% | -0.06% | -0.8 | +0.05 / -0.16 | no |
| 2.02 results | 73,513 | 46.0% | -0.01% | 0.0 | 0.00 / -0.01 | no |

1.01 in large stocks also passes at five sessions (-0.23%, t -3.1). Nothing else passes at any horizon.

- Expected and found: share sales. Expected and not found: auditor changes, withdrawn accounts, delisting notices and cyber incidents. Not expected and found: small lags after 1.01, 7.01 and 8.01.
  These are averages of 0.3 to 0.5% over a month, near the cost of trading them, and items often come in the same filing, so they are not separate effects.
- The delisting notice held in `Event backtest scope.md` and does not hold against equally volatile stocks here. The two tests differ in universe, comparison and horizon.
- Reverse splits have the highest share of falls of any pattern counted here (68.1%), above the 58.3% of the first count. It fails the registered bar and 188 cases is few.

**The swing.** Overall 69.9% of closes were inside one usual move (normal: 68%), with 14.1% below and 16.0% above. By daily volatility, from calmest to wildest band: 65.6, 69.0, 71.1, 73.1, 75.6
and 81.5%. The wildest band (over 8% a day, 2% of stock-days) is outside 58 to 78%, so by the rule a corrected multiple is proposed: 0.68 for that band. The others pass.
This grades the realised part only, not the options part or the hand-set widening.

## Refit of the stock model with the floor on the price of the day (registered 26 December 2026, before any run)

`scripts/study_model_floor_refit.py`, on a copy, read only. The section above showed that the floor moves a simple ranking. This asks whether it moves the model.

**What is fitted.** The live panel, loaded by the live code, and one set of features. Two versions differ only in which names are eligible on each day: the $3 floor on the stored
close (today), and on the price of that day. Every live candidate is walked forward on the live monthly calendar in both. The model the live run chose last is also
scored on every session, and the B1 book rule is simulated net of costs on the eight calendars every monthly trial uses (offsets 0, 5, 10, 15, 2, 7, 12, 17).

**Chance.** A refit moves a little whatever is changed. Five placebos drop as many stock-days as the correction does, from random other names on the same days. At least three must finish; a fourth or fifth is
left out only for lack of time, and never after its result is seen.

**Rule.** The flaw is material to the model if either holds:

- the mean change in net Sharpe over the eight calendars is 0.05 or more either way, with the same sign in at least six, and larger than the change of every placebo;
- the chosen model's verdict on the first four gates (rank correlation, its t, share of good folds, net Sharpe) differs between the two on the live calendar.

If material, moving the live floor to the price of the day is proposed to the owner, whichever way the figures move. If not, the flaw is recorded as immaterial and the
model stays as it is. A better figure is not a reason to change it, and the size of the change is not tuned.

**Limits.** The deflated Sharpe gate is not recomputed, because it needs all twelve live trials. The names that enter only through the floor are few (0.24% of stock-days), so a
small change is likely. The delisted list is incomplete, as in every other trial of this model.
