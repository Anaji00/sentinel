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
