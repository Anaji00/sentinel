# Wider stock card, 17 December 2026

Asked for on 17 December: "expand metrics gathered, gather literally everything allowable" for the stock numbers card
(reports/Trader numbers view - proposal - 16 Dec.md). Everything below comes from free data Sentinel already collects or
from SEC filings it already reads; no new source, no paid feed and no model call.

## What the card adds

**From SEC filings** (shared/utils/valuation_more.py; 20 more line items stored by the company-facts collector, which
re-reads every filer once):

- How it runs: research, overheads and capital spending as shares of revenue, capital spending against depreciation,
  money spent buying companies, sales and gross profit per dollar of assets, return on assets, days to collect, days of
  stock, days to pay, the cash cycle, tax rate paid, interest rate on debt, prepaid revenue growth, contracted backlog
  (remaining performance obligations), its growth and its size in years of revenue.
- Balance sheet: book value, book without goodwill, book per share, price to book and to tangible book, goodwill and
  intangibles as a share of assets, debt to equity, liabilities and cash as shares of assets, quick ratio.
- Returned to holders: dividend yield, buybacks less new shares as a yield, dividend per share, dividends as a share of
  profit, dividends and buybacks as a share of free cash, share-count change over a year (split-guarded).
- Accounting risk scores for non-financial companies: Altman Z (1968 zones 1.81 and 2.99) and the Beneish 8-variable
  M-score (warning above -1.78). Shown as prompts to read the accounts, not findings.
- A bank's own ratios in place of enterprise value: net interest income on assets, efficiency ratio, loans to deposits,
  loan-loss provision to loans, equity to assets, and insurance premiums earned.

**From market data already stored** (shared/utils/stock_context.py):

- Who is short: short interest against all shares, days to cover, change since the last report and over three months,
  borrow fee and the month's highest, shares left to borrow, share of volume sold short (last week against 60 days),
  failed deliveries over 30 days, and days on the Reg SHO threshold list.
- Who owns it: 13F institutions (only filings public by the card's day), holders and shares quarter on quarter, funds
  from N-PORT.
- Insiders: open-market buying and selling over a year from Form 4 (the stored bulk file runs to the last quarter, so
  the card says "to" its date), and Form 144 planned sales over 90 days.
- Earnings record: beats of the last eight quarters, typical and last surprise, the run of beats or misses.
- Options: implied volatility and its percentile in its own year (120 sessions needed), implied against actual swing,
  put/call volume ratio now and over 20 sessions, skew.
- Attention: Wikipedia page views and news stories, each over the last week against the median day of its usual. Retail
  posts (Reddit, X, forums) are not read: the owner's 26 Nov yes made them record-only until a pre-registered test passes,
  and tests/test_retail_attention.py holds that. The card's code takes them if the owner allows a display-only read.

## Coverage on 16 December

Of the 1,945 card stocks: short interest 1,941, borrow 1,945, short volume 1,902, failed deliveries 1,936, 13F 1,930,
funds 1,899, Form 144 971, news 1,769, earnings surprises 839, page views 708, options 466. Left out: ETF holdings
(7 ETFs stored) and federal awards and lobbying (matched by company name, not ticker).

## What it is not

Description only. None of the new figures enters the five-part scorecard, the sector medians, the screener's sorts or
the trader. Using any as a signal needs a pass mark written first and the owner's yes.
