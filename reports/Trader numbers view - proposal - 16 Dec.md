# The numbers a trader wants on a stock: proposal, 16 Dec 2026

The owner's ask: nothing in Sentinel judges a company's financials against its price (P/E, free cash flow, EBITDA and so on),
or shows valuation, momentum and trend the way a trader reads a stock. Think about what a trader wants to see.

## What exists today (read 16 Dec)

| Piece | Where | What it shows | Gap |
|---|---|---|---|
| SEC filing facts | `fundamental_facts`, 6.6M rows, ~4,500 companies, filed to 15 Dec, point-in-time (filing date kept) | revenue, net and operating income, gross profit, operating cash, equity, assets, shares, buybacks, dividends, debt flows | **no capex, total debt, interest expense, diluted EPS or stock-based pay**, so no free cash flow, EBITDA, EV or coverage |
| Fundamentals strip | `routes/stock_snapshot.py`, `shared/utils/stock_snapshot.py` | market cap, 52-week range, next earnings, trailing P/E, margins, ROE, P/S, P/B, revenue growth | one number each, no history, no peer comparison, no verdict |
| Signal board fundamentals | `shared/utils/signal_matrix.py` `FUNDAMENTAL_FEATURES` | the stock model's ranks for value, earnings yield, ROA, asset growth, accruals, gross profitability | ranks only, labelled "higher than x% of stocks" |
| Estimates | `earnings_estimates`, 62 daily snapshots since 9 Oct, ~1,900 tickers | next quarter's EPS and revenue estimate, actuals after | next quarter only; **revisions are recoverable from the daily snapshots** |
| Prices | `daily_bars` (12,290 tickers, back to 2015) | everything for trend, momentum, volatility, relative strength | nothing computes trend or momentum for the screen |
| Positioning | `short_interest`, `finra_short_volume`, `option_daily`, insider and 13F tables | short interest, put/call, implied volatility, insiders, institutions | scattered over several panels |

## What a trader wants, in the order they look

1. **Is it cheap or expensive, and against what?** Each multiple three ways: the number, where it sits in the company's
   own 5-year range, and against the sector median.
   - P/E (trailing), EV/EBITDA, EV/sales, price to free cash flow and FCF yield, P/B, PEG (P/E over EPS growth),
     shareholder yield (dividends plus buybacks less issuance).
2. **Is the business getting better or worse?** 12 quarters of revenue, EPS and free cash flow growth; gross, operating
   and FCF margins as small trend lines; ROE and ROIC; share count change (dilution or buybacks); stock pay as a share of revenue.
3. **Can it get hurt?** Net debt to EBITDA, interest coverage, current ratio, cash runway for loss-makers, and the
   Piotroski F-score (nine yes/no tests of profitability, leverage and efficiency, a standard trader screen).
4. **What are earnings doing?** The last 8 quarters' beat or miss on EPS and revenue, the price reaction each time,
   the next date, and **estimate revisions over 30 and 90 days** (from the daily snapshots).
5. **What is the price doing?** Trend (price against its 20, 50 and 200-day averages, and the date of the last 50/200 cross),
   momentum (1, 3, 6 and 12-minus-1 month returns, ranked against the universe), relative strength against SPY and its
   sector fund, distance from the 52-week high and low, RSI(14), ATR as % of price, realised against implied volatility,
   volume against its 50-day average, and beta.
6. **Who is positioned how?** Short interest as % of float and days to cover, borrow fee, put/call against its usual,
   insiders' net buying over 6 months, and institutional flows from 13Fs.
7. **A one-line scorecard:** Value, Growth, Quality, Balance sheet and Momentum, each a percentile against all stocks and
   against its sector. Shown next to, never mixed with, the stock model's own rank.

**Honesty rules for the view.** Every figure carries its period and filing date. A figure that cannot be known is blank, not zero.
"Cheap" and "expensive" describe a percentile, not a forecast. None of the scorecard feeds the trader or any alert until a
pre-registered test says it should; the account keeps trading the model's picks only.

## How it would be built

1. **Collect the missing SEC fields** (`services/collector-filings/company_facts.py`, `shared/utils/edgar_fundamentals.py`):
   capex (`PaymentsToAcquirePropertyPlantAndEquipment`), debt (`LongTermDebt`, `LongTermDebtNoncurrent`), interest
   (`InterestExpense`), diluted EPS, stock-based pay, pre-tax income and tax. Additive: existing rows and the stock model's
   inputs are unchanged. Every company is fetched again once, inside SEC's rate limit (about a day in the background).
2. **Pure calculations** in a new `shared/utils/valuation.py` with its own tests: trailing-12-month figures, EV, the
   multiples, history percentiles, F-score, trend and momentum, scorecard percentiles. No model calls.
3. **A nightly job** in the factor-model container after the model run: about 1,500 liquid names, chunked by ticker to stay
   inside memory, writing one row per stock per day to a new `stock_numbers_daily` table, plus sector medians.
   Reading a small table keeps the 512 MiB API container safe.
4. **Routes:** `GET /api/v1/stocks/{t}/numbers` (the panel) and new screener columns and filters (cheap against own history,
   F-score of 7 or more, estimates rising, above the 200-day average, and so on).
5. **Screens** (frontend session): a "The numbers" panel on the stock page in the six blocks above, and the scorecard as a
   column set on the screener.

Cost: no paid data, no new packages, no model calls. Inference use: none.

## Open questions for the owner

- Universe: the ~1,500 liquid names the model ranks, or every company with filings (~4,500)?
- Should the scorecard ever be tested as a signal? If yes, a pre-registration comes first.
