# Retail category against company revenue: registered test (5 Dec 2026)

Written before any company revenue was set beside a Census category. Pattern: `shared/patterns/alt_category_revenue.py`. Context only; it
claims nothing about prices, and passing would not by itself let it touch alerts' tiers, the model or trading.

## Question
When a Census advance retail release shows a category's year-on-year sales at least 3 points above or below all retail, do the companies filed
under that category then report quarterly revenue growth on the same side of all retail?

## Rules fixed now
- Release: the first read of each Census advance release. Category mapping: `shared/utils/altdata_map.SIC_TO_NAICS`, unchanged.
- Gap: category year-on-year minus all-retail year-on-year, in points. Only gaps of 3 or more in size.
- Company outcome: its first quarter (80 to 100 days long) ending between the release's data month and 100 days after it began, filed after the
  release; revenue year-on-year against the quarter ending 350 to 380 days earlier, both from the same filing. "Revenues" or
  "RevenueFromContractWithCustomerExcludingAssessedTax". Growth above 200% in size is dropped as a restructuring.
- Same side: sign of (company growth minus all-retail year-on-year of that release) equals sign of the gap.
- Unit: one category-release. It "agrees" when more than half of its reporting companies are on the same side; at least 3 must have reported.
- Only releases published after 5 Dec 2026 count. A look back over the stored history is a description, reported separately, not the test.

## Pass
Read once, at the first date with 30 category-releases from at least 6 releases. Pass: 65% or more agree, and above the share of the same
companies on that side of all retail in releases where their category's gap was under 1 point, by at least 10 points. Otherwise fail.

## Limits known now
SIC codes are coarse; companies sell outside the US and through other channels; fiscal quarters do not match calendar months; Census figures are
a survey and are revised. Sales and revenue of the same firms feed the survey, so agreement would not be a surprise and is not a forecast of returns.
