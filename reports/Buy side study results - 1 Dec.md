# Buy-side study results, 1 December 2026

Rules written first (`Buy side study pre-registration - 1 Dec.md`). Replay of past prices, April 2018 to 27 November 2026. **Nothing live changed.**

## What it says

1. **The buys kept working for weeks to months.** B1's buys (ranks 90-99) beat the average scored stock by 0.17% after 5 sessions, 0.58% after 21,
   1.40% after 42 and 2.20% after 63: roughly the same pace per day all the way out. Supported (t of 2 or more, both halves) at 1, 5, 10, 42 and 63
   sessions, **not at 21**, the book's own cycle (t 1.8). The t-values are barely over 2, 42 and 63 sessions have few periods, and 36 cells were looked
   at, so treat this as a lead. No trading costs are in this part.
2. **The shorts point the right way but are weaker.** The names shorted fell behind the average stock at every holding period, never by enough to be
   supported (t -1.4 to -1.8).
3. **No mix is better than today's by the rule set in advance.** Every mix with more buys earned more in total because it held more of a rising market.
   After removing market sensitivity, each left less than today's 50/50 (+3.0% a year: M1 +2.7, M2 +2.0, M3 +1.3, M4 -0.9), and every mix's Sharpe was
   below SPY's 0.89. None of these leftover figures is reliably different from zero (all t under 1).
4. **Buys only** earned 15.4% a year against SPY's 14.4%, with much bigger swings (26.3% against 18.7%) and a deeper worst fall (40.6% against 33.8%).
5. **Why buys that beat the average stock do not clearly beat SPY** (added after the registered tables; one calendar, no costs): the average scored
   stock earned 10.8% a year, SPY 13.9% and the buys 17.5%. The buys beat the typical stock, the typical stock trailed SPY, and the buys swung more
   (26.5% against 18.8%).

### How long the picks work (average return above all scored names, hundredths of a percent; t in brackets; * supported)

| Group | 1 sessions | 5 sessions | 10 sessions | 21 sessions | 42 sessions | 63 sessions |
|---|---|---|---|---|---|---|
| ranks 80-90 | +2 (+2.8) * | +9 (+2.2) * | +19 (+2.2) * | +30 (+1.7) | +62 (+1.8) | +105 (+2.1) * |
| ranks 90-95 | +2 (+1.4) | +13 (+1.9) | +25 (+1.9) | +46 (+1.6) | +120 (+2.0) * | +196 (+2.2) * |
| ranks 95-99 | +6 (+2.8) * | +23 (+2.3) * | +42 (+2.1) * | +73 (+1.7) | +164 (+1.8) | +250 (+1.9) |
| ranks 99-100 | +6 (+1.9) | +26 (+1.7) | +48 (+1.6) | +76 (+1.2) | +157 (+1.3) | +245 (+1.4) |
| B1 buys (90-99) | +4 (+2.4) * | +17 (+2.3) * | +32 (+2.2) * | +58 (+1.8) | +140 (+2.1) * | +220 (+2.2) * |
| B1 shorts | -3 (-1.4) | -13 (-1.5) | -28 (-1.8) | -59 (-1.8) | -109 (-1.8) | -146 (-1.5) |

### Mixes

| Row | Buys / shorts | Yearly return | Volatility | Sharpe | Largest fall | Beta to SPY | Return left after SPY (t) | Turnover |
|---|---|---|---|---|---|---|---|---|
| M0 | 50% / 50% | +2.5% | 9.4% | 0.34 | -21.0% | -0.01 | +3.0% (+0.9) | 1.41x |
| M1 | 100% / 50% | +10.8% | 17.5% | 0.71 | -26.7% | +0.60 | +2.7% (+0.6) | 2.10x |
| M2 | 100% / 40% | +11.9% | 18.7% | 0.73 | -28.7% | +0.72 | +2.0% (+0.4) | 1.96x |
| M3 | 100% / 30% | +12.9% | 20.2% | 0.73 | -31.2% | +0.84 | +1.3% (+0.3) | 1.82x |
| M4 | 100% / 0% | +15.4% | 26.3% | 0.71 | -40.6% | +1.23 | -0.9% (-0.2) | 1.41x |
| M5 | 70% / 30% | +8.3% | 12.8% | 0.72 | -20.1% | +0.47 | +1.5% (+0.5) | 1.40x |
| SPY | SPY itself | +14.4% | 18.7% | 0.89 | -33.8% | +1.00 |  | 0.00x |

## Limits

As registered: vanished companies are partly missing; today's borrowable list is used for all dates; the eight calendars share most days; mostly a
rising market; one flat trading cost; no cash interest. The daily, weekly and monthly models are all marked **not validated** by the platform's own
checks in the report of 27 November (monthly net Sharpe 0.56, weekly 0.16, daily 0.08).

## What a live change would need (not done; needs the owner's yes)

The trader sizes both sides from one setting and then **trims whichever side is larger so the two match** (`balance_legs`). Making buys larger than
shorts therefore needs a code change to the sizing and to that trimming, not just a setting, and the account would use more than its own value
(140% of it at 100/40).
