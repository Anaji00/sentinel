# Anomaly expansion and accuracy, 5 Dec 2026

Read-only look at the live data (last 7 days, taken about 20:45-21:15 UTC) and the code. Nothing was changed.

## Short answer

Fix accuracy before adding more. One new problem outweighs the rest: the stock price-bar ("candle") events.

## 1. Stock price-bar events (`market_anomaly` from `finnhub_equities`)

There were none on 24 or 25 Nov. They started once the watch-list check was fixed on 29 Nov
(`WATCHLIST_CHECK_FIXED`, the owner's choice at the time).

| Measured | Value |
|---|---|
| Events, 7 days | 98,355, the second largest producer |
| Events on 4 Dec | 27,258 on 395 stocks |
| Scored exactly 1.000 | 23% |
| Scored 0.7 or more | 91% |
| Rank correlation of score with size of the bar's move, by bar width, 4 Dec | 0.00 to 0.08 |
| Same, with dollars traded | -0.01 to 0.09 |
| Marked "not significant" by the scorer itself, still published | 23,257 of 27,258 |
| Events per distinct stock, bar width and time bucket | 3.2 |
| Correlations on 4 Dec triggered by these events | 641 of 1,116 |

Causes, from the code:

1. **The watch-list lift is applied twice.** `shared/utils/candles.py` adds 0.15 and caps at 1.0 *before* the 0.6 publishing gate.
   `services/enrichment/enrichers/tradfi.py` (`_enrich_equity_candle`) then lifts by 0.15 again. Only watched stocks reach this path, so
   the lift separates nothing: it lowers the gate to 0.45 and piles scores at the top.
2. **One bar is published again and again.** The block still forming is scored on every incoming minute bar, for all six widths, and each
   pass over the gate is a new event.
3. **The score hardly sees the move.** The model gets the price change as a fraction (about 0.003) beside RSI (0 to 1) and a normalised
   dollar figure. The likely result, which I have not proved inside the model, is that the two larger inputs decide the score.

The extended-hours feed looks related: 20% of its `market_anomaly` events are at 1.000, with 1,376 events on 38 stocks on 4 Dec. I did not
trace its cause.

**Proposed fix, behind a switch that is off by default:** one lift or none; one event per stock, width and bucket (a second only if it moves up a
band); score = the move divided by that stock's own usual move for that width, ranked against its own history. Replay from `tradfi_bars`
with bars set first: share tied at the top under 3%, one event per bucket, and a better link than today's to the size of the following move
(own-units, matched control, resampled by date). The quicker lever is `WATCHLIST_CHECK_FIXED=0`, which also removes the other watch-list
lifts; that is the owner's call.

## 2. Other accuracy gaps

| Producer | Finding | Suggested step |
|---|---|---|
| `vessel_sts` | 11,441 a week, all 0.7 or more. 1,530 of 1,743 on 4 Dec are in Singapore Approach (542 ships, median 2.4 h alongside). Probably mostly anchored neighbours. | Anchorage areas, or score against how common a pairing is at that spot. Label a sample first. |
| `finra_short_volume` events | 193, all 0.7 or more, 26% at 0.95 | Spread by distance from the stock's own norm. |
| `equity_block` extended hours | 25% at 0.5 | Rescore already built (`SCORE_CALIBRATION_V2`), off; waits for its forward window. |
| `alpaca_news`, Kalshi, Finnhub blocks | Constant or capped, by design | No change without a new registered test. |
| `stock_news` | Single vendor, loaded in batches, hours late, with gaps | Hurts every "no news" pattern. A second free source or true publish times. |

## 3. Where to add anomalies

Frame each as "worth attention", with a follow-up that is counted. Nine alternative-data tests against returns failed, and a higher score did
not pick tradable events, so none of these should claim direction.

| Rank | Data (no code reads it for anomalies) | Idea | Volume seen | Catch |
|---|---|---|---|---|
| 1 | `reg_sho_threshold` | Stock newly on the settlement-failure threshold list | 2 to 9 a day | Cheap; small names |
| 2 | `borrow_rates` (the pattern covers only held shorts) | Fee at least doubles and reaches 5% | 38 to 103 a day before any size cut | Needs a liquidity cut and a daily cap |
| 3 | `option_ticks`, 3.7M rows a week; `tick_trades`, 335k | Large buyer- or seller-initiated option prints on focus names, matched to the quote | Not measured | Needs a study first; limited names; query by day (database memory) |
| 4 | `form144_notices` (shown on screen only) | Several insiders filing to sell at once, large against shares outstanding | 78 stocks had 3+ sellers in a week | Needs the size cut; many sales are planned |
| 5 | `option_surface_indicative` (about 189 names) | Dealer-gamma sign change | 19 to 56 negative a day | Indicative feed; build history first |
| Later | retail attention, `cftc_cot`, `treasury_auctions`, `lobbying_shocks` | Context only | - | Short history or slow data |

Estimate revisions are too rare and lumpy to start with (29 on 2 Dec, otherwise 0 to 2 a day).

## Not done

No labelled sample for ship pairs, no replay of the candle fix, no study of the tick tables. "No reader" comes from a text search of
`services/` and `shared/` for SQL reads.
