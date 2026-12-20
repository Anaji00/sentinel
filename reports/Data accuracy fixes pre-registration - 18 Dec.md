# Data accuracy fixes: pre-registration, 18 December 2026

Written before the fixes are built. These are the findings from the 18 December fact-check, with the mark each fix must pass on live data. A fix that misses its mark is reported as failed, not re-tuned on the same data.

## The findings

1. **Stale previous close.** The radar reloads the official (delayed SIP) previous close when the UTC date changes, at 00:00 UTC. That is 19:00 New York, when the snapshot's previous bar is still the session before. Every day move the next session is then measured against the close two sessions back, until the radar restarts. This hit the movers board, the radar and Finnhub candle events, and the day-move alerts. On 17 December, 155 of 211 day-move alerts were really under the 8% bar.
2. **Pre-market moves from an earlier session.** Before the open, the snapshot's daily bar is still the previous session's. Its `day_pct` is that session's whole move, and events stamped it as today's: all 1,358 pre-market extended-hours events matched yesterday's close-to-close move.
3. **Block side "Not known".** `/api/v1/events/{domain}` does not return `tags`, and the block panel derives the side from them. 91% of blocks do carry a side tag.

## The fixes

- **F1.** The official close is used only when its bar date equals the live snapshot's previous-bar date; otherwise the live feed's previous close is used. The reload is keyed to the New York date. It is retried, at most every 15 minutes, when the stored closes are older than the live previous bar.
- **F2.** The snapshot records the session its daily bar belongs to (`session_day`). The enricher stamps `change_pct_day` and `gap_pct` on candle and radar events only when that session is the event's own New York day. Otherwise the fields are null, meaning not measured. A snapshot without `session_day` counts as unknown.
- **F3.** The events list returns each event's `tags`.

## Pass marks, judged on the first full regular session after deploy (Friday 18 December)

| Mark | Test | Pass |
|---|---|---|
| F1a | Regular-session `alpaca_quant_radar`, `finnhub_equities` and `alpaca_day_move` events whose stored day move matches the event's own price against the true previous close (daily_bars) within 0.5 point | at least 95% for each source with 30 or more events |
| F1b | `alpaca_day_move` events whose true move (own price against the true previous close) is under 8% | at most 5% |
| F2 | Pre-market events (before 09:30 New York) carrying a `change_pct_day` that equals the previous session's close-to-close move within 0.5 point | 0 |
| F3 | `/api/v1/events/tradfi?types=equity_block` rows carrying a side tag (aggressor_buy, aggressor_sell, buyer_initiated, seller_initiated) | at least 85% |

If the session is not traded (host asleep), the marks are judged on the next full session.
