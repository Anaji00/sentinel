# Open data gaps: pre-registration, 18 December 2026

Asked for: "fix the missed big moves with no market cap", then "fix all still open". These are the gaps left open by the
data check of 18 December (reports/Data accuracy fixes pre-registration - 18 Dec.md). The marks below were written before
any fix was built.

## What was measured (read-only, 18 Dec, before any change)

**Big moves with no market cap.** Moves of 8% or more, 8 points or more beyond SPY, on $20M or more and a price of $3 or more,
16 and 17 December (the two sessions the day-move watch has run): 186. 91 raised a day-move event. Of the 95 that did not:

| Why not raised | Count | What they are |
|---|---|---|
| No cap on file, the asset list says fund | 68 | Leveraged and inverse funds: 2x single-stock funds (MUU, MULL, SNXX, CORD, CBRZ, NVD...), 3x index funds (SOXL, TQQQ, SQQQ, KORU), VIX funds |
| Cap under $1B | 24 | By design (the $1B bar) |
| Cap of $1B or more | 2 | HOOD on 17 Dec (the stale reference close, fixed by F1) and VXX, an ETN that has a cap entry |
| No cap: vendor figure not in dollars | 1 | SK hynix's ADR (SKHY), $2.2B traded that day |

So the "no cap" misses are funds, which the stock-shock rules are not meant for, and one real company whose vendor figure is
in won. The cap store keeps no figure for such names: 203 symbols are marked "not in USD", 72 of them with an average of
$20M or more a day. Most also get a cap from shares times price; SKHY and ONC do not.

**After-hours "blocks".** The after-hours poller raises a block when an IEX minute bar's dollar volume crosses the block
bar. 25 of 17 December's were checked against the full SIP tape:
- 16 of the 25 were stamped 21:00 UTC, the first poll after the close; their minute is the regular session's last, the closing
  auction.
- 5 of the 25 held no single print of $200k or more.
- The others did hold one, but the stored figure was the minute's IEX total, not that print.

**Same-second repeats.** The SIP tape shows the closing auction twice: the auction print (condition 6) and, about 10 ms later,
the market centre's official-close report (condition M), with the same price and size. JCI and AXTI did this on 17 Dec. The
websocket stores neither the trade time nor the conditions, so a stored repeat cannot be told apart.

**Stored percentages.** Day moves stored on market events from 30 Nov (the first) to 17 Dec, compared with the event's own price
and the true previous close: 88,119 of 102,380 regular-session stock-news values are off by more than half a point, 396 of
1,439 radar values, and 187 of 278 day-move events. All 3,293 pre-market values carry the previous session's move. The events
of 26 Nov to 2 Dec are in a compressed chunk.

## Fixes

- **D1 Funds.** The day-move watch, the after-hours watch and the up/down count skip symbols the Alpaca asset list marks as a fund
  or as other (warrants, units, notes, ETNs). Each skip is counted by name. When the asset list is empty, nothing is skipped by
  kind; the cap bar still applies, as before.
- **D2 Caps.**
  - When the vendor's figure is not in dollars, the cap store keeps it with its currency.
  - The radar converts it with the European Central Bank's daily reference rates. These are free and need no key; the source is
    acknowledged in the code.
  - The day-move watch falls back to that figure, or to the vendor's dollar figure, when the six-hourly cap table has no entry.
  - Company names that pass the move bars with no cap are queued so their cap is looked up first.
- **B1 After-hours blocks.** Blocks outside regular hours come from the SIP tape, 16 minutes late (the free plan's delay), one
  event per print of $200k or more. Each carries its own time, trade id and conditions. Prints at the auction or official
  open/close reports are not blocks, and nor is any print inside regular hours. Minute bars no longer raise blocks.
- **B2 Repeats.** Websocket blocks carry the trade's own time and conditions. A second print with the same ticker, price and size
  within one second of the first is not stored as another block; it is counted.
- **R Stored percentages.** Every changed row's old values go into a backup table first. Then:
  - Regular-session values are set from the event's own price and the true previous close.
  - After-hours values become that day's regular-session move.
  - Pre-market values become empty, as live events have been since 02:55 UTC.
  - Gap values follow the same rule.
  - Day-move events whose true move fails the bars keep their row, get the true numbers and a `day_move_restated_below_bar` tag.
  - Alerts already raised from them are counted, not changed.

## Pass marks

| Mark | Test | Pass |
|---|---|---|
| D1 | Day-move and after-hours-move events on symbols the asset list marks as funds, first full session after the change | 0 |
| D2a | Of the 72 non-USD names averaging $20M or more a day, those in an ECB currency with a dollar cap within two sessions | at least 90% |
| D2b | Where a name also has a shares-times-price cap, the converted figure within a factor of 1.5 of it | at least 85% |
| D2c | SKHY's cap on file | $1B or more |
| D2d | Company moves past every bar (as measured above) not raised because no cap was on file, per session, 18 and 21 Dec | at most 1 |
| B1a | After-hours blocks after the change that are single SIP prints in the extended session, with a trade id, $200k or more, and not an auction or report print | 100% |
| B1b | 10 sampled after-hours blocks found in the SIP tape at their time, price and size | 10 of 10 |
| B2a | Websocket blocks after the change with the same ticker, price and size within 1 s of another | 0 |
| B2b | Websocket blocks whose stored time is within 5 s of the trade time | at least 99% |
| R1 | Regular-session day moves (30 Nov to 17 Dec, the four sources) within half a point of price over the true previous close, after the correction | at least 99% |
| R2 | Pre-market events in that span with a day move after the correction | 0 |
| R3 | Changed rows with their old values in the backup table | 100% |

If the compressed chunk cannot be corrected without risk to the database (the 30 Nov memory crash), R1 to R3 are judged on 3 to
17 December, and that is reported as a shortfall.

## Results so far (written 18 Dec, about 04:00 UTC)

Built, gated (9,235 tests passed, then the 26 targeted tests after the block changes below) and live: radar and enrichment from
03:45 UTC, tradfi from 03:55 UTC on 18 Dec. Nothing is committed.

| Mark | Result | Verdict |
|---|---|---|
| R1 | 61,325 of 61,325 regular-session rows within half a point (3 to 17 Dec) | Pass, on the shortened span |
| R2 | 0 pre-market rows with a day move | Pass |
| R3 | 54,247 rows changed, all backed up in `events_restated_18dec`, 0 differ from their recorded new value | Pass |
| D2b | 6 of 11 within a factor of 1.5 | **Fail** |
| D1, D2a, D2c, D2d, B1a, B1b, B2a, B2b | Need the 18 Dec session (pre-market blocks are readable from 09:16 UTC) | Not yet judged |

**R shortfall.** 30 November to 2 December sit in a compressed chunk and were not corrected, as allowed above. The first run
also hit the database's 60-second statement limit on 8 December and rolled that day back (3, 4 and 7 December had committed);
the rerun used a 10-minute limit and finished every day. 184 day-move events now carry `day_move_restated_below_bar`: 102
correlations were triggered by them and 15 agent predictions came from them. Those are counted, not changed. Headlines,
anomaly scores and the radar's own source details of corrected events still show the old numbers.

**Why D2b failed.** The five misses are BCS, which is a British bank, and four Chinese companies: ATAT, BABA, BEKE and BIDU. The test was wrong on both sides:
- The shares-times-price figure counts ordinary shares at the ADR price. BCS's is 4.4 times its converted figure, about its
  4-shares-per-ADR ratio.
- Finnhub's figure for the Chinese ADRs is labelled CNY but is sometimes already in dollars, so converting divides it by about 7.

Converted figures are used only where no other cap exists, and Finnhub's labelling error only understates them. In that
case a name stays below the $1B bar, which is where all of these names were before the fix. So the fallback stays on.
The mark is not re-set on this data.

**Block rule tightened before going live (B1).** A dry run of the new reader over 17 Dec 20:55 to 21:35 UTC on 16 names gave
2,703 prints of $200k or more, most of them in two groups:
- off-exchange reports at the closing price in the minute after the bell
- 1,337 prints from Micron's earnings evening

Before going live, four changes were made, without re-setting the marks:
- A block must also be at least 8 times the stock's typical regular-hours print, the websocket's test, read and never updated here.
- The minute after 16:00 New York is skipped.
- Prints priced at an earlier reference (`P`) or sold out of sequence (`U`) are excluded. On 17 Dec, a $150M Micron print at the closing price carried `P`.
- A stock raises at most one block a minute, its largest print.

The same window then gave 98 blocks: none in the minute after the bell, none with an auction or report condition, and no repeats.
