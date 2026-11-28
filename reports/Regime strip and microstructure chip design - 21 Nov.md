# Regime strip and microstructure chip: frontend design

Status: design only. Nothing is built or wired. Written by the frontend session on 21 Nov 2026 in answer to the quant upgrade hand-off (items 3 and 4 of its frontend list). The backend session that owns routes and payload shapes has been asked for the facts marked "to confirm" below, and no field is read until it replies.

## Rules that apply to both pieces

1. **Record-only, said in words.** Both carry the label "Recorded only. Nothing sizes or trades by this." in the visible text, not only in a tooltip. They never use buy, sell, size, risk-on or risk-off wording, and nothing in them is a button that acts.
2. **No sign of live trading from Phase 5.** Neither piece mentions execution, orders, shortfall, joint sizing or the replay haircut. Phase 5 needs owner approval first.
3. **Missing is not zero.** A null gauge key shows a dash and the words "not measured yet". It is never drawn as a calm reading, an empty bar or a zero.
4. **A reading is dated.** Each piece shows its as-of time, and says "stale" once the reading is older than twice its update interval (the interval is to confirm).
5. **Colour carries no direction.** The strip and the chip use the neutral and accent tokens only. Red and green stay reserved for price up and down, and a regime reading is not a price move.
6. **Sentence first.** Following the rest of the overhaul, the strip is one sentence with the figures set in the monospace figure style, not a row of label-over-number tiles.

## A. Regime strip

Where it would sit: under the equity regime headline on Today, and under the key-facts line on the stock page only if the owner wants it there. One line, wrapping on a phone.

Wording sketch, with the figures filled from the gauge:

> Recorded only. SPY has an **18%** chance of having changed regime in its last 3 trading days, and the models are keeping their usual memory of past data. Nothing sizes or trades by this. As of 20 Nov.

When the second reading is 0.5, the second half reads "and the models are forgetting old data faster". Facts confirmed by the backend session on 21 Nov:

- Route: `GET /api/v1/predictions/equity-regime` (viewer role). It returns the stored Redis JSON whole, with no key whitelist, so both keys arrive unfiltered. Neither is in the stored copy until the nightly model run at 22:00 UTC writes them, so the strip must treat both as optional and show nothing before then.
- `changepoint_p3`: a float from 0 to 1. It is the Bayesian online changepoint probability (Adams and MacKay) that SPY's daily return series changed regime within its last 3 observations. Higher means a change is more likely. It is null when SPY has fewer than 30 finite returns or the series is flat.
- `cov_halflife_mult`: exactly 0.5 or 1.0, and never null. It multiplies every covariance lookback half-life. 0.5 applies when `changepoint_p3` is above 0.65 and means forget old data faster. 1.0 means no change. It is 1.0 when `changepoint_p3` is null, so a 1.0 alone is not evidence of anything.
- Both are daily, as of the gauge's `as_of` date, which is the last trading session the run used. The run starts at 22:00 UTC and finishes about two hours later. They are not live.
- Both are record-only. Nothing sizes, trades or alerts on them. The names stay as they are.

Behaviour:

- **Two readings, not two numbers.** The multiplier takes only two values, 1.0 (almost always: no sign of a recent break, so risk estimates keep their normal memory) and 0.5 (a break looks likely, so risk estimates forget older data twice as fast). It never exceeds 1, so no wording is needed above 1. It is shown as words, not as a figure. The probability is shown as a whole percent.
- **Missing is not calm.** A null `changepoint_p3` reads "not measured yet", and the memory half is then left out, because 1.0 with a null probability says nothing. If the probability is null the whole strip is hidden and reserves no space.
- **Dated, and stale after a long weekend.** It shows the `as_of` date. It is called stale when `as_of` (the last trading session the run used) is more than 2 weekdays old, the same rule as the trader's own scores guard (MAX_SESSIONS_BEHIND = 2), and says so in words. After a weekend or holiday it is current up to the last session's date. It shows the date next to the reading and never looks live.
- **Names only in the hover.** The keys changepoint_p3 and cov_halflife_mult appear only in the hover, never as a label.
- **A note on 0.65.** The hover says that above about 65% the models shorten their memory. That is a fact about how they work and is not advice.
- **No motion.** No count-up on this strip, because it is a reading and not a headline.
- **Test plan when built.** A pure function turns the two gauge keys and the `as_of` date into the sentence parts (as `factsSentence` does for key facts), with cases for both present, probability null, both keys absent before tonight's run, a value of exactly 0.65, and a stale date (more than 2 weekdays old), and a weekend gap that is not stale.

## B. Microstructure state chip

Where it would sit: beside the price on the stock page, small, and only for a ticker that has a state. Never on a list row.

Backend facts read from the code on 21 Nov:

- **No route exists and none is built.** The state lives only in the memory of the tradfi collector process, so a route needs the collector to write it to Redis first. The chip must not be designed as live.
- **The proposed shape, if it is ever built:** a Redis hash `sentinel:microstructure:{SYMBOL}` with a TTL of about 120 seconds, holding `regime` (TOXIC_SWEEP, MEAN_REVERTING_BOOK, ICEBERG_SUPPORT, ILLIQUID_WIDE or NORMAL), `mode` (tick or bar), `skew`, `ofi_z` by horizon, `sweep_share`, `spread_bps` and `as_of` in epoch seconds, served at `GET /api/v1/stocks/{ticker}/microstructure`. The backend will not build it unless asked.
- **Coverage is small.** The free IEX feed covers about 30 tickers, so the chip would be empty for most names.

Recommendation: do not build the chip now. It would be empty for almost every stock, it needs a collector change and a new route, and a state two minutes old can mislead. If it is built later, it is for the traded-book names only, where the free ticks are allocated.

If built, the states read as follows (the meaning of each is to confirm with the backend; these are working labels):

| State | Chip text |
| --- | --- |
| TOXIC_SWEEP | Aggressive sweep |
| MEAN_REVERTING_BOOK | Book snaps back |
| ICEBERG_SUPPORT | Hidden size supporting |
| ILLIQUID_WIDE | Thin and wide |
| NORMAL | Normal |

Behaviour if built:

- A second small word shows the mode: "tick" or "bar".
- NORMAL is muted, not hidden, so its absence never reads as "no data". A ticker with no state shows nothing at all, and never shows NORMAL by default.
- Its stale rule follows the 120 second TTL: after that the chip disappears, because a minutes-old state can mislead.
- The hover gives the plain meaning, the mode, the as-of time, and the line "Recorded only. Nothing sizes or trades by this."

## Not in scope

- The option-chain summary fields (risk_reversal_25d, butterfly_25d, net_charm, vrp) have no route yet. They are not designed here.
- Any Phase 5 control. None is designed and none should appear until the owner approves.
