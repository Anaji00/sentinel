# 13F crowding as a crash-risk warning: pre-registration, 23 December 2026

Written before the data is loaded and before any result is seen. One hypothesis, one run.

## Why

The old penalty took 10 points off a crowded stock's direction score. It never fired, and the published evidence points the other way on
direction: crowded stocks earned more on average and fell harder in stress (Brown, Howard and Lundblad, *Crowded Trades and Tail Risk*, 2022;
Chincarini, Lazo-Paz and Moneta, *Following the Crowd*, 2021). So crowding returns as a warning about how far a stock could fall, with no vote.

Related trials here that did not pass: A3 ownership breadth (18 Nov), days to cover on tradable names (13 Nov), the crowded-short cut (30 Nov).
None of them tested how far crowded longs fall.

## What is measured

- **Feature** `inst_days_adv_13f`: the part of the company 13F filers hold, times its market value, over its mean daily dollar volume of the last 20
  sessions. A quarter counts only from the day after the filing deadline, for at most 100 days.
- **Names:** companies above the model's size floor on the day.
- **Dates:** every 63rd session from January 2017. The windows do not overlap. About 38 dates are expected.
- **Outcome:** the lowest close in the next 63 sessions against the close on the date.
- **Comparison:** inside each of nine buckets (terciles of dollar volume by terciles of 63-session volatility), the most crowded fifth against the
  rest. A crowded stock is also a thinly traded one, so a comparison without buckets would only rediscover illiquidity.

## Bar

All three, over the dates:

1. Crowded names fall at least **1.0 percentage point** further on average.
2. t is **-2.5 or below**.
3. The gap is negative in **both halves** of the dates.

Fewer than six usable dates is not a pass. A date needs 300 measured names and a bucket needs 15.

## What happens then

- **Pass:** the stock page stops saying the warning is untested. It still does not vote, and it changes no score, gate, size or trade. Using it in
  the book would need its own registration and the owner's approval.
- **Fail:** the "Crowded" label is removed. Days to sell and the largest holders stay, as facts. The rule is not re-tuned.

Reported beside the result, and not part of the bar: the gap on dates when SPY itself fell 8% or more in the window.

## Known limits

- Filings leave out short positions and are up to 45 days old when they become public. They do not separate index funds from active ones.
- A CUSIP is matched to the ticker it carries in the SEC's fails files, so some delisted names are missing. A name that stops trading inside the
  window is scored on the closes it had.

## Order of work

1. The collector reads every quarter from December 2015 (outside market hours).
2. `scripts/backfill_trial_features.py 13f` writes the feature's history.
3. `scripts/trial_13f_crowding.py` is run once, and its output is added below.

## Result

Not run.
