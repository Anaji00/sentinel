# Stock facts in scenario prompts: rules written before any result (23 December 2026)

Asked for by the owner on 23 December ("the stock section is gone ... build it", "i want 13f"). Nothing here changes a trade, a
position size or an alert.

## What changed
- **The section.** For up to three stocks an alert touches, the writer gets dated facts from the nightly stock card: price and trend,
  usual daily range, 13F institutions, next report, insiders, short interest and implied volatility. There is no score and no verdict,
  and the heading says that none of it is shown to predict the next move. A stock with no card in the last 7 days is left out.
- **13F around a split.** Share counts in 13F are as filed. When a split falls after the earlier date, or split dates cannot be read,
  only the number of holders is given.
- **The hosted writer's room.** Its window had been taken as 4,096 tokens, less than the fixed rules need, so all evidence shared
  512 characters. It now builds up to 18,000 characters (`SCENARIO_HOSTED_PROMPT_CHARS`; 14,000 until 24 December, raised before any
  scenario was written under these rules). Both arms get this.
- Writer input version 3. Scenario grades and confidence calibration are not compared across it. The 30 Nov pack-fed comparison is
  within pairs, but pairs from before and after this change are different inputs and are reported apart.

## The comparison
- One in three scenarios that would have had the section is written without it, chosen by a hash of the alert's id. No extra model call.
  The arm is in `scenarios.initial_state.stock_section`. `no_room` scenarios are not counted.
- **Read once, at 40 held-out scenarios with a comparable price claim** (`scripts/grade_stock_section.py` prints only counts before
  that). Claims version 2 only.
- **Passes if all hold:**
  (a) the share of price claims inside the stock's usual noise is at least 10 percentage points lower with the section;
  (b) the 90% interval of that drop, resampled by scenario, is above zero;
  (c) the share of signals that stored data can check is not more than 5 points lower.
- **If it fails**, the section is switched off (`SCENARIO_STOCK_FACTS=off`) and is not re-tuned on the same scenarios. If it passes, the
  hold-out ends (`on`).

## Limits known now
- A pass means better-set thresholds, not better forecasts. Forecast skill has no baseline here.
- The section states the usual daily range, which is close to what (a) measures. It cannot say which fact did the work.
- 13F figures are up to 45 days late when filed, and the quarterly file they are read from comes out later still.

## Restarted 3 January 2027, written 31 December 2026
- The count restarts at 3 January 2027, 12:00 UTC, or later if the switches of the second log check go on later (`stock_section_trial.COUNTS_FROM`).
- A scenario counts when it was written after that with exactly the prompt switches in `stock_section_trial.PROMPT_NOW`. Until now one written with any
  prompt switch was left out. With six of them on for good, the comparison would never have reached its size.
- Both arms get the same switches. Size, tests and pass marks are unchanged, and claims are read in the version in use. No result was looked at.
- If one of the six is switched off (`SCENARIO_ODDS_LAST` may be, after 40 scenarios), the prompt is new again: change the list and the date.

Added 1 January 2027, before any such scenario exists: scenarios started by a breaking story (`SCENARIO_FROM_BREAKING`, origin `breaking`) are left out of
this comparison. They come from a source that did not exist when it was registered, so turning that switch on or off does not restart it.

Added 1 January 2027, before the count starts: `SCENARIO_TITLE_LAST` (the title is written after the hypotheses) joins `stock_section_trial.PROMPT_NOW`, which now
names seven switches. Both arms get it. Size, tests and pass marks are unchanged, and no result was looked at.
