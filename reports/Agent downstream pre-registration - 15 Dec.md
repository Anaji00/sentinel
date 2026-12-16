# Agent downstream items: grading pre-registered (15 Dec 2026)

Written before items 2, 3 and 5 are read on any outcome. Items 1 and 4 add context only and have no grade of their own.
All series are record-only; none is proven. Excess = return less SPY, signed by direction (up/long = +1), clustered by entry day.

## Item 3: news-linker gate, offline replay on the 41 stored headline days (5 Nov to 15 Dec)
- Test: for each weekday, find bursts of ranked stocks at the candidate gate (6 headlines, 3.0x usual -> "A"; 6, 2.0x -> "B"; 4, 2.0x -> "C"). Links for a day are learned from earlier days only.
- Measure: the anchor's next-session |excess vs SPY| on burst days against the same stocks' mean |excess| on their non-burst days.
- Pass for a gate: at least 15 bursts on at least 8 distinct days, ranked-stock anchors only, and burst-day mean |excess| at least 1.25 times the non-burst mean.
- Decision: change MIN_BURST_* in shared/utils/ripple.py only to a gate that passes (the loosest passing one). If none passes, leave the code unchanged and report the numbers.
- Caveat: the current constants were set after seeing 4 Dec, so 4 Dec is excluded from the measure.

## Item 2: agreement count (stored in the call's features / simulated_vector, no migration)
- Count = number of independent series that name the same side on the same stock-day: rule baseline, evidence rule, model call, board flag (tone-free, so a board flag counts only for stocks, never for a side).
- Buckets: 1 series, 2 series, 3+ series.
- Judge at 126 sessions: mean signed excess and Brier by bucket, day-clustered t, never pooled across buckets.
- Pass: mean signed excess rises across buckets and the 3+ bucket is above the 1 bucket with day-clustered t of at least 2. No claim below 30 graded calls per bucket.
- Fail: the count stays stored but is shown nowhere.

## Item 5: model sample moved to disagreement days and board stocks
- New series name `stock_correlation_agent.disagree`; the old `stock_correlation_agent` series keeps its name and its record. Same STOCK_CORR_PAIRS_PER_HOUR cap, same hosted-first routing; off unless STOCK_CORR_SAMPLE_ON_DISAGREEMENT is set.
- Judge at 126 sessions: on disagreement days, model side against the rule side, signed excess, day-clustered. Pass: model side not below rule side and t of at least 1.5 on the difference. Fail: switch off.

Amendment, 16 December 2026, before any pair was graded: the agreement record is stored once per stock and macro pair, under the Eastern session day, and only when that pair recorded a forecast (Redis sentinel:agreement:{day}, field TICKER|MACRO). Each record is graded with its own pair forecast, not by stock-day. Until this change, the last pair of the day overwrote the earlier ones.
