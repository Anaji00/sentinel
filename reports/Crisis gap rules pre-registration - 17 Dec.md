# Crisis gap rules: pre-registration, 17 December 2026

Written before the rules were coded or replayed. Expansion N5 from the "Ways to expand, 17 December" list: three trial rules for the gaps the crisis replay (tests/test_daily_crises.py) still lists. All three are WATCH tier, `trial` and `ungraded`. The AI analyst skips them, they make no model calls, and they place no trades. They describe a move beside a possible cause; they are not forecasts.

## The rules

**A. Large block, then a fall** (`rule_trial_block_then_fall`). The trigger is a stock event with a fall of 8% or more and a score of 0.6 or more. It needs an `equity_block` on the same stock in the 24 hours before, tagged `block_250m`. The news enricher adds that tag to a block of $250M or more. This is the Archegos pattern: one holder's forced sale.

- **Live base rate, measured before coding:** 9,196 block events in the 30 days to 17 Dec. None was $250M or more; the largest was $194M (SPY). The free tick feeds do not carry the negotiated off-exchange crosses that forced sales use. So this rule may never fire live, and that is stated here, not discovered later.

**B. A named story, then a 5–8% move** (`rule_trial_story_then_move`). The trigger is a stock event with a move of at least 5% and under 8%, with a score of 0.5 or more. Radar events for moves under 8% are not lifted: they score about 0.54 (day_moves.lifted).

- It needs a headline in the 24 hours before, about the same stock or naming it (`named_subjects`).
- The headline must carry one of three tags, set by `shared/utils/named_catalysts.py`:
  - `catalyst:rating`: an upgrade or downgrade.
  - `catalyst:stake`: an activist, or a stake being built or disclosed.
  - `catalyst:strike`: a labour strike, walkout or lockout.
- Move recaps are excluded, as in the 8% rules.
- At 8% or more, the existing shock rules already speak, so this rule stops below 8%. It uses a new trigger condition, `max_abs_move_pct`.

**C. A release, then a market day** (`rule_trial_release_then_market_day`). The trigger is the market-day event from X1. That event comes from the cross-asset watch, tagged `market_day`, for SPY, QQQ, IWM, SMH, TLT, HYG or VIXY on a day beyond 2.5 of its own daily standard deviations. The rule needs a `macro_release` of any score in the 6 hours before. Nothing names both sides, so the join is order plus a window, kept inside the platform's 360-minute limit for joins on timing alone (shared/models/correlation_rules.py). The market-day event fires on the first sweep past its bar, from about 09:45 New York, so an 08:30 release stays inside the window until about 14:30.

- No market-day event had fired between X1 going live on 16 Dec and this writing.

## Pass marks

All three rules are judged at the trial-rule review on 29 December 2026, and again after 20 full US sessions, whichever is later. A failing rule is switched off. It is not re-tuned and re-judged on the same sessions.

1. **Noise stays quiet.** All noise cases in tests/test_daily_crises.py stay silent with the three rules on. This is checked before deploy.
2. **A: is the cause right?** In each alert, a public report within two days names a block sale, secondary offering or forced sale in that stock. The rule passes if this holds for at least 8 of the first 10 alerts. With fewer than 5 alerts after 60 sessions, A is switched off as unusable on the free feed, and that result is recorded.
3. **B: precision.** In a hand check of 20 alerts (all of them if fewer), at least 17 must name the right stock, with a headline of the kind the tag claims. The check excludes word collisions, military strikes, strike prices and stakes in unrelated deals.
4. **B: load.** A median of at most 10 alerts a session.
5. **C: release days are over-represented.** Over the judging window, compare two shares. The first is the share of market-day events with a release in the 6 hours before. The second is the share of all sessions with a release between 08:00 and 16:00 New York that day. The first must be at least 1.5 times the second, with at least 4 market-day events. With fewer than 4, C stays a trial and is judged again at 60 sessions.
6. **C: load.** A median of at most 2 alerts a session.

## What the replay is expected to show

This is written before the replay. If the replay shows otherwise, the replay result is reported as it is.

- **"Analyst downgrade"** (Tesla −7%): caught by B through the named subject.
- **"Activist stake"** (PepsiCo +4%) and **"factory strike"** (Boeing −4%): still gaps. Both moves are under B's 5% floor, and the floor is not lowered to catch them.
- **"Forced selling by one fund"**: caught by A in the replay, because the case's blocks are $2–3B. The live feed would not carry them; see A's base rate.
- **"Hot inflation print"**: the case is rebuilt as the platform now builds it. The broad move is X1's market-day event for QQQ, not a radar reading, since the radar's universe is companies only. The case uses the real CPI day of 13 Sep 2022 (QQQ −5.5%). It is caught by C. X1's own market-day rule also speaks, as it would live.

## Correction before any live reading, 17 Dec

The full test run found that rules A and C asked for block and release events scored 0.0 or more. The correlator keeps only events scored 0.15 or more in the window the rules search, so a 0.0 floor states something the rule cannot do. Both joins now ask for 0.3, the floor the other rules use for these kinds. In the last 7 days every equity block and every macro release scored 0.35 or more, so nothing is lost. The pass marks above are unchanged, and no live alert had been read.
