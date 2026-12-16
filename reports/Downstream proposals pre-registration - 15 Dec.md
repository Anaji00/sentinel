# Downstream proposals: grading pre-registered (15 Dec 2026)

Written before any of items 1, 2 or 5 runs live. Status (16 Dec): built, gated, deployed in shadow or behind its gate as stated below.
Baseline (12 days to 15 Dec): 112 scenarios, 73 subjects; 46 from the peer-cointegration rule, 0 confirmed or ruled out;
31 of 113 have a routine/null top hypothesis; 706 of 855 claims unmeasurable; subject tags only since 11 Dec 23:11 UTC.

## Item 1: board as a scenario source (stock and market subjects only, inside the daily cap)
- Unit: one scenario whose origin is the board source.
- Judge at 30 settled claims from board scenarios, compared with convergence-source scenarios over the same days.
- Measures: share of claims settled (met or not_met), confirm rate, share with a routine top hypothesis.
- Pass: settled share not below convergence's, and confirm rate not below convergence's. Fail on either: source off (cap 0).
- Noise guard: board scenarios per day must stay within the existing cap; no new model calls.

## Item 2: same-subject evidence lines (shadow only)
- Logged per scenario: extra kinds the lines would add (kinds tagged on the subject in the prior 24h not already cited).
- Run 5 sessions in shadow. Promote to the prompt only if at least 25% of scenarios would gain 1+ kind and no more than 10 lines per prompt.
- After promotion: compare confirm rate of scenarios with and without added kinds; no claim of improvement below 30 settled claims per arm.

## Item 5: peer-rule scenarios only when corroborated
- Corroborated = a second alert family on the subject in 24h, or a board entry. The rule's alert is still stored.
- Judge: scenarios per day from the peer rule (expected to fall), settled share and confirm rate of corroborated peer scenarios vs the 46 uncorroborated baseline.
- Pass: settled share higher, confirm rate not lower. Fail: revert the gate.
- Every refusal is counted with dropped("reasoning.peer_uncorroborated").

Items 3 and 4 are graded in the proposal message: share of claims measurable (now 17%), and writes saved with the verdict mix unchanged.

Implementation notes (16 Dec): item 1's board attempts share SCENARIO_CONVERGENCE_DAILY_CAP with convergence (and have their own
SCENARIO_BOARD_DAILY_CAP, default 3), so total calls do not rise. Item 2 is counted in Redis
sentinel:reasoning:same_subject_shadow:{day} (built, with_extra, extra_kinds); nothing is added to the prompt.

## Grading changes (quant proposals, shadow until judged)
- By-day alert grading: the grader stores correlation_families_by_day_{1,5}d (one unit per stock and day, t over days) and
  by_day_flips_{1,5}d beside the per-alert tables. Nothing reads them. Switch readers over only after the flip list has been
  reviewed by the owner; a family that flips from "moves more" to "no difference" is reported, not silently dropped.
- Alert move model: validated now needs the weekly (model IC - baseline IC) difference to have t >= MIN_T over MIN_WEEKS weeks.
  The verdict is expected to get harder to reach; no re-tuning to recover it.
- Shrunk family weights family_weights_{1,5}d: (lift - 1) x days / (days + 30). Stored only. Use for ordering alerts after 20 more
  sessions if the 1-session weights rank next-session move size better (Spearman, by-day units) than the current family order.
  strong_move_families and the trader's risk weights are not touched.
- Evidence-fusion decay (item 5 of the quant list): not built; its past-half-year test was not run.
