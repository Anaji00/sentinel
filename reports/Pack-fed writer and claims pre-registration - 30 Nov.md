# Checkable claims and the pack-fed writer: rules written before any result (30 Nov 2026, about 05:40 UTC)

Nothing here changes a published scenario, its confidence, an alert or a trade.

## 1. Claims (record only)
- Every signal of a new scenario is stored in `scenario_claims` as a claim or as unmeasurable with its reason
  (`shared/utils/scenario_claims.py`, version 1). Rules compile a sentence only when every word in it is understood; a model may only name
  the measure for a sentence the rules cannot place, never a number, stock, deadline or filing.
- A claim counts only sessions after the last one finished when the scenario was written.
- Seen before these rules, on 453 signals of 69 stored scenarios: 152 (34%) compile by rules; 49 more could be offered to a model; 162
  compare stocks or need other data; 85 name no priced stock. Two earlier versions of the rules accepted claims they should not have.
- **Read after 200 settled claims.** Report met and not-met shares by polarity (confirm, deny), by who compiled the claim, and apart for
  claims whose bound was under half the stock's usual move. No conclusion about any kind of scenario below 50 settled claims of that kind.
- **Faithfulness check, before any score is shown to a user:** a person reads 60 random compiled claims against their sentences. More than
  3 unfaithful (5%) means the rules are fixed and the count restarts under a new version.

## 2. The second draft (record only)
- On at most 3 scenarios a day, the same hosted writer gets the same prompt plus the research pack's statements, with two instructions
  replaced (`REVISED_DIRECTIVES`: name no cause without evidence; plain measurable signals with thresholds no smaller than the usual
  range). It is stored in `scenario_pack_shadow` and shown to nobody. Prompt version 1.
- It tests the two changes **together**. It cannot say which did what.
- Why these changes: in 7 days of stored scenarios, 40 of 69 named insiders and 55 manipulation where the alert's description did not,
  and 57% of 150 price thresholds were under half the stock's usual move (median 0.41 times it). The live instructions ask for
  cross-domain convergence with "insider options sweep + cyber CVE" as the example, always three theories, and show an example threshold of 5.
- **Read after 40 pairs, once.** Per pair, written draft against second draft:
  (a) causes named with nothing in the writer's input showing them; (b) share of comparable price claims inside the noise;
  (c) share of signals the rules can check; (d) share of stated numbers not found in the writer's input.
- **Switch only if all hold:** (a) lower on average and not higher in more than a quarter of pairs; (b) lower by at least 20 percentage
  points; (c) not lower; (d) not higher by more than 2 percentage points. Otherwise the live instructions stay and the result is reported.
- A switch is a new dated writer version; confidence calibration and scenario grades are not compared across it.
- Limits known now: (a) is a word test and cannot tell a cause asserted from one ruled out; the writer may fall back to another hosted
  model when its quota is full (its own setting), which the pair does not record.

## 3. Cause of an unusual move
Shown as a reading of one headline, with its quote and link, never as proof. After 30 answers, report how many were found, none and
rejected for a quote that is not in the headline. A person reads 20 found causes; more than 3 that do not explain a move of that direction
turns the feature off.

**Change, 30 Nov about 13:35 UTC, approved by the owner, before any live answer.** A share sale (`capital_raise`) is no longer accepted as
the cause of a rise; such an answer is stored as `against_the_move` and shown as no cause. It was added because the one test answer seen
before launch blamed a 47% rise on the closing of a share sale, with a real quote. The 30-answer report counts `against_the_move`
beside found, none and rejected. The reading of 20 found causes and its bar (more than 3 wrong turns the feature off) are unchanged. No
other pairing of cause and direction is ruled out.

## Restarted 24 Dec 2026
The pair count restarts at writer input version 4. Until then the hosted writer's prompt was cut to a 4,096-token window, so the first draft
was written with no event rows and almost no news, and (a) and (d) above compared the second draft with a starved one. Earlier pairs are kept
and reported apart. The rules above are unchanged. Reason and date: `Scenario labels frozen - 24 Dec.md`.

## Restarted 3 January 2027, written 31 December 2026
The pair count restarts at 3 January 2027, 12:00 UTC, or later if the switches of the second log check go on later (`stock_section_trial.COUNTS_FROM`). A pair counts
when its scenario was written after that and its stored research pack lists exactly the switches in `stock_section_trial.PROMPT_NOW`. Reason: the prompt and the evidence
wording of both drafts change. Earlier pairs are kept and reported apart. The rules above are unchanged, and no pair was looked at.

Added 1 January 2027, before any such scenario exists: scenarios started by a breaking story (`SCENARIO_FROM_BREAKING`, origin `breaking`) are left out of
this comparison. They come from a source that did not exist when it was registered, so turning that switch on or off does not restart it.

Added 1 January 2027, before the count starts: `SCENARIO_TITLE_LAST` (the title is written after the hypotheses) joins `stock_section_trial.PROMPT_NOW`, which now
names seven switches. Both arms get it. Size, tests and pass marks are unchanged, and no result was looked at.
