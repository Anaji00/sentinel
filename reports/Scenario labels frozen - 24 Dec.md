# Scenario labels frozen (24 Dec 2026)

Nothing learns from the scenario tracker's `confirmed` and `denied` from this date. Every label written before it, and its history, is kept as it was. The change takes effect on a host when the code is rebuilt there: record that date next to this one.

## Why

The labels say that a scenario's words were found in later headlines, or that time ran out. Run on made-up events, the tracker confirmed a call for a rise above 5% on a 3% fall, confirmed "no guidance cut" on the cut itself, counted one event again on every sweep for two days, and confirmed a scenario on evidence against a rival hypothesis alone. How often this happened to stored scenarios has not been measured.

## What stopped reading them

Set `SCENARIO_LABELS_TEACH=1` to bring all of these back at once.

| Reader | What it does now |
|---|---|
| Alert confidence calibration | Publishes the raw score, marked uncalibrated. The fitted map mostly lowered scores, so expect more alerts in the upper tiers |
| Rule records (`rule_failure`, `rule_success`) | No verdicts from the tracker, and the ones already counted no longer weigh: a rule is judged on people's verdicts alone (corrected later on 24 Dec; the first version still read the mixed counters). Rules already retired stay retired; `scripts/list_label_retired_rules.py` lists those people's verdicts would not retire |
| News source reliability | Every source is 0.5, as an unscored one always was |
| Discovery thresholds | The defaults (`labels_frozen`) |
| Precedents and base rate in the scenario prompt | Left out |
| Follow-up scenarios after a confirmation | Not written |
| Signal attribution page | Unavailable, with the reason |
| Brier record of hypothesis probabilities | Not extended. It was circular: the hits that moved a probability also scored it |

A news event's score is multiplied by 0.5 + 0.5 x reliability and dropped under 0.35. A source that had earned 0.8 goes from x0.90 to x0.75, so its stories need a novelty of about 0.85 instead of 0.71 to be kept.

## What a label means from here (rule 2 in the history entries)

- A signal with a direction, a size or "absent", or one that daily prices, daily volume or an SEC form can settle, is not matched on words. `scenario_claims.py` settles those.
- A signal counts once per scenario.
- A scenario is confirmed only when its leading hypothesis had one of its own watch signals found, and the note names that hypothesis.
- Silence lowers confidence only when a signal was being looked for by its words and none was ever found.

Fewer scenarios will resolve. Counts by status before and after are two different series.

## Trials and records this breaks

| Record | What happens |
|---|---|
| P6 Phase 1 (initial probabilities against how scenarios resolved) | Void. Registered again on the settled claims in "Scenario probabilities pre-registration - 24 Dec.md" |
| Pack-fed writer pairs (30 Nov) | The count restarts. Its baseline was a prompt cut to a 4,096-token window, with the event rows and most news missing. Earlier pairs are kept and reported apart |
| Stock facts in scenario prompts (23 Dec) | Starts under the 18,000-character prompt. Nothing had been written under the earlier size |
| Settled claims (`scenario_verdicts`) | Continues. It never used the labels. Scenarios written before and after the prompt change are to be shown apart when it is read |
| Alert confidence calibration, news source reliability, tracker status counts | Series break on this date |

## What replaces them

Nothing yet. The settled claims are the better outcome, but they are registered as a record until 100 two-sided hypotheses have been settled and read once. Whether anything learns from them is decided then.
