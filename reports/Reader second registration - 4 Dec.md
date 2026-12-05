# Reader, second registration: T1(b2) (written 4 December 2026, before any filing of this sample was read by a model)

**Not to be run** until the owner has accepted the labelling plan below and agreed to the calls. The first test failed on 3 December and is not re-scored.

## Why a new test

Of the first run's 24 share-sale "false alarms", 15 were filings listed under item 1.01 (a material agreement). Some state a real unregistered sale; some retell an
old one. The filer's item number is a weak answer key in both directions.

## Sample

- Original 8-K filings (not 8-K/A) with a filing date **after 27 November 2026**, none of them among the first test's 490.
- Every one whose filer listed 3.01, 3.02 or 4.02, plus **200** others drawn at random (seed 20261204).
- **Closes** when there are at least 30 filings listing 3.02 and at least 200 filings in all. If that has not happened by **28 February 2027**, report "not
  judgeable". Counted on 4 December: 24 filings with 3.01, 4 with 3.02, 1 with 4.02 over four filing days, so about a month or more for share sales (a rough
  estimate from a holiday week).

## What the Reader must do

Report a delisting notice, unregistered equity sale or non-reliance only when the filing reports it **as new**: happening now or since the company's last report.
An event retold ("as previously disclosed", a past agreement recited as background) does not count. Debt that cannot become shares is not an equity sale.

- Model `gemini/gemini-3.1-flash-lite` for the whole series, prompt and code frozen as **reader-2** (to be written, and its hash recorded, before the first call).
- Same input as before (`reader.masked_body`). The keyword rule (`reader.keyword_types`, unchanged) is scored on the same filings.

## Answer key and the owner's hand check

1. Where the reader and the item number **agree**, that is the answer, except for the check in step 3.
2. Where they **disagree** on a type, the owner decides from the filing text, **without seeing which side said what**: is this event newly reported here, yes, no or
   unsure. "Unsure" removes that filing from that type.
3. **50 agreeing filings** drawn at random (same seed) are mixed into the same sheet. If more than 2 of the 50 are judged wrong, the answer key is too weak and
   the whole result is void.
- Expected work: perhaps 30 to 50 disagreements plus 50 checks, about one to two hours (rough).

## Pass numbers (unchanged from the first test)

Per type with at least 30 cases in the final answer key: **precision at least 0.95 and recall at least 0.85**, on at least 200 filings. A type with fewer cases is
reported and not judged. A model step that does no better than the keyword rule is not used for that type.

## Spend and rules

One call per filing, once (about 400 to 500 in all, an estimate), at most 100 a day, hosted free tier only, no retry after a timeout or quota refusal, never the
local model. The score file is the only consumer. Nothing is changed after the result is seen. Counts as one new registered trial.
