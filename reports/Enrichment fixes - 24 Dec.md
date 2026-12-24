# Enrichment fixes, 24 December 2026

Series break. The break date is the day this code starts running on the host, not the commit date. Write it here when it is deployed: ________

| What changed | What no longer compares across the break | Direction |
|---|---|---|
| First-story scorer locked; a second read keeps its first score | `events` headline counts and `anomaly_score`; every rule or trial that counts headlines | Up. Public test headlines in batches of 15: 12% kept before, 73% after |
| Countries, metals and everyday words are no company | `subject:stock:` tags, most of all CHN, TWN, IFN, KF, MXF, GF, NGD, GTEC, NVMI, RS | Down to near zero for those |
| Headlines need a listed organisation or a sanctions story | `sanctioned_ofac` and `sanctioned_ofac_mention` on headlines, and scores of 0.85 and over on Iran stories | Down |
| Every report is counted before the score floor | `events.corroboration` (`independent_sources` over 1) | Up from near zero |

## Decided by a later test, both off

- **`NEWS_COMPANY_TABLE`** (one generated name table). Pass mark, set before any live headline was read: right in at least 95% of the companies it
  names, and finds a larger share of the labelled ones than the present readers, on 300 random live headlines labelled by hand. Tool:
  `scripts/company_label_sample.py`. Draw the sample two days or more after deployment. On templates it finds 98.4% of S&P 500 names; its word lists
  were read against those names and a public set of Indian headlines, so neither counts as the test.
- **`NEWS_CORROBORATION_WEIGHT`** (a second independent outlet raises a correlation's confidence by up to 15%). Until graded, a corroborated story
  keeps the 0.75 weight that single-sourced stories have. `services/reasoning/signal_attribution.py` already reads the count.

## Checks after deployment

1. `enrichment.news.below_score_floor` against stored headlines, per feed, for a day before and after.
2. `shared.first_story.novelty` in the failure counts: expected 0.
3. `SELECT count(*) FROM events WHERE type = 'headline' AND occurred_at > NOW() - INTERVAL '1 day' AND (corroboration->>'independent_sources')::int > 1;` above 0.
4. `SELECT count(*) FROM events WHERE occurred_at > NOW() - INTERVAL '1 day' AND tags && ARRAY['subject:stock:CHN','subject:stock:TWN','subject:stock:IFN','subject:stock:NGD'];` near 0.

## Left out on purpose

- A better sentiment reader. The present one is right on 32% of a public labelled set, but the 26 November study found no edge in headline sentiment,
  and the public labels are Indian market news.
- A neural name matcher, speed work and score tuning: none showed a gain that the fixes above do not give.
