# What a headline says, 24 December 2026

Second round of enrichment work. Everything here is a record: no stored event, tag, score or alert changes. 700 public headlines read by the
old and the new code gave the same rows kept, tags, names, subjects, scores and tones. The one stored value that moves is
`events.corroboration`.

Deployed on: ________ (the series break for `events.corroboration`)

| New on headline and social events | Where it is stored | What it says |
|---|---|---|
| `story_id` | `events.source_details->>'story_id'` | The event id of the first report of the story; every later report within about 6 hours shares it |
| `story.facts` | `events.source_details->'story'` | Up to 3 of: what happened (`headline_facts.KINDS`), to whom, direction, and whether it happened, is planned, is possible or is denied |
| `story.numbers` | same | Percentages, basis points, sums of money and counts, with their units |
| `story.tone` | same | Good or bad for the subject, or nothing when the headline does not say |
| `story.company_check` | same | Today's company names and the name table's, only where they differ |
| `disputed_by` | `events.corroboration` | Outlets reporting the opposite |

## Source agreement

"Fed raises rates" and "Fed cuts rates" used to count as two sources for one story. Now an opposite report is its own story and each row names
the other's outlets. The same event with a clearly different number, or for another company, is not a second source either. Headlines are also
compared without their summaries, because two outlets word a headline alike and the summary under it differently. In 4,000 public business
headlines 265 more joined a story and 38 no longer did. In the samples read, most of the joined ones were right. Some that no longer join were
right before (one market named two ways), which costs a second source rather than inventing one.
A restart now reads the last 6 hours of stored headlines back, so it neither forgets a story nor gives its copies new ids.
`NEWS_CORROBORATION_WEIGHT` stays 0: until it is graded neither a second source nor a dispute moves a confidence (tested).

## Measured

| Test | Result |
|---|---|
| Facts on 160 unseen public headlines, labelled before the rules were run | 48 of 49 right on what happened and direction; 43 of 66 labelled facts found |
| Who it happened to, same headlines | about 42 of 49 right; the misses were then used to improve the rules |
| Facts on 110 further headlines, judged after the rules were run | about 96% right on what and direction, 91% on whom |
| Tone against 4,783 held-out headlines labelled by people (Indian market news) | when it speaks, 93.5% right and 2.4% opposite, against 73.7% and 12.4% for today's word count; it speaks on 30% of headlines, against 28% |

The labels in the first three rows were made by the same author as the rules (Claude), and the headlines are old public ones, not live ones.
None of this says a fact predicts a price: the 26 November study found no edge in headline tone, and nothing here has been tested for one.

## After deployment

1. Next day: share of headlines with facts, expected near 30% on market news and lower on general news:
   `SELECT count(*) FILTER (WHERE jsonb_array_length(source_details->'story'->'facts') > 0), count(*) FROM events WHERE type = 'headline' AND occurred_at > NOW() - INTERVAL '1 day';`
2. Read 50 rows where `corroboration ? 'disputed_by'`: the two outlets should really contradict each other.
3. After two days: `scripts/company_label_sample.py differ` gives up to 100 headlines the two name readers disagree on. Labelling them says which
   reader is better there; the switch still needs the 300-headline test.
