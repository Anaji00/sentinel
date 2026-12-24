# Story memory, 24 December 2026

Every kept headline now records whether its story was already known: `source_details.story.memory` holds `kind` (new, repeat or update),
the story's `thread_id`, the closest stored earlier report, the hours since the last one, how many reports there were, and what this one adds.
It is a record only. No score, alert, tier or trade reads it, and 700 headlines gave identical scores, tags and kept rows before and after.

## Why

The novelty score looks back 500 headlines, which is hours. A story that returns after three days counts as new, and a new fact in an old story
counts as a copy.

## How it decides

- Ten days or 20,000 headlines are remembered, and read back from the database after a restart.
- While a story is running (24 hours, 12 for price moves and attacks), two headlines are one story when they share 0.52 of their words' weight.
- After that, words are not enough. Both must state the same thing about the same subject, and not a thing that happens every week.
- An update needs a fact or a figure the earlier reports did not have. A figure within 5% of an earlier one is the same figure.

## Measured on public headlines (AG News, business and world, paced at 1,500 a day)

The dates in that set are missing, so hours come from the order of the headlines. One person (the author of the rules) judged every sample.

| Sample | Right |
|---|---|
| Repeats within 24 hours, second part of the training file | 46 of 50 are the same story |
| Updates, same part, after two corrections made on that part | about 37 of 40 the same story, about 33 of 40 truly add something |
| Stories back after more than 24 hours | 22 of 25 |
| Updates, separate test file, untouched until the end | 16 of 19 |
| Repeats, separate test file | about 30 of 40 |

The test file is a thin sample over many months, squeezed into three days, so different days' bombings and market moves meet there more often than
they would live. That is the likely reason for 30 of 40, and it is not proven.

**Missed:** about 1 in 8 headlines called new did have an earlier report, worded too differently. Roughly three quarters of known stories are
found. A lower threshold joined different events about as often as it found the missing ones.

Cost: 0.4 ms a headline (median), 2 ms at the 99th percentile. The refill of 20,000 rows was run against a real Postgres 16.

## Before anything may read it

Draw 100 live headlines after a week, 50 repeats and 50 updates. Use it in text only if at least 90% are the right story. Using it in a score
needs its own registered test, and Alessio's approval if alerts change.
