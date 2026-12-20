# Case file labels: pass marks, 18 Dec 2026

Written before the fix. Sixth item of HANDOFF_FOR_CLAUDE.md: `/case/{ticker}` shows raw names (`fil_change = 0.01416`) and citations cut mid-word (`(Scherbina & Schl`).

Baseline, 718 stored files: every `feature` fact starts with an internal name; descriptions are cut at 120 characters, headlines at 160, both without a mark.

Marks, over every case file the API serves:

- L1: no fact contains an internal feature name. Pass: 0.
- L2: no fact has an unclosed bracket from a cut. Pass: 0 among feature facts.
- L3: no fact contains a paper citation. Pass: 0 among feature facts.
- L4: every name in the feature registry has its own wording, held by a test, so a new feature cannot ship without one.
- L5: ids, kinds, values, dates, sources and the number of facts are the same before and after. Pass: 0 differences.
- L6: the frontend's own cleaner leaves the new sentences unchanged.

## Results, 18 Dec 2026 13:20 UTC

Live in the API at 13:20 UTC. Over 400 case files, 5,627 facts (2,230 feature facts): L1 0, L2 0, L3 0, L5 0 differences. L4 is held by `tests/test_feature_words.py`. L6 passed on every sentence. Gate: 9,304 passed, 28 skipped. The route was called in the agents container with the live Redis, not through a signed-in browser.

The job that writes the files runs in factor-model, which has not restarted. Until it does, stored files keep the old text: the API rewords feature facts on read, the agents still read the raw text, and headlines over 160 characters still end mid-word. After the restart the analyst's prompt wording changes, so its forecasts before and after are not worded alike.

Found, not fixed: 317 of 2,230 feature facts are older than the feature's own valid window (`ttl_days`); `_FEATURES_SQL` in `case_file_job.py` reads back 45 days for all of them. Largest: `ev_alert_drift_5`, 123 of 214, valid 5 days, oldest 44.

## Expired facts dropped, 18 Dec 2026 14:12 UTC

Asked for by the owner. A feature fact past its own `ttl_days` is left out when a file is written and when it is read (`case_file.readable`, used by the API, the analyst and the scenario writer). Live check over 400 files: 317 dropped, all of them feature facts; 0 left past their window; every other fact unchanged, ids kept. Gate: 9,307 passed, 28 skipped.

The analyst and the scenario writer also read the plain wording from 14:12 UTC, so the analyst's forecasts before and after that time saw different facts. This replaces the note above about waiting for factor-model. Still waiting on that restart: long headlines cut mid-word.
