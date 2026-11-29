# Build list, 27 November 2026

Owner, 27 Nov: "build all reccomended fixes from other sessions". IDs are each session's own. Rules for this round: one writer per file; sessions build and run
targeted tests only (no full suite, no deploy, no restart, no commit, no live data change); the coordinator runs the full suite, gets review and deploys.
`shared/db/migrate.py`: append only, take the next free number, re-read just before editing.

## A. Building now (no further owner decision)

| Owner | Items |
|---|---|
| agent-suite | retool plan; audit R1 (row at record time), R4 (cluster by entry session), R7 (mark pre-fix flags); review G6, G8; gate admit/shed **logging only**; LLM output range and count checks (system R1, no rejection of scenarios) |
| improvements | C0 (correct the invalid re-grade table), F14b, B2 (read-only script), G1 |
| swe-review | S4, S5, G7, T1 (call-order test), L9 (comment only), audit R11 (plain message when the report is missing; message only, no trading logic) |
| swe-review (moved from layer-audit) | audit R5 (list graded rows a bar repair touches; no re-grading) |
| collection-fixes | K1, K2, K3, K4, K6, K8 (collector part), audit R10 (Cboe refusal shown in health; no workaround), system R6 (news log line) |
| anomaly-scores | score health check schedule (#3), registered offline tests #7 and #8, offline expected-move model (#6), audit R9 (headline subjects, enrichers/news.py) |
| system-research | R4 (register bar first), R7, R10 (except the idea-cap backfill), R11 (audit loops), contradiction flag stored record-only (R9), N2 (stamping only), N5 (writer fix only) |
| quant-trials | T-a (register first), T-b, T-d (record-only); T-c (stage 2 rerun) only outside 22:00-06:00 UTC and with no other heavy job |
| quant-research | #4 deflated Sharpe recorded beside promotion (no gating); #7 five-seed fresh draw (register first; after T-c, one heavy job at a time) |
| frontend | U1, U5, U8, U9, U11, U12, U13, U14; B1, B2, B4, B6 including the routes they need (not `routes/agents.py`, `predictions.py`, `calendar.py`, `market.py`, `changes.py`, `explain.py`, which others hold) |

**Waves** (several sessions at once exhausted the usage limit on 27 Nov): wave 1, sent 06:12 UTC: agent-suite, swe-review, improvements, collection-fixes
(layer-audit R5 moved to swe-review). Wave 2, after wave 1 reports: system-research, frontend, anomaly-scores, quant-research. quant-trials builds on the
owner's direct instruction in its own chat.

## B. Needs the owner's own yes (not built live)

- **Trader and money:** L6 (no flip-open after an unfilled close), F1 extra guard (empty positions with fills on record), G4 (shadow after the order loop), L10 (keep a held name that fails the size bound), F12h (holidays in the stale-score guard), three-day factor-key fallback (S2/R11 TTL), shortfall veto, covariance weights, drawdown rule adoption, tranches, five-seed live, kill switch, deflated-Sharpe as a gate.
- **Changes scores or which events get model calls:** one grade definition (audit R2), flat-band rule (R3), consensus base-rate filter (R6), contradiction flag into consensus, one-vote consensus, random 15% admits, ranking by calendar facts, producer calibration live caps (#9), options after-hours score ties (#1), bare "nuclear" threat floor (#2), short-volume form B, Kalshi cap form b, db_writer lower rescore (#13), scenario admission gate and templated probabilities (R2, R8), calibrated idea score shown live, idea-cap backfill.
- **Data deletion or rewrite:** API-key hash migration and cookie behaviour (L3, L3b), re-grading repaired rows, scorecard rebuild (B5), graph pruning/back-fill/dedup (N3-N5 deletions), dead-topic deletion, old Wikipedia rows, `REDDIT_*` lines in `.env` (the owner edits `.env`).
- **Outward or accounts:** Cboe retire or replace, Reddit OAuth, live replay of missed EDGAR events (K5), real price-alert test.
- **Design and wording:** frontend U2, U3, U4, U6, U7, U10 wording, U16, B5 baseline, six-entry sidebar.

## C. Not buildable now

Waiting on dates or samples (T1 per-name repeat after 1 Dec, quoted-fee re-score and rebuild shortfall, fill-model fit, shock grading, P6, direction rerun,
forward score checks ~20-21 Dec, interaction grading), stored data not available (U15, B3 history beyond 200 trades, B7), or not recommended by its own author
(five-seed live, shortfall gate on, covariance live, bag adoption).

## Outcome (27 November, 11:50 UTC)

- Full suite on the combined tree: 6,694 passed, 37 skipped; no code changed during the run. swe-review: no blocker in what it read (it did not review the frontend,
  collection K2-K4/K6/K8 line by line, most of the improvements and system-research diffs, or some pure modules). Nothing committed.
- Migrations 0106 and 0107 applied. Recreated 11:27-11:30 UTC: agents-fast, agents-heavy, api-gateway, enrichment, correlation, collector-tradfi, collector-filings,
  collector-macro, collector-prediction, collector-sar. Checked 11:48: 15 minutes with no restarts or tracebacks, no error lines, 236 events since 11:30; 14 call
  rows stored at record time, all with a source event; gate log writing (4 rows, all admissions so far); combined view empty with the record-only reason
  (28 of 28 bulletins record-only).
- **Not live:** factor-model (grader logging, S4, S5, R5 is a script, deflated-Sharpe item not built) until after 21:15 UTC; the frontend image (U1, U12, U14,
  not browser-checked). **Not seen live yet:** K1 bar-hole repair, K4 8-K gap fill, Cboe 'refused' status, a gate refusal row.
- **Not built:** frontend U5, U8, U9 (record-only labels), U11, U13, B1, B2, B4, B6; quant-trials T-a to T-d and quant-research items (both stopped at the usage
  limit; the owner gave those two sessions direct instructions); random 15% draw; Reader and T1(b); T2 run (needs 400 facts); enriched_at; R11 loop fixes (audit only).

## Owner approvals, 27 November about 13:55 UTC (answers given in the coordinating chat)

| Group | Approved (and nothing beyond it) | Builder |
|---|---|---|
| Trader | L6 no flip-open until the close fills; F1 no trading when positions read empty but fills are on record; G4 cost recorder after the order loop; F12h holidays are not missed sessions; L10 keep a held name that fails the size bound for now; S2 stored copy of scores past the 3-day expiry, **the stale-score block unchanged** | coordinating session only (no other writer on trader files) |
| Scoring | one right/wrong rule matching the daily-price grade (audit R2); flat calls judged once (R3); unnamed rows out of the consensus base rate (R6) | agent-suite |
| Scoring | after-hours option ties (anomaly #1); civil nuclear-energy news no longer scores as a threat (#2) | anomaly-scores |
| Selection | random 15% of eligible events get a model call, **within the current call limits** | agent-suite |
| Stored data | re-grade rows whose price bars were repaired; rebuild scorecards only where exactly reproducible (B5) | improvements |
| Stored data | API-key hash identity with row migration and the bad-key-plus-good-cookie behaviour (L3, L3b) | swe-review |
| Stored data | delete duplicate or junk graph links and the two unused topics (system-research); old Wikipedia rows (collection-fixes) | scripts with dry run and backup |
| Design | frontend U2, U3, U4, U6, U7, U10, U16; **the owner reviews them in the browser before they are deployed** | frontend |

Every deletion or rewrite: the builder writes a script that is dry-run by default and saves the affected rows first. **No builder runs it.** The coordinator runs it after
showing the owner the dry-run counts. **Not approved** (still held): contradiction flag into consensus, one-vote consensus, ranking by calendar facts, producer
calibration live caps, short-volume form B, Kalshi cap, db_writer rescore, scenario admission and probabilities, calibrated idea score, idea-cap backfill, shortfall
veto, covariance weights, drawdown rule, tranches, five-seed live, kill switch, deflated-Sharpe gate, graph back-fill, scorecard rebuilds that are not exact,
anything with an outside account or service (Cboe, Reddit, EDGAR live replay, price-alert test).


## Data changes applied (28 Nov, about 03:15 UTC; owner's yes in the coordinator chat to the three previews)

- Re-grade: 246 rows rewritten; a repeat run finds 0 disagreeing. Their beta figures are blank until the daily grader refills them. Backup: `regrade_backup_27nov.csv` (246 rows).
- Graph: 86 junk-endpoint edges deleted; a repeat run finds 0 in the default classes. Mirrored links were not touched; no nodes deleted. Backup: `graph_cleanup_backup_27nov.jsonl` (86 lines).
- Wikipedia views: 2,324 rows deleted, 0 left. Backup: `wikipedia_views_backup_27nov.jsonl` (2,324 lines).
- Scorecards were not rebuilt. Restoring from the backups has not been tested. The backups are not committed and not ignored by git.

## Cyber data deleted from the graph (29 Nov, about 02:48 UTC; owner's yes in the coordinator chat to the preview)

- 55 `Entity` nodes (45 CVE ids, 6 BGP hijack records, 4 spellings of the retired cyber rule) and 4 links (3 on the rule; DFIV to INTEL (GLOBAL) whose text was a BGP hijack alert). Script: `scripts/purge_cyber_graph.py`; a repeat run selects 0.
- Kept: real companies, a token and a person with cyber or hacker in the name; five stock links among security companies; the neighbours of the removed links.
- Backup: `cyber_graph_backup_29nov.jsonl` (59 lines, same ids as the preview shown). Restoring from it has not been tested. Not committed.
- The graph's refusal of new cyber artefacts is written and tested in a copy; it is live only after the agent services are restarted with it.
