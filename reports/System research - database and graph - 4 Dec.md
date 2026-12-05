# System research: database jobs and relationship graph (4 December 2026, about 03:35-04:15 UTC)

System-research session, at the coordinating session's request. Read-only: no code, deploy, restart, commit, database write or model call.
Only this file was added to the repository. No test was run.

## 1. Every TimescaleDB policy job has reported failure since 29 Nov 19:55 UTC

**Seen**
- 24 of 25 jobs show `last_run_status = Failed`; the exception is telemetry. In the last 24 hours the history shows no success for any of the 23 that ran.
- Error: `24000 cannot drop portal "" while it is being set up`. First at 29 Nov 19:55:33, five on-schedule days of it since (216-334 a day on full days).
- The database image was rebuilt at 29 Nov 19:43 UTC. PostgreSQL went 15.19 -> 15.20 (compared with the `:before-upgrade` image).
  The database's extension is still TimescaleDB 2.28.3; the new image also ships 2.28.5.
- Nothing in the platform reads job status (no match for `job_stats` in code), so nothing flagged it.

**Cause (matched, not reproduced here)**
The 2.28.5 release notes list "#11015 Fix background jobs failing on new PostgreSQL minor releases", name 15.20, and say earlier patch versions are affected.
Reports: https://github.com/timescale/timescaledb/issues/11038 , https://github.com/timescale/timescaledb/releases/tag/2.28.5
(read through a fetch helper).

**What still works, and what does not**
- Work appears to commit before the error: continuous aggregates have advanced (5m SPY 00:55 against raw 00:59), compression is current for the
  chunks that are due, and neither prune procedure has an overdue row.
- Retention is **unproven**: no chunk had yet fallen due. The oldest `vessel_positions` chunk (9 Sep) falls due about 8-9 Dec.
- Failure back-off stretches schedules: at 03:36 the 1-hour aggregate was next due 08:43, the 4-hour one 20:52, the daily-class ones 6 Dec.
  Aggregates other than 1d are `materialized_only`, so readers (quant engine and radar read the 1h) get older bars during those gaps.
- Real job failures cannot currently be told apart from this one.

**Remedy (needs the owner's yes; not done)**
1. Confirm the latest backup (3 Dec succeeded per the sibling catch-up report). Choose a time outside the model run and market hours.
2. In a fresh session, as the first command: `psql -X` then `ALTER EXTENSION timescaledb UPDATE TO '2.28.5';`.
3. Restart the database container if background workers keep failing, then check `timescaledb_information.job_errors` after the next 5-minute run.
4. Pin the PostgreSQL base image and TimescaleDB package in `Dockerfile.timescale` (both float today), and add a job-failure line to the new
   platform-health section.

## 2. Relationship explorer shows an arbitrary quarter of a large name's links

- The NVDA "opens empty" report is **no longer true**: it opens at one and two steps, and none of the first 40 hub entries opened empty.
- But `GET /graph/entity/{id}` applies `LIMIT 60` with no `ORDER BY` (`services/api_gateway/routes/graph.py`), then removes duplicates and sorts.
  NVDA: 54 of 217 stored links shown, **all `SYMPATHY_MOVER`**; its 65 peer, 23 Granger, 18 stake and 6 supplier links are absent.
  AAPL 56 of 183 (54 sympathy); MSFT 54 of 175; AMD 47 of 175.
- The response carries no total, so the page cannot say anything was cut.
- Fix: a quota per relationship type with a defined order inside it, and return the stored total per type.

## 3. Old and duplicated links reach the quant advisory

`GRAPH_CONTEXT_FIXED` reads on in both agent containers. Its query takes 12 links ordered by `coalesce(weight, confidence)`.
- Weights saturate at 1.0 (690 of 4,417 sympathy links are at 0.99 or higher), so the order among them is arbitrary.
- No age cut: NVDA's 12 include about 9 not updated for 30+ days (one from 13 Aug with no weight, which sorts first), and SI=F three times.
- Across the graph, untouched for 30+ days: sympathy 3,273 of 4,417; Granger 768 of 2,540; statistical 283 of 587.
- Two sympathy links still carry a weight above 1 (maximum 90).
- Fix: one row per pair, an age cut or decay, nulls last, rank on confidence. It changes advisory prompts, so date the change.

## 4. Aircraft stored twice

- 7,912 aircraft identities have two nodes differing only in the case of the id. The name uniqueness constraint is case-sensitive.
- 9,004 upper-case-id nodes (among ids containing a letter) were last updated late August; lower-case ones are current. They hold 19,784 location and
  9,003 registration links, so an aircraft's history is split.
- Fix: a one-off merge onto the lower-case node, with an export first. Destructive, so owner approval. I did not trace why the old path stopped.

## Smaller observations

- 34 ontology proposals were dead-lettered while Neo4j was unreachable (last 3 days) and are unresolved; `failed_events` holds 13,108 unresolved rows.
- Graph size: 76,650 nodes, 233,548 links. 327 of 347 crypto-asset nodes have no link.
- 132 identities are both `InstitutionalFiler` and `Person`; I did not judge whether that is intended.
- Checked and already fixed since my earlier notes: the watchlist sorted-set check, and the 403 sign-in loop.

## Built on 4 December (items 2, 3 and the item 4 script; nothing deployed or committed)

- **Explorer (item 2), in the working tree.** `routes/graph.py` and `shared/utils/graph_links.py`: ordered before cut, shared out by type,
  `link_totals` and `total_links` returned, and at two steps the first step is listed first (the page takes its centre from the first row).
  Read-only runs against the live graph: NVDA 60 of 220 across all 12 types (54 sympathy before); warm calls 0.7-2.4 s, first NVDA call 14.7 s.
- **Advice links (item 3), NOT applied.** `quant_trading_engine.py` may belong to the agent chat, which was asked and had not replied.
  The selection function is in the tree; the engine edit is `reports/graph_advice_links_4dec.patch` (applies cleanly; its test passes on a copy).
  Rule string stored with each advisory: `2026-12-04 one per name, age-decayed confidence, 90-day limit`. **The change takes effect, and should
  be dated, from the deploy that includes the patch.** On a live read NVDA's 102 rows give 12 different names.
- **Aircraft (item 4):** `scripts/merge_aircraft_case_duplicates.py` and `shared/utils/aircraft_merge.py`. Not run, dry run included; its two
  statements were only compiled (`EXPLAIN`) against the live graph. `--apply` needs the owner's yes.
- **Left for others:** the page does not yet show "60 of 220" (frontend). NVDA's advice picks include leveraged or inverse funds (NVD, SQQQ,
  SNDQ) as statistical links, which are true by construction and say nothing. One-step links are always worded outward from the entity,
  including inbound ones such as insider-of (unchanged here).

## Dated note: quant advice link selection changed (4 December 2026)

The agent-suite session approved the engine edit and it is now in the working tree (the patch file is applied; do not apply it again).
**Quant calls made after the deploy that restarts `agents-heavy` use the new link selection and are not to be pooled with earlier calls.**
Each advisory with graph links stores `graph_context.link_rule = "2026-12-04 one per name, age-decayed confidence, 90-day limit"`.
The deploy time is the cut-off and is still to be filled in by whoever deploys. This supersedes "NOT applied" above.
Tests: agent standing, graph and review files 183 passed; quant test files 85 passed.

## Not covered

Backups off the machine, the benchmark's one-session offset, model and agent measurement: see the other 4 December notes in this folder.

## Deploy record, 4 December 2026

agents-heavy restarted 20:58:18 UTC: the advisory link rule (`graph_context.link_rule`) applies from then; do not pool with earlier advice. api-gateway
(relationship explorer totals) restarted 20:56:51 UTC.
