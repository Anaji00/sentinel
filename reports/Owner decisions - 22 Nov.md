# Owner decisions, 22 November 2026 (non-trader side)

Written by the system-research session from the stored reports and read-only checks; nothing here changes the code, the book or any setting. The trader and execution decisions are in the quant-research session's own file and are not repeated. Where I could not verify something I say so.

## At a glance

| # | Decision | Recommendation | Why in one line |
|---|---|---|---|
| 1 | Turn `SCORE_CALIBRATION_V2` on (equity-block anomaly score) | **Keep off; revisit after several more weeks** | The tier replay is done: it passed bars 1 to 3 weakly, bar 4 cannot be judged, and in the latest 30 days the blocks it keeps moved *less* than the ones it drops |
| 2 | Switch scenario probabilities to the family prior (P6) | **Later** | Phase 1 cannot run before about 200 resolved scenarios exist (about 10 days); the rule is already registered |
| 3 | Feed the contradiction flag into consensus (B5) | **Yes to storing it, no to changing votes yet** | 23% of directional calls contradict themselves or a sibling, but nothing shows that flagged calls are worse |
| 4 | Rebuild agent scorecards from durable rows (B5-rebuild) | **No (low value now)** | The double counting only affected the wargamer, which is now off |
| 5 | Hash the API key in identities (L3), with a migration | **Yes** | Eight characters of a credential sit in four stores; the fix is cheap and reversible |
| 6 | Neo4j: prune failed edges, back-fill supplier evidence, current-position flag, REGISTERED_IN flag handling | **Stamp first (yes), prune later; back-fill yes; current-position flag yes (do not delete history); REGISTERED_IN: see item 6d** | Nothing ever removes or marks a failed edge, but no reader needs them removed yet |
| 7 | Keep `NEWS_PRIMARY_V2` (P7) on | **Yes, keep on** | Old typing was 45% unmappable; live sample is mostly right; the digit-only code defect is fixed, one place-label oddity is left on purpose |
| 8 | Reddit OAuth credentials | **Sessions disagree: collection-fixes says yes, I and the parent say not now** | See item 8 for one line each; it is your call |

## 1. SCORE_CALIBRATION_V2 (rescore of equity-block anomaly scores)

**What it is.** A block trade's anomaly score would be set by how big the block is compared with that stock's daily dollar volume, instead of by absolute dollars. It is built and tested but switched off by a flag.
**Evidence.** On 97,362 block events over 90 days (`reports/Anomaly score calibration - 21 Nov.md`) the registered bars passed: the share scoring 0.8 or higher falls from 35.1% to 2.7%, and the correlation between the score and the following 5-session move rises from -0.033 to +0.122 (interval +0.022 to +0.275). **Correction from the anomaly-scores session's tier replay (22 Nov 07:15 UTC; reported to me by the parent, I did not re-run it):** bars 1 to 3 passed but weakly, the rescore floors at 0.35, above the 0.25 gate, so bar 4 cannot be judged, and in the latest 30 days the blocks the rescore keeps moved *less* than the ones it drops (at a 0.5 cut 13.2% against 26.2%; at a 0.6 cut 10.7% against 30.7%; 1 to 15 Nov 10.3% against 33.6%). Earlier I argued the family it feeds shows no excess move at 5 sessions (-0.10, t -1.95), which is true but does not outweigh a replay in which the kept blocks look worse.
**Recommendation.** Keep off; revisit after several more weeks of data. My earlier "yes after the tier replay" is withdrawn: the replay is done and does not support it.
**Cost or risk of turning it on.** 95% of blocks fall under 0.6 and 393,787 event-cut crossings fall; the blocks that stay high appear to be the less informative ones.
**Undo.** Not applicable while off; if ever on, set `SCORE_CALIBRATION_V2` to 0 and recreate enrichment.
**Test.** Passed weakly: registered R3b bars 1 to 3; the 30-day kept-versus-dropped comparison above argues against. Would prove it: a repeat of that comparison after several more weeks with the kept blocks moving at least as much as the dropped ones.

## 2. P6: scenario probabilities from the family prior

**What it is.** Today the model writes a probability for each hypothesis in a scenario. P6 would instead take the leading probability from how often that kind of alert was confirmed before, and let the model write only the mechanism and what would disprove it.
**Evidence.** `reports/P6 scenario probabilities design - 21 Nov.md`: 1,932 scenarios in 90 days, 22% confirmed; the model's probabilities are not templated (554 distinct triples) but hypothesis 1 leads in 74% (order bias); and there is no valid record of whether they are calibrated, because the old record is circular. Phase 0 (store the initial state of each scenario) is live.
**Recommendation.** Later: decide after Phase 1 grades the stored initial states (needs 200 resolved scenarios, about 10 days plus lag, no earlier peek). The registered rule decides: switch only if the family prior's Brier is lower by at least 0.01 with the interval excluding zero and the model's confidence has an AUC under 0.60.
**Cost or risk.** The confidence number every reader sees would change; the registered limit is no more than 15% of scenarios changing confidence class, otherwise it needs a separate decision.
**Undo.** The switch sits behind `SCENARIO_PROBS_FROM_PACKET` (default off).
**Test.** Registered in the pre-registrations file (Phase 1 metrics M1 to M3 and the Phase 2 rule).

## 3. Contradiction flag into consensus (B5)

**What it is.** A calls-quality module marks each directional agent call as contradicting itself or a sibling call on the same stock. B5 would store that mark and let the consensus step use it, for example by ignoring flagged calls.
**Evidence.** `reports/Improvements - 18 Nov.md`: of 3,518 directional calls in 30 days, 816 (23%) are flagged (374 self, 442 sibling). Nothing yet shows whether flagged calls do worse; and my date-clustered, beta-adjusted grading finds no agent with demonstrated skill at all (macro +46 bps, t 1.68; baseline +7 bps, t 0.46).
**Recommendation.** Yes to storing the flag (a column and a migration, record only); no to changing consensus votes until the flagged-versus-unflagged test is run.
**Cost or risk.** The migration is small; changing votes would change consensus outputs that feed reports, which is why it should wait.
**Undo.** Stop writing the column; dropping it is harmless because nothing reads it.
**Test (to register).** Flagged calls' beta-adjusted, date-clustered hit rate against unflagged calls over at least 20 dates; wire into consensus only if flagged calls are worse by a margin set in advance.

## 4. Scorecard rebuild from durable rows (B5-rebuild)

**What it is.** The Redis scorecards that hold each agent's hit rate and Brier score were once moved twice for a prediction that was resolved twice. The rebuild would recompute them from the resolved rows in `agent_predictions`.
**Evidence.** `reports/Improvements - 18 Nov.md`: one prediction was persisted six times; the fix (P4, built) stops new double counting, and only the wargamer v2 had repeats, which is now off. History was not rewritten. I did not read the rebuild's code, so its exact effect on consensus weights is unverified.
**Recommendation.** No for now: little to gain once the wargamer is off. Revisit if consensus weights are found to depend on the old scorecards.
**Cost or risk.** Agent hit rates and Brier scores would move once, with consensus weights and Kelly inputs for any agent that had repeats.
**Undo.** Keep a copy of the Redis scorecard keys before the rebuild.
**Test.** Rebuild into a scratch key and compare with the live scorecard per agent.

## 5. L3: API key hash with migration

**What it is.** The gateway names an API-key caller as `apikey:` plus the first eight characters of the key (`dependencies.py:511`). That name is stored with price alerts, alias records, cache keys and rate-limit keys; the fix stores a hash of the key instead.
**Evidence.** `reports/Senior code review - 18 Nov.md` (L3). Eight characters of a credential belong in no store. A second defect in the same block: a wrong `X-API-KEY` with a valid session cookie is rejected.
**Recommendation.** Yes.
**Cost or risk.** A migration must re-key existing rows (price alert owners, alias sources); a mistake would orphan alerts. Rate-limit and cache keys expire by themselves.
**Undo.** Take a backup of the affected columns first; the old and new identity can be mapped one to one while the key is known.
**Test.** Unit test that the identity is stable per key, differs per key and never contains key characters; a dry-run migration that counts rows to change and checks every price alert is still readable by its owner.

## 6. Neo4j: pruning, supplier back-fill, positions, REGISTERED_IN

Context: `reports/Neo4j graph audit - 18 Nov.md`. 70,849 nodes, 221,043 edges at the audit; additive fixes (default source, write guards, ordered reads) are already deployed.

**6a. Edge pruning.** What: nothing ever removes or marks an edge that failed its re-test. Evidence: 88% of correlation edges (380 of 433) and 79% of Granger edges (1,506 of 1,913) have no replication record; 18% of Granger re-tests survive. Recommendation: yes to stamping edges with `replicated` and the last check (additive); prune failed edges later, after the stamps show how many and which readers use them. Risk: a pruned edge cannot be re-created until it is discovered again. Undo: the 20 Nov deletion kept a backup file (`reports/graph_junk_edges_backup_20nov.jsonl`); do the same. Test: count edges returned by the context reader before and after, and re-run the graph audit.
**6b. SUPPLIER_TO back-fill.** What: supplier edges lose their evidence when written (0 of 101 carry revenue share, filing date or method; every edge has confidence 1.0, including model-extracted ones); 14 table pairs are missing from the graph and 5 gated pairs remain. Recommendation: yes: back-fill the evidence and set confidence from the method; remove the 5 gated pairs. Risk: small (122 edges). Undo: backup file. Test: every supplier edge has method, date and confidence below 1.0 for model-extracted ones.
**6c. Current-position flag.** What: vessel and aircraft position edges (`LOCATED_IN`) are history, not state: 102,118 edges, 84% older than 30 days, 46% of the whole graph, and nothing reads them as current. Recommendation: yes to an `is_current` flag set when a newer region edge arrives; do not delete the history. Risk: more writes per position update. Undo: drop the property. Test: one current region per vessel after a day of updates.
**6d. REGISTERED_IN flag choice (checked 22 Nov, read-only, `scripts/research_neo4j_registered_in.py`).** What I found: the 22 duplicate pairs are one vessel registered to the *same* flag twice (21 vessels to TW, 1 to GH), both edges from source `ais`, created about 5 hours apart (for example 416013051: created 1789650979767 and 1789669099910, same `updated_at`). No vessel has two different flags (0 of the vessels checked), so there is no reflagging history and no real "flag choice" to make; it is a write duplicate, probably two proposals that created separate edges instead of merging. Also 57 of the 265 `Flag` nodes have a `Country` node of the same name, and company registrations (2,306) go to `Country`, vessels and aircraft to `Flag`. Recommendation: no decision needed beyond the clean-up: delete the 22 older duplicates (backup first) and make the writer match on the vessel and flag only, so a second proposal merges; keep `Flag` as it is. Cost or risk: 22 edges. Undo: backup. Test: the audit's duplicate-pair query returns 0 after a week of writes. (Earlier text here read the item as a Flag-versus-Country choice; that reading was wrong.)

**Done 25 Nov (owner said yes in the system-research chat):** `scripts/purge_registered_in_duplicates.py --apply` deleted the 22 later-created duplicates (the earliest edge of each pair is kept). Checked afterwards: 0 duplicated pairs, exactly one edge on each of the 22 pairs. Backup: `reports/graph_registered_in_duplicates_backup_25nov.jsonl`. No writer change was made; the duplicates date from 17 and 18 Sep.

## 7. P7: keep `NEWS_PRIMARY_V2` on

**What it is.** The primary company of a news headline is chosen with a curated table and finance-context rules, so a headline about "Apple cider" no longer becomes Apple. It has been on since 21 Nov 03:23 UTC.
**Evidence.** The old typing was 45% unmappable to a company (US 827, Iran 579, UK 536, China 442; 7,940 phrases; ordinary-word tickers); golden set 40 of 41 with the flag against 9 of 41 without (partly fitted: JKM and ISF were added after missing). A live check of the 15 newest headline primaries on 22 Nov: 6 correct countries, NVDA and JD correct, and 6 people or topics typed unknown; two defects were seen: Hong Kong and Shenzhen exchange codes (002594, 1093) appeared as primaries with no type, and the corvette name MERKURY was typed a country. The parent has since fixed the digit-only code defect and redeployed enrichment; MERKURY is a place label from the language tool (spaCy) and is being left.
**Recommendation.** Yes, keep on. Nothing further is needed from you; the remaining oddity (a vessel name typed as a place) is cosmetic.
**Cost or risk.** A wrong primary changes which stock a headline is attributed to; the 2.3% where the table differs from the old primary were mostly better in the sample.
**Undo.** `NEWS_PRIMARY_V2=0` and recreate enrichment.
**Test.** The golden set (bar 90%, now 97.6%) plus a fresh 50-headline sample read by a person after a week of live data.

## 8. Reddit OAuth credentials

**What it is.** The Reddit collector has been dead since 17 Nov (all seven subreddits answer 404 to the unauthenticated feed). A free path exists: Reddit's official API with a free script app (about 100 requests a minute for non-commercial use), which needs an app registered by you.
**Evidence.** The failure is now counted and visible. Value of the feed: 2,458 Reddit events in the 30-day score study, 773 with a stock outcome, rank correlation with the later move +0.074 (interval -0.025 to +0.169), so no demonstrated signal.
**Recommendation.** The sessions disagree, and it is your call. *Collection-fixes says yes:* Reddit's official API is free for a non-commercial script app, and a dead collector is a gap in coverage that costs nothing to close. *System research and the parent say not now:* the feed has no demonstrated signal (rank correlation +0.074, interval -0.025 to +0.169 on 773 events with a stock outcome), so credentials, a secret in `.env` and a terms-of-use obligation buy an unproven input. A middle path if you want the coverage anyway: create the app, run the collector, and grade Reddit events after 30 days before any rule uses them.
**Cost or risk.** A secret in `.env`; a terms-of-use obligation; one more collector to keep alive.
**Undo.** Remove the two variables; the collector goes back to its counted failure.
**Test.** If you proceed: a 30-day outcome grade of Reddit events against a same-day control, date-clustered, as for every other producer.

## What I did not verify

The code of the scorecard rebuild (item 4); whether any consensus path outside the scorecard uses the contradiction flag; the tier-replay figures in item 1 (taken from the anomaly-scores session via the parent, not re-run by me).
