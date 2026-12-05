# Agent retool: models read and check, rules call (27 November 2026)

Owner, 27 Nov: implement the retool, **keep the agents and improve them**, use the AI parts that fit our scope. Nothing here changes the paper trader (book B1 reads
the factor model only). Pass rules below are registered before any of these tests has run.

## Correction first

On 26 Nov this session twice asked to approve stopping the wargamer and the analyst agent. Both were already off (`AGENTS_DISABLED=adversarial_wargamer,
knowledge_graph_engine,analyst_agent`; `WARGAMER_HOSTED_MODEL` empty). The advice came from averages over older weekdays and was not checked against the live setting.

## 1. Standing: who may influence anything

A producer is **record-only** until it is **proven**. Record-only means: its calls are recorded and graded; it has no weight in the combined view (consensus) and its
track record sets no position size.

**Registered bar to become proven** (per producer, calls recorded from 26 Nov 15:51 UTC only): beta-adjusted excess signed by direction, net of 20 bps round trip,
averaged per **entry session**; at least 20 sessions; t of at least 2.5 over sessions; positive in both halves. Promotion is the owner's act (`AGENT_PROVEN` in
`.env`), never automatic. Nothing meets it today, so the combined view is empty by design and says so.

## 2. Jobs

| Agent | New job | Model use | Judged by |
|---|---|---|---|
| filing_extractor + llm_news | **Reader**: filings and headlines into typed facts, each with a verbatim quote | hosted first, local at the cap | T1 |
| adversarial_wargamer | **Checker (red team)**: tries to refute a Reader fact | only after the free checks pass | T2 |
| analyst_agent | **B1 risk reviewer**: warnings on the model's picks from its case file and new facts | one call per pick-day with something new | T3 |
| stock_correlation_agent | **Second opinion on the baseline**: its calls stay record-only; the question is whether it beats the free baseline where they differ | as now | standing bar, plus paired difference |
| quant_trading_engine | **Rules desk**: runs written rules (C1, C3 of the 26 Nov research) | none | each rule's registered bar |
| macro_intelligence_engine | **Market view**: labelled as a view on the market, not stock picking | none | record-only |
| analyst_shadow | Control for the B1 reviewer and the stock agent | as now | record-only |
| rule_synthesizer | Proposes rules; probation as now | as now | rule families' grades |
| knowledge_graph_engine | Stays off until the Reader passes T1; then a candidate for company-to-company relations from filings | none now | T1 on relations |
| radar_agent, consensus_engine, supervisor | Unchanged duties; consensus fuses proven producers only | none | n/a |

A job that needs a switched-off agent is **built and tested offline before the agent is switched on**. Switching one on spends model calls and is a separate, stated step.

## 3. Event selection and the decision ledger

- Triggers: filings, earnings and other dated company events on stocks that can be traded; one model call per stock, event and day unless something material changes.
- The anomaly score alone does not choose (26 Nov study: 1 of 20 size cells and 0 of 20 direction cells passed).
- One ledger row per candidate that reaches the model gate: time, agent, ticker, source event, type, score, admitted or refused, reason, random-control mark.
- 15% of admissions are drawn at random from candidates that clear eligibility, inside the existing call limits.

## 4. Registered tests

**T1 Reader.** (a) Every kept fact quotes text present in its source (enforced in code; violations counted). (b) Event type against SEC structured data as weak
labels (8-K item numbers 3.01 delisting, 3.02 unregistered sale, 4.02 non-reliance; 424B forms for offerings), at least 200 filings: precision at least 0.95 and
recall at least 0.85 per type with 30 or more cases. (c) Direction and novelty fields, which no structured data labels: 100 items labelled by the owner,
precision at least 0.90, recall at least 0.80. A second model's agreement is reported and never counts as truth.

**T2 Checker, planted errors.** From facts that pass T1(a), 200 left intact and 200 corrupted, 40 each of: quote not in the source, wrong company, direction
flipped, a number altered, an old story presented as new. Pass: at least 80% of corrupted facts rejected and at most 5% of intact facts rejected, both reported by
kind. The free checks run first and are scored alone; **the model layer is kept only if it adds at least 10 points of catch rate without breaking the 5% limit.**

**T3 B1 risk reviewer.** Forward only, record-only. Flag definitions and sample size are fixed from the quant-research report before the first flag is stored.
Comparison: beta-adjusted return of flagged against unflagged picks of the same book and week; the bar is t of at least 2.5 over weeks.

**T4 Selection.** From the ledger: share of rank-chosen against random-chosen admissions that yield a new fact which survives the checker, per day. Judged after
20 sessions; ranking is kept only if its yield is higher with a day-clustered t of at least 2.0.

Passing T1 or T2 shows accurate reading and checking. It does not show returns; only the standing bar and rule bars do.

**Note, 27 Nov about 01:50 UTC (agent-suite session, written before any T1 or T2 run; pass numbers unchanged):**
- **T1(b) must not see its own labels.** An 8-K prints its item numbers and item headings, and a prospectus prints its form type. These lines are removed from the
  text the Reader is given. Without this the test would only show that the Reader can copy a heading.
- **A free keyword rule is scored on the same filings** and reported beside the Reader for each type. A model step that does no better than the rule is not used
  for that type.
- **Stored counts, 27 Nov (8-K filing events, not yet checked for readable text):** item 3.01: 186, item 3.02: 95, item 4.02: 23. Item 4.02 has fewer than 30
  cases, so it is reported and not judged. Most stored 424B filings are bank 424B2 note supplements, which are debt, so "offering" labels need the form and the
  security type kept apart.

**Note 2, 27 Nov about 02:00 UTC: the plan checked against quant-research (`reports/Agent retool research - 27 Nov.md`), before any T1, T2 or T3 run, with no
flag stored and no return read.** Its outside evidence is summary-only. Where it differs, each change below is either stricter or fixes what the plan left open.
- **All roles:** every stored fact carries the model, prompt version and code version. One model per graded series.
- **T1:** unchanged, apart from note 1.
- **T2 sizes and overall bar:** unchanged (200 intact, 200 corrupted, at least 80% caught, at most 5% false rejection). Its 100-per-kind, 95%-per-kind version is
  **not** adopted: the stored extractions may not yield enough clean facts. Each kind's count is reported with its 95% interval; 40 cases give a wide one.
- **T2 added requirement:** the free layer must catch **every** fabricated quote and every changed number. A miss there is a bug and fails the layer.
- **T2 extra kinds, reported and not counted in the pass:** scale changed (thousand or million), wrong period, past result presented as guidance, analyst view
  presented as the company's statement. Planted catch rates are an upper bound, since real errors are subtler.
- **T2 model layer:** two designs are compared on the same plants, with the same model and call count: blind re-extraction (a second model family reads the passage
  without the first answer; code compares fields) against a one-pass "try to refute this" prompt. The one that catches more at no higher false rejection goes
  forward, and the 10-point rule still applies to it. Disagreement marks a fact disputed and never picks a winner. No debate, self-correction or repeat sampling.
- **T3 reviewer uses no model.** It is a nightly rule join of checked facts with the model's scored names and the book. This replaces "one call per pick-day" in
  the job table; `analyst_agent` keeps the job. Warnings state the fact, quote, date and source, with no score, direction call or trade advice, and change no order.
- **T3 flag (fixed now):** common-equity dilution of at least 1% of market value (424B5 or 8-K 3.02 read as equity, convertible or at-the-market; debt excluded),
  8-K 3.01, 8-K 4.02, a company guidance cut that passes the Checker, and a late-filing notice once collected. Auditor change, impairment, CFO resignation and
  large negative earnings reaction are shown and not tested. News tone and other 8-K 5.02 items are left out.
- **T3 comparison (changed):** the primary population is the model's whole scored universe, because the book alone would need two years or more. Unit: the first
  warning per name per 21 sessions. Outcome: beta-adjusted return against SPY over 21 sessions from the first open after the warning was **stored**, minus
  unflagged names that day in the same model score decile. Clustered by entry week.
- **T3 bar:** mean difference at or below -150 bps, **t at or below -2.5** (the plan's 2.5 is kept; quant-research proposed 2.0), negative in both halves, at
  **250 units**. At 100 units only counts, Reader accuracy and warning mix are shown, with no returns. Fewer than 250 units by 31 December 2027 means "not
  judgeable". The 14% return spread and about 400 units a year behind these numbers are assumptions; the sample size may be amended only before any return is
  read. Book longs, book shorts, single types and 5 or 63 sessions are reported and cannot pass the test. It counts as one registered trial.
- **T3 start:** the first flag is stored only after the Reader passes T1 for that type and the Checker passes T2.

**Note 3, 27 Nov, after quant-research's reply. Still before any T1, T2 or T3 run; no flag stored, no return read. Where it differs from note 2, this one holds.**
- **T2 resolution (normal approximation, quant-research's figures, not re-computed):** 160 of 200 caught has a 95% lower bound near 74%; 32 of 40 near 65%;
  10 of 200 false rejections has an upper bound near 9%. Per-kind results are descriptive. If the free layer already catches more than 90%, the model layer
  cannot add 10 points and is dropped; that is intended.
- **T2 free-layer requirement, made exact:** a miss on a quote that is not in the source, or on an altered number that does not appear in its quote, is a bug.
  A number changed to another one printed in the same quote is outside what the number rule can catch and is scored like any other plant.
- **T3 sample size (replaces 250):** **300 units.** At t 2.5, 80% power for a true -300 bps needs about 243 independent units under the assumed 14% spread; the
  rest is margin for clustering. At a rough 400 units a year that is about nine months of recording, so late 2027. Fewer than 300 by 31 December 2027 means "not
  judgeable". The counts-only checkpoint stays at 100.
- **T3 comparison, made exact:** within each side. Names the model scores high are compared with unflagged high names of the same day and decile, and low with
  low, always on the **stock's** beta-adjusted return (not signed by position). The expected sign is negative. Pooling the sides would mix the flag with the
  effect of being on the short side.
- **T3 flag amounts, fixed now:** market value is the previous close times the shares then on file. A sale of shares counts as shares times that close; an
  at-the-market programme counts its stated maximum; a convertible counts its face value; straight debt is excluded. An unknown amount or security type raises no
  flag and is counted. The existing share-count reader takes the largest number near item 3.02, so it must pass T1 before it feeds a flag.
- **Late-filing notices** are not in the flag until they are collected; adding them needs a dated note before any return is read.

## 5. Build order

1. Standing (record-only) in consensus, the quant engine's suggested sizes and the dashboard's sizing figure.
2. Checker's free layer and the T2 harness (no model calls).
3. Reader schema and T1(b) scoring on stored filings.
4. Decision ledger and the random-control draw (needs a migration; coordinate, others are editing `shared/db/migrate.py`).
5. Checker's model layer and the B1 reviewer, each switched on only after its offline test.

## Build state, 27 November about 07:00 UTC (nothing below is deployed or committed)

| Step | State |
|---|---|
| 1 Standing | Built. Full suite passed (6601 passed, 37 skipped, 0 failed, coordinator's run, before the work below). Code review requested, not yet received |
| 2 Checker free layer and T2 harness | Built (`shared/utils/checker.py`, `planted_errors.py`), tested on made-up filings only. **T2 has not run** |
| 3 Reader schema and T1(b) scoring | Only the typed fact schema (`checker.Fact`). The Reader and T1(b) scoring are not built |
| 4 Decision ledger | Admit and refuse logging built (`inference_gate_log`, migration 0106). The 15% random draw is **not** built: it changes which events get calls and needs the owner |
| 5 Checker model layer, B1 reviewer | Not started |

**T2 cannot run yet (decided before any run).** The harness uses no fact twice, so it needs **400** facts that pass T1(a). On 27 Nov there were about 278
stored guidance readings with a quote, before T1(a) removes any, and their source passages are not stored (they must be fetched again from SEC, which is free).
It runs once, after code review, when the Reader or a fetch of older releases gives 400. The checker is not to be tuned against those facts.

**Free-layer limits seen while building:** a wrong company and an old story are caught by construction (CIK compare; the original is in the history), so those two
rates test the wiring. If the free layer scores above 90% on T2, as the made-up set suggests it may, the model layer is dropped under the registered rule.

**Grading note (G8, G6; built, not deployed).** A call is netted against SPY only with a SPY bar from the moment it was made, on the exchange calendar. With
none, the call is now left unjudged; before, a days-old bar could stand in. This changes which calls get a live right-or-wrong from the deploy on. The daily-bar
grade is not affected. Unjudged reasons are now counted once per call. Later the same day the last route to a raw grade was closed too: an on-time stock
call with either SPY price missing is left unjudged, as a late one already was.

**Code review of standing (swe-review, 27 Nov).** One serious fault, fixed: replacing the quant engine's win rate with 0.5 sized a **losing** record higher than
before (win rate 0.35 at payoff 1.5: 0% became 2%). The record can now only lower the rate. Two findings are left for the owner, because filtering would change
what models answer:
- The scenario writer's prompt still takes up to five bulletins from any agent (`services/reasoning/context_builder.py`), labelled as swarm consensus.
- Agents' prompts still take unproven peers' bulletins and memories (`get_cross_agent_context`, `get_bulletins_for_prompt`). Today this shapes unproven calls, so
  their records are not independent. Once any producer is proven, unproven text could shape a call that **is** combined: **filter this before the first
  promotion.**

**Note 4, 27 November about 14:10 UTC: written before any test filing was fetched; no T1 or T2 run yet.**
- **T1(b) sample:** every stored original 8-K (not 8-K/A) whose filer listed item 3.01, 3.02 or 4.02, plus **200** others drawn at random with seed 20261127.
  Precision depends on that mix, so it is reported with the result. 424B forms are left out of this run (the stored ones are mostly bank debt supplements).
- **What a reader is given:** the text from the first item to the signature block, with item numbers and the three tested headings removed, cut to 6,000
  characters (`shared/utils/reader.masked_body`). The exhibit files are not read. A filing whose notice is only in an exhibit counts as a miss.
- **Free keyword rule:** `reader.keyword_types`, fixed in code before the fetch and not changed after it.
- **Truth:** the filer's item numbers. A model Reader is judged on the same stored texts, with the same pass numbers.
- **T2 is not run on the 278 stored guidance readings.** They keep a quote and a label and no separately typed numbers, so the numbers would be copied from the
  quote and checked against it: the number rule would pass by construction, and that result would decide whether the model layer is dropped. T2 waits for facts
  whose numbers and labels the Reader typed itself (`ReaderEvent.numbers_as_written`), **400** of them.

**Note 5, 27 November about 15:00 UTC: the grading rule (audit R2, R3, R6), registered before it is built. Owner approved in the agent-suite chat.**
- **Switch:** `AGENT_GRADE_RULE=daily_bar`, off by default. Nothing changes until it is set at a deploy, and only calls **judged** after that are affected.
- **Rule R2, stock calls with direction up or down:** right or wrong is the sign of the stored daily-bar excess over SPY (`excess_spy`, the window of
  `excess_grading`), not the live price at sweep time. The live verdict therefore waits for the bar grade, about two days after the horizon. Crypto, macro
  instruments, SPY and flat-direction calls keep the live rule. The standing bar still uses the beta-adjusted excess; this rule does not change it.
- **Rule R3, judged once:** an excess (or a live move) within ±0.2% is recorded **flat** and never looked at again. It gets no right-or-wrong and moves no
  scorecard. Its row keeps `resolved_at` empty, so no hit rate counts it as a miss.
- **A window with no length is not flat.** The daily-bar window of a Friday 24-hour call starts and ends on Friday's close (audit 5.2), so both returns read
  exactly zero. Such a call is recorded `no_window`, unjudged and counted. Until session-aligned windows are switched on (not approved: it needs a re-grade),
  **Friday and weekend-spanning short calls get no live verdict under this rule.**
- **How old and new are separated:** new column `agent_predictions.grade_rule`. Empty means the old live rule (or not judged yet). `bar_spy_1` is a verdict from
  daily bars; `live_1` a live verdict made under the new switch; `flat_1` and `no_window_1` are recorded without a verdict. No stored grade is rewritten.
- **Scorecards (Redis) are not rebuilt** and will hold both rules until old outcomes age out. While every agent is record-only they move no consensus weight and
  can only shrink a size. Any comparison of hit rates must filter on `grade_rule`.
- **R6:** rows with no agent name no longer count toward the combined view's base rate. This has no switch.

**Note 6, same time: the random draw for T4, registered before it is built. Owner approved in the agent-suite chat.**
- **Switch:** `RANDOM_ADMIT_SHARE` (0.15 when on), off by default.
- **How:** before each admission, an agent's next admission is marked random with probability 0.15. While marked, each candidate that reaches the gate is taken
  with probability 0.25 **without looking at its score**; the others are refused as `not_drawn`. The mark clears when a call is admitted. So the share of
  admissions that are random is the set share, and which candidate wins a random admission does not depend on its score.
- **Same limits:** a random admission still needs hosted capacity within the agent's hourly share, or the local slot and its turn. No extra calls.
- **What T4 compares:** admissions logged `above_bar` (chosen by rank) against `random`. Admissions let through by a safety rule (`unscored`, `short_history`,
  `holdback`, `idle_slot`) were not chosen by rank and are in neither group.
- **Cost, stated plainly:** some high-scoring candidates are passed over while an admission is marked random.

## Results and state, 27 November about 16:00 UTC (not deployed or committed)

**T1(b), the free keyword rule** (490 filings read of 494; 200 of them with none of the three types; rule and masking frozen before the fetch, no heading
survived masking, 95 texts hit the 6,000-character cap; `reports/agent_tests/t1b_keyword_rule.json`):

| Type | Cases | Precision | Recall | Against 0.95 / 0.85 |
|---|---|---|---|---|
| Delisting (3.01) | 185 | 0.92 | 0.94 | fails on precision |
| Unregistered equity sale (3.02) | 87 | 0.79 | 0.70 | fails both |
| Non-reliance (4.02) | 18 | 0.94 | 0.94 | not judged, under 30 cases |

So a model Reader has room to add something, most on equity sales. The filer's item number is a weak label: a "miss" can be a filing whose detail is in an
exhibit, and a "false alarm" can be a true notice filed under another item. No error was inspected, so the rule was not tuned after the fact.

**T1(c):** 100 releases are ready for the owner to label (`reports/agent_tests/T1c labelling sheet.csv`, instructions beside it). No model's answer is in it.
These 100 stay out of any T2 pool.

**The model Reader is not switched on.** What it would spend, for the owner to decide:
- **Trigger and size:** for T1(b), one call for each of the 490 stored texts, once (median text 2,884 characters; with the instructions and answer, **estimated** 0.7
  to 0.9 million tokens in all, against about 286,000 hosted tokens used on 26 November).
- **Cap:** 100 calls a day, so five days.
- **Admission:** one free hosted model for the whole series, only when it has room under the same reserve other agents leave, outside US market hours if possible;
  no retry after a timeout or quota refusal; never the local model.
- **Consumer:** the T1(b) score file only. Nothing reads its facts until it passes.

**Approved and built, both switched off:** the grading rule (note 5, `AGENT_GRADE_RULE=daily_bar`, needs migration `0108` first) and the random draw (note 6,
`RANDOM_ADMIT_SHARE=0.15`, needs `0106`). The base-rate filter (R6) has no switch.

**Note 7, 28 November 03:25 UTC (coordinator session, after the owner's yes to the 490 calls; written before any model call. Pass numbers unchanged).**
- **Model:** `gemini/gemini-3.1-flash-lite` for the whole series, chosen before any answer because it had no recorded use on 26 to 28 November and no graded
  series runs on it. It is a small model: a miss is this model's, not every model's. No second model is tried on these filings without a new registration. If it
  refuses every call before giving any answer, the run stops and a change of model gets its own dated note.
- **Fixed:** the instructions, masking and cap in `shared/utils/reader.py` (SHA-256 begins `af916bd5`, unchanged since before the fetch), temperature 0,
  1,500 answer tokens, the answer schema in the request.
- **One attempt a filing.** A cut-off or off-schema reply counts as the model finding nothing. A sent call with no reply (timeout, refusal, empty) is not
  retried; that filing is left out of the model's and the rule's score and counted. With more than 5% of filings left out, results are shown and not judged.
- **Predicted types** are the tested kinds among facts whose quote is in the text given (T1(a)); ungrounded quotes are counted.
- **No score is computed until all 490 have been attempted.** The keyword rule is re-scored on exactly the same answered filings.
- **Limits:** 100 calls a UTC day (held in Redis, so a restart cannot pass it), 30% of every model limit left free, three unanswered calls in a row stop the
  run, never the local model. Runner: `scripts/reader_t1b_daily.py`; code: `shared/utils/reader_run.py`, `scripts/run_reader_t1b.py`. Output:
  `reports/agent_tests/t1b_model_run.log` and `t1b_model_reader.json`. Nothing else reads the facts. The T1(c) releases are not run.

**Note 8, 4 December 2026: a stricter bar for calls longer than a session. REGISTERED 4 December about 20:10 UTC (owner: "first 2 only").** At
registration no 168-hour or 720-hour call had a daily-bar grade; 24-hour series had at most 5 graded call days.
- The registered bar takes t over entry sessions as if they were independent. A 168-hour call's window covers 7 entry sessions and a 720-hour call's 30, so
  neighbours share most of their window.
- Proposal, for a producer with calls over 24 hours: besides the registered conditions, **t with a Newey-West allowance for (horizon // 24) - 1 sessions of
  overlap must also be at least 2.5** (never taken as larger than the plain t), and there must be at least **max(20, 2 x (horizon // 24))** entry sessions:
  20 for 168-hour calls, 60 for 720-hour calls. It can only make promotion harder.
- Built: `overlap_lags` and `t_overlap` beside each agent's grade, and the grade table's pass verdict uses them (`shared/utils/agent_clusters.verdict`).
  Promotion remains the owner's act.

**Note 10, 4 December 2026: the shadow analyst asks once. Owner approved ("first 2 only").** `ANALYST_SHADOW_SAMPLES=1` by default. A new series: the
start is written to Redis (`sentinel:series:analyst_shadow:one_sample_since`) before its first one-sample call, and the grade table shows earlier calls
as `analyst_shadow.three_samples`. **Never pooled:** the shadow's count toward the pass bar restarts at that time. Its Redis scorecard mixes both and,
while it is record-only, moves nothing.
**Not approved:** changing what starts the stock agent's calls, and removing peer text from its prompt. The owner wants agents' context to stay shared.

**Note 11, 4 December 2026: shared context is tagged, not changed (owner: "Yes, tag it").** Each of the stock agent's model calls (its own and its peer
movers) stores whether other agents' text was in its prompt section, which agents, how many characters, and how many other pairs in the same batch carried
context (`shared/utils/context_tag.py`; Redis hash `sentinel:agents:context_tags`). Answers are counted by group and direction, neutral included. Read with
`scripts/report_context_tags.py`. **This is an observation, not a test:** which stocks get context is not random. It decides nothing by itself; a clear
difference would justify registering a randomised comparison.

**Note 9, 4 December 2026: input cleaning, a break in graded series.** Invisible characters are now removed from ingested text before prompts (headline scorer,
stock agent evidence card, case-file headlines, filing text, and everything already using `sanitize_untrusted`). The break is the deploy that loads it. The
counter `utils.untrusted_text.hidden_characters` shows whether any input actually changed; while it stays at zero, the series are unaffected in practice.
Mixed-alphabet words are counted and not altered.

## 6. Not covered

Agents still read each other's bulletins and shared memories in prompts, which can make their calls less independent. Removing that changes what they answer and is
listed for a later decision. Live right/wrong still differs from the daily-bar grade on many rows; the standing bar uses the bar grade.

## T1(b) result, 3 December 2026: **failed** (bar: precision at least 0.95 and recall at least 0.85 per type with 30 or more cases)

`gemini/gemini-3.1-flash-lite`, reader-1 (`reader.py` unchanged across all batches), 490 filings attempted, 486 scored (4 no answer, 2 invalid answers),
0 quotes absent from their source. Full figures: `reports/agent_tests/t1b_model_reader.json`.

| Type | Cases | Model precision / recall | Keyword rule, same filings | Verdict |
|---|---|---|---|---|
| Delisting (3.01) | 183 | 0.942 / 0.967 | 0.920 / 0.940 | fail (precision) |
| Equity offering (3.02) | 86 | 0.767 / 0.919 | 0.790 / 0.698 | fail (precision) |
| Non-reliance (4.02) | 18 | 0.947 / 1.000 | 0.944 / 0.944 | under 30 cases, not judged |

The free keyword rule fails both judged types too. The model finds more of the events than the rule, mostly for offerings (0.92 against 0.70), at
slightly lower precision there. By the registered order, no T3 flag starts from this Reader for these types. Nothing was changed after seeing the result.

## Deploy record, 4 December 2026 (series break for notes 9, 10 and 11)

Loaded by restarts after a passing deploy check (7,843 tests; nothing committed). UTC: agents-fast 20:58:05, agents-heavy 20:58:18, reasoning 20:57:40,
api-gateway 20:56:51, factor-model 21:15:21. Treat agent series before and after these times separately.
