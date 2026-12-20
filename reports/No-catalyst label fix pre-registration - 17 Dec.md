# The "no catalyst" label fix: pre-registration, 17 Dec 2026 (follow-up to expansion N6)

Written before anything is built. The owner said yes to writing these pass marks on 17 Dec; building and deploying the fix
need a second yes once the marks are read.

## The problem

The regime label (`shared/utils/regime_packet.classify`, attached to every regular-session divergence alert by
`services/agents/regime_annotation.py`) calls a move UNEXPLAINED_DISLOCATION, "no adverse filing, surprise or catalyst found",
with the action "fade", whenever there is no 8-K item, no earnings reaction and fewer than three articles. One or two articles
naming the stock alone count as nothing.

The crisis replay (`reports/Agents in the crisis replay pre-registration - 17 Dec.md`) found 15 crisis moves labelled this way
while a headline named the stock: SAVE's going-concern warning and SIVB's bank run both read "fade the drop". They are listed in
`tests/test_daily_crises.py` as `AGENT_KNOWN_GAPS`.

## What the live alerts show (measured 17 Dec, before writing the rule)

Divergence alerts that carry a regime label, 12 Nov to 17 Dec:

| Label | 0 articles | 1-2 articles | 3+ articles |
|---|---|---|---|
| UNEXPLAINED_DISLOCATION | 237 | **203** (182 stock-days, 22 dates) | 0 (by construction) |
| CROWDED_NO_EDGE | 12 | 7 | 44 |
| CONFIRMED_CATALYST_DRIFT | 15 | 20 | 0 |
| FUNDAMENTAL_IMPAIRMENT_TRAP | 15 | 5 | 0 |

So 203 of 440 "no catalyst" calls (46%) had a headline naming the stock alone. Read against the existing hosted news scorer
(`stock_news_llm`, which already gives each headline good/bad/unclear and an event kind, no new calls), 114 of the 203 had a
headline of a named kind scored good or bad. **That reading is too loose to use.** A sample of 40 of those headlines shows
price-target adjustments of a few dollars ("analyst"), an accessibility-training tie-up and a stablecoin fund launch ("product",
"offering", scored good), a charity donation, and a board appointment. Counting any scored headline as a cause would swap one
wrong claim ("nothing happened") for another ("this explains it") on more than half the alerts.

## The fix, fixed now

1. **A pure headline rule, no model.** A new `shared/utils/reported_causes.py` in the style of `named_catalysts.py`: a fixed
   list of event kinds, each a narrow pattern that needs the event's own words, returning the kinds a headline states. The kinds:
   - outlook or guidance raised, cut, withdrawn or suspended
   - added to or removed from a major index
   - chief executive, finance chief or chair leaving, fired or resigning
   - investigation, probe, subpoena, charges, indictment, or a regulator's suit
   - going-concern doubt, bankruptcy, default or missed payment
   - activist or a disclosed stake (reusing `named_catalysts` "stake")
   - workers striking (reusing `named_catalysts` "strike")
   - a crash, grounding, blowout, recall of a fleet, or a service outage
   - a delayed annual or quarterly report, or an auditor leaving
   - a rating change with a "to" or "from" rating (reusing `named_catalysts` "rating")
   - a takeover bid, merger agreement, or reported acquisition talks
   - deposit flight, a run, or losing a backer, lender or funding
   - a share sale or convertible offering by the company
   - a regulator's approval or rejection of a drug or product, or a trial's main result

   Not causes on their own: price-target changes, "reports results" (the earnings-reaction input already reads results),
   partnerships and collaborations, product launches, conference talks, board appointments, buybacks and dividends, donations.

2. **The label.** When no filing or surprise decides the label, and at least one headline naming the stock alone states one of
   these kinds, the label is CROWDED_NO_EDGE with action "abstain", basis "reported_cause", and the reason "a headline names
   the stock alone and reports <kind>; 'no catalyst' is not claimed". No new label, no direction claimed: the rule says a cause was
   reported, not which way the stock goes next. FUNDAMENTAL_IMPAIRMENT_TRAP and CONFIRMED_CATALYST_DRIFT keep their filing and
   surprise inputs only. One or two articles that state no kind still give UNEXPLAINED_DISLOCATION, as now.

3. **Plumbing.** `divergence_watch._NEWS_SQL` returns the headlines of the stock's single-name articles since the previous close
   (up to 20) beside the count; `regime_annotation.annotate` passes them into the packet as `news_kinds`. If the headlines cannot be
   read, `news_kinds` is not measured and the label abstains with that input named as missing (absent is not "none found").

4. **Grading kept apart.** The alert's `regime` block gains `"rule_version": 2`. The direction-grading study
   (`scripts/research_direction_grading.py`, item 3 of the 12 Nov registrations) reports version-2 cells separately from
   version 1 for both UNEXPLAINED_DISLOCATION and CROWDED_NO_EDGE, and the phase-4 count of 100 graded alerts per label restarts
   for those two labels from the deploy day. No version-1 alert is relabelled.

Nothing here touches an order, the trader, sizing or the B1 book. The label stays an annotation shown under "direction not
established".

## Pass marks

1. **The replay gaps close (in-sample, necessary but not enough).** Of the 15 `AGENT_KNOWN_GAPS`, at least 12 are no longer
   labelled UNEXPLAINED_DISLOCATION. The patterns are written with these 15 headlines known, so this mark only shows the rule
   reaches them; it is not evidence that the rule is right. Those still labelled stay listed in the test by name.
2. **No regressions in the replay.** The five filing and results labels (TGT, INTC, WOLF, SMCI auditor, VRNA) are unchanged; no
   noise case gets a reported cause (the fruit, the rainforest, the price target, intelligence officials); every other test in
   `tests/test_daily_crises.py` and `tests/test_regime_packet.py` passes unchanged. The 12 crisis moves whose headlines name a
   second company are out of scope and stay as they are.
3. **Held-out precision and reach (the real test).** 300 headlines are drawn at random, seed fixed, from `stock_news` rows with
   exactly one symbol dated before 12 Nov 2026 (694,556 such rows; none were read while writing the rule). Each is graded by hand
   **before the rule is run on them**, the grades written to a file first: does it report an event of one of the kinds above about
   that company? Then the rule runs.
   - Precision: at least 90% of headlines the rule matches are graded as that kind of event.
   - Narrowness: the rule matches no more than 20% of the 300.
   - Reach: of the headlines graded as a listed event, the rule matches at least 60%.
   Any one missed fails. A failed mark is reported with its numbers; the rule is not loosened or tightened and re-run on the same
   300.
4. **Plumbing is honest.** A unit test shows an unreadable headline list gives "abstain, news_kinds missing", never
   UNEXPLAINED_DISLOCATION; the shared quiet-failure guard test passes.
5. **The live effect is reported, not judged.** Over the first 10 trading sessions after deploy: how many regular-session
   divergence alerts were labelled, how many had one or two single-name articles, and how many of those moved from
   UNEXPLAINED_DISLOCATION to the reported-cause abstain, with every such headline listed. For reference, the 203 past alerts are
   re-read under the rule as a dry run before deploy and that share is reported; it is not a pass mark, because 40 of those headlines
   were seen while writing this.

## Order of work, if the owner says yes

Write `reported_causes.py` and its own tests; draw and grade the 300 held-out headlines; run mark 3. Only if mark 3 passes: wire
the label, update `AGENT_KNOWN_GAPS` deliberately with a comment, add the version split to the grading script, run marks 1, 2 and 4,
pass the deploy gate, deploy `agents-heavy` (the divergence watch) and record the dry run. Mark 5 is read after 10 sessions.

## Results, 17 Dec

The owner said "Build it" on 17 Dec. The work followed the order above.

**The rule was frozen before the sample was drawn.** `shared/utils/reported_causes.py` (git blob `42de877`) and its 43 tests
were finished first. Then the 300 headlines were drawn (`TABLESAMPLE BERNOULLI (0.2) REPEATABLE (17)`, single-symbol rows before
12 Nov 2026, ordered by `md5(id)`, first 300). All 300 were graded by hand, and the 29 graded as a listed event were written to a
file (SHA-256 `3a51c4ff…`) before the rule ran.

Borderline grading calls, made once:
- A first-time outlook ("sees FY sales …") is not a change, so it is none. A narrowed range is none.
- An initiation with a rating is not a change, so it is none.
- A divestiture, an IPO pricing and a large holder's exit count as listed events (takeover, offering, stake).
- A trial-result headline counts as drug only when it reports the main result.

| Mark | Bar | Result | |
|---|---|---|---|
| 1. Known gaps closed (in-sample) | ≥ 12 of 15 | **12 of 15** | pass |
| 2. No replay regressions | TGT, INTC, WOLF, SMCI auditor, VRNA unchanged; no noise case matched; other tests pass | all five unchanged; no noise case matched; 161 label tests pass | pass |
| 3a. Held-out precision | ≥ 90% | **18 of 19 = 94.7%** | pass |
| 3b. Held-out narrowness | ≤ 20% matched | **19 of 300 = 6.3%** | pass |
| 3c. Held-out reach | ≥ 60% | **18 of 29 = 62.1%** | pass, narrowly |
| 4. Unread headlines abstain | test + quiet-failure guard | `news_kinds` missing → abstain; guards pass | pass |

**What mark 3 shows.** The rule's one wrong match was an analysts' "raise their forecasts" headline read as a guidance change.

The 11 misses:
- 3 drug-trial headlines without "primary goal" or "approval" wording
- 3 takeover phrasings: "nears acquisition", "snaps up" and "divestiture"
- an IPO pricing
- a large holder's exit
- a board-chair succession
- a CEO appointment succeeding an interim CEO
- "Cuts 2024: now expects …" guidance

Reach passed by one headline. The rule finds about three in five reported causes, so the label still calls "no catalyst" on some
moves that have one. As registered, the rule was not changed to recover these misses.

**The three gaps still open** report no listed kind:
- data-centre orders (MOD)
- a market-value recap (NVDA)
- a short seller's report (SMCI)

**One change after mark 3, disclosed.** The dry run on the 203 past alerts showed 5 insider share sales ("CrowdStrike Holdings
Insider Executes Share Sale") read as an offering. An insider's own trade is not a company offering, and the label already reads
insider clusters as their own input. So `_NOT_A_CAUSE` now also excludes "insider … executes/sells/buys" headlines (git blob
`42278f6`, one new negative test).

This change is a narrowing only. No headline in the held-out 300 is an insider trade, so mark 3 is identical under it (the run was
repeated only to confirm that: 19 matched, 18 right, 18 of 29 reached). It was not tuned against the held-out sample.

**Dry run on the 203 past alerts (reported, not a mark).** 29 of 203 (14%) would have moved from UNEXPLAINED_DISLOCATION to the
reported-cause abstain.

Kinds named across those 29 alerts (some name two):
- 13 ratings
- 4 each: guidance, drug, takeover
- 4 equity offerings (KDP, SELLAS, SEALSQ)
- 1 each: investigation, stake, incident, index

The other 174 keep "no catalyst". Most of them carry price-target, results or other unlisted headlines. Two dry-run matches are
doubtful:
- "United Airlines Resolves Technology Outage": the outage was real, but the headline reports its end.
- "Gold Fields Withdraws … Takeover Bid": the bid was real, and the withdrawal is the news.

Both are left as matched. Neither is a mark.

**Wiring.**
- `regime_packet` gains `news_kinds` and stamps `rule_version: 2` on every verdict.
- `regime_annotation` reads up to 20 single-name headlines from `divergence_watch`. A row without its headlines abstains with
  `news_kinds` missing.
- The crisis replay feeds the same kinds.
- `AGENT_KNOWN_GAPS` now lists only the three open gaps, with a comment explaining why.
- `scripts/research_direction_grading.py` grades version-2 UNEXPLAINED and CROWDED cells apart (`…@v2`), so the phase-4 count of
  100 graded alerts restarts for those two labels.

Deployed to `agents-heavy` at 16:38 UTC on 17 Dec after the deploy gate passed (9,044 tests). Mark 5 is read after 10 sessions.

### Known false-match and miss classes, found in code review on 17 Dec (not fixed)

The rule is left as it is, because changing it after the marks were read would tune it on what was seen. Mark 5 counts these if
they show up:

- A fund's holdings note with a word between the count and "shares" reads as a takeover. Example: "… Group Inc. Acquires 5,000
  Additional Shares of …".
- The solicitation veto drops the whole headline when it mentions a class action or a law firm by name. A headline that also
  reports a cause, such as a chief executive resigning as a class action widens, is then read as reporting none.
