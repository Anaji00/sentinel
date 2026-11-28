# Can Sentinel's agent calls earn returns? (26 November 2026)

Quant-research session, at the coordinating session's request. Research and reading only: no deploy, no live config or data change, no trading change, no model call, no commit. Three read-only items: `scripts/research_quant_agent_calls.py` (agent grades), `scripts/research_quant_news_coverage.py` (news score counts; reads no prices) and web searches. Nothing below is owner-approved.

## Answer first

- **No current agent has shown an edge**, and most **cannot be validated in any useful time**. They make about 9 to 12 calls a day, and the average call-date moves by 2.3% to 3.0% (standard deviation). Detecting a real +30 bps at t 2.5 with 80% power needs about **780 call-dates**, roughly three years.
- **The published evidence for LLM calls does not carry over cleanly.** The best-known result is gross of costs, strongest in small stocks and on the short side, and decaying fast. Sentinel scores only stocks of $1bn and over.
- **Spend no new model calls.** The three candidates below all grade outputs we already produce. One is a likely kill test, one can be judged in spring 2027, and one cannot be judged before late 2027.

## 1. Our own record

Signed beta-adjusted excess (`excess_beta`, sign flipped for down calls), mean of per-date means (New York date), t over dates, all horizons pooled. Descriptive only.

| Producer | Graded calls | Dates | Mean bps | Day-mean sd bps | t |
|---|---|---|---|---|---|
| quant_trading_engine | 396 | 33 | -34 | 226 | -0.86 |
| macro_intelligence_engine (every graded call is "down") | 349 | 31 | +49 | 251 | +1.08 |
| analyst_shadow | 183 | 15 | +21 | 295 | +0.28 |
| analyst_agent (local) | 101 | 11 | +94 | 287 | +1.09 |
| stock_correlation_agent, own calls | 303 | 6 | -276 | 998 | -0.68 |
| stock_correlation_agent.baseline | 1,752 | 19 | +5 | 104 | +0.21 |
| stock_correlation_agent.sympathy | 1,046 | 19 | +5 | 88 | +0.27 |
| stock_correlation_agent.evidence | 223 | 15 | +9 | 82 | +0.43 |
| adversarial_wargamer_v2_hosted | 75 | 6 | +71 | 378 | +0.46 |

Cautions:
- **These do not match the coordinating session's figures** for two producers: quant -34 here against -78 (35 dates), analyst_shadow +21 against +124 (16 dates). Macro matches (+49). I have not reconciled the filters. Both sets agree no producer reaches |t| 2.5.
- **The grading windows are flawed** (layer audit, 18 Nov): pre-open calls start a session late and Friday 24 h calls grade as 0. The coordinating session is fixing the resolver.
- **The correlation agent's own record is biased** by the dedupe bug the coordinating session found: calls agreeing with the baseline were never recorded. Its history cannot be used. Its clock restarts when the fix deploys.
- The macro engine's 35 "up" calls have no grade. A producer that only says "down" is a market view, not stock selection.

## 2. Published evidence

| Source | What it shows | What it means here | How checked |
|---|---|---|---|
| [Lopez-Lira and Tang, ChatGPT headlines](https://arxiv.org/html/2304.07619v6) (listed as [JFE 2026](https://ideas.repec.org/a/eee/jfinec/v184y2026ics0304405x26001066.html)) | Oct 2021 to May 2024, after the model's cutoff. Overnight long-short about 34 bps a day before costs. Annualised Sharpe fell from 6.54 (2021Q4) to 3.68 (2022), 2.33 (2023), 1.22 (Jan-May 2024). | The strongest positive result, and it was decaying two and a half years ago. | Introduction read by a fetch agent |
| Same paper | Long leg about 8 bps a day, short leg 26. Drift is much stronger in small stocks; large caps show none after negative news. Unprofitable at 20 bps round trip; turnover about 190% a day. | **20 bps round trip is our standard cost (10 a side).** Our $1bn floor removes much of where the drift lived. | **Model-written summary only; not verified against the text** |
| [Memorization problem](https://arxiv.org/pdf/2504.14765) | Models recall exact market values from before their cutoff. Masking names only partly helps. | Only forward scores count. `llm_news_job.py` is already forward-only and stores `scored_at`. | Search summary |
| [Gao, Jiang and Yan, look-ahead test](https://yutongyan.xyz/files/a_test_of_lookahead_bias_in_llm_forecasts_nber.pdf) | Reports the predictive signal fading to about zero after the training cutoff. Disagrees with the paper above. | Contested. Same remedy: forward only. | Search summary |
| [FINSABER](https://arxiv.org/html/2505.07078v5) and [StockBench](https://arxiv.org/html/2510.02209v2) (preprints) | LLM trading-agent advantages shrink over longer, broader tests; most agents do not beat buy-and-hold. | No support for narrative agents making discretionary calls. Cost treatment not checked. | Search summary |
| [Martineau, post-earnings drift](https://cfr.ivo-welch.info/published/papers/martineau2021rest.pdf) | Drift gone in large stocks since 2006. A revival is debated. | Do not build an earnings-call drift agent for liquid names. Our own study agrees (good-news reactions fade). | Search summary |

I found no after-cost study of LLM reading of 8-K filings in liquid stocks. That is a gap in my search, not proof none exists.

**Checked against our tests** (not repeated here): G4 (7 Nov) found 5 of 16 proven reaction cells survive on liquid, borrowable names, all bearish or put sweeps. Negative stock news was 55 bps a day on all names and **4 bps on liquid names**. Nothing on the buy side is proven. Removing `llm_news_30` from the factor model changed nothing, because the model never read it. Of the correlation families only the peer-decoupling rule carries a signal, and it is about size of move, not direction.

## 3. Candidates (at most three)

Registered here, before any return was read for these rules after this date. Shared terms:
- **Forward only:** events from the session of **30 November 2026**. For C2, stored scores before then stay unread and are not used.
- **Unit:** one per New York entry date (C1, C2) or per entry week (C3).
- **Return:** beta-adjusted against SPY, signed by direction, **net of 20 bps round trip** and, for shorts, the quoted borrow fee from the borrow-fee shadow (2% a year where there is no quote).
- **Names:** point-in-time trailing dollar volume of at least $140.8M a day; shorts shortable and easy to borrow on the day.
- **Bar:** mean net above 0 with **t of at least 2.5** over units, and positive in both halves of the sample. No early looks except the futility date.
- **Grading:** offline from stored events at the judgement date, using `shared/utils/prediction_scoring.py` unchanged. No deploy is needed to start, provided the source rows are retained. I have not checked their retention.
- **Model calls added: zero** for all three.

### C1. Put sweep, one session (rules only)

- **Rule:** each put-sweep signal as the live G4 gate defines it gives one short call. Enter at the first open after the signal's timestamp, exit at that session's close plus one session (the study's 1 d horizon, as `prediction_scoring` resolves it). One call per ticker a day.
- **Prior:** G4 liquid and borrowable: 23 units, +82 bps aligned, t 3.21. Day sd implied about 122 bps. It was selected from many cells, so expect much less forward.
- **Sample and date:** judge at **80 dates with at least one call**, expected about **April 2027**. Not before 80.
- **Power:** at 80 dates, 80% power only if the true net edge is at least about **46 bps**. Half the historical effect, net of 20 bps (about 21 bps), would need about 375 dates. A miss therefore means "not large", not "zero".
- **Futility:** at 40 dates, stop if mean net is below zero.
- **Cost:** no model calls.

### C2. Overnight headline score (kill test for the largest hosted spender)

- **Rule:** headlines in `stock_news_llm` created between the previous session's 16:00 and 09:00 New York, with `scored_at` before 09:25, score not zero, model tag without `#stale`, and a headline that matches neither `RAISE_RE` nor `LOWER_RE` in `shared/utils/feature_ablation.py` (analyst price-target raises and cuts). Net score per ticker: long if positive, short if negative. Enter at the open, exit at the same close. Equal weight per side. Unit: the daily (long minus short) / 2, net of 20 bps. A date needs at least 20 names on each side.
- **Secondary, reported but never able to pass the test:** gross return; long and short legs separately; the same without the liquidity gate, split by size.
- **Coverage:** 42,452 scores on 7,097 tickers since 28 Oct; recent weekdays have about 300 to 770 non-zero rows. How many meet the overnight and liquidity rules is uncounted.
- **Sample and date:** **120 qualifying sessions**, about **late May 2027**.
- **Power:** if the daily unit's sd is 80 bps (**my assumption, not measured**), 80% power needs a true net edge of about 24 bps a day. The published gross figure is about 17 bps per unit of gross exposure, below the 20 bps cost, before four more years of decay and our size floor. **I expect this to fail.**
- **Futility:** at 60 sessions, stop if gross mean is below 10 bps a day.
- **If it fails:** the scores have no demonstrated use as calls. Whether to stop the job is the owner's decision, because the separate model add-or-stop test needs about 260 sessions of the same history and stopping would end it.
- **Cost:** no new calls. It judges existing spend (25% of hosted tokens in the 18 Nov table).

### C3. Thirty-day filing and insider shorts (record only)

- **Rule:** the three G4 survivors at 30 days (8-K delisting notice, 8-K dilution, insider opportunistic sell) as the live gate defines them. Short at the first open after the signal, exit 30 calendar days later. Each cell reported alone; pooled result as primary. Overlap handled by a block bootstrap with 6-week blocks on weekly cohorts.
- **Prior:** liquid and borrowable: +449 bps (28 units, t 2.65), +324 (51, t 3.00), +91 (59, t 3.33). These units are about one a month per cell.
- **Sample and date:** a year gives about 12 independent units a cell. For the insider cell, the smallest detectable edge is then about 200 bps against a historical 91. **It cannot be confirmed within a year.** Futility check **30 November 2027**: drop a cell whose net mean is below zero. Earliest confirmatory read is 2028.
- **Caveat:** real borrow cost and availability matter most for dilution and delisting names.
- **Cost:** no model calls (the insider and 8-K classifications are rules).

Three tests share the t 2.5 bar. These raise the running count of registered tests; record them as three new trials.

**No LLM-reasoning candidate is proposed.** I found no evidence that would justify one, and at agent call volumes it could not be judged.

## 4. What to retire or keep recording only

All of this is a recommendation for the owner. "Record only" means: keep writing and grading rows, give no weight in consensus, sizing inputs or alerts.

| Producer | Recommendation | Reason |
|---|---|---|
| quant_trading_engine | **Record only** | Negative in both measurements, not significant. |
| macro_intelligence_engine | **Record only**; label it a market view | Only down calls are graded; it cannot show selection skill. |
| analyst_shadow | **Record only**, no new spend added | No skill shown on 15 dates. |
| analyst_agent (local) | **Retire** | 18 Nov audit: 4.1 h a week of local model time, 95% of answers "no view". Its last stored call here is 12 Nov, so check whether it is already off. |
| stock_correlation_agent, own calls | **Record only**; restart its count at the dedupe fix | History biased by the bug. |
| .baseline | **Keep recording** | Free of model calls and useful as the control for the agent's own calls. |
| .sympathy, .evidence | **Record only**; exclude from any count of independent agreement | No edge, and they repeat the same story. |
| adversarial_wargamer (both) | **Keep off** | Reported off; 6 graded dates, role-play text with no falsifiable claim. |
| llm_news | **Keep until C2 is judged** | See C2. |

Also: count one vote per ticker-day across correlation-agent variants wherever agreement is shown or used. I have not checked what consumes consensus weights today, so check that before changing any weight.

## Not done and not verified

- I did not reconcile my grades with the coordinating session's.
- Most published findings come from search or fetch summaries, marked in the table. The Lopez-Lira cost, size and leg figures are not verified against the paper.
- C1 and C3 depend on the stored signal rows being retained and timestamped as first raised; not checked.
- C2's daily sd is assumed. I did not count qualifying names per date.
- Power figures use a normal approximation and historical spreads implied from published t values.
- No return was computed for any candidate rule.
