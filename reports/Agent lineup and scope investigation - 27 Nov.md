# Agent lineup, scope and where to improve (27 November 2026, about 02:00 UTC)

Agent-suite session. Read-only: code, docs, database, Redis and web search. No model call, deploy, live change or commit. External work was read only as web-search
summaries, **not** the papers; treat its numbers as pointers. Live counts are mostly the last 14 days and include the laptop's sleep on 24-25 November.

## 1. Scope: what the agents are for

`GUIDE.md` states the product: a short list of stocks to buy or short, graded on real prices after costs, where an idea influences a call only after it has held up,
and "AI-written scenarios did not hold up, so they don't move the ideas". The other half is the civic surveillance pages. The calls come from the ranking model and
the proven event signals. **No agent feeds the paper trader.**

So an agent earns its place in one of three ways: it makes inputs more accurate (read, check), it helps a person understand a call (explain, warn), or it runs a
recorded experiment that could later pass the bar. `README.md` still describes "LLM agent swarms" that synthesise intelligence, on one local model. That no longer
matches what runs.

## 2. The lineup today

### Components that call a model

| Component | Trigger and job | Where the output goes | What we know |
|---|---|---|---|
| `stock_correlation_agent` | A macro move against a stock's measured exposure; next-session call plus peer calls | Graded calls, bulletins, decoupling topic | Hosted. No edge shown; history before 26 Nov 15:51 UTC biased |
| `analyst_shadow` | Strong stock alerts; chance the stock beats the market, citing numbered facts; 3 samples | Graded calls | Hosted (Gemini). No edge shown. No completion since 26 Nov 13:08 UTC |
| `rule_synthesizer` | Uncovered co-occurrences; writes correlation rules | Live rules on probation, capped at the lowest tier | See finding 3 |
| `llm_news_job` | New headlines; good, bad or unclear | A stored feature the ranking model did not read at the 13 Nov check | Largest hosted spender |
| `activist_13d_job`, `customer_links_job`, `filing_extractor`, `extract_audit_job` | Filings; typed reads with quotes | Features, events, case file, audit report | Closest to the "Reader" job |
| `scenario_generator` (reasoning service) | Correlation clusters; narrative scenarios | Alerts, pages, tracker | See finding 7 |
| `researcher`, `stock_thesis` | Feature ideas; page text on request | Screen board; stock page | Volume and cadence not checked |

Hosted use on 26 Nov, from the meter: about 286k tokens. The three agents in the first rows used about 81k (28%); headlines used 111k.

### Components that call no model

- **Model switched off by policy** (`shared/utils/llm_policy.py`): `macro_intelligence_engine`, `quant_trading_engine`, `radar_agent`. Their rules still run. Their
  model code and prompts remain but cannot run.
- **Rules only:** `supervisor` (graph writes), `consensus_engine`, `edge_validator`; jobs such as `signal_engine`, `divergence_watch`, `factor_watchdog`.
- **Not launched:** `adversarial_wargamer` (both), `knowledge_graph_engine`, `analyst_agent`.

**Of the agents listed in the service, three call a model: the stock agent, the shadow analyst and the rule writer.** The rest of the model work is done by
scheduled jobs. The suite is better described as a few narrow model readers around rule engines than as a swarm.

## 3. Findings

1. **The stock agent's trigger is one we have measured as empty.** Its own instructions say a macro channel alone has shown no next-session edge, yet a macro move
   against an exposure is what starts a call. In 186 answers over 14 days, 143 (77%) were about three instruments: Brent oil, the 10-year yield and natural gas.
   Answers: 75 neutral, 65 down, 46 up. The retool plan's section 3 (start from dated company events) addresses this.
2. **The 26 Nov recording fix works on the point that was unverified.** Calls made since it and still open: 34 for the stock agent (3 its own, 31 side calls) and 3 for
   the quant engine. All 3 own calls agree with a side call on the same stock and direction (AS, BAM, VRTX), which the old key would have refused. A late resolution
   has still not been seen. These calls are only in Redis: none made since the fix has a database row yet, because a row is written when a call resolves.
3. **Model-written rules produce 46% of correlation alerts.** Over 14 days: 3,080 of 6,626, from 46 rules, all at the lowest tier; hand-written rules raised the rest,
   including all 2,452 above that tier. Probation stops them outranking proven rules, but other agents still read the stream. I did not check their price grades,
   whether any is due for retirement, or which model calls they trigger.
4. **The text cleaner lets hidden characters through, and the news prompts I traced skip it.** Tested: zero-width, text-direction and invisible tag characters, and a
   look-alike Cyrillic letter, all survive `sanitize_untrusted`. The headline scorer's prompt keeps them. I found no call to the cleaner in the stock agent's evidence
   card, the case-file headlines or the headline scorer. Harm today is limited (no agent trades), but the Reader and Checker will depend on this text, and a quote
   check passes if hidden text is in the source. No sign that any stored headline has been tampered with; I did not scan them.
5. **The one live model that reads peers is the stock agent.** Its prompt includes other agents' bulletins and shared memories, so its calls are not independent of
   theirs. The same code in the quant and radar agents does not reach a model today.
6. **Agent calls cannot yet prove much.** No producer reached |t| 2.5 in the 26 Nov grades. Quant-research estimates about 780 call-dates to detect +30 bps at the
   current spread. More agents would add tests to correct for without adding evidence.
7. **Most scenarios never resolve.** Of 133 created in 14 days: 94 still "hypothesis", 32 "developing", 4 confirmed, 3 denied. Recent ones have had less time, so this
   overstates it somewhat. With 7 resolved, they cannot be graded for accuracy.
8. **Leftovers:** `verify_ticker_with_reasoning` (asks a model whether a symbol is a real stock) has no caller that I found by text search. The analyst shadow's
   telemetry and the usage meter count calls differently; not reconciled.

## 4. Outside research (search summaries only)

| Question | What came back | What it means here |
|---|---|---|
| Do multi-agent trading systems beat one agent after costs? | No clean live after-cost comparison found. A [May 2026 paper](https://www.alphaxiv.org/abs/2605.16895.md) argues that reported model alpha often rests on thin cost testing; a [framework paper](https://arxiv.org/abs/2603.27539) proposes measuring whether coordination pays for itself | No case for adding agents or debate |
| Why do multi-agent systems fail? | A [taxonomy of 14 failure modes](https://arxiv.org/abs/2503.13657) in system design, misalignment between agents, and weak verification | Spend effort on verification, which is the Checker |
| Can news text attack a trading model? | [Hidden and look-alike characters in headlines](https://arxiv.org/html/2601.13082) cut returns in simulation; a [second preprint](https://arxiv.org/pdf/2610.26438) found invented news worked far more often than injected instructions | Clean the characters (cheap). Invented news needs source rules and a second source, which cleaning cannot give |
| Reading 8-K filings | A [July 2026 system](https://arxiv.org/abs/2607.08346) grounds 119 event types, scored by a model judge. Nothing found for share-sale versus debt prospectuses | Our own SEC-label and hand tests are needed; no outside figure to lean on |
| Model forecasting | The [benchmark's authors](https://forecastingresearch.substack.com/p/ai-models-have-likely-reached-parity) report near-expert accuracy on general questions; others dispute it and note high run-to-run variation | Not evidence about stock returns. Keep a no-model baseline beside every forecast |
| Models proposing features | [Recent preprints](https://arxiv.org/html/2603.14288v1) limit the model to proposing readable formulas, with fixed code scoring and multiple-testing control | Our researcher's design is close; its trial count should stay in the running total |
| Hosted model drift | Practitioner guidance, no study found: rerun a fixed, versioned [test set on a schedule](https://oneuptime.com/blog/post/2026-11-16-how-to-monitor-silent-llm-output-drift-with-scheduled-golden-prompt-runs/view) | The T1 and T2 sets can double as this |

## 5. Areas to improve, in order

| # | Area | What to do | Cost | Needs the owner? |
|---|---|---|---|---|
| 1 | **Input safety** (finding 4) | Strip invisible characters, flag mixed-alphabet words, count both, and use the cleaner on every news and filing prompt. Scan stored headlines first to see how often it occurs. Cleaned input changes a graded series, so date the change | No model calls | Deploy only |
| 2 | **Measurement** | Finish record-only standing; save calls to the database when made; one scorecard per agent against its free baseline | No model calls | Deploy only |
| 3 | **Reading and checking** | Checker free layer, T2, then the Reader and T1, dilution first | T1 uses hosted quota | Before spending quota |
| 4 | **What starts a call** (finding 1) | Move the stock agent to dated company events, with the decision ledger and random comparison. Keep the old trigger's series separate | Same call limits | **Yes:** changes which events get calls, and restarts its record |
| 5 | **Rule writer** (finding 3) | First grade its rules by family and count what they trigger; then decide on caps or retirement | No model calls to measure | Yes, before changing it |
| 6 | **Independence** (finding 5) | Remove peer text from the stock agent's prompt, best done at the same time as item 4 so the record restarts once | Fewer tokens | **Yes** |
| 7 | **Drift watch** | Rerun the frozen test set weekly and on any model or prompt change | Small, capped | Yes, for the quota |
| 8 | **Docs** | Correct the README's agent description to match section 2 | None | No |

**Not recommended:** new opinion-giving agents, debate between agents, self-checking, more sentiment scoring, or larger local models. Nothing found supports them here.

This changes the feature order I gave earlier today in one place: input safety now comes first, ahead of saving calls at the moment they are made.

## 6. Not checked

Price grades of model-written rules; what each correlation alert goes on to trigger; whether the ranking model reads `llm_news_30` today; researcher and page-text call
volume; dashboard pages that show agent output; any paper in full. The call-site map came from text search, so an indirect call could be missed. The hosted-gate fix is
still unverified: the stock agent's last completion was 01:09 UTC, before the 01:17 restart.
