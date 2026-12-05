# Agent suite: output, triggers, reasoning and connections (5 December 2026, about 01:30 UTC)

Agent-suite session. Read-only: no code, setting, model call, deploy or commit. Calls since 26 Nov 15:51 UTC for output; since 28 Nov for traces. Sample calls are matched
to the model's stored answer by time, which is approximate when several answers fall close together.

## 1. Health

- Agent code deployed 4 Dec about 20:58 UTC (7,843 tests passed, per the deploy note). Both agent services up since, no restarts. The two crash traces come from a
  **deliberate** database restart at 21:49 (`terminating connection due to administrator command`), back in 3 seconds.
- Settings: nothing proven; daily-bar grading and random draw off; wargamer, knowledge-graph engine and local analyst off.
- **Shadow analyst has made no call since the deploy.** Not a fault: it had taken its 24 stocks on 4 Dec, and since midnight the few stock alerts were under $10bn,
  from families graded uninformative, or from rules on probation. Its one-sample series therefore **has not started**, and the change is unproven live.
- Rule writer: 33 of 1,169 correlation alerts in the last 24 hours (3%; 46% on 27 Nov).

## 2. Output (24-hour calls, 4 graded entry sessions; beta-adjusted, signed, less 20 bps)

| Producer | Graded calls | Net mean bps | Calls right | Share "up" |
|---|---|---|---|---|
| stock agent, own | 39 | +49 | 62% | 37% |
| quant rules | 89 | +38 | 73% | 75% |
| baseline (no model) | 570 | +12 | 60% | 45% |
| sympathy | 156 | 0 | 57% | 47% |
| evidence (no model) | 130 | -33 | 48% | 59% |
| macro (market view) | 26 | -162 | 27% | 12% |

**Four sessions decide nothing**; the bar needs 20, and with four, a t near 2.4 is not significant. About 250 stock-agent rows were waiting for the daily grading pass.

## 3. What triggers the calls

| Producer | Trigger |
|---|---|
| stock agent, own (40) | headline 15, unusual trading 13, insider trade 6, block 3, earnings 1 |
| baseline (937) and evidence (233) | mostly unusual-trading alerts |
| sympathy (169) | **about 34 events**, five calls each |
| shadow analyst (78) | **75 from one rule family**, peer decoupling |
| quant rules (375) | unusual trading 273, equity blocks 42, headlines 28 |
| macro (63) | its own scheduled reviews |

## 4. How conclusions are reached

- **Stock agent: 59 of its 70 directional answers cite only E1**, and E1 is the macro-instrument move, which the card tags as context. Its own instructions say a
  macro channel alone has shown no next-session edge. 137 answers since 28 Nov: 67 neutral, 53 down, 17 up; most convictions 0.3 to 0.5.
- **The trigger and the reason often have nothing to do with each other.** An ADM insider sale led to a call about crude oil. Of 40 own calls traced, 32 rest on oil
  or Treasury yields.
- **Some reasoning contradicts itself.** ADM: higher crude "increases earnings through higher input costs". NVDA: oil costs squeeze margins, so a **fall** in oil is
  read as bad for the stock. These are two examples I read; I did not count how many answers do this.
- **Shadow analyst:** reasons from the numbered facts about an alert (news, moves, rank prior). Its stored rationale is readable and tied to the stock.
- **Quant and macro** are rules; their reason is the rule, and no per-call rationale is stored.

## 5. Faults found

| # | Fault | Evidence | Where |
|---|---|---|---|
| F1 | **A section number became a ticker.** A Federal Register notice on a bird ("...With a Section 4(d) Rule") was tagged as ticker **D** (Dominion). It produced a stock-agent "down" on D and "down" calls on ED, EXC, CMS, DUK and NEE | stored event tags; six calls traced | enrichment (not this session's files) |
| F2 | **An unavailable hosted model is retried at once**, with the same prompt and a longer answer limit, though the project rule is not to retry overload | `base.py` catches `InferenceError` with schema errors; "unavailable (no key, quota or error)" followed by "Executing ... retry" in the saved logs | agents |
| F3 | **A failed shadow answer still uses up that stock's daily slot** | the day set is written before the model is asked | agents; matters more now that it asks once |
| F4 | The shadow depends on one hosted model with no backup (by design). 14 failures against 45 answers on 4 Dec | saved logs | choice, not a bug |

## 6. How the agents are connected

`events -> ticker tagging -> correlation rules -> agents -> calls -> daily-bar grades`, and sideways: `bulletins and shared memory -> other agents' prompts`.

- **One tagging mistake spreads to every producer** (F1): the weakest link is upstream of all agents.
- **Shared memory is almost all one agent: 90 of its 100 entries are the quant engine's**, 6 radar, 4 stock agent. All 6 context tags so far quote the quant engine
  only. The radar holds 345 open bulletins. What looks like a swarm sharing views is mostly one rule engine's notes.
- **Peers pass prose, not facts.** A bulletin carries a summary, not the event or numbers behind it, so a call cannot be traced to what it read from a peer.
- **No call stores its full reason.** Rationale and citations live in telemetry, linked only by time; quant reasons are not kept.

## 7. How to improve

| # | Change | Gain | Effort | Needs |
|---|---|---|---|---|
| 1 | Fix ticker tagging of letters inside section references, and require a company name or `$` form for one- and two-letter tickers from non-market sources; count refusals | Removes false calls everywhere | Small | Enrichment owner |
| 2 | Do not retry an unavailable hosted model; give the shadow's daily slot back when no answer is stored | Follows our own rule; no lost stocks | Small | Your yes (changes which stocks get calls) |
| 3 | Stock agent: a direction needs at least one **measured signal** cited, not context alone; otherwise neutral | Would have withheld up to 59 of 70 directions | Small | Your yes: new graded series |
| 4 | Cap shared memory per agent (say 25 of 100) | Peers' views actually reach each other | Small | Your yes: changes prompts |
| 5 | **One call record:** trigger event, rule, cited evidence ids, rationale and the peer bulletins read, stored with the call | Every conclusion traceable; context comparisons exact | Medium, one migration | Build assignment |
| 6 | Bulletins carry fact ids from the case file (value, source, date), not only prose | Shared context that can be checked | Medium | After 5 |

**On keeping Sentinel intertwined:** connect through checked facts and recorded lineage. More free text between agents adds correlation, not evidence.

## Not verified

How often reasoning contradicts itself; whether other short tickers are mis-tagged (one case traced); the cause of the shadow model's unavailability (quota or
provider); whether the shadow's single answer works live.
