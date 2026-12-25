# Pre-registration: when the late-December agent read is run (registered 25 December 2026, before any of its results were seen)

Adds to `Agent read pre-registration - late December.md` and `Agent read second check pre-registration - 24 Dec.md`. The calls, the score, the first
20 graded entry sessions per agent, the pass mark and the second measure are unchanged. Only the moment of looking is set here.

**What was known.** Counts only, printed at 00:39 UTC on 25 December: macro_intelligence_engine 17, stock_correlation_agent 17, its `.baseline`,
`.evidence` and `.sympathy` series 18 each, quant_trading_engine 8. The first 3 and 4 sessions had been seen on 4 and 5 December, as already registered.

**Owner's look (added 25 December 2026, 16:19 UTC).** Until round 1 went live at 12:08 UTC on 24 December, the graded-agents page showed 24-hour figures that
included this sample. Asked whether they had seen those results, the owner answered no.

**First look: one look at four series.** `macro_intelligence_engine`, `stock_correlation_agent.baseline`, `.evidence` and `.sympathy` are read together, the
first time all four have 20 graded entry sessions and the second measure's closes are in. Until then the script prints counts for all four. The earliest is
the evening of 30 December, if none of them misses a session.

**If one stalls.** From 16 January 2027 (UTC) a member still short stops holding the others: those that are ready are read then, and it is read alone later.

**Every other agent** is read once, alone, when it has 20 sessions and its closes are in. `quant_trading_engine` had 8 of about 19 possible sessions, so at
that rate it is ready in about February 2027. Holding the four for it would only delay them.

**`stock_correlation_agent` itself has stopped.** Since 05:57 UTC on 24 December its model calls are recorded as `stock_correlation_agent.disagree`
(`STOCK_CORR_SAMPLE_ON_DISAGREEMENT`, on by default). Its own series can gain at most the session those last calls belong to, so it will not reach 20 and
is reported as "not judged: series ended on 24 December". It is not joined to `.disagree`, which is chosen differently and is read alone at 20.

**More than one version of the system.** Each sample mixes versions, and the read judges the agent as it ran, not one version. Beside the result, record:

- the deploys on 24 December at 05:57, 12:08, 12:37, 21:44 and 23:23 UTC, and every later one until the last of the four is full;
- each switch turned on in that time, and when;
- each agent's session count at each of those moments, where one was printed.

No result is split by version, no session is dropped and no sample is restarted because of a change. A pass is a pass for the mix, so a proposal made from
it must say how many of the 20 sessions came from the version then running.

**One look.** The first output that shows a verdict is the read. It is saved as printed. A later run is not a second read, even if late grading changes it.

**What waits.** `AGENT_DECEMBER_READ_DONE=1` is set after the first look and shows only the four series; `all` is set once every other agent is read.
The change to the registered grade's entry price waits for the last read, because an agent still collecting is judged on that grade.

**Run** (read-only; `scripts/agent_read_december.py` now prints counts only):

```
docker exec -i -w /app sentinel-api_gateway python - < scripts/agent_read_checked.py
```
