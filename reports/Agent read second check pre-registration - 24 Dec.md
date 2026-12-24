# Pre-registration: a second measure for the late-December agent read (registered 24 December 2026, before the read was run)

**Why.** The registered grade starts a call made before 16:00 New York at the previous session's close, so it includes the move before the call. On prices
that were pure chance, the quant engine's own rules, called between 12:30 and 15:30, passed the registered read in 50% to 98% of runs. The registered read
(reports/Agent read pre-registration - late December.md) and its code are unchanged.

**Already seen, and stated so it is not hidden.** The 4 and 5 December reports show the first 3 and 4 entry sessions of this sample. No result of this
measure on any real call had been computed when this was written.

**Calls and sessions.** The registered read's own: the same calls, each agent's first 20 graded entry sessions, clustered by the registered entry session.

**Score.** Enter at the first session close at or after the call, exit at the next session's close. A half day closes at 13:00 New York. Return minus
`beta_126d` times SPY's return, signed by direction. No older close stands in for a missing one: that call is left out and counted.

**Pass mark.** The registered one: mean above 0 and t of at least 2.5 over the 20 sessions.

**What it can do.** "Beats the market" on the registered read counts only if this measure says the same. If they disagree, or a session has no call that can
be priced here, it is not a pass. This measure never turns a registered "no difference" or "trails" into anything else, and it is not a finding by itself.

**Read date.** With the registered read, not before 28 December 2026, once the last session's closes are in. A call in the 23 December entry session exits here
at the 28 December close, so an agent with calls every day is readable from the evening of the 28th.

**What it costs.** A real edge that plays out between the call and that day's close is not credited here. Such an edge would need its own registration,
priced from the quote at the call.

**What follows.** Nothing automatically; a pass on both is a proposal to the owner. `AGENT_GRADE_RULE` stays off until the entry price is fixed (owner's
choice, 24 December 2026).

**Run** (read-only; prints both measures, or counts only before the date or below 20 sessions):

```
docker exec -i -w /app sentinel-api_gateway python - < scripts/agent_read_checked.py
```
