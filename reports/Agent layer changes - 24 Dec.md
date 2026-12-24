# Agent layer changes (24 December 2026)

Asked for by the owner after the agent-layer research of the same day. Nothing here touches sizing, caps, the kill switch or execution, and no record is
deleted. All of it was tested on made-up data only; the live stack was not reachable.

## Grading

- **Entry price.** Each call now also gets a grade that enters at the first session close at or after it and holds one session per day of its horizon
  (`after_call_entry`, `after_call_exit`, `after_call_spy`, `after_call_beta`; migration 0145). `excess_spy` and `excess_beta` start a call made before
  16:00 New York at the previous close, so they include the move before the call. They are kept unchanged: the registered late-December read uses them.
- **Backlog.** The daily pass regrades every stored call this way, in batches, once its beta is known.
- **Where it is read.** The graded-agents page shows it. The standing promotion test (20 sessions, t of 2.5, net of cost, both halves) is measured on it from
  now on. No agent had passed on the older measure.
- **AGENT_GRADE_RULE** is off by default (owner's choice). If it is turned on it now reads the after-call grade, its rows are labelled `bar_after_1`, and a call
  whose closes are never found is recorded `unpriced_1` and counted instead of expiring unseen.
- **Older measures on the page** are clustered by the session they really start from. Monday midday's calls and the weekend's were two observations of one window.

## Records

- Every call from a model stores which model answered (`answered_by`). Rule-made series and cached answers store nothing.
- The scenario writer is given an agent's own record. Its sympathy, evidence and shock series were pooled into it.
- The stock agent's hourly model call goes to pairs where the free rules disagree, or the subject board flags the stock, and is graded as
  `stock_correlation_agent.disagree` (item 5 of the 15 December registration, whose series name had not been wired). `STOCK_CORR_SAMPLE_ON_DISAGREEMENT=0`
  goes back.
- The rule writer is told that a rule's stored verdicts mix people's judgements with automatic ones, and not to prune on them alone.
- A trading signal's hit no longer goes into the list that calibrates correlation confidence. It is a different outcome, and the signal's own probability was
  never read from that list. Entries already stored there cannot be told apart and age out.

## Switched off, records kept

`adversarial_wargamer`, `analyst_agent` (local) and `consensus_engine`, in agents-heavy, where they run. `AGENTS_DISABLED_HEAVY` in `.env` replaces the list and
`none` runs them all. Turn the consensus engine back on before promoting an agent; agents-heavy logs a warning when a name in `AGENT_PROVEN` can have no effect.
The hosted analyst trial stops asking after 1 June 2027 unless it is proven (`ANALYST_SHADOW_UNTIL`).

## Not built

- **More model time on reading facts.** It needs a hand-checked sample first: the Reader failed its registered test and its labels were unreliable.
- **A sequential test.** It cannot help until the new grade has a record, and it needs more data than the fixed test to confirm the same edge.
- **Promoting a side series** (baseline, evidence, sympathy). None is near passing, and what it should then influence is the owner's decision.
