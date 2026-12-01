# The AI book: rules, written before any of its returns were computed (1 December 2026)

Owner's decision: a book built from **the AI agents' own stock calls**, **tracked on paper only**. It places no orders, the trader never reads it, and
it costs no extra model calls (it uses calls the agents already make).

**What had been seen when this was written:** the 30 November grading of each agent's calls (move after the call, and skill against chance). So no
agent is picked or dropped by its record: every model-made call counts. Call counts and dates were looked at; the book's returns were not.

## Rules

- **Calls used:** directional calls in `agent_predictions` on listed common stocks, never index funds. Left out: the `.baseline` and `.evidence`
  rows, which use no model.
- **Voters:** an agent and its side claims are one voter (`stock_correlation_agent` with its `.sympathy` calls; `analyst_agent` with
  `analyst_shadow`; the two wargamer ids). All other agent names vote on their own.
- **A call's life is the horizon the agent gave it:** up to 24 hours, 1 session; longer, hours / 24 x 5 / 7 sessions, rounded (the grader's own rule).
- **No look-ahead:** the book for session D is formed at D's close (21:00 UTC; calls after it count from the next session) and earns from D's close
  to the next session's close. A call made on a day with no session counts from the next one.
- **One stock's side:** each voter's live calls on it are netted to +1, -1 or 0; the voters are added. Above 0 is long, below 0 short, 0 is left out.
- **Size:** each side 50% of the book, split equally, at most 5% in one stock (a thin side stays under 50%; the other is not scaled up). 50/50 so it
  compares with the current picks at equal size, whatever the practice account's own sizes are.
- **Prices:** daily closes. A stock with no price on either day earns nothing that day and is counted.
- **Costs:** 10 bps on every unit traded and 2% a year on the short side. Both the figure before and after costs are shown.

## How it will be judged

- Days before the first live record are a **replay** and are shown as such. They do not count toward the judgement.
- The judgement is made **once, after 126 recorded sessions**. The AI book "earns a closer look" only if, after costs, its return left over after SPY
  (beta-adjusted, daily) has t of 2 or more **and** its Sharpe ratio is above the current picks' at 50/50 over the same sessions.
- Before then the figures are descriptions only. Passing would not start any trading; that needs the owner's separate yes and a change to the rule
  that the account trades only the model's picks.

## First replay (worked out after the rules above; does not count toward the judgement)

16 September to 30 November 2026, 53 days. 2,894 calls from five voters. On average 50 stocks long and 43 short; 63% of the book traded a day.

| | After costs | Before costs |
|---|---|---|
| AI book, total | **-8.7%** | -5.5% |
| SPY, same days | -3.0% | |

Sharpe after costs -4.0 (annualised from 53 days, so very rough); beta to SPY 0.17; return left after SPY -0.16% a day (t -1.9). The early weeks have
mainly two voters: the stock correlation and analyst agents start in late October. No rule was changed after seeing this.

Not comparable yet: the current picks at the same size are recorded only from the first forward day.
