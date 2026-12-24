# Agent call horizons and shadow confidence: what is tested, fixed before any result

Written 24 December 2026, before either had read a live figure. Report only: no alert, prompt, gate, promotion or trade reads any of it.
Asked for by the owner ("maybe revisit the way we judge timeframes"; "improve the system's accuracy, output, richness and intelligence").

## Left out until the late-December read is done

24-hour calls made since 26 November 15:51 UTC are the sample of `Agent read pre-registration - late December.md`. Until `AGENT_DECEMBER_READ_DONE=1` is set
they are not followed over any horizon, not used by the shadow confidence, and not shown on the graded-agents page.

## 1. How long a call is right for

Each up or down call on a stock is followed for 1, 3, 5, 10 and 20 sessions from the first close at or after it (`agent_call_horizons`, migration 0151).

- **Score:** the stock's return less beta times SPY's, signed by the call's direction, divided by the stock's usual move over that many sessions (the
  standard deviation of its last 60 daily returns less beta times SPY's, before the entry). Calls without a beta or a usual move are left out.
- **Unit:** one entry session per agent series. t allows for overlapping windows (Newey-West).
- **Sample:** calls made from 24 December 12:00 UTC. Counts only until the sessions below are in; those first sessions are then judged once.

| Sessions held | Entry sessions needed | t needed |
|---|---|---|
| 1 | 40 | 3.3 |
| 3 | 60 | 4.3 |
| 5 | 60 | 4.9 |
| 10 | 100 | 5.3 |
| 20 | 120 | 6.8 |

About 8 agents times 5 horizons are tried, so a pass should come up by chance 1 time in 800 each. The bars rise with the horizon because neighbouring calls
share most of their window: on chance prices a t of 3 at 20 sessions came up about 5% of the time. Each bar is the 1 in 800 point of the same t over 400,000
chance samples of that length.

- **Verdict:** at or above the bar is "right at this horizon", the mirror is "wrong", anything else "no difference". A pass is a proposal to the owner to change
  that agent's horizon. It changes nothing by itself.
- **Earlier calls** are shown from 5 entry sessions as exploratory and are never judged.

## 2. Shadow confidence

Today's stored confidence is the model's own figure, capped at the agent's overall hit rate. The shadow is the chance of being right by agent, then horizon,
then what set the call off (`source_type`), each pulled towards the level above with a weight of 40, 20 and 20 sessions, and the first towards 50%.

- It is worked out after the fact, using for each call only calls whose exit close came before that call's day. Nothing is written with the live call.
- **Right** means a signed result above zero over the call's own horizon from the first close after it.
- **Test:** calls held one session, made from 24 December 12:00 UTC, first 40 entry sessions, once. The Brier score, averaged by session, must beat today's
  figure and a flat 50%, each with t of 2.0 or more. Both are needed. Counts only until then.
- A pass is a proposal to the owner to store the shadow figure in place of today's.
- **Not included:** which evidence the model cited. It is not stored with a call yet, and adding it changes the live insert.

## 3. Figures in agents' answers

Every figure in an agent's answer is matched against its prompt, same unit and to the precision written (`fact_check.check_units`), and stored beside the answer
in `agent_telemetry`. No pass mark: it is a count. One flagged answer in ten keeps its input text so 30 can be checked by hand
(`scripts/flagged_figures.py`). A flagged figure may be right, for example a difference the model worked out. Filing extraction and other jobs that call a model
directly are not covered. (Covered since later on 24 December: "Agent recommendations pre-registration - 24 Dec.md", part 5.)

## What this cannot do

Neither 1 nor 2 adds skill. They say which horizon and which confidence the existing calls deserve.
