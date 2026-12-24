# Agent recommendations: what is recorded and how it is judged (24 December 2026)

Written before any of these had a result. Everything here is a record. No alert, tier, trade, size or prompt reads any of it, and the sample of the
late-December agent read stays unread: its calls are held back from every report below until `AGENT_DECEMBER_READ_DONE=1`.

## 1. A fuller evidence card for the stock agent

The live card has prices, options, shorts, insiders, peers and undated headlines. The fuller card adds what other layers know: recent alerts, guidance read
from filings, 8-K text, the subject board's reason, and the date of each headline. Each added item says how far the stock has moved against SPY since.

- **Asked:** once a stock a day, at most `STOCK_CORR_FULLER_PER_DAY` stocks (8), after the live answer is out, from the hosted model that gave it, only with
  half of every quota free. Never the local model. It starts once the late-December read is done. Stored in `agent_fuller_answers`.
- **Control:** one ask in three repeats the live card, picked by the stock and the date, because a model also changes its mind on the same question.
- **First question, does it change the answer:** the share that differ from the live answer, fuller against repeat, two-proportion z of at least 2.0, from 60
  answers an arm. The live answer may have come from a batch of several stocks and the second never does; both arms carry that, so the comparison holds.
- **Second question, is the change better:** where the fuller answer differs, (its side less the live side) times the stock's one-session return less SPY's, from
  the first close after the call, averaged by entry session. First 126 sessions, once, t of at least 2.0. A pass is a proposal to the owner to use the card live.

## 2. A verdict that may be read every day

A t-test read daily passes by chance far more often than it says. `shared/utils/early_stop.py` bets against each agent series instead: the stake is multiplied
each session by 1 less a share of that session's mean signed result, in units of the stock's usual move and clipped to one. For an agent worth nothing or more
that stake reaches 200 at any time with a chance of at most 1 in 200, whenever it is looked at (Ville's inequality).

- **Sample:** one-session results of calls made from 28 December 2026. Ten series share the 5% error rate; an eleventh would need a new note.
- **Bar:** 200. "Stop" is a proposal to the owner. The same bet the other way says "worth more than nothing so far", which is weaker than the registered reads.
- **Limit:** it tests the clipped, scaled mean, before costs. An agent slightly worse than nothing may never reach the bar.

## 3. The stock agent against the free rule

The read registered on 15 December (item 5) had no code. `stock_correlation_agent.disagree` calls are compared with the baseline rule's opposite call on the
same stock and entry session. The rule's result is the model's with the sign turned, so the difference is twice the model's. Calls from 28 December 2026,
because the layer fixes of 24 December changed what both see. First 126 entry sessions, once, t of at least 1.5; below that the proposal is
`STOCK_CORR_PAIRS_PER_HOUR=0`.

## 4. Evidence cited per call

`agent_predictions.evidence_cited` holds the kinds of evidence a call rested on, written after the call so that it cannot lose one. Results by kind are
exploratory and never judged: a call cites several kinds and none was picked in advance. A figure shows from 20 entry sessions.

## 5. Figures in jobs that ask a model directly

The figure check of the call-horizons note (part 3) now also covers nine jobs without telemetry, in `model_job_checks`. Two jobs that return only labels or
scores have nothing to check.

## 6. What promotion means

Nothing is promoted and `AGENT_PROVEN` stays blank. If the owner names a side series there, it now publishes its own bulletin, which it never did. The combined
view speaks only where producers of two independent agents are on the same stock: an agent beside its own side series, or the analyst beside its trial copy, is
one opinion.

## 7. Faults fixed, and one held

- **Interaction terms:** rows used divergences found after the close their return starts from. The count of 20 graded days restarts; see the amendment there.
- **Paper book:** the day's value, fills, orders and state are stored in one transaction. Orders, sizes and values were identical to the old code over 20 random
  books of 40 names and 66 sessions, with a crash before the save on 3 passes in 10.
- **Link validator, off (`EDGE_LATER_REACTIONS_ONLY`):** an event about two companies can confirm a link between them by itself. It changes link confidence,
  which alerts read, so it waits for approval.
- **Held:** the registered grade of the 28 December read (`aligned_window`) enters a call made during the session at the close before it. That is known, it is the
  grade that was registered, and the read has its own stricter check. It is not changed before that read.
