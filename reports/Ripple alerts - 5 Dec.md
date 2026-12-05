# Ripple alerts: news about one name to the stocks it reaches (5 December 2026)

Agent-suite session, at the owner's request. **Nothing is switched on, deployed or committed.** New files only: `shared/utils/ripple.py`, `tests/test_ripple.py`,
`scripts/replay_ripple.py`, `scripts/trial_ripple_links.py`.

## The gap

On 4 December the press reported OpenAI about 20% short of a revenue target. Over five days Sentinel held 72 headlines naming OpenAI, filed 31 under "OPENAI", a
private company with no price, and raised no alert linking it to any chip stock.

## Overlap, found while testing

Another session built a **theme watch** the same evening (`services/correlation/theme_watch.py`, `shared/utils/themes.py`, `theme_story.py`), aimed at the same
miss. It starts from a basket moving far outside its habit and then looks for the news, with odds from past moves. This work starts from the news and looks for
the stocks, so it can speak before the open, when there is no move yet. They should be one feature: this one raises the early alert, theme watch confirms it with
the move. I did not edit or review its files. One safeguard test failed on it (`theme_watch.py:281`, a non-text reason passed to the drop counter).

## Live job (added 5 December about 02:00 UTC; not deployed)

Owner: "Yes, merge and build, rules and model calls". `services/agents/ripple_job.py` runs in the agents' heavy tier as registered in
`Ripple alerts pre-registration - 5 Dec.md`. It stores alerts in `sentinel:ripple:alerts` and proposals in `sentinel:ripple:proposed`. Merge agreed with the
theme watch owner: theme watch will cite a same-day ripple alert on a move that involves its stocks, without changing tier or confidence (its edit).
Tests: ripple and job 17 passed; related and safeguard set 1,150 passed, 1 skipped (run before the last small edit, which the 17 cover).
Dry pass on live data (writes kept in memory, model calls blocked): reading only headlines stored by each time, nothing at 07:00 UTC on 4 December, the
OpenAI alert at 10:00 UTC (US open 14:30), no repeat at 13:00; first pass 2 to 9 seconds, about 230 MB peak.

## What was built

1. **Anchor:** any name in the news, listed or private.
2. **Links (rules):** stocks the press has named with it far more often than chance in the 30 days before, and suppliers whose 10-K names it a customer.
3. **Burst:** many more headlines than usual, at least 30% saying the same thing and twice as many as say the opposite.
4. **Also named with it today**, shown apart.
5. **One step further (rules):** stocks that had been trading with a linked one over the 60 sessions before.
6. **Model-proposed links:** each must quote a headline it was given and name a ranked stock; then it is marked *price-backed* if it already moved with the linked
   group before the day (correlation 0.35 or more). All start on probation.

## Replay, 4 December (S&P 500 -1.5%; moves are that session, against the market)

- Learned links: AMD -6.5%, MSFT -2.2%, GOOGL -0.7%, AAPL +1.2%.
- Named with it that day: ORCL -7.9%, NVDA -6.3%, MU -3.0%, SNDK +2.8%, PANW +2.5%, NDAQ +1.5%, CRWD -0.1%.
- Trading with a linked stock: average -4.4% (AVGO -6.3%, ALAB -5.9%, RMBS -6.2%, ONTO -5.5%, LRCX -5.3%, MRVL -4.4%, ANET -1.0%, GOOG -0.6%).
- One hosted call (`gpt-oss-120b`) proposed 12, all passed the quote check. **Price-backed (INTC, LRCX, AMZN, QCOM): -3.5%. Not backed (8): -0.2%.**
- Timing: the 10th OpenAI headline was stored at 09:15 UTC, about five hours before the US open.
- Six days replayed; only this alert fired.

## What this does not show

- **No predictive value.** One day, and the rules were changed three times after looking at it (two-letter symbols, the second ring, the one-sidedness gate). The
  price-support threshold and the proposal vetting were written before the model call, but it is one call on one day.
- Moves are for the whole session, which includes anything before the alert could have fired (overnight gap). Whether a reader could have acted is untested.
- "Named with it today" uses that day's text, so it may not be used to grade that day.
- Model mechanisms vary in quality (copper and e-commerce links were weak), and its direction field was unusable in the trial; the field is now "hurt or helped",
  untried.

## To switch on (needs the owner's yes)

| Part | Detail |
|---|---|
| Rules job | every 15 minutes in an agent service; no model; stores alerts |
| Model call | trigger: a new burst alert; one call per name per day; at most 5 a day; hosted only, no local fallback, no retry; consumer: the alert |
| Grading, registered before it starts | from the first price after the alert is stored to that session's close and the next, against the market, per ring and for price-backed against not; judged after 40 alerts; compared with each stock's ordinary days |
| Showing | an alerts list (the page belongs to the frontend session) |

Also needed from others: enrichment still files private companies and junk ("ASIA", "US", "DOW JONES FUTURES FALL") as entities and read "Section 4(d)" as ticker D.
