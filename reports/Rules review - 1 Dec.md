# Review: the rule agent's rules and the trading rules (1 December 2026, about 02:00 UTC)

Read-only. Nothing was changed. Sources: the stored rules in Redis, the `correlations` and `auto_trade_orders` tables, the price grader's report of
30 November (90 days), the container logs since the 30 November 06:09 UTC restart, and the code.

## Part 1. The rule agent

56 rules are stored: 15 shipped and 41 written by a model and on probation. Over 14 days there were 6,628 alerts; 3,043 (46%) came from 63
model-written rule ids, most no longer stored.

**R1. Bug: a model-written rule can match one company's filing to any other company's price jump.** "Filing to Market Anomaly Convergence" asks only
that a price anomaly follow a filing within 15 minutes. It raised 88 alerts on 30 November, on 88 names. **In 0 of the 88 was the supporting price
anomaly in the filing's own stock.** Price anomalies at that score arrived about 115 times per 15 minutes, so something always follows.
Cause: the 30 November guard correctly judges this timing meaningless, but `_apply_join_requirement` (`services/correlation/main.py`) then returns
the matches anyway when both event types are in the same domain (both "tradfi" here). 4 stored rules have this shape. The same guard did work across
domains: "Headline with Vessel Status" (145 alerts) last fired just before the restart that loaded it.

**R2. Bug: probation cannot finish.** The set is capped at 40 and up to 6 rules are added a day, so a rule is pushed out after about 7 days. Since
the restart the agent added 12 and removed 12. The grader needs 10 separate alert days (and 50 alerts) to judge a family. **Of 99 model-written rule
ids that fired in 30 days, none reached 10 alert days** (median 2, most 8). A family is graded by name, and only two reused names got to 10. The
code says a probation rule lives 30 days "to be graded"; the cap overrides that. The age-based removal also takes no account of whether a rule fires:
29 of the 41 stored probation rules had not fired.

**R3. The prompt invites weak rules.** 27 of 41 probation rules have a clause linked by timing alone (mostly "within 15 minutes"), many pairing
unrelated things (a crypto liquidation then a vessel transfer). The prompt offers timing as one way to "say what connects" the evidence.

**Containment.** The R1 alerts and the vessel alerts were stored at the lowest level (WATCH). None of the families the trader reads for alert
weights is model-written, so **this noise does not reach trading today.** It does cost model calls (6 rule syntheses a day) and clutters the feed.

### Which alert families measure anything

"Beats a headline" means the stock moved more after the alert than on its own ordinary headline days. Size of move, not direction.

| Family | Alerts (90 days, next session) | Next session | 5 sessions |
|---|---|---|---|
| Company News & Trading | 233 | 1.59x, beats | 1.32x, beats |
| Quant Peer Decoupling | 4,068 | 1.39x, beats | 1.14x, beats |
| Geopolitical Cascade | 551 | 1.23x, beats | no better |
| Market Anomaly Cluster | 325 | 1.23x, beats | no better |
| Headline Market Impact | 322 | 1.20x, beats | no better |
| Equity Block & Options | 2,547 | 1.08x, beats | no better |
| Cross-Domain Hawkes Forecast | 2,644 | 0.93x, below | beats, barely |
| **Cross-Domain Semantic Convergence** | 5,057 | **0.88x, below** | **0.87x, below** |

Semantic Convergence is already on the grader's retired list and now fires far less (44 in 14 days). "Company News & Trading" alerts also continued
the prior day's move 65% of the time (+66 bps next session, 245 alerts, q 0.025). That is a lead to register and test, not a trading signal.
Chokepoint AIS Evasion (205 alerts on 181 vessels) has no stock, so nothing ever grades it. 4 shipped rules did not fire in 14 days: Airspace
Disruption, Institutional Holdings, Macro Release, Prediction Market.

## Part 2. Trading rules

| Rule | Evidence | Verdict |
|---|---|---|
| **Daily top-ups and trims to target** | See T1 | **Best cheap saving; test is registered** |
| Which stocks (ranks 90-99 long, bottom 10% short) | Buy study 1 Dec | Keep. Top 1% earned about the same, on weaker evidence; no case to change |
| Monthly rebuild, fresh list each time | Buy study; fair repeat | A calmer rebuild (F5) is the largest lead; see T2 |
| Vetoes (8-K, move against peers) | 19 Nov replay | Inert on Sharpe (-0.007 and +0.000). Neither bar met. 9 in force. Keep |
| Half weight for names with a recent alert (5 sessions) | Grades predict move size | I found no test of its effect on the book's return. Worth one |
| 3% per stock | Largest holding about 1.1% | Not binding. Keep as a backstop |
| 1% of daily volume, 0.5% price limit | 33 unfilled of 2,305 orders | Keep |
| Evening-out limit (25% a run), unknown-size hold (5 sessions) | Safety rules | Keep |
| Cost gate before orders | 22 Nov decision | Stays off |
| Per-stock stop-loss, take-profit, fading-rank exits | Recording since 29 Nov | No data to judge yet |
| Account stops 6 / 20 / 10 | Set today | Keep |

**T1. Most of the trading after the first day is small re-balancing.** Over 40 days, add and trim orders were $174k of $336k filled (52%); leaving out
the opening day, **92%** ($155k of $168k). There were 1,807 of them, median about $50; 90% were under $250. On 13 quieter days (5 to 27 November) they
averaged about $5,400 a day, which at the roughly 9 bps measured is **about 1% of the account a year**. This is rough: cost against the decision
price is biased for orders chosen after a price move. The 18 November report estimated 0.6 to 1.2% a year at equal sides. The replays that support B1
trade only at the monthly rebuild, so the live trader does something the tested book did not. A random-basket test favoured a band (+3.4 bps per 21
sessions, better in 93% of baskets) but missed its 5 bps bar. **Registered rule T4:** skip an add or trim unless it is at least 35% of the stock's
target and at least $250; to be judged on 30 sessions of live orders after 30 November (late December to mid-January). Applying it earlier would skip
that registered check.

**T2. F5, the calmer combined rebuild.** In the fair repeat: Sharpe 0.561 against 0.344, turnover down 57%, largest fall -15.1% against -21.0%,
better on 8 of 8 calendars. It failed the bootstrap check, the repeat was not blind, and it was measured at equal sides. Its daily record is waiting
to load; the registered reading is at 126 sessions.

## Recommended order

1. **Now: fix R1 and R2** (rule agent only, no trading change). R1: a model-written clause linked by timing alone must also share a subject when the
   timing means nothing, whatever the domain. R2: add at most 2 rules a day (a rule then has about 20 days) and remove rules that never fired first.
   Longer life makes grading possible; it does not guarantee a rule reaches 50 alerts.
2. **Next, same files:** require a shared subject for every new model-written rule and take timing-only out of the prompt (R3).
3. **Leave trading rules as they are today.** It is the first session at 100/40 and a monthly rebuild; another change would blur both.
4. **Judge T4 on its 30 sessions,** then decide. **Register a test of the alert half-weights.** Let F5's record run.

## Limits

One 14-day window for rule firing and 40 days of orders, including the build-up and several fixes to the trader. The grader measures move size on
stocks only. I did not review every shipped rule's thresholds against outcomes, and I did not test any proposed change.

## What was changed afterwards (owner: "Fix both", then "add more rules that make sense, make the agent robust")

**Correction to R2.** The limit of 6 a day counted model requests, and each can return up to 3 rules. The new limit counts rules added.

- **R1:** a clause whose only link is a timing that chance would supply must now share a subject, in any domain.
- **R2:** at most 2 rules added a day (about 20 days for each); no model request once the day's 2 are in; when the set is full, rules that never
  fired in 30 days and are over 3 days old go first. If the firing history cannot be read, age alone decides.
- **New checks before a model-written rule goes live** (`shared/utils/rule_checks.py`): every clause names something shared; no evidence from after
  the trigger; the join must be possible; thresholds, windows and tier in range; event types that are produced; no repeat of a live rule. Shipped
  rules are not judged by these. Rejections, synthesis failures and removal failures are now counted. The prompt says the same as the checks.
- **One shipped rule added** (see `New correlation rules pre-registration - 1 Dec.md`: 14 candidates, 1 passed).
- **Tests:** a settings leak was fixed. Some service modules load `.env` when imported, so the trader's new settings changed what its tests saw;
  tests now start with no `AUTO_TRADE_*` settings.
- **Not done:** the weak rules already stored were not deleted. The timing guard now covers them, and the never-fired ones are the first to go.

## Second round (owner: "understand the rules agent and add a few more that make sense, build robustness there", then "build it now")

**Why the agent wrote weak rules.** Its main idea source (`shared/utils/cooccurrence.py`) counts which event **types** appear in the same 15-minute
window. It records no company, ship or place, so the model had little but timing to link them with.

**Protections added:** a pair that can never share a subject costs no model request; the candidate message says it was counted by type only; if a
request is shed before reaching a model, its ideas, slot and daily count are returned (a timed-out request is never resent); the prompt lists up to
10 patterns already matched and the last 3 rejection reasons; a rule on trial raising over 150 alerts in a day is removed (checked when the agent next
reviews its rules).

**Rule language:** a rule may require labels on its trigger (`conditions.tags_all`). Shipped rules may fire on one labelled event with no second
event; model-written rules may not.

**Rules added:** 1 linked pair, 3 trial rules, 4 single-event rules (details and results in the pre-registration file).

## Third round (owner: "add more things that make sense for sentinel")

All three record or display; none changes what the account trades.

1. **Idea source counts shared subjects.** Beside the type counts, it now counts windows in which two event types concerned the same company, ship or
   place. After the count has run 24 hours, a candidate carries that figure; under 3, the agent skips it without a model request; otherwise the
   model is told to join on that subject.
2. **Rule scorecard** (Performance, Record view): per rule family, alerts in 30 days, what the price grader says about the size of the move that
   followed, and the review date, with due rules first. A grade says nothing about direction or profit.
3. **Yardstick for 100/40** (Performance, Now view): the practice account from 1 December beside SPY held at the book's net size (0.6) and at the
   replay's fitted beta (0.72). Dividends and borrow are left out of both. Under 63 days it says it cannot separate skill from luck.
