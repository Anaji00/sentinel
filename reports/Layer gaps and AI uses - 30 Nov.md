# Gaps between layers, and where AI could help (30 Nov 2026, about 05:25 UTC)

## How this was checked
Read only. Every table with 20 or more rows in the last seven days had its newest 1,500 rows scanned for columns that are almost always
empty (39 tables; 18 had too few rows). The failed-event queue and grading coverage were counted. Kafka topics were matched producer to
consumer by reading the code. Candidates were then checked in the code. **This is one pass, not a full audit:** Redis keys, graph
properties, screen-by-screen use of API fields and most agents' outputs were not traced.

## Found

| Layer | Gap | Evidence | State |
|---|---|---|---|
| Scenarios | No scenario named its stock | 0 of 69 had a primary stock: the builder never passed the cluster's stocks on | Fixed in this round |
| Scenarios | The tracking number was dropped | 0 of 68 matched their correlation | Fixed earlier tonight |
| Scenarios | The writer gets no price behaviour, peer co-movement, filings or earnings dates | Its prompt has events, graph links, headlines, agent briefs, exposure, bulletins, consensus and a past hit rate. Stored case files go only into scenarios a user requests | Research pack shows these beside the scenario; the prompt is unchanged |
| Scenario input | 63 of 69 scenarios came from one alert type, "peer link found" | Allowed by design (its family is graded to precede bigger moves), within 12 a day | Not changed |
| Error handling | Failed events are never reprocessed | 13,071 in the queue, none marked resolved. 1,093 from 27 to 29 Nov hit a burst-detector error (an insert into a full list), including vessel-dark alerts. The code now makes room first, and none has failed since 05:11 UTC. A replay endpoint exists; nothing calls it | Open: replaying old events can raise late alerts, so it needs a rule |
| Collectors and data | Satellite radar readings keep their numbers only in text | 101 supply-chain readings in two days had no structured data; the oil-flow job reads the numbers back out of the headline and summary | Open |
| API | The correlations list returns a scenario field that is always empty | 0 of the sampled rows have it set | Open |
| Database | Columns nothing writes | `scenarios.embedding`; `agent_predictions.contradiction_flags` (no reader either) | Open, harmless |
| Agents | `agent_predictions.grade_rule` is empty | Written only when `AGENT_GRADE_RULE` is on | By design |
| Messages | One topic is produced and never consumed | `RATES_REGIME`; its readers use a cache key | Harmless |
| API and screens | 40 routes have no screen and 4 are withdrawn | The guard test's lists | Known, listed on purpose |
| Grading | Not every old enough recommendation is graded | 1,442 of 1,802 older than 10 days. Why the other 360 are not was not checked | To check |

## Where AI could help: ideas, none built

Rules that apply to all: model calls are the scarcest resource, so each states its trigger, cap, admission check and reader; rules come
first; anything that changes a graded series needs its test written first and its own version mark.

1. **Turn each scenario into checkable predictions.** The model's "what would confirm it" and "what would rule it out" are sentences. In the
   same call, or one short follow-up, have it return each as a typed condition: instrument, measure, threshold, deadline. Code rejects any it
   cannot measure, takes thresholds from the pack's usual range where the model gives none, and checks them nightly. *Gain:* every scenario
   gets a score, so we learn which kinds are worth writing. *Test first:* what share of past signals can be made checkable, on stored
   scenarios, with a reader judging a sample for faithfulness.
2. **Give the writer the research pack.** No extra call: a few hundred more tokens in the same one. *Risk:* it changes a graded series and
   the hosted token limit is tight. *Test first:* write both versions side by side on a sample, record-only, and compare unsupported-number
   rate (the fact check already counts it), share of checkable signals and, later, which confirmed.
3. **Find the cause of an unusual move.** Trigger only when the pack says a move is unusual and there is a filing or headline from that day.
   One hosted call returns a typed catalyst with a quoted sentence; code checks the quote is in the text. Capped per day. *Gain:* separates
   explained moves from unexplained ones, which is the more interesting list.
4. **Check what a link actually is.** For a peer link the numbers support, read both companies' latest 10-K descriptions once and return
   competitor, supplier, customer, shared owner or none, each with a quote. Cached per pair for a quarter. *Gain:* replaces "statistically
   linked" with a reason, and flags links with none. The customer-link reader already does the 10-K part.
5. **Living scenarios.** When a checked condition fires, or the pack changes materially, one short update that may cite only numbered facts
   (the case files already number facts and check citations). *Gain:* a scenario says what changed instead of ageing in place.
6. **Ask about one scenario.** A question answered only from its pack and events, with citations checked, on request only. *Gain:* research
   without inventing. Cost is bounded by use.

**Suggested order:** 1, then 2 (1 gives 2 its measure), then 3. Not suggested: using a model to sort the failed-event queue (rules do that)
or another model that argues against scenarios (one already exists).
